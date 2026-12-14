import httpx
import logging

import app.actions.client as client

from datetime import datetime, timedelta, timezone
from gundi_core.schemas.v2 import LogLevel
from app.actions.configurations import AuthenticateConfig, PullObservationsConfig, PullFarmObservationsConfig, get_auth_config
from app.services.action_scheduler import trigger_action
from app.services.activity_logger import activity_logger, log_action_activity
from app.services.gundi import send_observations_to_gundi
from app.services.state import IntegrationStateManager
from app.services.utils import generate_batches

logger = logging.getLogger(__name__)
state_manager = IntegrationStateManager()


RUMI_BASE_URL = "https://rumi-api.innogando.com/v1"


def is_valid_location(location):
    if not isinstance(location, (list, tuple)) or len(location) != 2:
        return False
    lat, lon = location
    if lat == 0 or lon == 0:
        return False
    return -90.0 <= lat <= 90.0 and -180.0 <= lon <= 360.0


async def transform(integration_id, farm, animals_info, observations):
    transformed_data = []

    rumi_id_map = {
        animal["rumi_id"]: {"type": animal_type, **animal}
        for animal_type, animal_type_info in animals_info.items()
        for animal in animal_type_info
    }

    for observation in observations:
        if not is_valid_location(observation.location):
            message = (
                f"Invalid location for observation: {observation.dict()}. Farm: {farm.farm_name}."
            )
            await log_action_activity(
                integration_id=integration_id,
                action_id="pull_observations",
                level=LogLevel.WARNING,
                title="Observation discarded (bad location)",
                data={"message": message}
            )
            continue

        animal_info = rumi_id_map.get(observation.device_name, {})

        # check if official_tag is None, if so, use device_name
        if not observation.official_tag:
            observation.official_tag = observation.device_name

        source_name = (
            f"{animal_info.get('name', observation.official_tag)} ({animal_info.get('rumi_id')})"
           if animal_info
           else
           f"{observation.official_tag} ({observation.device_name})"
        )

        subject_type = farm.subject_type or (
            f"rumi-{animal_info.get('type')}" if animal_info else "unassigned"
        )

        additional_info = {
            key: value for key, value in animal_info.items() if value
        }

        transformed_data.append(
            {
                "source_name": source_name,
                "source": observation.official_tag,
                "type": "tracking-device",
                "subject_type": subject_type,
                "recorded_at": observation.time,
                "location": {
                    "lat": observation.location[0],
                    "lon": observation.location[1]
                },
                "additional": {
                    "farm_id": farm.farm_id,
                    "farm_name": farm.farm_name,
                    **additional_info
                }
            }
        )

    return transformed_data


async def get_animals_info(integration, base_url, action_config, auth_config):
    try:
        animals_info = await state_manager.get_state(
            integration_id=integration.id,
            action_id="fetch_farm_observations",
            source_id=action_config.farm_id
        )
        if not animals_info:
            animals_info = await client.get_animals_info(integration, base_url, action_config, auth_config)

            # Save animals info dict in state for 12 hours
            await state_manager.set_state(
                integration_id=str(integration.id),
                action_id="fetch_farm_observations",
                state=animals_info,
                source_id=action_config.farm_id,
                expire=43200 # 12 hrs
            )
            return animals_info

        return animals_info
    except httpx.HTTPStatusError as e:
        logger.exception(f"Failed to get animals info for integration {integration.id} using {action_config}. Exception: {e}")
        raise e


async def action_auth(integration, action_config: AuthenticateConfig):
    logger.info(f"Executing 'auth' action with integration ID {integration.id} and action_config {action_config}...")

    base_url = integration.base_url or RUMI_BASE_URL

    try:
        response = await client.get_farms(integration, base_url, action_config)
        if not response:
            logger.error(f"Failed to authenticate with integration {integration.id} using {action_config}")
            return {"valid_credentials": False, "message": "Bad credentials"}
        return {"valid_credentials": True}
    except client.RumiUnauthorizedException as e:
        return {"valid_credentials": False, "status_code": e.status_code, "message": "Invalid token"}
    except client.RumiNotFoundException as e:
        return {"valid_credentials": False, "status_code": e.status_code, "message": "Invalid user_id"}
    except httpx.HTTPStatusError as e:
        return {"error": True, "status_code": e.response.status_code}


@activity_logger()
async def action_pull_observations(integration, action_config: PullObservationsConfig):
    logger.info(f"Executing 'pull_observations' action with integration ID {integration.id} and action_config {action_config}...")

    base_url = integration.base_url or RUMI_BASE_URL
    auth_config = get_auth_config(integration)

    try:
        farms = await client.get_farms(integration, base_url, auth_config)
        if farms:
            logger.info(f"Found {len(farms)} farms for integration {integration.id} User ID: {auth_config.user_id}")
            now = datetime.now(timezone.utc)
            farms_triggered = 0
            for farm in farms:
                logger.info(f"Triggering 'action_fetch_farm_observations' action for farm {farm.id} to extract observations...")
                device_state = await state_manager.get_state(
                    integration_id=integration.id,
                    action_id="pull_observations",
                    source_id=farm.id
                )
                if not device_state:
                    logger.info(f"Setting initial lookback days for device {farm.id} to {action_config.default_lookback_days}")
                    start = (now - timedelta(days=action_config.default_lookback_days)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                else:
                    logger.info(f"Setting begin time for device {farm.id} to {device_state.get('updated_at')}")
                    start = device_state.get("updated_at")

                parsed_config = PullFarmObservationsConfig(
                    start=start,
                    farm_id=farm.id,
                    farm_name=farm.name,
                    user_id=auth_config.user_id,
                    subject_type=action_config.subject_type,
                )
                await trigger_action(integration.id, "fetch_farm_observations", config=parsed_config)
                farms_triggered += 1
            return {"farms_triggered": farms_triggered}
        else:
            logger.warning(f"No farms found for integration {integration.id} User ID: {auth_config.user_id}")
            return {"farms_triggered": 0}
    except (client.RumiUnauthorizedException, client.RumiNotFoundException) as e:
        message = f"Failed to authenticate with integration {integration.id} using {auth_config}. Exception: {e}"
        logger.exception(message)
        raise e
    except httpx.HTTPStatusError as e:
        message = f"'pull_observations' action error with integration {integration.id} using {auth_config}. Exception: {e}"
        logger.exception(message)
        raise e


@activity_logger()
async def action_fetch_farm_observations(integration, action_config: PullFarmObservationsConfig):
    logger.info(f"Executing action 'fetch_farm_observations' for integration ID {integration.id} and action_config {action_config}...")

    base_url = integration.base_url or RUMI_BASE_URL
    # The Rumi token is read from the integration's auth settings here rather
    # than passed in the triggering message, so it never appears in Pub/Sub
    # messages, logs or activity events.
    auth_config = get_auth_config(integration)
    observations_extracted = 0

    try:
        observations = await client.get_farm_observations(integration, base_url, action_config, auth_config)
        if observations:
            logger.info(f"Extracted {len(observations)} observations for farm {action_config.farm_id}")
            animals_info = await get_animals_info(integration, base_url, action_config, auth_config)
            transformed_data = await transform(integration.id, action_config, animals_info, observations)

            for i, batch in enumerate(generate_batches(transformed_data, 200)):
                logger.info(f'Sending observations batch #{i}: {len(batch)} observations. Farm: {action_config.farm_id}')
                response = await send_observations_to_gundi(observations=batch, integration_id=integration.id)
                observations_extracted += len(response)

            # Save latest device updated_at
            latest_time = max(observations, key=lambda obs: obs.time).time
            state = {"updated_at": latest_time.strftime("%Y-%m-%dT%H:%M:%S.%fZ")}

            await state_manager.set_state(
                integration_id=integration.id,
                action_id="pull_observations",
                state=state,
                source_id=action_config.farm_id
            )

            return {"observations_extracted": observations_extracted}
        else:
            logger.warning(f"No observations found for farm {action_config.farm_id}")
            return {"observations_extracted": 0}
    except (client.RumiUnauthorizedException, client.RumiNotFoundException) as e:
        message = f"Failed to authenticate with integration {integration.id} using {action_config}. Exception: {e}"
        logger.exception(message)
        raise e
    except httpx.HTTPStatusError as e:
        message = f"'fetch_farm_observations' action error with integration {integration.id} using {action_config}. Exception: {e}"
        logger.exception(message)
        raise e
