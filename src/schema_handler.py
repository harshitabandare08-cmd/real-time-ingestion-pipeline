"""Normalize changing sensor message schemas into one stable structure."""
import json
from typing import Any


def normalize_sensor_data(raw_data: dict[str, Any]) -> dict[str, Any]:
    """
    Convert supported message versions into a consistent structure.

    Older messages may not contain location or battery_level.
    New/unrecognized fields are retained in extra_fields.
    """
    if not isinstance(raw_data, dict):
        raise ValueError("Message must be a JSON object.")

    device_id = raw_data.get("device_id")
    temperature = raw_data.get("temperature")

    if not device_id:
        raise ValueError("Missing required field: device_id")
    if temperature is None:
        raise ValueError("Missing required field: temperature")

    try:
        temperature = float(temperature)
    except (TypeError, ValueError) as exc:
        raise ValueError("temperature must be a number") from exc

    humidity = raw_data.get("humidity")
    if humidity is not None:
        try:
            humidity = float(humidity)
        except (TypeError, ValueError) as exc:
            raise ValueError("humidity must be a number when supplied") from exc

    battery_level = raw_data.get("battery_level")
    if battery_level is not None:
        try:
            battery_level = int(battery_level)
        except (TypeError, ValueError) as exc:
            raise ValueError("battery_level must be a whole number") from exc

    known_fields = {
        "schema_version", "device_id", "temperature",
        "humidity", "location", "battery_level"
    }
    extra_fields = {
        key: value for key, value in raw_data.items()
        if key not in known_fields
    }

    return {
        "schema_version": int(raw_data.get("schema_version", 1)),
        "device_id": str(device_id),
        "temperature": temperature,
        "humidity": humidity,
        "location": raw_data.get("location", "Unknown"),
        "battery_level": battery_level,
        "extra_fields": json.dumps(extra_fields),
        "raw_data": json.dumps(raw_data),
    }
