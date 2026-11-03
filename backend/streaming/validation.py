"""
Validation of raw Kafka messages. Pure functions: no Kafka, no database, easy to test.

validate_event(payload: bytes) returns (clean_event, errors).
  - errors == []  -> clean_event is a dict ready for the database
  - errors != []  -> clean_event is None and `errors` lists every problem found
"""
import json
import math
from datetime import datetime, timezone

# Rough bounding box around Bengaluru (the study area is a 6 km circle around 12.9716, 77.5946)
LAT_RANGE = (12.5, 13.5)
LON_RANGE = (77.2, 78.0)

REQUEST_TYPES = {"ROAD_DAMAGE", "NEW_ROAD", "WATER_SHORTAGE", "PIPELINE_LEAK", "NEW_WATER_TANK"}
SENSOR_TYPES = {"TRAFFIC", "WATER_LEVEL", "WATER_PRESSURE"}
STATUSES = {"Pending", "In Progress", "Resolved"}
REQUIRED = ["event_id", "event_category", "event_type", "latitude", "longitude", "timestamp"]


def _is_number(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def extract_event_id(payload: bytes):
    """Best-effort read of event_id from a message that may be invalid (for display only)."""
    try:
        raw = json.loads(payload.decode("utf-8"))
        eid = raw.get("event_id") if isinstance(raw, dict) else None
        return eid if isinstance(eid, str) and eid else None
    except Exception:
        return None


def validate_event(payload: bytes):
    errors: list[str] = []

    # 1. bytes -> JSON object
    try:
        text = payload.decode("utf-8")
    except (UnicodeDecodeError, AttributeError):
        return None, ["payload is not valid UTF-8"]
    try:
        raw = json.loads(text)
    except json.JSONDecodeError as exc:
        return None, [f"invalid JSON ({exc.msg} at position {exc.pos})"]
    if not isinstance(raw, dict):
        return None, ["payload is not a JSON object"]

    # 2. required fields
    missing = [f for f in REQUIRED if raw.get(f) is None]
    if missing:
        errors.append("missing fields: " + ", ".join(missing))

    # 3. identity and type
    event_id = raw.get("event_id")
    if event_id is not None and (not isinstance(event_id, str) or not event_id.strip() or len(event_id) > 64):
        errors.append("event_id must be a non-empty string (max 64 chars)")

    category, etype = raw.get("event_category"), raw.get("event_type")
    if category is not None and category not in ("REQUEST", "SENSOR"):
        errors.append(f"unknown event_category {category!r}")
    elif category == "REQUEST" and etype is not None and etype not in REQUEST_TYPES:
        errors.append(f"unknown request event_type {etype!r}")
    elif category == "SENSOR" and etype is not None and etype not in SENSOR_TYPES:
        errors.append(f"unknown sensor event_type {etype!r}")

    # 4. coordinates
    lat, lon = raw.get("latitude"), raw.get("longitude")
    if lat is not None and not _is_number(lat):
        errors.append("latitude is not a number")
    elif lat is not None and not LAT_RANGE[0] <= lat <= LAT_RANGE[1]:
        errors.append(f"latitude {lat} outside Bengaluru bounds {LAT_RANGE}")
    if lon is not None and not _is_number(lon):
        errors.append("longitude is not a number")
    elif lon is not None and not LON_RANGE[0] <= lon <= LON_RANGE[1]:
        errors.append(f"longitude {lon} outside Bengaluru bounds {LON_RANGE}")

    # 5. timestamp (must carry a timezone so latency maths is unambiguous)
    event_time = None
    ts = raw.get("timestamp")
    if ts is not None:
        try:
            dt = datetime.fromisoformat(ts)
            if dt.tzinfo is None:
                errors.append("timestamp has no timezone")
            else:
                event_time = dt.astimezone(timezone.utc).isoformat(timespec="milliseconds")
        except (TypeError, ValueError):
            errors.append(f"timestamp {ts!r} is not ISO 8601")

    # 6. category-specific fields
    severity, value, status = raw.get("severity"), raw.get("value"), raw.get("status")
    if category == "REQUEST":
        if not _is_number(severity) or int(severity) != severity or not 1 <= severity <= 10:
            errors.append(f"severity {severity!r} must be an integer from 1 to 10")
        if status not in STATUSES:
            errors.append(f"status {status!r} not in {sorted(STATUSES)}")
    elif category == "SENSOR":
        if not _is_number(value) or not 0 <= value <= 100:
            errors.append(f"sensor value {value!r} must be a number from 0 to 100")

    description = raw.get("description")
    if description is not None and not isinstance(description, str):
        errors.append("description must be a string or null")

    if errors:
        return None, errors

    clean = {
        "event_id": event_id.strip(),
        "event_category": category,
        "event_type": etype,
        "latitude": float(lat),
        "longitude": float(lon),
        "severity": int(severity) if category == "REQUEST" else None,
        "value": float(value) if category == "SENSOR" else None,
        "status": status if category == "REQUEST" else None,
        "description": description,
        "event_time": event_time,
        "original_timestamp": raw.get("original_timestamp"),
        "source": raw.get("source"),
        "data_source": raw.get("data_source"),
    }
    return clean, []