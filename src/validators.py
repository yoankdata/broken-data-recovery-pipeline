from datetime import datetime
from dateutil import parser as dtparser

REQUIRED_FIELDS = ["event_id", "event_ts", "sensor_id", "value_num"]

class Reject(Exception):
    def __init__(self, code: str, detail: dict):
        super().__init__(code)
        self.code = code
        self.detail = detail

def validate_minimal(payload: dict) -> dict:
    """
    Returns cleaned dict with strict types or raises Reject.
    Minimal rules:
    - required fields exist
    - event_ts parseable
    - value_num numeric
    - value_num within [0, 100000]
    - no renamed schema (sensor field) accepted silently
    """
    if not payload or payload == {}:
        raise Reject("EMPTY_ROW", {"msg": "payload is empty"})

    # Fail loud on breaking rename
    if "sensor" in payload and "sensor_id" not in payload:
        raise Reject("BREAKING_CHANGE_RENAMED_FIELD", {"from": "sensor_id", "to": "sensor"})

    missing = [k for k in REQUIRED_FIELDS if k not in payload]
    if missing:
        raise Reject("MISSING_FIELDS", {"missing": missing})

    # Parse timestamp
    try:
        ts = dtparser.isoparse(str(payload["event_ts"]))
    except Exception:
        raise Reject("INVALID_DATE", {"value": payload.get("event_ts")})

    # Numeric
    try:
        val = float(payload["value_num"])
    except Exception:
        raise Reject("TYPE_ERROR_VALUE", {"value": payload.get("value_num")})

    if val < 0 or val > 100000:
        raise Reject("OUT_OF_RANGE", {"value_num": val, "min": 0, "max": 100000})

    return {
        "event_id": str(payload["event_id"]),
        "event_ts": ts,
        "sensor_id": str(payload["sensor_id"]),
        "value_num": val,
    }
