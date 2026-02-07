import random
import json
import hashlib
from datetime import datetime, timedelta, timezone

REQUIRED_FIELDS = ["event_id", "event_ts", "sensor_id", "value_num"]

def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()

def make_good_row(i: int) -> dict:
    now = datetime.now(timezone.utc)
    return {
        "event_id": f"evt_{i}",
        "event_ts": _iso(now - timedelta(minutes=random.randint(0, 1440))),
        "sensor_id": f"s_{random.randint(1, 5)}",
        "value_num": round(random.uniform(0, 5000), 2),
    }

def corrupt_row(row: dict) -> dict | None:
    """
    Returns possibly corrupted row. Can return None (empty line).
    Corruption types: missing fields, wrong types, out of range, invalid dates, empty, renamed fields.
    """
    mode = random.choice([
        "ok",
        "missing_field",
        "wrong_type",
        "out_of_range",
        "invalid_date",
        "empty",
        "renamed_field",
        "duplicate",
    ])

    if mode == "ok":
        return row

    if mode == "empty":
        return None

    if mode == "missing_field":
        r = dict(row)
        drop = random.choice(REQUIRED_FIELDS)
        r.pop(drop, None)
        return r

    if mode == "wrong_type":
        r = dict(row)
        r["value_num"] = "not_a_number"
        return r

    if mode == "out_of_range":
        r = dict(row)
        r["value_num"] = 10**9
        return r

    if mode == "invalid_date":
        r = dict(row)
        r["event_ts"] = "2026-99-99T25:61:61Z"
        return r

    if mode == "renamed_field":
        r = dict(row)
        # breaking change: rename sensor_id -> sensor
        r["sensor"] = r.pop("sensor_id")
        return r

    if mode == "duplicate":
        # caller will handle by repeating same payload
        return row

    return row

def batch_fingerprint(rows: list[dict]) -> tuple[str, str]:
    """
    batch_id: human readable
    batch_hash: stable hash of normalized content
    """
    batch_id = datetime.now(timezone.utc).strftime("BATCH-%Y%m%d-%H%M%S")
    normalized = json.dumps(rows, sort_keys=True, ensure_ascii=False)
    batch_hash = hashlib.sha256(normalized.encode("utf-8")).hexdigest()
    return batch_id, batch_hash

def row_hash(payload: dict) -> str:
    normalized = json.dumps(payload, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()

def generate_broken_batch(n: int = 50, corruption_rate: float = 0.35, seed: int | None = None) -> tuple[str, str, list[dict]]:
    if seed is not None:
        random.seed(seed)
    
    rows: list[dict] = []
    base = [make_good_row(i) for i in range(n)]

    for r in base:
        if random.random() < corruption_rate:
            c = corrupt_row(r)
            if c is None:
                rows.append({})  # represent empty line as empty payload
            else:
                rows.append(c)
                # if duplicate mode happened, add duplicate explicitly
                if c == r and random.random() < 0.5:
                    rows.append(c)
        else:
            rows.append(r)

    batch_id, batch_hash = batch_fingerprint(rows)
    return batch_id, batch_hash, rows
