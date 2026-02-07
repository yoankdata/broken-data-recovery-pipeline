import os
import uuid
from datetime import datetime, timezone
from prefect import flow, task, get_run_logger
# from prefect.exceptions import Fail # Removed in Prefect 3.x
import json

from .db import get_conn
from .generator import generate_broken_batch, row_hash
from .validators import validate_minimal, Reject


@task(retries=3, retry_delay_seconds=5)
def open_run(batch_id: str, batch_hash: str) -> str:
    logger = get_run_logger()
    run_id = str(uuid.uuid4())
    flow_run_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)

    with get_conn() as conn:
        row = conn.execute(
            """
            select run_id, status from ingestion_runs
            where batch_id=%s and batch_hash=%s
            order by started_at desc
            limit 1
            """,
            (batch_id, batch_hash),
        ).fetchone()

        if row and row[1] == "SUCCEEDED":
            logger.error(f"IDEMPOTENCE_HIT: batch already succeeded (batch_id={batch_id})")
            # raise Fail("Batch already processed successfully. Refusing to duplicate.")
            raise ValueError("Batch already processed successfully. Refusing to duplicate.")

        conn.execute(
            """
            insert into ingestion_runs(run_id, flow_run_id, batch_id, batch_hash, started_at, status)
            values (%s,%s,%s,%s,%s,'RUNNING')
            """,
            (run_id, flow_run_id, batch_id, batch_hash, now),
        )

    logger.info(f"RUN_OPENED run_id={run_id} batch_id={batch_id}")
    return run_id


@task
def ingest_and_route(run_id: str, batch_id: str, rows: list[dict]) -> dict:
    """
    For each row:
      - write to raw_events (idempotent via row_hash unique)
      - validate -> clean_events OR rejected_events (idempotent via row_hash unique)
    """
    logger = get_run_logger()
    counts = {"raw_rows": 0, "clean_rows": 0, "rejected_rows": 0}
    reason_counts: dict[str, int] = {}

    with get_conn() as conn:
        for payload in rows:
            rh = row_hash(payload)

            # crash_after = int(os.getenv("CRASH_AFTER", "0"))
            # processed = counts["raw_rows"] + counts["clean_rows"] + counts["rejected_rows"]
            # if crash_after and processed >= crash_after:
            #     raise RuntimeError(f"SIMULATED_CRASH after {crash_after} processed inserts")

            # Savepoint = si une ligne explose, on rollback juste cette ligne
            conn.execute("savepoint sp_row")

            try:
                # RAW insert (idempotent)
                res = conn.execute(
                    """
                    insert into raw_events(run_id, batch_id, row_hash, payload)
                    values (%s,%s,%s,%s)
                    on conflict (row_hash) do nothing
                    """,
                    (run_id, batch_id, rh, json.dumps(payload)),
                )
                if res.rowcount == 1:
                    counts["raw_rows"] += 1

                # Validate + route
                cleaned = validate_minimal(payload)

                res2 = conn.execute(
                    """
                    insert into clean_events(run_id, batch_id, row_hash, event_id, event_ts, sensor_id, value_num)
                    values (%s,%s,%s,%s,%s,%s,%s)
                    on conflict (row_hash) do nothing
                    """,
                    (
                        run_id, 
                        batch_id, 
                        rh,
                        cleaned["event_id"], 
                        cleaned["event_ts"], 
                        cleaned["sensor_id"], 
                        cleaned["value_num"],
                    ),
                )
                if res2.rowcount == 1:
                    counts["clean_rows"] += 1

                conn.execute("release savepoint sp_row")

            except Reject as r:
                conn.execute("rollback to savepoint sp_row")
                reason_counts[r.code] = reason_counts.get(r.code, 0) + 1

                res3 = conn.execute(
                    """
                    insert into rejected_events(run_id, batch_id, row_hash, reason_code, reason_detail, raw_payload)
                    values (%s,%s,%s,%s,%s,%s)
                    on conflict (row_hash) do nothing
                    """,
                    (run_id, batch_id, rh, r.code, json.dumps(r.detail), json.dumps(payload)),
                )
                if res3.rowcount == 1:
                    counts["rejected_rows"] += 1
                
                conn.execute("release savepoint sp_row")

            except Exception as e:
                # Fail loud, but no batch rollback: dead-letter l'erreur inattendue
                conn.execute("rollback to savepoint sp_row")
                code = "UNEXPECTED_EXCEPTION"
                reason_counts[code] = reason_counts.get(code, 0) + 1
                
                ex_detail = {"type": type(e).__name__, "msg": str(e)}

                res4 = conn.execute(
                    """
                    insert into rejected_events(run_id, batch_id, row_hash, reason_code, reason_detail, raw_payload)
                    values (%s,%s,%s,%s,%s,%s)
                    on conflict (row_hash) do nothing
                    """,
                    (run_id, batch_id, rh, code, json.dumps(ex_detail), json.dumps(payload)),
                )
                if res4.rowcount == 1:
                    counts["rejected_rows"] += 1

                conn.execute("release savepoint sp_row")

    logger.info(
        f"ROUTED batch_id={batch_id} raw_inserted={counts['raw_rows']} "
        f"clean_inserted={counts['clean_rows']} rejected_inserted={counts['rejected_rows']}"
    )
    # keep error summary compact
    top_reasons = dict(sorted(reason_counts.items(), key=lambda x: x[1], reverse=True)[:8])
    return {"counts": counts, "reasons": top_reasons}


@task
def close_run(run_id: str, status: str, counts: dict, error_summary: dict | None):
    logger = get_run_logger()
    now = datetime.now(timezone.utc)

    with get_conn() as conn:
        conn.execute(
            """
            update ingestion_runs
            set ended_at=%s,
                status=%s,
                raw_rows=%s,
                clean_rows=%s,
                rejected_rows=%s,
                error_summary=%s
            where run_id=%s
            """,
            (
                now,
                status,
                int(counts.get("raw_rows", 0)),
                int(counts.get("clean_rows", 0)),
                int(counts.get("rejected_rows", 0)),
                json.dumps(error_summary) if error_summary else None,
                run_id,
            ),
        )
    logger.info(f"RUN_CLOSED run_id={run_id} status={status} counts={counts}")


@flow(name="broken-data-recovery-pipeline")
def broken_pipeline():
    logger = get_run_logger()

    seed = int(os.getenv("SEED", "42"))
    n_rows = int(os.getenv("N_ROWS", "50"))
    corruption_rate = float(os.getenv("CORRUPTION_RATE", "0.35"))

    # Generate broken batch
    batch_id, batch_hash, rows = generate_broken_batch(n=n_rows, corruption_rate=corruption_rate, seed=seed)
    logger.info(f"PARAMS seed={seed} n_rows={n_rows} corruption_rate={corruption_rate}")
    logger.info(f"GENERATED batch_id={batch_id} batch_hash={batch_hash} rows={len(rows)}")

    run_id = None
    try:
        run_id = open_run(batch_id, batch_hash)

        routed = ingest_and_route(run_id, batch_id, rows)
        counts = routed["counts"]
        reasons = routed["reasons"]

        params_dict = {"seed": seed, "n_rows": n_rows, "corruption_rate": corruption_rate}

        if reasons.get("UNEXPECTED_EXCEPTION", 0) > 0:
            close_run(run_id, "FAILED", counts, error_summary={"top_reject_reasons": reasons, "params": params_dict})
            # raise Fail("UNEXPECTED_EXCEPTION occurred; run marked FAILED.") # Prefect 2.x
            raise RuntimeError("UNEXPECTED_EXCEPTION occurred; run marked FAILED.")
        else:
            close_run(run_id, "SUCCEEDED", counts, error_summary={"top_reject_reasons": reasons, "params": params_dict})

    except Exception as e:
        logger.error(f"PIPELINE_FAILED: {type(e).__name__}: {e}")
        if run_id:
            params_dict = {"seed": seed, "n_rows": n_rows, "corruption_rate": corruption_rate}
            close_run(run_id, "FAILED", {"raw_rows": 0, "clean_rows": 0, "rejected_rows": 0},
                      error_summary={"error": str(e), "type": type(e).__name__, "params": params_dict})
        raise
