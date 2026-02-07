import os
from src.db import exec_sql_file, get_conn
from src.pipeline import broken_pipeline

def run_checks():
    print("\n--- Running Validation Checks ---")
    with get_conn() as conn:
        print("\nLast 3 Runs:")
        rows = conn.execute("""
            select status, raw_rows, clean_rows, rejected_rows, error_summary
            from ingestion_runs
            order by started_at desc
            limit 3
        """).fetchall()
        for r in rows:
            print(r)

        print("\nCounts:")
        try:
            raw = conn.execute("select count(*) from raw_events").fetchone()[0]
            clean = conn.execute("select count(*) from clean_events").fetchone()[0]
            rejected = conn.execute("select count(*) from rejected_events").fetchone()[0]
            
            print(f"Raw Events: {raw}")
            print(f"Clean Events: {clean}")
            print(f"Rejected Events: {rejected}")
        except Exception:
            print("Tables not ready.")

    print("\n--- Checks Complete ---")

if __name__ == "__main__":
    # Ensure tables exist
    print("Applying DB schema...")
    exec_sql_file("src/models.sql")
    print("Schema applied.")
    
    # Run the pipeline
    print("Starting pipeline run...")
    
    n_rows = int(os.getenv("N_ROWS", "50"))
    corruption_rate = float(os.getenv("CORRUPTION_RATE", "0.35"))
    seed = int(os.getenv("SEED", "42"))

    try:
        broken_pipeline()
    except Exception as e:
        print(f"Pipeline finished with possible error (normal for idempotence tests): {e}")

    # Run checks
    run_checks()
