from src.db import get_conn

def check_error_summary():
    with get_conn() as conn:
        print("Fetching last 2 error summaries...")
        
        rows = conn.execute("""
            select error_summary
            from ingestion_runs
            order by started_at desc
            limit 2;
        """).fetchall()

        for i, row in enumerate(rows):
            print(f"\nRun {i+1}:")
            print(row[0])

if __name__ == "__main__":
    check_error_summary()
