import os
from contextlib import contextmanager
import psycopg

DB_DSN = os.getenv("DB_DSN", "postgresql://app:app@localhost:5433/broken_pipeline")

@contextmanager
def get_conn():
    conn = psycopg.connect(DB_DSN)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def exec_sql_file(path: str) -> None:
    with open(path, "r", encoding="utf-8") as f:
        sql = f.read()
    with get_conn() as conn:
        conn.execute(sql)
