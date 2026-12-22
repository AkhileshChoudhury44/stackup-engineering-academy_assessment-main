"""
Shared PostgreSQL helpers for the warehouse tasks (1.2, 2.1 queries, 2.3 optimisation).

Connection settings come from the standard libpq environment variables and default to the
`postgres` service in the repository's docker-compose.yml:
    PGHOST=localhost  PGPORT=5432  PGUSER=presight  PGPASSWORD=presight123  PGDATABASE=presight_warehouse
"""

import os
import re
import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

DB_SETTINGS = {
    "host": os.getenv("PGHOST", "localhost"),
    "port": int(os.getenv("PGPORT", "5432")),
    "user": os.getenv("PGUSER", "presight"),
    "password": os.getenv("PGPASSWORD", "presight123"),
}
WAREHOUSE_DB = os.getenv("PGDATABASE", "presight_warehouse")


def ensure_database() -> None:
    """Create the warehouse database if it does not exist yet."""
    conn = psycopg2.connect(dbname="postgres", **DB_SETTINGS)
    conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (WAREHOUSE_DB,))
        if cur.fetchone() is None:
            cur.execute(f'CREATE DATABASE "{WAREHOUSE_DB}"')
    conn.close()


def connect():
    """Open a connection to the warehouse database (autocommit off)."""
    return psycopg2.connect(dbname=WAREHOUSE_DB, **DB_SETTINGS)


def split_statements(sql_text: str):
    """Split a SQL script on ';' after removing -- comments (comments may contain semicolons;
    the scripts contain no '--' or ';' inside string literals)."""
    no_comments = re.sub(r"--[^\n]*", "", sql_text)
    for chunk in no_comments.split(";"):
        if chunk.strip():
            yield chunk.strip()


def run_sql_file(conn, path: str, show_rows: int = 5, label: bool = True) -> None:
    """Execute a .sql file statement by statement and print a short result summary."""
    with open(path, "r", encoding="utf-8") as f:
        text = f.read()
    with conn.cursor() as cur:
        for stmt in split_statements(text):
            if stmt.upper().startswith("VACUUM"):
                # VACUUM cannot run inside a transaction block
                conn.commit()
                conn.autocommit = True
                cur.execute(stmt)
                conn.autocommit = False
                continue
            cur.execute(stmt)
            if cur.description is not None:
                rows = cur.fetchall()
                if label:
                    first = re.sub(r"\s+", " ", stmt)[:80]
                    print(f">> {first} ... -> {len(rows)} rows")
                for r in rows[:show_rows]:
                    print("   ", r)
    conn.commit()
