"""
Run a .sql file from this folder against the PostgreSQL warehouse and print row counts + sample rows.

Usage (from the repository root):
    python solutions/submissions/akhilesh/02_sql_and_viz/run_sql.py 2.2_queries.sql
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "01_Foundations"))
from pg_common import connect, run_sql_file  # noqa: E402

if __name__ == "__main__":
    name = sys.argv[1] if len(sys.argv) > 1 else "2.2_queries.sql"
    path = name if os.path.isabs(name) else os.path.join(HERE, name)
    conn = connect()
    try:
        run_sql_file(conn, path, show_rows=3)
    finally:
        conn.close()
