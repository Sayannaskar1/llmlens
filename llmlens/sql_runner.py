"""Run a .sql file that may hold several statements, passing each one only the parameters it uses."""

from pathlib import Path

import duckdb


def run_sql_file(con: duckdb.DuckDBPyConnection, path: Path, params: dict | None = None,
                 fill: dict | None = None) -> None:
    """`fill` values are put into the text (for trusted constants from config.py, such as a window size);
    `params` are passed as query parameters ($name)."""
    sql = path.read_text()
    if fill:
        sql = sql.format(**fill)
    for statement in sql.split(";\n"):
        if not any(line.strip() and not line.strip().startswith("--") for line in statement.splitlines()):
            continue  # only comments or blank lines
        used = {k: v for k, v in (params or {}).items() if f"${k}" in statement}
        con.execute(statement, used or None)
