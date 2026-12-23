"""Apply the plain SQL files in migrations/ in order, each exactly once."""

import hashlib
from pathlib import Path

import psycopg

MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "migrations"
LOCK_ID = 7_204_511  # arbitrary; stops two migrate commands running at once


class MigrationError(Exception):
    pass


def migrate(conninfo: str, directory: Path = MIGRATIONS_DIR) -> list[str]:
    """Apply pending migrations in one transaction and return their names."""
    files = sorted(directory.glob("*.sql"))
    if not files:
        raise MigrationError(f"no .sql files in {directory}")

    applied_now = []
    with psycopg.connect(conninfo) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_ID,))
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migration (
                name        text PRIMARY KEY,
                checksum    text NOT NULL,
                applied_at  timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        applied = dict(conn.execute("SELECT name, checksum FROM schema_migration").fetchall())
        for file in files:
            sql = file.read_bytes()
            checksum = hashlib.sha256(sql).hexdigest()
            if file.name in applied:
                if applied[file.name] != checksum:
                    raise MigrationError(
                        f"{file.name} changed after it was applied; add a new migration instead"
                    )
                continue
            conn.execute(sql)
            conn.execute(
                "INSERT INTO schema_migration (name, checksum) VALUES (%s, %s)",
                (file.name, checksum),
            )
            applied_now.append(file.name)
    return applied_now
