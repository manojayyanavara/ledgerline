"""The work queue, stored in the chunk_task table.

A worker claims a task and gets a lease on it. While it works, it keeps renewing
the lease. If it crashes, the lease runs out and another worker can claim the task.

Every claim raises the task's lease_token. All later updates must match that token,
so a slow worker that lost its task gets LeaseLost instead of changing it.

These functions never commit. Call claim() and renew() outside any longer
transaction, so other workers see the lease at once.
"""

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal
from uuid import UUID

from psycopg import Connection
from psycopg.rows import class_row


class LeaseLost(Exception):
    """Another worker has claimed the task, or it is already finished or released."""


@dataclass(frozen=True)
class Task:
    id: int
    document_id: UUID
    provider: str
    operation: str
    schema_version: str
    page_from: int
    page_to: int
    attempts: int  # times claimed, including this one
    lease_token: int


# Expired tasks may already have a paid job running, so they go before new work.
_EXPIRED = """
    SELECT id FROM chunk_task
    WHERE status IN ('CLAIMED', 'SUBMITTED', 'POLLING') AND lease_expires_at <= now()
    ORDER BY lease_expires_at, id
    LIMIT 1 FOR UPDATE SKIP LOCKED
"""
_READY = """
    SELECT id FROM chunk_task
    WHERE status = 'PENDING' AND next_attempt_at <= now()
    ORDER BY next_attempt_at, id
    LIMIT 1 FOR UPDATE SKIP LOCKED
"""


def claim(conn: Connection, worker_id: str, lease: timedelta) -> Task | None:
    """Take the next available task, or return None if there is nothing to do."""
    for candidate in (_EXPIRED, _READY):
        with conn.cursor(row_factory=class_row(Task)) as cur:
            task = cur.execute(
                f"""
                UPDATE chunk_task
                SET status = 'CLAIMED',
                    lease_owner = %s,
                    lease_token = lease_token + 1,
                    lease_expires_at = now() + %s,
                    attempts = attempts + 1
                WHERE id = ({candidate})
                RETURNING id, document_id, provider, operation, schema_version,
                          page_from, page_to, attempts, lease_token
                """,
                (worker_id, lease),
            ).fetchone()
        if task:
            return task
    return None


def renew(conn: Connection, task: Task, lease: timedelta) -> None:
    """Push the lease's end to `lease` from now."""
    _update(conn, task, "lease_expires_at = now() + %s", lease)


def set_progress(conn: Connection, task: Task, status: Literal["SUBMITTED", "POLLING"]) -> None:
    """Record how far the worker has got. The lease stays as it is."""
    _update(conn, task, "status = %s", status)


def release(conn: Connection, task: Task, delay: timedelta, *, count_attempt: bool = True) -> None:
    """Put the task back in the queue, to be claimed again after `delay`.

    Pass count_attempt=False if the task was not at fault, e.g. for a rate limit.
    """
    _update(
        conn,
        task,
        f"""status = 'PENDING', next_attempt_at = now() + %s,
            attempts = attempts - {0 if count_attempt else 1},
            lease_owner = NULL, lease_expires_at = NULL""",
        delay,
    )


def finish(conn: Connection, task: Task, status: Literal["DONE", "FAILED"]) -> None:
    """Close the task for good."""
    _update(conn, task, "status = %s, lease_owner = NULL, lease_expires_at = NULL", status)


def add_child(conn: Connection, parent: Task, page_from: int, page_to: int) -> None:
    """Queue some of the parent's pages again, because they failed in its job."""
    conn.execute(
        """
        INSERT INTO chunk_task (document_id, parent_task_id, provider, operation,
                                schema_version, page_from, page_to)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        (
            parent.document_id,
            parent.id,
            parent.provider,
            parent.operation,
            parent.schema_version,
            page_from,
            page_to,
        ),
    )


def _update(conn: Connection, task: Task, assignments: str, value: Any) -> None:
    # lease_owner is null once a task is released or finished, though its token still
    # matches. Expiry is not checked: if nobody has reclaimed the task, it is still ours.
    updated = conn.execute(
        f"""
        UPDATE chunk_task SET {assignments}
        WHERE id = %s AND lease_token = %s AND lease_owner IS NOT NULL
        """,
        (value, task.id, task.lease_token),
    )
    if updated.rowcount == 0:
        raise LeaseLost(f"task {task.id}, lease token {task.lease_token}")
