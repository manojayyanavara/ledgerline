"""Records of paid provider jobs, stored in the provider_attempt table.

An attempt is saved before its request is sent, so a crash can never hide a paid job.
Call these inside a transaction that first updates the task through queue.py: that
proves the worker still holds the task.
"""

from dataclasses import dataclass
from decimal import Decimal
from typing import Literal
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.rows import class_row

from ledgerline.queue import Task

BUDGET_LOCK_ID = 7_204_512  # arbitrary; one worker at a time checks the budget


class BudgetReached(Exception):
    pass


@dataclass(frozen=True)
class Attempt:
    id: UUID
    idempotency_key: str
    request_hash: str
    provider_job_id: str | None  # null until the provider has confirmed the job
    reserved_credits: Decimal


def find_open(conn: Connection, task: Task) -> Attempt | None:
    """The attempt an earlier claim left unfinished, if any."""
    with conn.cursor(row_factory=class_row(Attempt)) as cur:
        return cur.execute(
            """
            SELECT id, idempotency_key, request_hash, provider_job_id, reserved_credits
            FROM provider_attempt
            WHERE chunk_task_id = %s AND state IN ('SUBMITTING', 'SUBMITTED')
            """,
            (task.id,),
        ).fetchone()


def reserve(
    conn: Connection, task: Task, request_hash: str, estimate: Decimal, budget_cap: Decimal
) -> Attempt:
    """Save a new attempt and hold its estimated cost, or raise BudgetReached."""
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (BUDGET_LOCK_ID,))
    committed = conn.execute(
        "SELECT coalesce(sum(coalesce(cost_credits, reserved_credits)), 0) FROM provider_attempt"
    ).fetchone()[0]
    if committed + estimate > budget_cap:
        raise BudgetReached(f"{committed} used or reserved, {estimate} needed, cap {budget_cap}")

    attempt_id = uuid4()
    attempt = Attempt(attempt_id, str(attempt_id), request_hash, None, estimate)
    conn.execute(
        """
        INSERT INTO provider_attempt (id, chunk_task_id, provider, idempotency_key,
                                      request_hash, reserved_credits)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (attempt.id, task.id, task.provider, attempt.idempotency_key, request_hash, estimate),
    )
    return attempt


def mark_submitted(conn: Connection, attempt: Attempt, job_id: str) -> None:
    conn.execute(
        "UPDATE provider_attempt SET state = 'SUBMITTED', provider_job_id = %s WHERE id = %s",
        (job_id, attempt.id),
    )


def close(
    conn: Connection,
    attempt: Attempt,
    state: Literal["COMPLETED", "PARTIAL", "FAILED"],
    *,
    pages_billed: int,
    cost: Decimal,
    raw_output_uri: str | None = None,
    error: str | None = None,
) -> None:
    """Record the outcome. The real cost replaces the reserved one."""
    conn.execute(
        """
        UPDATE provider_attempt
        SET state = %s, pages_billed = %s, cost_credits = %s, raw_output_uri = %s, error = %s,
            finished_at = now(),
            latency_ms = extract(epoch FROM now() - created_at) * 1000
        WHERE id = %s
        """,
        (state, pages_billed, cost, raw_output_uri, error, attempt.id),
    )
