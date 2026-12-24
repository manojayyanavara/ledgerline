"""Keeps all workers together under a provider's requests-per-minute limit.

Requests are spaced evenly: at 30 a minute, one may go out every 2 seconds.
Each worker books the next free slot in Postgres and waits for it.
"""

from datetime import timedelta

from psycopg import Connection


def book_slot(conn: Connection, provider: str, operation: str, per_minute: float) -> float:
    """Book the next free slot. Returns how many seconds to wait before sending."""
    gap = timedelta(minutes=1) / per_minute
    return conn.execute(
        """
        INSERT INTO rate_limit (provider, operation, next_at)
        VALUES (%(provider)s, %(operation)s, now() + %(gap)s)
        ON CONFLICT (provider, operation)
        DO UPDATE SET next_at = greatest(rate_limit.next_at, now()) + %(gap)s
        RETURNING extract(epoch FROM next_at - %(gap)s - now())::float
        """,
        {"provider": provider, "operation": operation, "gap": gap},
    ).fetchone()[0]


def pause(conn: Connection, provider: str, operation: str, duration: timedelta) -> None:
    """Hand out no slots for `duration`, because the provider answered 429."""
    conn.execute(
        """
        INSERT INTO rate_limit (provider, operation, next_at) VALUES (%s, %s, now() + %s)
        ON CONFLICT (provider, operation)
        DO UPDATE SET next_at = greatest(rate_limit.next_at, excluded.next_at)
        """,
        (provider, operation, duration),
    )
