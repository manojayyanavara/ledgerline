"""A worker that dies or freezes at a chosen step. Used by test_crashes.py.

It works until no unfinished task is left. Set in the environment:
CRASH_AT (a name in POINTS), CRASH_HOW (kill or freeze), LEASE_SECONDS.
"""

import os
import signal
import time
from datetime import timedelta

import psycopg

from ledgerline import attempts, queue
from ledgerline.config import WorkerSettings
from ledgerline.sarvam import SarvamClient
from ledgerline.storage import ObjectStore
from ledgerline.worker import Worker, WorkerConfig

# Name: (where, function, whether to stop before or after it runs)
POINTS = {
    "chunk saved": (ObjectStore, "put", "after"),
    "attempt saved": (SarvamClient, "submit", "before"),
    "job created": (SarvamClient, "submit", "after"),
    "job id saved": (SarvamClient, "status", "before"),
    "results fetched": (SarvamClient, "results", "after"),
    "raw output saved": (ObjectStore, "save_raw_output", "after"),
    "closing, not committed": (attempts, "close", "after"),
    "child queued, not committed": (queue, "add_child", "after"),
    "committed": (Worker, "_save", "after"),
}


def install(point: str, how: signal.Signals) -> None:
    where, name, when = POINTS[point]
    original = getattr(where, name)

    def stop_here(*args, **kwargs):
        setattr(where, name, original)  # only once
        if when == "before":
            os.kill(os.getpid(), how)
            return original(*args, **kwargs)
        result = original(*args, **kwargs)
        os.kill(os.getpid(), how)
        return result

    setattr(where, name, stop_here)


def main() -> None:
    if point := os.environ.get("CRASH_AT"):
        freeze = os.environ.get("CRASH_HOW") == "freeze"
        install(point, signal.SIGSTOP if freeze else signal.SIGKILL)

    settings = WorkerSettings()
    store = ObjectStore(
        settings.s3_endpoint_url,
        settings.minio_root_user,
        settings.minio_root_password.get_secret_value(),
        settings.s3_bucket,
    )
    config = WorkerConfig(
        budget_cap=settings.budget_cap_credits,
        lease=timedelta(seconds=float(os.environ.get("LEASE_SECONDS", "60"))),
        max_attempts=int(os.environ.get("MAX_ATTEMPTS", "5")),
        retry_delay=timedelta(0),
        poll_first=0.1,
        poll_max=0.1,
        per_minute={"parse": 60_000, "extract": 60_000},
    )
    api_key = settings.sarvam_api_key.get_secret_value()
    with (
        psycopg.connect(settings.conninfo, autocommit=True) as conn,
        SarvamClient(api_key, settings.sarvam_base_url) as client,
    ):
        worker = Worker(conn, client, store, config)
        unfinished = "SELECT EXISTS (SELECT FROM chunk_task WHERE status NOT IN ('DONE', 'FAILED'))"
        while conn.execute(unfinished).fetchone()[0]:
            if not worker.run_once():
                time.sleep(0.05)


if __name__ == "__main__":
    main()
