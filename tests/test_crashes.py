"""Kill or freeze real worker processes, then check nothing is lost or paid twice."""

import os
import random
import signal
import time

import pytest
from fake_sarvam import Failure, Partial
from processes import CRASH_WORKER, start_worker
from rows import add_task, has_work, paid, tasks


@pytest.fixture
def start(database, store, sarvam, tmp_path):
    started = []

    def start(crash_at=None, **env):
        if crash_at:
            env["CRASH_AT"] = crash_at
        process = start_worker(database, store, sarvam, tmp_path, args=[CRASH_WORKER], **env)
        started.append(process)
        return process

    yield start
    for process in started:
        process.kill()
        process.communicate()


def crash(db, process):
    """Wait for the worker to kill itself, then let its lease run out."""
    _, output = process.communicate(timeout=30)
    assert process.returncode == -signal.SIGKILL, output
    wait_until_disconnected(db)
    db.execute("UPDATE chunk_task SET lease_expires_at = now() WHERE lease_owner IS NOT NULL")


def wait_until_disconnected(db):
    """Postgres rolls back a dead worker's transaction when it notices the lost connection."""
    query = """
        SELECT count(*) FROM pg_stat_activity
        WHERE datname = current_database() AND pid <> pg_backend_pid()
    """
    deadline = time.monotonic() + 10
    while db.execute(query).fetchone()[0]:
        assert time.monotonic() < deadline, "the dead worker is still connected"
        time.sleep(0.02)


def finish(process):
    _, output = process.communicate(timeout=60)
    assert process.returncode == 0, output
    return output


def check_nothing_lost_or_paid_twice(db, sarvam, store, pages):
    assert {status for status, _ in tasks(db)} == {"DONE"}
    assert sum(charge.pages for charge in sarvam.charges) == pages
    assert sum(cost or 0 for _, _, cost in paid(db)) == sarvam.credits_charged == pages
    open_attempts = "SELECT count(*) FROM provider_attempt WHERE finished_at IS NULL"
    assert db.execute(open_attempts).fetchone()[0] == 0
    for (uri,) in db.execute(
        "SELECT raw_output_uri FROM provider_attempt WHERE state IN ('COMPLETED', 'PARTIAL')"
    ).fetchall():
        assert store.get(uri)


@pytest.mark.parametrize(
    "point",
    [
        "chunk saved",
        "attempt saved",
        "job created",
        "job id saved",
        "results fetched",
        "raw output saved",
        "closing, not committed",
        "committed",
    ],
)
def test_killed_at_each_step(db, sarvam, store, add_pdf, start, point):
    add_task(db, add_pdf(4), 2, 3)  # part of the file, so a chunk has to be cut

    crash(db, start(crash_at=point))
    finish(start())

    check_nothing_lost_or_paid_twice(db, sarvam, store, pages=2)
    assert len(sarvam.jobs) == 1


def test_killed_while_queueing_failed_pages(db, sarvam, store, add_pdf, start):
    add_task(db, add_pdf(3), 1, 3)
    sarvam.outcomes.append(Partial(failed_pages=(2,)))

    crash(db, start(crash_at="child queued, not committed"))
    assert len(tasks(db)) == 1  # the half-done transaction was undone
    finish(start())

    check_nothing_lost_or_paid_twice(db, sarvam, store, pages=3)
    assert len(tasks(db)) == 2


def test_killed_while_recording_a_failed_job(db, sarvam, store, add_pdf, start):
    add_task(db, add_pdf(1), 1, 1)
    sarvam.outcomes.append(Failure(retryable=True))

    crash(db, start(crash_at="closing, not committed"))
    finish(start())

    check_nothing_lost_or_paid_twice(db, sarvam, store, pages=1)
    assert len(sarvam.jobs) == 2  # the failed job and its replacement


@pytest.mark.parametrize("point", ["attempt saved", "job created", "raw output saved"])
def test_frozen_worker_wakes_up_after_losing_its_task(db, sarvam, store, add_pdf, start, point):
    add_task(db, add_pdf(1), 1, 1)
    frozen = start(crash_at=point, CRASH_HOW="freeze", LEASE_SECONDS="1")
    deadline = time.monotonic() + 30
    while not os.WIFSTOPPED(os.waitpid(frozen.pid, os.WUNTRACED | os.WNOHANG)[1]):
        assert time.monotonic() < deadline, "the worker never froze"
        time.sleep(0.02)

    finish(start())  # takes over once the lease runs out
    before = db.execute("SELECT * FROM chunk_task, provider_attempt").fetchall()
    frozen.send_signal(signal.SIGCONT)
    output = finish(frozen)

    assert db.execute("SELECT * FROM chunk_task, provider_attempt").fetchall() == before
    check_nothing_lost_or_paid_twice(db, sarvam, store, pages=1)
    assert len(sarvam.jobs) == 1, output


def test_workers_killed_at_random_moments(db, sarvam, store, add_pdf, start):
    document = add_pdf(30)
    for page in range(1, 31):
        add_task(db, document, page, page)
    sarvam.polls_until_done = 3
    env = {"LEASE_SECONDS": "1", "MAX_ATTEMPTS": "100"}  # one task may be unlucky often
    chance = random.Random(1)

    workers = [start(**env) for _ in range(3)]
    kills = 0
    deadline = time.monotonic() + 60
    while has_work(db):
        assert time.monotonic() < deadline, tasks(db)
        time.sleep(chance.uniform(0.2, 0.6))
        if kills < 15:
            victim = workers.pop(chance.randrange(len(workers)))
            if victim.poll() is None:
                victim.kill()
                kills += 1
            workers.append(start(**env))
    for worker in workers:
        finish(worker)

    assert kills >= 5
    check_nothing_lost_or_paid_twice(db, sarvam, store, pages=30)


def test_known_limit_an_expired_key_pays_twice(db, sarvam, add_pdf, start):
    """We do not know how long Sarvam remembers a key. Past that, a resend is a new job."""
    add_task(db, add_pdf(1), 1, 1)

    crash(db, start(crash_at="job created"))
    sarvam.forget_idempotency_keys()
    finish(start())

    assert sarvam.credits_charged == 2
    assert paid(db) == [("COMPLETED", 1, 1)]  # and our records only show one
