from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import psycopg
import pytest
from rows import add_document, add_task

from ledgerline import queue

LEASE = timedelta(minutes=1)


def add_tasks(db, count):
    document = add_document(db)
    return [add_task(db, document, page, page) for page in range(1, count + 1)]


def expire_lease(db, task):
    db.execute(
        "UPDATE chunk_task SET lease_expires_at = now() - interval '1 second' WHERE id = %s",
        (task.id,),
    )


def row(db, task_id):
    return db.execute(
        "SELECT status, lease_owner, lease_token, attempts FROM chunk_task WHERE id = %s",
        (task_id,),
    ).fetchone()


def test_claim_takes_the_oldest_task_and_leases_it(db):
    first, second = add_tasks(db, 2)

    task = queue.claim(db, "worker-a", LEASE)

    assert (task.id, task.page_from, task.attempts, task.lease_token) == (first, 1, 1, 1)
    assert row(db, first) == ("CLAIMED", "worker-a", 1, 1)
    assert queue.claim(db, "worker-b", LEASE).id == second
    assert queue.claim(db, "worker-c", LEASE) is None


def test_claim_skips_a_task_another_worker_is_claiming(database, db):
    first, second = add_tasks(db, 2)
    with psycopg.connect(database) as other:  # its transaction stays open
        assert queue.claim(other, "worker-a", LEASE).id == first
        db.execute("SET lock_timeout = '2s'")  # fail instead of hanging if it waits
        assert queue.claim(db, "worker-b", LEASE).id == second


def test_many_workers_never_claim_the_same_task(database, db):
    tasks = add_tasks(db, 100)

    def work(number):
        claimed = []
        with psycopg.connect(database, autocommit=True) as conn:
            while task := queue.claim(conn, f"worker-{number}", LEASE):
                claimed.append(task.id)
        return claimed

    with ThreadPoolExecutor(8) as pool:
        claimed = [task_id for ids in pool.map(work, range(8)) for task_id in ids]

    assert sorted(claimed) == tasks


def test_expired_task_is_reclaimed_before_new_work(db):
    first, second = add_tasks(db, 2)
    crashed = queue.claim(db, "worker-a", LEASE)
    queue.set_progress(db, crashed, "POLLING")
    expire_lease(db, crashed)
    # Make the new task the older one, so only the expired-first rule explains the order.
    db.execute(
        "UPDATE chunk_task SET next_attempt_at = now() - interval '1 day' WHERE id = %s", (second,)
    )

    task = queue.claim(db, "worker-b", LEASE)

    assert (task.id, task.lease_token, task.attempts) == (first, 2, 2)
    assert row(db, first) == ("CLAIMED", "worker-b", 2, 2)


@pytest.mark.parametrize(
    "update",
    [
        lambda db, task: queue.renew(db, task, LEASE),
        lambda db, task: queue.set_progress(db, task, "SUBMITTED"),
        lambda db, task: queue.release(db, task, timedelta(0)),
        lambda db, task: queue.finish(db, task, "DONE"),
    ],
    ids=["renew", "set_progress", "release", "finish"],
)
def test_old_worker_cannot_change_a_reclaimed_task(db, update):
    (task_id,) = add_tasks(db, 1)
    old = queue.claim(db, "worker-a", LEASE)
    expire_lease(db, old)
    queue.claim(db, "worker-b", LEASE)

    with pytest.raises(queue.LeaseLost):
        update(db, old)
    assert row(db, task_id) == ("CLAIMED", "worker-b", 2, 2)


def test_renewed_lease_keeps_the_task(db):
    add_tasks(db, 1)
    task = queue.claim(db, "worker-a", LEASE)
    expire_lease(db, task)
    queue.renew(db, task, LEASE)  # late, but nobody had taken it yet
    assert queue.claim(db, "worker-b", LEASE) is None


def test_released_task_waits_for_its_delay(db):
    (task_id,) = add_tasks(db, 1)
    queue.release(db, queue.claim(db, "worker-a", LEASE), timedelta(minutes=5))
    assert row(db, task_id) == ("PENDING", None, 1, 1)
    assert queue.claim(db, "worker-b", LEASE) is None

    db.execute("UPDATE chunk_task SET next_attempt_at = now()")
    assert queue.claim(db, "worker-b", LEASE).attempts == 2


@pytest.mark.parametrize("status", ["DONE", "FAILED"])
def test_finished_task_is_closed(db, status):
    (task_id,) = add_tasks(db, 1)
    task = queue.claim(db, "worker-a", LEASE)
    queue.finish(db, task, status)

    assert row(db, task_id) == (status, None, 1, 1)
    assert queue.claim(db, "worker-b", LEASE) is None
    with pytest.raises(queue.LeaseLost):
        queue.release(db, task, timedelta(0))


def test_rolled_back_finish_leaves_the_task_claimed(db):
    """The worker will finish a task and record its cost in one transaction."""
    (task_id,) = add_tasks(db, 1)
    task = queue.claim(db, "worker-a", LEASE)
    with pytest.raises(RuntimeError), db.transaction():
        queue.finish(db, task, "DONE")
        raise RuntimeError("crash before commit")
    assert row(db, task_id) == ("CLAIMED", "worker-a", 1, 1)
