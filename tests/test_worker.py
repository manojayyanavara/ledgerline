import hashlib
import io
import json
import os
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import psycopg
import pytest
from botocore.exceptions import EndpointConnectionError
from fake_sarvam import API_KEY, FIXTURES, Failure, Fault, Partial
from psycopg.conninfo import conninfo_to_dict
from pypdf import PdfReader, PdfWriter
from rows import add_task

from ledgerline import attempts, queue, rate_limit
from ledgerline.sarvam import AccountBlocked, SarvamClient, TryAgain
from ledgerline.worker import Worker, WorkerConfig

SAMPLE = FIXTURES / "sample-invoice.pdf"
FAST = {
    "budget_cap": Decimal(100),
    "retry_delay": timedelta(0),
    "wait_delay": timedelta(0),
    "poll_first": 0.01,
    "poll_max": 0.02,
    "idle": 0.01,
    "per_minute": {"parse": 60_000, "extract": 60_000},
}


@pytest.fixture
def client(sarvam):
    with SarvamClient(API_KEY, sarvam.base_url, timeout=0.5) as client:
        yield client


@pytest.fixture
def make_worker(db, client, store):
    def make(conn=db, client=client, store=store, stop=None, **config):
        return Worker(conn, client, store, WorkerConfig(**(FAST | config)), stop)

    return make


@pytest.fixture
def add_pdf(db, store):
    """Store a PDF whose page N is 100 + N points wide, so tests can tell pages apart."""

    def add(pages, content=None):
        if content is None:
            writer = PdfWriter()
            for page in range(1, pages + 1):
                writer.add_blank_page(width=100 + page, height=100)
            output = io.BytesIO()
            writer.write(output)
            content = output.getvalue()
        sha = hashlib.sha256(content + os.urandom(8)).hexdigest()
        uri = store.put(f"documents/{sha}.pdf", content, "application/pdf")
        return db.execute(
            "INSERT INTO document (sha256, file_uri, page_count) VALUES (%s, %s, %s) RETURNING id",
            (sha, uri, pages),
        ).fetchone()[0]

    return add


def tasks(db):
    return db.execute("SELECT status, attempts FROM chunk_task ORDER BY id").fetchall()


def paid(db):
    return db.execute(
        "SELECT state, pages_billed, cost_credits FROM provider_attempt ORDER BY created_at"
    ).fetchall()


def document(db):
    return db.execute("SELECT status, error FROM document").fetchone()


def test_task_runs_from_queue_to_stored_result(db, sarvam, store, make_worker, add_pdf):
    add_task(db, add_pdf(3), 1, 3)
    worker = make_worker()

    assert worker.run_once()
    assert not worker.run_once()

    assert tasks(db) == [("DONE", 1)]
    assert paid(db) == [("COMPLETED", 3, 3)]
    assert sarvam.credits_charged == 3
    uri, job_id, latency = db.execute(
        "SELECT raw_output_uri, provider_job_id, latency_ms FROM provider_attempt"
    ).fetchone()
    assert json.loads(store.get(uri))["job_id"] == job_id
    assert latency >= 0


def test_only_the_tasks_own_pages_are_sent(db, client, make_worker, add_pdf):
    sent = []
    submit = client.submit
    client.submit = lambda request, key: sent.append(request) or submit(request, key)
    doc = add_pdf(5)
    add_task(db, doc, 1, 2)
    add_task(db, doc, 3, 5)
    worker = make_worker()
    worker.run_once()
    worker.run_once()

    widths = [
        [page.mediabox.width for page in PdfReader(io.BytesIO(request.content)).pages]
        for request in sent
    ]
    assert widths == [[101, 102], [103, 104, 105]]


@pytest.mark.parametrize("fault", [Fault.UNAVAILABLE_AFTER_CREATE, Fault.HANG_AFTER_CREATE])
def test_lost_reply_is_not_paid_twice(db, sarvam, make_worker, add_pdf, fault):
    add_task(db, add_pdf(2), 1, 2)
    sarvam.submit_faults.append(fault)
    worker = make_worker()

    worker.run_once()
    assert tasks(db) == [("PENDING", 1)]
    worker.run_once()

    assert tasks(db) == [("DONE", 2)]
    assert paid(db) == [("COMPLETED", 2, 2)]
    assert len(sarvam.charges) == 1


def test_rate_limit_does_not_use_up_a_try(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(1), 1, 1)
    sarvam.retry_after = 60
    sarvam.submit_faults.append(Fault.RATE_LIMIT)
    make_worker().run_once()

    assert tasks(db) == [("PENDING", 0)]
    until_task, until_slot = db.execute(
        """
        SELECT extract(epoch FROM next_attempt_at - now())::float,
               (SELECT extract(epoch FROM next_at - now())::float FROM rate_limit)
        FROM chunk_task
        """
    ).fetchone()
    assert until_task == pytest.approx(60, abs=5)
    assert until_slot == pytest.approx(60, abs=5)


def test_gives_up_after_five_tries_and_assumes_it_was_billed(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(2), 1, 2)
    sarvam.submit_faults.extend([Fault.UNAVAILABLE] * 6)
    worker = make_worker()
    while worker.run_once():
        pass

    assert sarvam.submit_requests == 5
    assert tasks(db) == [("FAILED", 5)]
    assert paid(db) == [("FAILED", 2, 2)]
    status, error = document(db)
    assert status == "FAILED"
    assert "pages 1-2: gave up after 5 tries: SERVICE_UNAVAILABLE" in error


def test_retries_wait_longer_each_time(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(1), 1, 1)
    sarvam.submit_faults.extend([Fault.UNAVAILABLE] * 3)
    worker = make_worker(retry_delay=timedelta(seconds=100))
    for low, high in [(50, 100), (100, 200), (200, 400)]:
        worker.run_once()
        delay = db.execute(
            "SELECT extract(epoch FROM next_attempt_at - now())::float FROM chunk_task"
        ).fetchone()[0]
        assert low - 2 <= delay <= high
        db.execute("UPDATE chunk_task SET next_attempt_at = now()")


def test_unreadable_file_fails_the_document_for_free(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(1, content=b"not a pdf"), 1, 1)
    make_worker().run_once()
    assert tasks(db) == [("FAILED", 1)]
    assert paid(db) == [("FAILED", 0, 0)]
    assert "DOCUMENT_UNREADABLE" in document(db)[1]


def test_pdf_that_cannot_be_cut_is_never_sent(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(9, content=b"not a pdf"), 1, 5)
    make_worker().run_once()
    assert tasks(db) == [("FAILED", 1)]
    assert sarvam.submit_requests == 0


def test_retryable_job_failure_starts_a_new_job(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(1), 1, 1)
    sarvam.outcomes.append(Failure(retryable=True))
    worker = make_worker()
    worker.run_once()
    worker.run_once()

    assert tasks(db) == [("DONE", 2)]
    assert paid(db) == [("FAILED", 0, 0), ("COMPLETED", 1, 1)]
    assert len(sarvam.jobs) == 2


@pytest.mark.parametrize("operation", ["extract_basic", "parse"])
def test_only_failed_pages_are_sent_again(db, sarvam, make_worker, add_pdf, operation):
    add_task(db, add_pdf(20), 11, 20)
    db.execute("UPDATE chunk_task SET operation = %s", (operation,))
    sarvam.outcomes.append(Partial(failed_pages=(2, 3, 7)))
    worker = make_worker()
    while worker.run_once():
        pass

    assert db.execute(
        "SELECT page_from, page_to, status, parent_task_id IS NULL FROM chunk_task ORDER BY id"
    ).fetchall() == [(11, 20, "DONE", True), (12, 13, "DONE", False), (17, 17, "DONE", False)]
    assert [(state, pages) for state, pages, _ in paid(db)] == [
        ("PARTIAL", 7),
        ("COMPLETED", 2),
        ("COMPLETED", 1),
    ]
    recorded = sum(cost for _, _, cost in paid(db))
    assert recorded == sarvam.credits_charged


def test_partial_result_without_page_numbers_is_not_accepted(
    db, client, sarvam, store, make_worker, add_pdf
):
    add_task(db, add_pdf(3), 1, 3)
    sarvam.outcomes.append(Partial(failed_pages=(2,)))
    results = client.results
    client.results = lambda job_id: results(job_id).replace(b'"failed_pages": [2]', b'"x": 0')
    make_worker().run_once()

    assert tasks(db) == [("FAILED", 1)]
    assert paid(db) == [("PARTIAL", 2, 2)]
    assert "did not say which" in document(db)[1]


def test_every_page_failing_starts_a_new_job(db, client, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(3), 1, 3)
    results, status = client.results, client.status

    def all_failed(job_id):
        return results(job_id).replace(b'"failed_pages": []', b'"failed_pages": [1, 2, 3]')

    def nothing_succeeded(job_id):
        real = status(job_id)
        if real.finished:
            return replace(real, state="partially_completed", pages_succeeded=0)
        return real

    client.results, client.status = all_failed, nothing_succeeded
    make_worker().run_once()
    assert tasks(db) == [("PENDING", 1)]
    assert paid(db) == [("FAILED", 0, 0)]

    client.results, client.status = results, status
    make_worker().run_once()
    assert tasks(db) == [("DONE", 2)]


def test_list_naming_every_page_is_distrusted_if_some_succeeded(
    db, client, sarvam, make_worker, add_pdf
):
    add_task(db, add_pdf(3), 1, 3)
    sarvam.outcomes.append(Partial(failed_pages=(2,)))
    results = client.results
    client.results = lambda job_id: results(job_id).replace(
        b'"failed_pages": [2]', b'"failed_pages": [1, 2, 3]'
    )
    make_worker().run_once()
    assert tasks(db) == [("FAILED", 1)]
    assert "did not say which" in document(db)[1]


# --- crashes and long waits ---


def test_long_wait_keeps_the_lease(database, db, make_worker, add_pdf):
    add_task(db, add_pdf(1), 1, 1)
    rate_limit.pause(db, "sarvam", "extract", timedelta(seconds=1.5))  # longer than the lease
    done = threading.Event()
    stolen = []

    def keep_trying_to_steal():
        with psycopg.connect(database, autocommit=True) as conn:
            while not done.wait(0.05):
                if task := queue.claim(conn, "other", timedelta(minutes=1)):
                    stolen.append(task)

    worker = make_worker(lease=timedelta(seconds=0.6))
    claim, thief = queue.claim, threading.Thread(target=keep_trying_to_steal)

    def claim_then_start_thief(*args):
        task = claim(*args)
        queue.claim = claim
        thief.start()
        return task

    queue.claim = claim_then_start_thief  # so the thief cannot get there first
    try:
        worker.run_once()
    finally:
        queue.claim = claim
        done.set()
        thief.join()

    assert not stolen
    assert tasks(db) == [("DONE", 1)]


def test_task_that_keeps_crashing_its_worker_is_given_up(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(2), 1, 2)
    for _ in range(5):  # claimed, then the worker dies
        assert queue.claim(db, "crashed", timedelta(0))

    make_worker().run_once()

    assert sarvam.submit_requests == 0
    assert tasks(db) == [("FAILED", 6)]
    assert "claimed 6 times without finishing" in document(db)[1]


def test_fifth_claim_after_crashes_still_runs(db, make_worker, add_pdf):
    add_task(db, add_pdf(1), 1, 1)
    for _ in range(4):
        queue.claim(db, "crashed", timedelta(0))
    make_worker().run_once()
    assert tasks(db) == [("DONE", 5)]


# --- budget ---


def test_worker_stops_submitting_at_the_budget_cap(db, sarvam, make_worker, add_pdf):
    doc = add_pdf(3)
    for page in (1, 2, 3):
        add_task(db, doc, page, page)
    worker = make_worker(budget_cap=Decimal(2))
    assert worker.run_once()
    assert worker.run_once()
    assert not worker.run_once()
    assert tasks(db) == [("DONE", 1), ("DONE", 1), ("PENDING", 0)]
    assert sarvam.credits_charged == 2

    make_worker(budget_cap=Decimal(3)).run_once()  # raising the cap frees the task
    assert sarvam.credits_charged == 3


def test_parallel_reservations_cannot_overshoot_the_cap(database, db, add_pdf):
    doc = add_pdf(20)
    for page in range(1, 21):
        add_task(db, doc, page, page)

    def reserve(number):
        with psycopg.connect(database, autocommit=True) as conn:
            task = queue.claim(conn, f"worker-{number}", timedelta(minutes=1))
            try:
                with conn.transaction():
                    attempts.reserve(conn, task, "hash", Decimal(1), Decimal(5))
                    time.sleep(0.02)  # hold the lock, so the others really do overlap
            except attempts.BudgetReached:
                return 0
            return 1

    with ThreadPoolExecutor(20) as pool:
        assert sum(pool.map(reserve, range(20))) == 5


def test_job_already_paid_for_is_finished_even_at_the_cap(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(1), 1, 1)
    sarvam.submit_faults.append(Fault.UNAVAILABLE_AFTER_CREATE)
    make_worker().run_once()
    make_worker(budget_cap=Decimal(0)).run_once()
    assert tasks(db) == [("DONE", 2)]


# --- problems that are not the task's fault ---


def test_blocked_account_stops_the_worker_and_keeps_the_task(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(1), 1, 1)
    with SarvamClient("wrong", sarvam.base_url) as blocked:
        with pytest.raises(AccountBlocked):
            make_worker(client=blocked).run()
    assert tasks(db) == [("PENDING", 0)]
    assert document(db) == ("RECEIVED", None)

    make_worker().run_once()  # account fixed
    assert tasks(db) == [("DONE", 1)]


def test_storage_outage_does_not_lose_a_paid_result(
    db, sarvam, store, make_worker, add_pdf, monkeypatch
):
    add_task(db, add_pdf(1), 1, 1)

    def down(*_):
        raise EndpointConnectionError(endpoint_url="http://minio")

    with monkeypatch.context() as patch:
        patch.setattr(store, "save_raw_output", down)
        for _ in range(7):  # more than the five tries a task gets
            make_worker().run_once()
    assert tasks(db) == [("PENDING", 0)]

    make_worker().run_once()
    assert tasks(db) == [("DONE", 1)]
    assert sarvam.submit_requests == 1


def test_stopping_mid_job_lets_another_worker_carry_on(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(1), 1, 1)
    sarvam.polls_until_done = 10_000
    stop = threading.Event()
    threading.Timer(0.3, stop.set).start()
    make_worker(stop=stop).run()
    assert tasks(db) == [("PENDING", 0)]

    sarvam.polls_until_done = 0
    make_worker().run_once()
    assert tasks(db) == [("DONE", 1)]
    assert sarvam.submit_requests == 1


def test_polling_survives_temporary_errors(db, client, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(1), 1, 1)
    status, problems = client.status, [TryAgain("HTTP_503", "busy"), TryAgain("ReadTimeout", "")]

    def flaky(job_id):
        if problems:
            raise problems.pop()
        return status(job_id)

    client.status = flaky
    make_worker().run_once()
    assert tasks(db) == [("DONE", 1)]


def test_job_that_never_ends_is_given_up(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(2), 1, 2)
    sarvam.polls_until_done = 10_000
    make_worker(poll_give_up=0.1).run_once()
    assert tasks(db) == [("FAILED", 1)]
    assert paid(db) == [("FAILED", 2, 2)]


# --- safety ---


def test_slow_worker_cannot_overwrite_the_new_owner(db, client, make_worker, add_pdf):
    add_task(db, add_pdf(1), 1, 1)
    status = client.status

    def lose_the_lease(job_id):
        client.status = status
        db.execute("UPDATE chunk_task SET lease_expires_at = now() - interval '1 second'")
        queue.claim(db, "new-owner", timedelta(minutes=1))
        return status(job_id)

    client.status = lose_the_lease
    make_worker().run_once()
    assert db.execute("SELECT status, lease_owner FROM chunk_task").fetchone() == (
        "CLAIMED",
        "new-owner",
    )
    assert paid(db) == [("SUBMITTED", None, None)]


def test_changed_request_is_not_resent(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(1), 1, 1)
    sarvam.submit_faults.append(Fault.UNAVAILABLE_AFTER_CREATE)
    make_worker().run_once()
    make_worker(language="en-IN").run_once()
    assert sarvam.submit_requests == 1
    assert tasks(db) == [("FAILED", 2)]
    assert paid(db) == [("FAILED", 1, 1)]


def test_slots_are_evenly_spaced(db):
    waits = [rate_limit.book_slot(db, "sarvam", "extract", 30) for _ in range(3)]
    assert waits == pytest.approx([0, 2, 4], abs=0.5)
    assert rate_limit.book_slot(db, "sarvam", "parse", 200) == 0  # its own limit

    rate_limit.pause(db, "sarvam", "extract", timedelta(seconds=60))
    assert rate_limit.book_slot(db, "sarvam", "extract", 30) == pytest.approx(60, abs=0.5)


def test_many_workers_pay_once_per_page(database, db, sarvam, make_worker, add_pdf):
    doc = add_pdf(30)
    for page in range(1, 31):
        add_task(db, doc, page, page)
    sarvam.submit_faults.extend([Fault.UNAVAILABLE_AFTER_CREATE, Fault.UNAVAILABLE] * 5)

    def work(_):
        with psycopg.connect(database, autocommit=True) as conn:
            worker = make_worker(conn=conn)
            while db_has_work(conn):
                worker.run_once()

    with ThreadPoolExecutor(6) as pool:
        list(pool.map(work, range(6)))

    assert {status for status, _ in tasks(db)} == {"DONE"}
    assert len(sarvam.charges) == 30
    assert sum(cost for _, _, cost in paid(db)) == sarvam.credits_charged == 30


def db_has_work(conn):
    return conn.execute(
        "SELECT EXISTS (SELECT FROM chunk_task WHERE status NOT IN ('DONE', 'FAILED'))"
    ).fetchone()[0]


# --- the command ---


def start_command(database, store, sarvam, cwd, api_key=API_KEY):
    pg = conninfo_to_dict(database)
    credentials = store._s3._request_signer._credentials
    env = {
        "PATH": os.environ["PATH"],
        "POSTGRES_HOST": pg["host"],
        "POSTGRES_PORT": str(pg["port"]),
        "POSTGRES_USER": pg["user"],
        "POSTGRES_DB": pg["dbname"],
        "POSTGRES_PASSWORD": pg["password"],
        "S3_ENDPOINT_URL": store._s3.meta.endpoint_url,
        "MINIO_ROOT_USER": credentials.access_key,
        "MINIO_ROOT_PASSWORD": credentials.secret_key,
        "SARVAM_API_KEY": api_key,
        "SARVAM_BASE_URL": sarvam.base_url,
    }
    # Run away from the project folder, so the real .env is never read.
    return subprocess.Popen(
        [sys.executable, "-c", "import ledgerline; ledgerline.main()", "worker"],
        cwd=cwd,
        env=env,
        stderr=subprocess.PIPE,
        text=True,
    )


def test_worker_command_works_and_stops_cleanly(database, db, store, sarvam, add_pdf, tmp_path):
    add_task(db, add_pdf(1), 1, 1)
    sarvam.polls_until_done = 0
    process = start_command(database, store, sarvam, tmp_path)
    try:
        deadline = time.monotonic() + 20
        while db_has_work(db) and process.poll() is None and time.monotonic() < deadline:
            time.sleep(0.1)
        process.send_signal(signal.SIGTERM)
        _, output = process.communicate(timeout=10)
    finally:
        process.kill()
    assert tasks(db) == [("DONE", 1)], output
    assert process.returncode == 0, output


def test_worker_command_exits_when_the_account_is_blocked(
    database, db, store, sarvam, add_pdf, tmp_path
):
    add_task(db, add_pdf(1), 1, 1)
    process = start_command(database, store, sarvam, tmp_path, api_key="wrong")
    try:
        _, output = process.communicate(timeout=20)
    finally:
        process.kill()
    assert process.returncode == 1
    assert "Sarvam refused the account" in output
    assert "wrong" not in output  # the key is never logged
