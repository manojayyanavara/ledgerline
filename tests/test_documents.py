import hashlib
import io
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import httpx
import psycopg
import pytest
from fake_sarvam import API_KEY, FIXTURES
from fastapi.testclient import TestClient
from processes import start_worker
from pypdf import PdfReader, PdfWriter
from rows import tasks
from test_worker import FAST

from ledgerline import documents
from ledgerline.api import create_app
from ledgerline.sarvam import SarvamClient
from ledgerline.worker import Worker, WorkerConfig

SAMPLE = (FIXTURES / "sample-invoice.pdf").read_bytes()


def pdf(pages, password=None):
    writer = PdfWriter()
    page = PdfReader(io.BytesIO(SAMPLE)).pages[0]
    for _ in range(pages):
        writer.add_page(page)
    writer.add_metadata({"/Title": uuid4().hex})  # a new file every time
    if password:
        writer.encrypt(password)
    output = io.BytesIO()
    writer.write(output)
    return output.getvalue()


def ranges(db):
    return db.execute("SELECT operation, page_from, page_to FROM chunk_task ORDER BY id").fetchall()


def documents_saved(db):
    return db.execute("SELECT count(*) FROM document").fetchone()[0]


@pytest.fixture
def api(database, store):
    with TestClient(create_app(database, store, max_upload_mb=1)) as client:
        yield client


def upload(api, content, **form):
    return api.post("/documents", files={"file": ("a.pdf", content)}, data=form)


@pytest.mark.parametrize(
    ("pages", "expected"),
    [
        (1, [(1, 1)]),
        (20, [(1, 20)]),
        (21, [(1, 20), (21, 21)]),
        (45, [(1, 20), (21, 40), (41, 45)]),
    ],
)
def test_page_ranges(pages, expected):
    assert documents.page_ranges(pages, 20) == expected


def test_upload_stores_the_file_and_queues_its_pages(db, store):
    content = pdf(45)
    result = documents.ingest(db, store, content)

    assert (result.created, result.tasks_added) == (True, 3)
    assert ranges(db) == [("extract_basic", a, b) for a, b in [(1, 20), (21, 40), (41, 45)]]
    sha, uri, count, status = db.execute(
        "SELECT sha256, file_uri, page_count, status FROM document"
    ).fetchone()
    assert (sha, count, status) == (hashlib.sha256(content).hexdigest(), 45, "RECEIVED")
    assert store.get(uri) == content


def test_same_file_is_not_queued_twice(db, store):
    content = pdf(45)
    first = documents.ingest(db, store, content)
    again = documents.ingest(db, store, content, chunk_pages=10)  # even with another chunk size

    assert (again.document_id, again.created, again.tasks_added) == (first.document_id, False, 0)
    assert len(tasks(db)) == 3


def test_same_file_can_be_run_another_way(db, store):
    content = pdf(1)
    documents.ingest(db, store, content)
    result = documents.ingest(db, store, content, operation="extract_advanced")

    assert (result.created, result.tasks_added) == (False, 1)
    assert [row[0] for row in ranges(db)] == ["extract_basic", "extract_advanced"]


def test_simultaneous_uploads_plan_a_file_once(database, db, store):
    content = pdf(45)

    def ingest(_):
        with psycopg.connect(database, autocommit=True) as conn:
            return documents.ingest(conn, store, content)

    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(ingest, range(8)))

    assert sum(result.created for result in results) == 1
    assert sum(result.tasks_added for result in results) == 3
    assert len({result.document_id for result in results}) == 1
    assert len(tasks(db)) == 3


@pytest.mark.parametrize(
    ("content", "form", "reason"),
    [
        (b"not a pdf", {}, "not a readable PDF"),
        (b"", {}, "not a readable PDF"),
        (pdf(1, password="secret"), {}, "password-protected"),
        (pdf(0), {}, "no pages"),
        (pdf(1), {"operation": "extract_basik"}, "unknown operation"),
        (pdf(1), {"schema_version": "v9"}, "unknown schema version"),
    ],
    ids=["garbage", "empty", "encrypted", "no pages", "operation typo", "schema typo"],
)
def test_bad_upload_is_refused_and_nothing_is_saved(api, db, content, form, reason):
    response = upload(api, content, **form)

    assert response.status_code == 422
    assert reason in response.json()["detail"]
    assert documents_saved(db) == 0


def test_too_large_upload_is_refused(api, db):
    assert upload(api, b"x" * (1024 * 1024 + 1)).status_code == 413
    assert documents_saved(db) == 0


def test_parse_chunks_cannot_exceed_sarvams_limit(db, store):
    with pytest.raises(ValueError, match="1 to 20"):
        documents.ingest(db, store, pdf(1), operation="parse", chunk_pages=21)


def test_api_upload_and_status(api):
    content = pdf(21)
    created = upload(api, content)
    assert created.status_code == 201
    repeat = upload(api, content)
    assert (repeat.status_code, repeat.json()["tasks_added"]) == (200, 0)

    shown = api.get(f"/documents/{created.json()['document_id']}").json()
    assert (shown["status"], shown["page_count"], shown["cost_credits"]) == ("RECEIVED", 21, "0")
    assert [(t["page_from"], t["page_to"], t["status"]) for t in shown["tasks"]] == [
        (1, 20, "PENDING"),
        (21, 21, "PENDING"),
    ]
    assert api.get(f"/documents/{uuid4()}").status_code == 404
    assert api.get("/documents/nonsense").status_code == 422


def test_uploaded_file_runs_through_the_worker(api, db, store, sarvam):
    document = upload(api, pdf(45)).json()["document_id"]
    with SarvamClient(API_KEY, sarvam.base_url) as client:
        worker = Worker(db, client, store, WorkerConfig(**FAST))
        while worker.run_once():
            pass

    shown = api.get(f"/documents/{document}").json()
    assert {task["status"] for task in shown["tasks"]} == {"DONE"}
    # The fake gives each chunk the whole sample invoice, so the items add up wrong.
    assert shown["status"] == "NEEDS_REVIEW"
    assert [r["field"] for r in shown["results"][0]["open_reviews"]] == ["taxable_value"]
    assert float(shown["cost_credits"]) == sarvam.credits_charged == 45


def test_api_command_serves_uploads(database, store, sarvam, tmp_path):
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    args = ["-c", "import ledgerline; ledgerline.main()", "api"]
    process = start_worker(database, store, sarvam, tmp_path, args=args, API_PORT=str(port))
    try:
        deadline = time.monotonic() + 20
        while True:
            try:
                response = httpx.post(
                    f"http://127.0.0.1:{port}/documents", files={"file": ("a.pdf", SAMPLE)}
                )
                break
            except httpx.ConnectError:
                assert process.poll() is None, process.communicate()[1]
                assert time.monotonic() < deadline, "the API never started"
                time.sleep(0.1)
    finally:
        process.kill()
        process.communicate()
    assert response.status_code == 201, response.text
