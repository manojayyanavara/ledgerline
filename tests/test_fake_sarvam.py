"""Checks that the fake behaves like the responses captured from the real API."""

import io
import json
from decimal import Decimal

import httpx
import pytest
from fake_sarvam import API_KEY, FIXTURES, VALID_GSTIN, Failure, Fault, Partial
from pypdf import PdfReader, PdfWriter
from sarvamai import SarvamAI
from sarvamai.environment import SarvamAIEnvironment

SAMPLE = (FIXTURES / "sample-invoice.pdf").read_bytes()
SCHEMA = (FIXTURES / "schema.json").read_text()


def captured(name):
    return json.loads((FIXTURES / name).read_text())


def pdf_with_pages(count):
    writer = PdfWriter()
    page = PdfReader(io.BytesIO(SAMPLE)).pages[0]
    for _ in range(count):
        writer.add_page(page)
    output = io.BytesIO()
    writer.write(output)
    return output.getvalue()


@pytest.fixture
def client(sarvam):
    headers = {"api-subscription-key": API_KEY}
    with httpx.Client(base_url=f"{sarvam.base_url}/doc-ai/v1/job", headers=headers) as client:
        yield client


def submit(client, key="key-1", content=SAMPLE, operation="extract", schema=SCHEMA, **kwargs):
    return client.post(
        f"/{operation}",
        headers={"Idempotency-Key": key},
        files={"file": ("sample-invoice.pdf", content, "application/pdf")},
        data={"schema": schema, "language": "hi-IN", "mode": "basic"},
        **kwargs,
    )


def finish(client, job_id):
    for _ in range(10):
        body = client.get(f"/{job_id}/status").json()
        if body["status"] not in ("pending", "running"):
            return body
    raise AssertionError("job never finished")


def test_extract_matches_captured_responses(client, sarvam):
    response = submit(client)
    assert response.status_code == 201
    assert response.json().keys() == captured("extract-submit.json").keys()
    job_id = response.json()["job_id"]

    assert client.get(f"/{job_id}/results").json()["code"] == "RESULTS_NOT_READY"
    assert client.get(f"/{job_id}/status").json()["status"] == "running"

    expected = captured("extract-status.json")
    ignore = {"job_id": None, "created_at": None, "updated_at": None}
    assert finish(client, job_id) | ignore == expected | ignore

    results = client.get(f"/{job_id}/results")
    assert results.headers["content-encoding"] == "gzip"
    recorded = captured("extract-results.json")
    recorded["result"]["supplier_gstin"] = VALID_GSTIN  # the one thing the fake changes
    assert results.json() | {"job_id": None} == recorded | {"job_id": None}
    assert sarvam.credits_charged == Decimal("1.00")


def test_parse_matches_captured_responses(client, sarvam):
    job_id = submit(client, operation="parse").json()["job_id"]
    assert finish(client, job_id)["pipeline"] == "digitise"
    results = client.get(f"/{job_id}/results").json()
    assert results | {"job_id": None} == captured("parse-results.json") | {"job_id": None}
    assert sarvam.credits_charged == Decimal("0.50")


def test_same_key_and_request_returns_the_same_job(client, sarvam):
    job_id = submit(client).json()["job_id"]
    finish(client, job_id)
    replay = submit(client)
    assert replay.status_code == 201
    assert replay.json() == captured("extract-replay.json") | {"job_id": job_id}
    assert len(sarvam.charges) == 1


def test_same_key_with_changed_schema_is_refused(client, sarvam):
    job_id = submit(client).json()["job_id"]
    changed = submit(client, schema=(FIXTURES / "schema-changed.json").read_text())
    expected = captured("extract-key-reused.json")
    assert changed.status_code == 409
    assert changed.json()["code"] == expected["code"]
    assert changed.json()["retryable"] is expected["retryable"]
    assert job_id in changed.json()["message"]
    assert len(sarvam.charges) == 1


def test_forgotten_key_creates_and_charges_a_second_job(client, sarvam):
    first = submit(client).json()["job_id"]
    sarvam.forget_idempotency_keys()
    assert submit(client).json()["job_id"] != first
    assert len(sarvam.charges) == 2


def test_corrupt_file_fails_later_and_is_not_charged(client, sarvam):
    response = submit(client, content=(FIXTURES / "corrupt.pdf").read_bytes())
    assert response.status_code == 201
    status = finish(client, response.json()["job_id"])
    expected = captured("corrupt-status.json")
    assert status["status"] == "failed"
    assert status["usage"] == expected["usage"]
    assert status["documents"][0]["error"] == expected["documents"][0]["error"]
    assert sarvam.charges == []


@pytest.mark.parametrize(
    ("fault", "http_status"), [(Fault.RATE_LIMIT, 429), (Fault.UNAVAILABLE, 503)]
)
def test_refused_submit_creates_no_job(client, sarvam, fault, http_status):
    sarvam.submit_faults.append(fault)
    response = submit(client)
    assert response.status_code == http_status
    assert response.json()["retryable"] is True
    assert ("retry-after" in response.headers) == (http_status == 429)
    assert sarvam.jobs == {}
    assert submit(client).status_code == 201


def test_error_after_create_is_recovered_with_the_same_key(client, sarvam):
    sarvam.submit_faults.append(Fault.UNAVAILABLE_AFTER_CREATE)
    assert submit(client).status_code == 503
    assert submit(client).json()["job_id"] in sarvam.jobs
    assert len(sarvam.charges) == 1


def test_timeout_after_create_is_recovered_with_the_same_key(client, sarvam):
    sarvam.submit_faults.append(Fault.HANG_AFTER_CREATE)
    with pytest.raises(httpx.ReadTimeout):
        submit(client, timeout=0.3)
    assert submit(client).json()["job_id"] in sarvam.jobs
    assert len(sarvam.charges) == 1


def test_partial_job_reports_and_charges_pages(client, sarvam):
    sarvam.outcomes.append(Partial(failed_pages=(2,)))
    job_id = submit(client, content=pdf_with_pages(3)).json()["job_id"]
    status = finish(client, job_id)
    assert status["status"] == "partially_completed"
    assert (status["usage"]["pages_succeeded"], status["usage"]["pages_failed"]) == (2, 1)
    assert client.get(f"/{job_id}/results").json()["documents"][0]["failed_pages"] == [2]
    assert sarvam.credits_charged == Decimal("2.00")


def test_retryable_failure(client, sarvam):
    sarvam.outcomes.append(Failure())
    status = finish(client, submit(client).json()["job_id"])
    assert status["documents"][0]["error"]["retryable"] is True
    assert sarvam.charges == []


def test_wrong_api_key(sarvam):
    response = httpx.get(f"{sarvam.base_url}/doc-ai/v1/job/x/status")
    assert response.status_code == 401
    assert response.json()["code"] == "UNAUTHORIZED"


def test_official_sdk_can_use_the_fake(sarvam):
    url = sarvam.base_url
    environment = SarvamAIEnvironment(base=url, creative=url, production=url)
    sdk = SarvamAI(api_subscription_key=API_KEY, environment=environment)
    job = sdk.doc_ai.extract(
        idempotency_key="sdk-1",
        file=[("sample-invoice.pdf", SAMPLE, "application/pdf")],
        schema=SCHEMA,
        request_options={"max_retries": 0},
    )
    while sdk.doc_ai.get_status(job_id=job.job_id).status != "completed":
        pass
    assert sdk.doc_ai.get_results(job_id=job.job_id).result["grand_total"] == 67095
