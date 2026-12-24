import json
from dataclasses import replace
from decimal import Decimal

import httpx
import pytest
from fake_sarvam import API_KEY, FIXTURES, Failure, Fault

from ledgerline.sarvam import (
    AccountBlocked,
    JobRequest,
    RequestRejected,
    SarvamClient,
    TryAgain,
)

EXTRACT = JobRequest(
    operation="extract_basic",
    filename="chunk.pdf",
    content=(FIXTURES / "sample-invoice.pdf").read_bytes(),
    language="hi-IN",
    schema=(FIXTURES / "schema.json").read_text(),
)
PARSE = replace(EXTRACT, operation="parse", schema=None)


@pytest.fixture
def client(sarvam):
    with SarvamClient(API_KEY, sarvam.base_url) as client:
        yield client


def wait(client, job_id):
    for _ in range(10):
        status = client.status(job_id)
        if status.finished:
            return status
    raise AssertionError("job never finished")


def client_replying(status_code, **kwargs):
    """A client whose every call gets this one reply."""
    reply = httpx.MockTransport(lambda request: httpx.Response(status_code, **kwargs))
    return SarvamClient(API_KEY, transport=reply)


@pytest.mark.parametrize(
    ("request_", "cost"),
    [
        (PARSE, "0.50"),
        (EXTRACT, "1.00"),
        (replace(EXTRACT, operation="extract_advanced"), "2.50"),
    ],
    ids=["parse", "basic", "advanced"],
)
def test_submit_poll_and_fetch(client, sarvam, request_, cost):
    job_id = client.submit(request_, "key-1")
    assert not client.status(job_id).finished

    status = wait(client, job_id)
    assert (status.state, status.pages_succeeded, status.error) == ("completed", 1, None)
    assert json.loads(client.results(job_id))["job_id"] == job_id
    assert sarvam.credits_charged == Decimal(cost)


def test_results_keep_the_exact_bytes():
    content = (FIXTURES / "extract-results.json").read_bytes()
    assert client_replying(200, content=content).results("job") == content


def test_failed_job_explains_why(client):
    job_id = client.submit(replace(EXTRACT, content=b"not a pdf"), "key-1")
    status = wait(client, job_id)
    assert status.state == "failed"
    assert status.error.startswith("DOCUMENT_UNREADABLE: ")


def test_failed_job_is_not_an_exception(client, sarvam):
    sarvam.outcomes.append(Failure())
    assert wait(client, client.submit(EXTRACT, "key-1")).state == "failed"


@pytest.mark.parametrize("fault", [Fault.UNAVAILABLE_AFTER_CREATE, Fault.HANG_AFTER_CREATE])
def test_resending_after_a_lost_reply_finds_the_paid_job(sarvam, fault):
    sarvam.submit_faults.append(fault)
    with SarvamClient(API_KEY, sarvam.base_url, timeout=0.3) as client:
        with pytest.raises(TryAgain):
            client.submit(EXTRACT, "key-1")
        assert client.submit(EXTRACT, "key-1") in sarvam.jobs
    assert len(sarvam.charges) == 1


def test_client_never_retries_by_itself(client, sarvam):
    sarvam.submit_faults.append(Fault.UNAVAILABLE)
    with pytest.raises(TryAgain):
        client.submit(EXTRACT, "key-1")
    assert sarvam.submit_requests == 1


def test_rate_limit_says_how_long_to_wait(client, sarvam):
    sarvam.retry_after = 7
    sarvam.submit_faults.append(Fault.RATE_LIMIT)
    with pytest.raises(TryAgain) as error:
        client.submit(EXTRACT, "key-1")
    assert error.value.retry_after == 7


def test_results_before_the_job_is_done(client):
    with pytest.raises(TryAgain, match="RESULTS_NOT_READY"):
        client.results(client.submit(EXTRACT, "key-1"))


def test_reusing_a_key_for_another_request_is_rejected(client):
    client.submit(EXTRACT, "key-1")
    with pytest.raises(RequestRejected, match="IDEMPOTENCY_KEY_REUSED"):
        client.submit(PARSE, "key-1")


def test_captured_error_is_understood():
    captured = json.loads((FIXTURES / "extract-key-reused.json").read_text())
    with pytest.raises(RequestRejected, match="IDEMPOTENCY_KEY_REUSED"):
        client_replying(409, json=captured).submit(EXTRACT, "key-1")


def test_wrong_api_key_blocks_the_account(sarvam):
    with SarvamClient("wrong", sarvam.base_url) as client, pytest.raises(AccountBlocked):
        client.submit(EXTRACT, "key-1")


@pytest.mark.parametrize(
    ("status_code", "code", "expected"),
    [
        (402, "insufficient_quota_error", AccountBlocked),
        (429, "seat_budget_exhausted_error", AccountBlocked),
        (429, "rate_limit_exceeded_error", TryAgain),
        (500, "internal_server_error", TryAgain),
        (400, "invalid_request_error", RequestRejected),
    ],
)
def test_documented_gateway_errors(status_code, code, expected):
    client = client_replying(status_code, json={"error": {"code": code, "message": "details"}})
    with pytest.raises(expected, match=code):
        client.submit(EXTRACT, "key-1")


@pytest.mark.parametrize("content", [b"<html>", b"[]", b"{}"])
def test_garbled_success_is_retried(content):
    with pytest.raises(TryAgain, match="BAD_RESPONSE"):
        client_replying(201, content=content).submit(EXTRACT, "key-1")


def test_html_error_page_is_retried():
    with pytest.raises(TryAgain, match="HTTP_502"):
        client_replying(502, content=b"<html>Bad gateway</html>").status("job")


@pytest.mark.parametrize(
    "change",
    [
        {"operation": "extract_advanced"},
        {"filename": "other.pdf"},
        {"content": b"other"},
        {"language": "en-IN"},
        {"schema": "{}"},
    ],
    ids=lambda change: next(iter(change)),
)
def test_hash_covers_everything_we_send(change):
    assert replace(EXTRACT).hash == EXTRACT.hash
    assert replace(EXTRACT, **change).hash != EXTRACT.hash
