"""Client for Sarvam Document AI: submit a job, check on it, fetch its results.

The client never retries by itself. It raises one of three errors, and the worker
decides what to do:

- TryAgain (RateLimited is one kind): a temporary problem. After a submit, the job
  may exist even so, so resend the same request with the same idempotency key.
  A new key could pay twice.
- RequestRejected: this request will never work, so give up on it.
- AccountBlocked: bad API key or no credits. Nothing is wrong with the document;
  stop sending until a person fixes the account.
"""

import hashlib
import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx

BASE_URL = "https://api.sarvam.ai"
SCHEMAS = Path(__file__).parent / "schemas"  # named <doc_type>-<version>.json
FINISHED = {"completed", "partially_completed", "failed", "rejected"}


@dataclass(frozen=True)
class Operation:
    path: str  # Sarvam's name for it; rate limits apply per path
    mode: str | None
    needs_schema: bool
    price_per_page: Decimal  # credits (1 credit = 1 rupee, before GST), as of Dec 22, 2026
    max_pages: int  # in one job


# Our operation names, as stored in chunk_task.
OPERATIONS = {
    "parse": Operation("parse", None, False, Decimal("0.50"), 20),
    "extract_basic": Operation("extract", "basic", True, Decimal("1.00"), 500),
    "extract_advanced": Operation("extract", "advanced", True, Decimal("2.50"), 500),
}


class SarvamError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code


class TryAgain(SarvamError):
    def __init__(self, code: str, message: str, retry_after: float | None = None):
        super().__init__(code, message)
        self.retry_after = retry_after  # seconds, if Sarvam said how long to wait


class RateLimited(TryAgain):
    pass


class RequestRejected(SarvamError):
    pass


class AccountBlocked(SarvamError):
    pass


@dataclass(frozen=True)
class JobRequest:
    operation: str
    filename: str
    content: bytes
    language: str
    schema: str | None = None  # JSON text; Extract only

    @property
    def path(self) -> str:
        return OPERATIONS[self.operation].path

    @property
    def form(self) -> dict[str, str]:
        mode = OPERATIONS[self.operation].mode
        fields = {"language": self.language, "mode": mode, "schema": self.schema}
        return {name: value for name, value in fields.items() if value is not None}

    @property
    def hash(self) -> str:
        """Identifies everything we send, to check that a resend is identical."""
        content = hashlib.sha256(self.content).hexdigest()
        parts = [self.path, self.filename, content, self.form]
        return hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()


@dataclass(frozen=True)
class JobStatus:
    state: str  # Sarvam's word, e.g. "running"
    pages_succeeded: int
    pages_failed: int
    error: str | None  # why the job failed
    retryable: bool  # whether a new job might work

    @property
    def finished(self) -> bool:
        return self.state in FINISHED

    @property
    def failed(self) -> bool:
        return self.state in ("failed", "rejected")


class SarvamClient:
    def __init__(
        self,
        api_key: str,
        base_url: str = BASE_URL,
        timeout: float = 60,
        transport: httpx.BaseTransport | None = None,
    ):
        self._http = httpx.Client(
            base_url=f"{base_url}/doc-ai/v1/job",
            headers={"api-subscription-key": api_key},
            timeout=timeout,
            transport=transport,
        )

    def __enter__(self) -> "SarvamClient":
        return self

    def __exit__(self, *_: object) -> None:
        self._http.close()

    def submit(self, request: JobRequest, idempotency_key: str) -> str:
        """Start a job, or find the one this key already started. Returns the job ID."""
        _, body = self._call(
            "POST",
            f"/{request.path}",
            headers={"Idempotency-Key": idempotency_key},
            files={"file": (request.filename, request.content, "application/pdf")},
            data=request.form,
        )
        return _field(body, "job_id")

    def status(self, job_id: str) -> JobStatus:
        _, body = self._call("GET", f"/{job_id}/status")
        usage = body.get("usage") or {}
        errors = [doc["error"] for doc in body.get("documents") or [] if doc.get("error")]
        return JobStatus(
            state=_field(body, "status"),
            pages_succeeded=usage.get("pages_succeeded", 0),
            pages_failed=usage.get("pages_failed", 0),
            error="; ".join(f"{e.get('code')}: {e.get('message')}" for e in errors) or None,
            retryable=bool(errors) and all(e.get("retryable") is True for e in errors),
        )

    def results(self, job_id: str) -> bytes:
        """The results JSON exactly as Sarvam sent it, after undoing any compression."""
        content, _ = self._call("GET", f"/{job_id}/results")
        return content

    def _call(self, method: str, url: str, **kwargs: Any) -> tuple[bytes, dict]:
        try:
            response = self._http.request(method, url, **kwargs)
        except httpx.RequestError as error:  # timeout, dropped connection, garbled reply
            raise TryAgain(type(error).__name__, str(error)) from error

        try:
            body = response.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            body = None

        if not response.is_success:
            raise _error(response, body or {})
        if body is None:
            raise TryAgain("BAD_RESPONSE", f"HTTP {response.status_code} without a JSON object")
        return response.content, body


def schema_versions(doc_type: str) -> set[str]:
    return {path.stem.removeprefix(f"{doc_type}-") for path in SCHEMAS.glob(f"{doc_type}-*.json")}


def failed_pages(operation: str, results: bytes, page_count: int) -> list[int]:
    """Which pages of a partly completed job failed, counting from 1.

    Empty if the results do not say. No real partial result has been seen yet, so
    the field names come from Sarvam's docs and the shape of a completed result.
    """
    documents = json.loads(results).get("documents") or [{}]
    if operation == "parse":
        pages = documents[0].get("pages") or []
        done = {page.get("page_num") for page in pages if page.get("status") == "completed"}
        failed = set(range(1, page_count + 1)) - done
    else:
        listed = documents[0].get("failed_pages") or []
        failed = {page for page in listed if isinstance(page, int)}
        if len(failed) != len(listed):  # not the plain page numbers we expect
            return []
    # A list naming pages we did not send cannot be right.
    return sorted(failed) if failed <= set(range(1, page_count + 1)) else []


def _field(body: dict, name: str) -> str:
    if not body.get(name):
        raise TryAgain("BAD_RESPONSE", f"reply has no {name}")
    return body[name]


def _error(response: httpx.Response, body: dict) -> SarvamError:
    # Document AI puts code and message at the top level. Sarvam's shared gateway
    # errors, such as 402, nest them under "error".
    details = body["error"] if isinstance(body.get("error"), dict) else body
    http_status = response.status_code
    code = str(details.get("code") or f"HTTP_{http_status}")
    message = str(details.get("message") or response.reason_phrase)

    if http_status in (401, 402, 403) or code == "seat_budget_exhausted_error":
        return AccountBlocked(code, message)
    if http_status == 429:
        return RateLimited(code, message, _retry_after(response))
    if http_status == 408 or http_status >= 500 or details.get("retryable") is True:
        return TryAgain(code, message, _retry_after(response))
    return RequestRejected(code, message)


def _retry_after(response: httpx.Response) -> float | None:
    value = response.headers.get("retry-after", "")
    return float(value) if value.isdecimal() else None
