"""A local stand-in for Sarvam Document AI (Parse and Extract).

Runs as a real HTTP server, so tests can hit timeouts and kill workers without
spending credits. Success, replay, 409 and corrupt-file bodies come from
responses captured from the live API on 2026-12-22.

Assumed, because neither the docs nor the live tests settle it:
- a partly completed job is billed for the pages that succeeded;
- `failed_pages` is a list of page numbers;
- 429 and 503 bodies have the same shape as the captured 409.
"""

import asyncio
import copy
import gzip
import hashlib
import io
import json
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from enum import Enum, auto
from pathlib import Path

import uvicorn
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from pypdf import PdfReader
from starlette.datastructures import UploadFile

FIXTURES = Path(__file__).parent / "fixtures" / "sarvam"
API_KEY = "fake-key"
# The sample invoice's made-up GSTIN fails its check digit; this one passes.
VALID_GSTIN = "09ABCDE1234F1ZY"
TERMINAL = {"completed", "partially_completed", "failed"}


class Fault(Enum):
    """What goes wrong with one submit request."""

    RATE_LIMIT = auto()  # 429, no job created
    UNAVAILABLE = auto()  # 503, no job created
    UNAVAILABLE_AFTER_CREATE = auto()  # 503, but the job exists and is billed
    HANG_AFTER_CREATE = auto()  # job exists and is billed, but the reply is very late


@dataclass(frozen=True)
class Partial:
    """The next new job finishes, except for these 1-based pages."""

    failed_pages: tuple[int, ...]


@dataclass(frozen=True)
class Failure:
    """The next new job fails outright."""

    code: str = "PROCESSING_FAILED"
    message: str = "The document could not be processed."
    retryable: bool = True


@dataclass(frozen=True)
class Charge:
    job_id: str
    file_sha256: str
    pages: int
    credits: Decimal


@dataclass
class Job:
    id: str
    operation: str
    filename: str
    language: str
    page_count: int
    failed_pages: tuple[int, ...]
    failure: Failure | None
    created_at: str
    polls: int = 0

    @property
    def final_status(self) -> str:
        if self.failure:
            return "failed"
        return "partially_completed" if self.failed_pages else "completed"

    def usage(self, status: str) -> dict:
        done = status in TERMINAL and not self.failure
        failed = len(self.failed_pages) if done else 0
        return {
            "pages_total": 0 if self.failure else self.page_count,
            "pages_processed": self.page_count if done else 0,
            "pages_succeeded": self.page_count - failed if done else 0,
            "pages_failed": failed,
        }


@dataclass
class FakeSarvam:
    polls_until_done: int = 1  # status calls that say "running" before the final one
    hang_seconds: float = 1.0
    retry_after: int = 1

    # Queues used up one per request. Empty means everything works.
    submit_faults: deque[Fault] = field(default_factory=deque)
    outcomes: deque[Partial | Failure] = field(default_factory=deque)

    # What happened, for tests to check.
    jobs: dict[str, Job] = field(default_factory=dict)
    charges: list[Charge] = field(default_factory=list)
    submit_requests: int = 0

    base_url: str = ""
    _keys: dict[str, tuple[str, str]] = field(default_factory=dict)
    _server: uvicorn.Server | None = None
    _thread: threading.Thread | None = None

    @property
    def credits_charged(self) -> Decimal:
        return sum((charge.credits for charge in self.charges), Decimal(0))

    def forget_idempotency_keys(self) -> None:
        """Simulate keys expiring. How long Sarvam really keeps them is unknown."""
        self._keys.clear()

    # --- server lifecycle ---

    def __enter__(self) -> "FakeSarvam":
        config = uvicorn.Config(self._app(), host="127.0.0.1", port=0, log_level="warning")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)
        self._thread.start()
        deadline = time.monotonic() + 10
        while not self._server.started:
            if not self._thread.is_alive() or time.monotonic() > deadline:
                raise RuntimeError("fake Sarvam server did not start")
            time.sleep(0.01)
        port = self._server.servers[0].sockets[0].getsockname()[1]
        self.base_url = f"http://127.0.0.1:{port}"
        return self

    def __exit__(self, *_: object) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=10)

    # --- API ---

    def _app(self) -> FastAPI:
        app = FastAPI()

        @app.middleware("http")
        async def check_key(request: Request, call_next):
            if request.headers.get("api-subscription-key") != API_KEY:
                return _error(401, "UNAUTHORIZED", "unauthenticated", retryable=False)
            return await call_next(request)

        @app.post("/doc-ai/v1/job/{operation}")
        async def submit(operation: str, request: Request) -> Response:
            return await self._submit(operation, request)

        @app.get("/doc-ai/v1/job/{job_id}/status")
        async def status(job_id: str) -> Response:
            return self._status(job_id)

        @app.get("/doc-ai/v1/job/{job_id}/results")
        async def results(job_id: str) -> Response:
            return self._results(job_id)

        return app

    async def _submit(self, operation: str, request: Request) -> Response:
        self.submit_requests += 1
        if operation not in ("parse", "extract"):
            return _error(404, "NOT_FOUND", "unknown operation", retryable=False)

        fault = self.submit_faults.popleft() if self.submit_faults else None
        if fault is Fault.RATE_LIMIT:
            response = _error(429, "RATE_LIMITED", "too many requests", retryable=True)
            response.headers["Retry-After"] = str(self.retry_after)
            return response
        if fault is Fault.UNAVAILABLE:
            return _error(503, "SERVICE_UNAVAILABLE", "try again later", retryable=True)

        async with request.form() as form:
            uploads = [value for value in form.getlist("file") if isinstance(value, UploadFile)]
            if len(uploads) != 1:
                return _error(400, "INVALID_REQUEST", "send exactly one file", retryable=False)
            content = await uploads[0].read()
            filename = uploads[0].filename or ""
            options = {name: value for name, value in form.items() if isinstance(value, str)}

        if operation == "extract" and not _is_object_schema(options.get("schema")):
            return _error(400, "INVALID_REQUEST", "schema is not valid", retryable=False)

        file_sha256 = hashlib.sha256(content).hexdigest()
        fingerprint = json.dumps([operation, filename, file_sha256, options], sort_keys=True)
        key = request.headers.get("idempotency-key")
        if key in self._keys:
            job_id, original = self._keys[key]
            if original != fingerprint:
                return _error(
                    409,
                    "IDEMPOTENCY_KEY_REUSED",
                    f"this idempotency key was already used for a different request (job {job_id})",
                    retryable=False,
                )
            body = _fixture("extract-replay.json")
            body |= {"job_id": job_id, "status": self._current_status(self.jobs[job_id])}
        else:
            job = self._create_job(operation, filename, content, file_sha256, options)
            if key:
                self._keys[key] = (job.id, fingerprint)
            body = _fixture("extract-submit.json")
            body |= {"job_id": job.id, "status": "pending", "run_id": str(uuid.uuid4())}

        if fault is Fault.UNAVAILABLE_AFTER_CREATE:
            return _error(503, "SERVICE_UNAVAILABLE", "try again later", retryable=True)
        if fault is Fault.HANG_AFTER_CREATE:
            await asyncio.sleep(self.hang_seconds)
        return JSONResponse(body, status_code=201)

    def _create_job(
        self, operation: str, filename: str, content: bytes, file_sha256: str, options: dict
    ) -> Job:
        page_count = _count_pages(content)
        failure, failed_pages = None, ()
        if page_count is None:
            error = _fixture("corrupt-status.json")["documents"][0]["error"]
            failure = Failure(**error)
        elif self.outcomes:
            outcome = self.outcomes.popleft()
            if isinstance(outcome, Failure):
                failure = outcome
            else:
                failed_pages = outcome.failed_pages
                pages = range(1, page_count + 1)
                if not failed_pages or not set(failed_pages) < set(pages):
                    raise ValueError(f"{outcome} does not fit a {page_count}-page document")

        job = Job(
            id=str(uuid.uuid4()),
            operation=operation,
            filename=filename,
            language=options.get("language", "indic"),
            page_count=page_count or 0,
            failed_pages=failed_pages,
            failure=failure,
            created_at=_now(),
        )
        self.jobs[job.id] = job
        if not failure:
            # Charged on creation, so a duplicate job shows up even if nobody polls it.
            pages = job.page_count - len(failed_pages)
            rate = _rate(operation, options)
            self.charges.append(Charge(job.id, file_sha256, pages, pages * rate))
        return job

    def _current_status(self, job: Job) -> str:
        if job.polls == 0:
            return "pending"
        return "running" if job.polls <= self.polls_until_done else job.final_status

    def _status(self, job_id: str) -> Response:
        job = self.jobs.get(job_id)
        if job is None:
            return _error(404, "NOT_FOUND", "job not found", retryable=False)
        job.polls += 1
        status = self._current_status(job)

        document = {"filename": job.filename, "status": status, "language": job.language}
        if status == "failed":
            document["error"] = {
                "code": job.failure.code,
                "message": job.failure.message,
                "retryable": job.failure.retryable,
            }
        body = _fixture("extract-status.json") | {
            "job_id": job.id,
            "status": status,
            "pipeline": "digitise" if job.operation == "parse" else "extract",
            "usage": job.usage(status),
            "documents": [document],
            "created_at": job.created_at,
            "updated_at": _now(),
        }
        return JSONResponse(body)

    def _results(self, job_id: str) -> Response:
        job = self.jobs.get(job_id)
        if job is None:
            return _error(404, "NOT_FOUND", "job not found", retryable=False)
        status = self._current_status(job)
        if status not in TERMINAL:
            message = "results are not ready"
            return _error(409, "RESULTS_NOT_READY", message, retryable=True, job_status=status)
        if status == "failed":
            # What the real API returns here is untested; the worker should not ask.
            return _error(409, "JOB_FAILED", "job failed", retryable=False, job_status=status)

        body = _fixture(f"{job.operation}-results.json")
        body |= {"job_id": job.id, "status": status}
        body["usage"] |= job.usage(status)
        document = body["documents"][0]
        document |= {
            "filename": job.filename,
            "page_count": job.page_count,
            "status": status,
            "partial": bool(job.failed_pages),
            "language": job.language,
        }
        if job.operation == "extract":
            body["result"]["supplier_gstin"] = VALID_GSTIN
            document["failed_pages"] = list(job.failed_pages)
        else:
            template = document["pages"][0]
            document["pages"] = [
                copy.deepcopy(template) | {"page_num": page}
                for page in range(1, job.page_count + 1)
                if page not in job.failed_pages
            ]
        # The real API gzips results even when the client does not ask for it.
        return Response(
            gzip.compress(json.dumps(body, ensure_ascii=False).encode()),
            media_type="application/json",
            headers={"Content-Encoding": "gzip"},
        )


def _fixture(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text())


def _error(http_status: int, code: str, message: str, *, retryable: bool, **extra) -> JSONResponse:
    body = {
        "status": http_status,
        "detail": f"{code}: {message}",
        "code": code,
        "message": message,
        "request_id": str(uuid.uuid4()),
        "retryable": retryable,
        **extra,
    }
    return JSONResponse(body, status_code=http_status)


def _is_object_schema(schema: str | None) -> bool:
    try:
        parsed = json.loads(schema or "")
    except json.JSONDecodeError:
        return False
    return (
        isinstance(parsed, dict)
        and parsed.get("type") == "object"
        and bool(parsed.get("properties"))
    )


def _count_pages(content: bytes) -> int | None:
    """Page count, or None if the PDF cannot be read."""
    try:
        return len(PdfReader(io.BytesIO(content), strict=True).pages) or None
    except Exception:  # pypdf raises many types on damaged input
        return None


def _rate(operation: str, options: dict) -> Decimal:
    if operation == "parse":
        return Decimal("0.50")
    return Decimal("2.50") if options.get("mode") == "advanced" else Decimal("1.00")


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
