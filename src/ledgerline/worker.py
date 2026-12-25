"""Takes tasks from the queue and runs each one through Sarvam.

The order of steps is what makes a crash safe:

1. Save the attempt, with its idempotency key and reserved cost.
2. Submit the job.
3. Save the job ID.
4. Poll until the job finishes.
5. Save the raw results to storage.
6. In one transaction, close the task and record the real cost.

Once all of a document's tasks are done, results.py combines and checks them.

After a crash, another worker claims the task and finds the open attempt. With a job
ID it goes on from step 4. Without one it repeats step 2 with the same key, which
returns the original job if there was one.
"""

import logging
import os
import random
import socket
import threading
import time
from dataclasses import dataclass, field
from datetime import timedelta
from decimal import Decimal
from io import BytesIO
from uuid import uuid4

import psycopg
from botocore.exceptions import BotoCoreError, ClientError
from pypdf import PdfWriter

from ledgerline import attempts, queue, rate_limit, results, sarvam
from ledgerline.attempts import Attempt, BudgetReached
from ledgerline.queue import Task
from ledgerline.sarvam import JobRequest, JobStatus, SarvamClient
from ledgerline.storage import ObjectStore

NOW = timedelta(0)

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class WorkerConfig:
    budget_cap: Decimal  # credits, over everything ever spent
    language: str = "hi-IN"
    lease: timedelta = timedelta(minutes=5)  # longer than any single step
    max_attempts: int = 5
    retry_delay: timedelta = timedelta(seconds=30)  # doubles on every try
    max_retry_delay: timedelta = timedelta(minutes=10)
    wait_delay: timedelta = timedelta(seconds=30)  # rate limit, budget, storage down
    poll_first: float = 5  # seconds
    poll_max: float = 30
    poll_give_up: float = 2 * 60 * 60
    idle: float = 2
    per_minute: dict[str, float] = field(default_factory=lambda: {"parse": 200, "extract": 30})


class _Stopping(Exception):
    """The worker was asked to stop in the middle of a task."""


class _GiveUp(Exception):
    def __init__(self, reason: str, pages_billed: int | None = None):
        super().__init__(reason)
        self.pages_billed = pages_billed  # None: unknown, so assume every page was


class Worker:
    def __init__(
        self,
        conn: psycopg.Connection,  # must be in autocommit mode
        client: SarvamClient,
        store: ObjectStore,
        config: WorkerConfig,
        stop: threading.Event | None = None,
    ):
        self.id = f"{socket.gethostname()}-{os.getpid()}-{uuid4().hex[:6]}"
        self._conn = conn
        self._client = client
        self._store = store
        self._config = config
        self._stop = stop or threading.Event()

    def run(self) -> None:
        """Work until asked to stop. Raises AccountBlocked if Sarvam refuses the account."""
        while not self._stop.is_set():
            if not self.run_once():
                self._stop.wait(self._config.idle)

    def run_once(self) -> bool:
        """Handle one task. False means there is nothing to do right now."""
        task = queue.claim(self._conn, self.id, self._config.lease)
        if task is None:
            results.finish_ready(self._conn, self._store)
            return False
        try:
            worked = self._handle(task)
        except queue.LeaseLost:
            self._log(task, "lost the lease; leaving the task to its new owner")
            return True
        results.finish_ready(self._conn, self._store)
        return worked

    # --- what to do when something goes wrong ---

    def _handle(self, task: Task) -> bool:
        wait = self._config.wait_delay
        try:
            # Only a task whose workers keep dying gets here: _retry stops at the limit.
            if task.attempts > self._config.max_attempts:
                raise _GiveUp(self._crash_reason(task))
            self._process(task)
        except _Stopping:
            self._put_back(task, "worker is stopping", NOW)
        except sarvam.AccountBlocked as error:
            self._put_back(task, f"account blocked: {error}", NOW)
            raise
        except BudgetReached as error:
            self._put_back(task, f"budget cap reached: {error}", wait)
            return False
        except sarvam.RateLimited as error:
            if error.retry_after is not None:
                wait = timedelta(seconds=error.retry_after)
            limited = sarvam.OPERATIONS[task.operation].path
            rate_limit.pause(self._conn, task.provider, limited, wait)
            self._put_back(task, str(error), wait)
        except sarvam.TryAgain as error:
            self._retry(task, str(error))
        except sarvam.RequestRejected as error:
            self._give_up(task, str(error))
        except _GiveUp as error:
            self._give_up(task, str(error), error.pages_billed)
        except (BotoCoreError, ClientError) as error:
            self._put_back(task, f"storage problem: {error}", wait)
        except (psycopg.Error, queue.LeaseLost):
            raise
        except Exception as error:
            log.exception("unexpected error in task %s", task.id)
            self._retry(task, f"{type(error).__name__}: {error}")
        return True

    def _crash_reason(self, task: Task) -> str:
        reason = f"claimed {task.attempts} times without finishing"
        attempt = attempts.find_open(self._conn, task)
        if attempt and attempt.provider_job_id:
            reason += f" (job {attempt.provider_job_id} may still have results)"
        return reason

    def _put_back(self, task: Task, reason: str, delay: timedelta) -> None:
        """Return the task without using up one of its tries: it did nothing wrong."""
        queue.release(self._conn, task, delay, count_attempt=False)
        self._log(task, f"put back: {reason}")

    def _retry(self, task: Task, reason: str) -> None:
        if task.attempts >= self._config.max_attempts:
            self._give_up(task, f"gave up after {task.attempts} tries: {reason}")
            return
        queue.release(self._conn, task, self._backoff(task))
        self._log(task, f"will retry: {reason}")

    def _give_up(self, task: Task, reason: str, pages_billed: int | None = None) -> None:
        if pages_billed is None:
            pages_billed = _page_count(task)
        with self._conn.transaction():
            queue.finish(self._conn, task, "FAILED")
            if attempt := attempts.find_open(self._conn, task):
                cost = pages_billed * _price(task)
                attempts.close(
                    self._conn,
                    attempt,
                    "FAILED",
                    pages_billed=pages_billed,
                    cost=cost,
                    error=reason,
                )
            self._fail_document(task, reason)
        self._log(task, f"failed: {reason}")

    def _fail_document(self, task: Task, reason: str) -> None:
        self._conn.execute(
            "UPDATE document SET status = 'FAILED', error = %s "
            "WHERE id = %s AND status <> 'REJECTED'",
            (f"pages {task.page_from}-{task.page_to}: {reason}", task.document_id),
        )

    def _backoff(self, task: Task) -> timedelta:
        delay = self._config.retry_delay * 2 ** (task.attempts - 1)
        return min(delay, self._config.max_retry_delay) * random.uniform(0.5, 1)

    # --- the steps of one task ---

    def _process(self, task: Task) -> None:
        attempt = attempts.find_open(self._conn, task)
        job_id = attempt.provider_job_id if attempt else None
        if job_id is None:
            attempt, job_id = self._submit(task, attempt)

        queue.set_progress(self._conn, task, "POLLING")
        status, output = self._wait_for_job(task, job_id)
        if output is None:
            self._job_failed(task, attempt, status)
        else:
            self._save(task, attempt, status, output)

    def _submit(self, task: Task, attempt: Attempt | None) -> tuple[Attempt, str]:
        request = self._build_request(task)
        if attempt is None:
            estimate = _page_count(task) * _price(task)
            with self._conn.transaction():
                queue.renew(self._conn, task, self._config.lease)
                attempt = attempts.reserve(
                    self._conn, task, request.hash, estimate, self._config.budget_cap
                )
        elif attempt.request_hash != request.hash:
            # The saved key only finds the original job for an identical request.
            raise _GiveUp("the request changed after it was first sent")

        limit = self._config.per_minute[request.path]
        self._sleep(task, rate_limit.book_slot(self._conn, task.provider, request.path, limit))
        queue.renew(self._conn, task, self._config.lease)
        try:
            job_id = self._client.submit(request, attempt.idempotency_key)
        except sarvam.RequestRejected as error:
            job_exists = error.code == "IDEMPOTENCY_KEY_REUSED"
            raise _GiveUp(str(error), pages_billed=None if job_exists else 0) from error

        with self._conn.transaction():
            queue.set_progress(self._conn, task, "SUBMITTED")
            attempts.mark_submitted(self._conn, attempt, job_id)
            self._conn.execute(
                "UPDATE document SET status = 'PROCESSING' WHERE id = %s AND status = 'RECEIVED'",
                (task.document_id,),
            )
        self._log(task, f"submitted as job {job_id}")
        return attempt, job_id

    def _build_request(self, task: Task) -> JobRequest:
        doc_type, file_uri, page_count = self._conn.execute(
            "SELECT doc_type, file_uri, page_count FROM document WHERE id = %s",
            (task.document_id,),
        ).fetchone()
        schema = None
        if sarvam.OPERATIONS[task.operation].needs_schema:
            schema = (sarvam.SCHEMAS / f"{doc_type}-{task.schema_version}.json").read_text()
        return JobRequest(
            operation=task.operation,
            filename=f"pages-{task.page_from}-{task.page_to}.pdf",
            content=self._pages(task, file_uri, page_count),
            language=self._config.language,
            schema=schema,
        )

    def _pages(self, task: Task, file_uri: str, page_count: int | None) -> bytes:
        """The task's pages as a PDF. Always the same bytes, as a resend must be identical."""
        if (task.page_from, task.page_to) == (1, page_count):
            return self._load(file_uri)
        # Cut once and keep the result: another pypdf version could write other bytes.
        key = f"chunks/{task.document_id}/{task.page_from}-{task.page_to}.pdf"
        saved = self._store.find(key)
        if saved is not None:
            return saved
        original = self._load(file_uri)
        try:
            content = _cut(original, task.page_from, task.page_to)
        except Exception as error:  # pypdf raises many types on damaged input
            raise _GiveUp(f"cannot cut the PDF: {error}", pages_billed=0) from error
        self._store.put(key, content, "application/pdf")
        return content

    def _load(self, uri: str) -> bytes:
        try:
            return self._store.get(uri)
        except ClientError as error:
            if error.response["Error"]["Code"] == "NoSuchKey":
                raise _GiveUp(f"{uri} is missing from storage") from error
            raise

    def _wait_for_job(self, task: Task, job_id: str) -> tuple[JobStatus, bytes | None]:
        """Poll until the job ends. The results are None if it failed."""
        deadline = time.monotonic() + self._config.poll_give_up
        interval = self._config.poll_first
        while True:
            queue.renew(self._conn, task, self._config.lease)
            pause = interval
            try:
                status = self._client.status(job_id)
                if status.failed:
                    return status, None
                if status.finished:
                    return status, self._client.results(job_id)
                problem = f"still {status.state}"
            except sarvam.TryAgain as error:  # the job is safe, so just ask again
                problem = str(error)
                pause = max(interval, error.retry_after or 0)
                self._log(task, f"polling job {job_id}: {error}")
            if time.monotonic() > deadline:
                raise _GiveUp(f"job {job_id} gave no result in time: {problem}")
            self._sleep(task, pause)
            interval = min(interval * 1.5, self._config.poll_max)

    def _job_failed(self, task: Task, attempt: Attempt, status: JobStatus) -> None:
        reason = status.error or f"job {status.state}"
        if not status.retryable:
            raise _GiveUp(reason, status.pages_succeeded)
        self._try_new_job(task, attempt, reason, status.pages_succeeded)

    def _try_new_job(
        self,
        task: Task,
        attempt: Attempt,
        reason: str,
        pages: int,
        raw_output_uri: str | None = None,
    ) -> None:
        if task.attempts >= self._config.max_attempts:
            raise _GiveUp(f"gave up after {task.attempts} tries: {reason}", pages)
        # Close this attempt, so the next try is a new job with a new key.
        with self._conn.transaction():
            queue.release(self._conn, task, self._backoff(task))
            attempts.close(
                self._conn,
                attempt,
                "FAILED",
                pages_billed=pages,
                cost=pages * _price(task),
                raw_output_uri=raw_output_uri,
                error=reason,
            )
        self._log(task, f"job failed, will try a new one: {reason}")

    def _save(self, task: Task, attempt: Attempt, status: JobStatus, output: bytes) -> None:
        uri = self._store.save_raw_output(attempt.id, output)
        partial = status.state == "partially_completed"
        missing = sarvam.failed_pages(task.operation, output, _page_count(task)) if partial else []
        if len(missing) == _page_count(task):
            if not status.pages_succeeded:  # nothing to keep, so run the whole task again
                self._try_new_job(task, attempt, "every page failed", 0, uri)
                return
            missing = []  # contradicts the page count, so the list cannot be trusted
        lost = partial and not missing  # pages failed, but the results do not say which
        reason = "some pages failed, but Sarvam did not say which" if lost else None
        pages = status.pages_succeeded or (0 if partial else _page_count(task))

        with self._conn.transaction():
            queue.finish(self._conn, task, "FAILED" if lost else "DONE")
            attempts.close(
                self._conn,
                attempt,
                "PARTIAL" if partial else "COMPLETED",
                pages_billed=pages,
                cost=pages * _price(task),
                raw_output_uri=uri,
                error=reason,
            )
            for first, last in _ranges(missing):
                queue.add_child(
                    self._conn, task, task.page_from + first - 1, task.page_from + last - 1
                )
            if lost:
                self._fail_document(task, reason)
        self._log(task, f"finished, {pages} pages billed, failed pages: {missing or reason}")

    # --- helpers ---

    def _sleep(self, task: Task, seconds: float) -> None:
        """Wait, renewing the lease often enough that a long wait cannot lose the task."""
        deadline = time.monotonic() + seconds
        step = self._config.lease.total_seconds() / 3
        while True:
            left = max(deadline - time.monotonic(), 0)
            if self._stop.wait(min(left, step)):
                raise _Stopping
            if left <= step:
                return
            queue.renew(self._conn, task, self._config.lease)

    def _log(self, task: Task, message: str) -> None:
        log.info("document=%s task=%s worker=%s %s", task.document_id, task.id, self.id, message)


def _page_count(task: Task) -> int:
    return task.page_to - task.page_from + 1


def _price(task: Task) -> Decimal:
    return sarvam.OPERATIONS[task.operation].price_per_page


def _cut(content: bytes, first: int, last: int) -> bytes:
    writer = PdfWriter()
    writer.append(BytesIO(content), pages=(first - 1, last))
    if len(writer.pages) != last - first + 1:
        raise ValueError(f"the PDF has no pages {first}-{last}")
    output = BytesIO()
    writer.write(output)
    return output.getvalue()


def _ranges(pages: list[int]) -> list[tuple[int, int]]:
    """[2, 3, 7] becomes [(2, 3), (7, 7)]."""
    ranges: list[tuple[int, int]] = []
    for page in sorted(pages):
        if ranges and page == ranges[-1][1] + 1:
            ranges[-1] = (ranges[-1][0], page)
        else:
            ranges.append((page, page))
    return ranges
