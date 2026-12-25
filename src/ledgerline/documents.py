"""Taking in documents: check the file, store it once, and queue its pages.

The API and any other front end call these functions; they hold all the rules.
"""

import hashlib
from dataclasses import dataclass
from decimal import Decimal
from io import BytesIO
from uuid import UUID

from psycopg import Connection
from psycopg.rows import dict_row
from pypdf import PdfReader

from ledgerline import review, sarvam
from ledgerline.storage import ObjectStore

PROVIDER = "sarvam"
DOC_TYPE = "invoice"


class InvalidUpload(ValueError):
    """The upload cannot be processed. The message is safe to show the uploader."""


@dataclass(frozen=True)
class Ingested:
    document_id: UUID
    created: bool  # False if this file was uploaded before
    tasks_added: int


def ingest(
    conn: Connection,
    store: ObjectStore,
    content: bytes,
    *,
    operation: str = "extract_basic",
    schema_version: str = "v1",
    chunk_pages: int = 20,
) -> Ingested:
    """Add a PDF and queue it for processing.

    The same file is only ever one document. Uploading it again adds no tasks, unless
    it asks for an operation or schema version that the file has not had yet.
    """
    _check_request(operation, schema_version, chunk_pages)
    page_count = count_pages(content)
    sha256 = hashlib.sha256(content).hexdigest()
    # Stored before the row, so a row never points at a missing file. The name
    # depends only on the content, so a repeat upload replaces the same file.
    uri = store.put(f"documents/{sha256}.pdf", content, "application/pdf")

    with conn.transaction():
        inserted = conn.execute(
            """
            INSERT INTO document (sha256, file_uri, page_count) VALUES (%s, %s, %s)
            ON CONFLICT (sha256) DO NOTHING
            """,
            (sha256, uri, page_count),
        )
        created = inserted.rowcount == 1
        # Locked, so two uploads of one file cannot both plan it.
        document_id, status = conn.execute(
            "SELECT id, status FROM document WHERE sha256 = %s FOR UPDATE", (sha256,)
        ).fetchone()
        added = 0
        if status != "REJECTED":  # a rejected file is not worth paying for again
            added = _plan(conn, document_id, page_count, operation, schema_version, chunk_pages)
    return Ingested(document_id, created, added)


def count_pages(content: bytes) -> int:
    try:
        reader = PdfReader(BytesIO(content))
        encrypted = reader.is_encrypted
        pages = 0 if encrypted else len(reader.pages)
    except Exception as error:  # pypdf raises many types on damaged input
        raise InvalidUpload("the file is not a readable PDF") from error
    if encrypted:
        raise InvalidUpload("the PDF is password-protected")
    if pages == 0:
        raise InvalidUpload("the PDF has no pages")
    return pages


def page_ranges(page_count: int, chunk_pages: int) -> list[tuple[int, int]]:
    """45 pages in chunks of 20 becomes [(1, 20), (21, 40), (41, 45)]."""
    return [
        (first, min(first + chunk_pages - 1, page_count))
        for first in range(1, page_count + 1, chunk_pages)
    ]


def _check_request(operation: str, schema_version: str, chunk_pages: int) -> None:
    # Checked now, so that a typo never reaches the queue.
    if operation not in sarvam.OPERATIONS:
        known = ", ".join(sarvam.OPERATIONS)
        raise InvalidUpload(f"unknown operation {operation!r}; use one of: {known}")
    info = sarvam.OPERATIONS[operation]
    if info.needs_schema and schema_version not in sarvam.schema_versions(DOC_TYPE):
        raise InvalidUpload(f"unknown schema version {schema_version!r}")
    if not 1 <= chunk_pages <= info.max_pages:
        raise ValueError(f"chunk_pages must be 1 to {info.max_pages} for {operation}")


def _plan(
    conn: Connection,
    document_id: UUID,
    page_count: int,
    operation: str,
    schema_version: str,
    chunk_pages: int,
) -> int:
    """Queue the document's pages, unless that was already done. Returns tasks added."""
    planned = conn.execute(
        """
        SELECT EXISTS (SELECT FROM chunk_task WHERE document_id = %s AND provider = %s
                       AND operation = %s AND schema_version = %s)
        """,
        (document_id, PROVIDER, operation, schema_version),
    ).fetchone()[0]
    if planned:  # even if the chunk size has changed since
        return 0
    ranges = page_ranges(page_count, chunk_pages)
    for first, last in ranges:
        conn.execute(
            """
            INSERT INTO chunk_task (document_id, provider, operation, schema_version,
                                    page_from, page_to)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (document_id, PROVIDER, operation, schema_version, first, last),
        )
    return len(ranges)


@dataclass(frozen=True)
class TaskSummary:
    page_from: int
    page_to: int
    operation: str
    schema_version: str
    status: str
    attempts: int


@dataclass(frozen=True)
class ReviewItem:
    field: str
    reason: str


@dataclass(frozen=True)
class Result:
    operation: str
    schema_version: str
    validation_status: str
    data: dict  # as extracted
    confidence: dict
    corrected_data: dict  # with any corrections from review
    reviewed_by: str | None
    open_reviews: list[ReviewItem]


@dataclass(frozen=True)
class DocumentSummary:
    id: UUID
    status: str
    error: str | None
    rejected_by: str | None
    rejection_reason: str | None
    page_count: int
    cost_credits: Decimal  # finished jobs only
    tasks: list[TaskSummary]
    results: list[Result]  # once every task of an operation is done


def _result(row: dict, items: list[dict]) -> Result:
    result_id = row.pop("id")
    own = [item for item in items if item["extraction_result_id"] == result_id]
    corrections = {
        item["field"]: item["resolved_value"] for item in own if item["resolved_value"] is not None
    }
    reviewers = [item["resolved_by"] for item in own if item["resolved_at"]]
    return Result(
        **row,
        corrected_data=review.apply(row["data"], corrections),
        reviewed_by=reviewers[-1] if reviewers else None,
        open_reviews=[
            ReviewItem(item["field"], item["reason"]) for item in own if not item["resolved_at"]
        ],
    )


def file_of(conn: Connection, store: ObjectStore, document_id: UUID) -> bytes | None:
    """The uploaded file, or None if there is no such document."""
    row = conn.execute("SELECT file_uri FROM document WHERE id = %s", (document_id,)).fetchone()
    return store.get(row[0]) if row else None


def get(conn: Connection, document_id: UUID) -> DocumentSummary | None:
    with conn.cursor(row_factory=dict_row) as cur:
        document = cur.execute(
            """
            SELECT id, status, error, rejected_by, rejection_reason, page_count
            FROM document WHERE id = %s
            """,
            (document_id,),
        ).fetchone()
        if document is None:
            return None
        tasks = cur.execute(
            """
            SELECT page_from, page_to, operation, schema_version, status, attempts
            FROM chunk_task WHERE document_id = %s ORDER BY id
            """,
            (document_id,),
        ).fetchall()
        cost = cur.execute(
            """
            SELECT coalesce(sum(a.cost_credits), 0) AS cost
            FROM provider_attempt a JOIN chunk_task t ON t.id = a.chunk_task_id
            WHERE t.document_id = %s
            """,
            (document_id,),
        ).fetchone()["cost"]
        rows = cur.execute(
            """
            SELECT id, operation, schema_version, validation_status, result_json AS data,
                   confidence_json AS confidence
            FROM extraction_result WHERE document_id = %s ORDER BY id
            """,
            (document_id,),
        ).fetchall()
        items = cur.execute(
            """
            SELECT extraction_result_id, field, reason, resolved_by, resolved_value, resolved_at
            FROM review_item WHERE document_id = %s ORDER BY id
            """,
            (document_id,),
        ).fetchall()
    results = [_result(row, items) for row in rows]
    return DocumentSummary(
        **document,
        cost_credits=cost,
        tasks=[TaskSummary(**t) for t in tasks],
        results=results,
    )
