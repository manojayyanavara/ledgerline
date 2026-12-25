"""Combines a document's finished jobs into one result, and checks it.

This works from the database and storage alone, so it can run at any time: a
document whose worker crashed after its last job is picked up by the next one.
It costs nothing, as it only reads results that were already paid for.
"""

import json
import logging
from dataclasses import dataclass
from datetime import date
from uuid import UUID

from psycopg import Connection
from psycopg.types.json import Jsonb

from ledgerline import duplicates, sarvam, validate
from ledgerline.storage import ObjectStore
from ledgerline.validate import AMOUNTS, Issue

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Chunk:
    """The saved output of one job."""

    first_page: int  # the document page that the job's page 1 was
    body: dict


# Every task is done, and nothing has been combined from them yet.
_READY = """
    SELECT t.document_id, t.provider, t.operation, t.schema_version
    FROM chunk_task t JOIN document d ON d.id = t.document_id
    WHERE d.status NOT IN ('FAILED', 'REJECTED') AND NOT EXISTS (
        SELECT FROM extraction_result r
        WHERE r.document_id = t.document_id AND r.provider = t.provider
          AND r.operation = t.operation AND r.schema_version = t.schema_version)
    GROUP BY 1, 2, 3, 4
    HAVING bool_and(t.status = 'DONE')
"""


def finish_ready(conn: Connection, store: ObjectStore) -> None:
    """Combine and check every document whose jobs have all finished."""
    for document_id, provider, operation, version in conn.execute(_READY).fetchall():
        try:
            _finish(conn, store, document_id, provider, operation, version)
        except Exception:  # must not stop the worker; it is tried again later
            log.exception("could not combine the results of document=%s", document_id)


def _finish(
    conn: Connection,
    store: ObjectStore,
    document_id: UUID,
    provider: str,
    operation: str,
    version: str,
) -> None:
    group = (document_id, provider, operation, version)
    with conn.transaction():
        # One worker per document; the others skip it.
        locked = conn.execute(
            "SELECT id FROM document WHERE id = %s FOR UPDATE SKIP LOCKED", (document_id,)
        ).fetchone()
        done = conn.execute(
            """
            SELECT FROM extraction_result WHERE document_id = %s AND provider = %s
            AND operation = %s AND schema_version = %s
            """,
            group,
        ).fetchone()
        if not locked or done:
            return

        rows = conn.execute(
            """
            SELECT t.page_from, a.raw_output_uri
            FROM chunk_task t JOIN provider_attempt a ON a.chunk_task_id = t.id
            WHERE t.document_id = %s AND t.provider = %s AND t.operation = %s
              AND t.schema_version = %s AND a.state IN ('COMPLETED', 'PARTIAL')
            ORDER BY t.page_from
            """,
            group,
        ).fetchall()
        chunks = [Chunk(first, json.loads(store.get(uri))) for first, uri in rows]

        if sarvam.OPERATIONS[operation].needs_schema:
            result, confidence, issues = merge_fields(chunks)
            issues += validate.check_invoice(result, confidence, date.today())
            issues += duplicates.check(conn, document_id, result)
        else:  # parsed text has no fields to check
            result, confidence, issues = merge_pages(chunks), {}, []
        _save(conn, group, result, confidence, issues)


def _save(
    conn: Connection, group: tuple, result: dict, confidence: dict, issues: list[Issue]
) -> None:
    document_id = group[0]
    status = "NEEDS_REVIEW" if issues else "PASSED"
    result_id = conn.execute(
        """
        INSERT INTO extraction_result (document_id, provider, operation, schema_version,
                                       result_json, confidence_json, validation_status)
        VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id
        """,
        (*group, Jsonb(result), Jsonb(confidence), status),
    ).fetchone()[0]
    for issue in issues:
        conn.execute(
            """
            INSERT INTO review_item (document_id, extraction_result_id, field, reason)
            VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING
            """,
            (document_id, result_id, issue.field, issue.reason),
        )
    conn.execute(
        """
        UPDATE document SET status = CASE WHEN EXISTS (
            SELECT FROM review_item WHERE document_id = %(id)s AND resolved_at IS NULL
        ) THEN 'NEEDS_REVIEW' ELSE 'ACCEPTED' END
        WHERE id = %(id)s AND status <> 'REJECTED'
        """,
        {"id": document_id},
    )
    log.info("document=%s result %s, %s issues", document_id, status, len(issues))


def merge_fields(chunks: list[Chunk]) -> tuple[dict, dict, list[Issue]]:
    """One invoice from the fields of each chunk, with any disagreements.

    Heading fields come from the first chunk that has them, amounts from the last,
    as totals are printed at the end. Line items are kept in page order.
    """
    found: dict[str, list[tuple[object, dict]]] = {}
    items: list[tuple[int, dict, dict]] = []
    for chunk in chunks:
        notes = chunk.body.get("annotations") or {}
        for name, value in chunk.body["result"].items():
            if name != "line_items":
                detail = _detail(notes.get(name), chunk.first_page)
                found.setdefault(name, []).append((value, detail))
                continue
            item_notes = notes.get(name) or []
            for index, item in enumerate(value or []):
                note = item_notes[index] if index < len(item_notes) else {}
                details = {key: _detail(n, chunk.first_page) for key, n in note.items()}
                pages = [d["page"] for d in details.values() if d["page"]]
                items.append((min(pages, default=chunk.first_page), item, details))

    result, confidence, issues = {}, {}, []
    for name, values in found.items():
        amount = name in AMOUNTS
        # A chunk without the field says "" or, for an amount, often 0.
        real = [v for v in values if v[0] not in (None, "") and not (amount and v[0] == 0)]
        if len({str(value) for value, _ in real}) > 1:
            issues.append(Issue(name, "differs between parts of the document"))
        if real:
            result[name], confidence[name] = real[-1 if amount else 0]
        else:
            result[name], confidence[name] = values[-1]
    # By page, as a resent page belongs before the pages that worked first time.
    items.sort(key=lambda entry: entry[0])
    result["line_items"] = [item for _, item, _ in items]
    confidence["line_items"] = [details for _, _, details in items]
    return result, confidence, issues


def merge_pages(chunks: list[Chunk]) -> dict:
    """The pages of parsed chunks, numbered as in the document."""
    pages = [
        page | {"page_num": page["page_num"] + chunk.first_page - 1}
        for chunk in chunks
        for page in chunk.body["documents"][0]["pages"]
        if page.get("status") == "completed"
    ]
    return {"pages": sorted(pages, key=lambda page: page["page_num"])}


def _detail(note: dict | None, first_page: int) -> dict:
    note = note or {}
    sources = note.get("sources") or [{}]
    page = sources[0].get("page_num")
    return {
        "confidence": note.get("confidence"),
        "page": page + first_page - 1 if page else None,
    }
