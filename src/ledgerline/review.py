"""The review queue: a person checks what the validator flagged.

The extracted result is never changed. Corrections are saved on review items, so the
original can still be scored against them later.
"""

import copy
import json
import re
from dataclasses import dataclass
from datetime import date, datetime
from uuid import UUID

from psycopg import Connection
from psycopg.rows import class_row, dict_row
from psycopg.types.json import Jsonb

from ledgerline import duplicates, sarvam, validate

_ITEM_FIELD = re.compile(r"line_items\[(\d+)\]\.(\w+)")


class NothingToReview(Exception):
    """The message is safe to show the reviewer."""


class InvalidCorrection(ValueError):
    """The message is safe to show the reviewer."""


@dataclass(frozen=True)
class Pending:
    document_id: UUID
    operation: str
    schema_version: str
    created_at: datetime
    open_items: int


def queue(conn: Connection, limit: int = 50) -> list[Pending]:
    """Results waiting for a person, oldest first."""
    with conn.cursor(row_factory=class_row(Pending)) as cur:
        return cur.execute(
            """
            SELECT r.document_id, r.operation, r.schema_version, r.created_at,
                   count(*) AS open_items
            FROM extraction_result r JOIN review_item i ON i.extraction_result_id = r.id
            WHERE i.resolved_at IS NULL
            GROUP BY r.id ORDER BY r.created_at, r.id LIMIT %s
            """,
            (limit,),
        ).fetchall()


def approve(
    conn: Connection,
    document_id: UUID,
    reviewer: str,
    corrections: dict[str, object],
    *,
    operation: str = "extract_basic",
    schema_version: str = "v1",
    accept_anyway: bool = False,
) -> None:
    """Apply a reviewer's corrections and close every open item of one result.

    Fields that are flagged but not corrected are confirmed as they are. The corrected
    invoice must pass the checks, unless accept_anyway says the paper itself is wrong.
    """
    if not reviewer.strip():
        raise InvalidCorrection("give the reviewer's name")
    with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        # Locked, so two reviewers cannot both approve it.
        cur.execute("SELECT FROM document WHERE id = %s FOR UPDATE", (document_id,))
        row = cur.execute(
            """
            SELECT r.id, r.result_json, d.doc_type
            FROM extraction_result r JOIN document d ON d.id = r.document_id
            WHERE r.document_id = %s AND r.operation = %s AND r.schema_version = %s
              AND EXISTS (SELECT FROM review_item i
                          WHERE i.extraction_result_id = r.id AND i.resolved_at IS NULL)
            """,
            (document_id, operation, schema_version),
        ).fetchone()
        if row is None:
            raise NothingToReview("this document has nothing waiting for review")

        fields = _schema(row["doc_type"], schema_version)
        for name, value in corrections.items():
            _check_correction(fields, row["result_json"], name, value)
        corrected = apply(row["result_json"], corrections)
        # No confidence scores: a person has now looked.
        issues = validate.check_invoice(corrected, {}, date.today())
        # A correction can turn an invoice into a copy of another. One that was already
        # flagged as a copy is the reviewer's decision.
        flagged = cur.execute(
            """
            SELECT FROM review_item WHERE extraction_result_id = %s AND reason LIKE 'same %%'
            """,
            (row["id"],),
        ).fetchone()
        if flagged is None:
            issues += duplicates.check(conn, document_id, corrected, row["id"])
        if issues and not accept_anyway:
            problems = "; ".join(f"{issue.field} {issue.reason}" for issue in issues)
            raise InvalidCorrection(f"still failing: {problems}")

        for name, value in corrections.items():
            updated = cur.execute(
                """
                UPDATE review_item
                SET resolved_value = %s, resolved_by = %s, resolved_at = now()
                WHERE extraction_result_id = %s AND field = %s AND resolved_at IS NULL
                """,
                (Jsonb(value), reviewer, row["id"], name),
            )
            if not updated.rowcount:  # the reviewer fixed something that was not flagged
                cur.execute(
                    """
                    INSERT INTO review_item (document_id, extraction_result_id, field, reason,
                                             resolved_value, resolved_by, resolved_at)
                    VALUES (%s, %s, %s, 'corrected by reviewer', %s, %s, now())
                    """,
                    (document_id, row["id"], name, Jsonb(value), reviewer),
                )
        cur.execute(
            """
            UPDATE review_item SET resolved_by = %s, resolved_at = now()
            WHERE extraction_result_id = %s AND resolved_at IS NULL
            """,
            (reviewer, row["id"]),
        )
        cur.execute(
            "UPDATE extraction_result SET validation_status = 'PASSED' WHERE id = %s",
            (row["id"],),
        )
        cur.execute(
            """
            UPDATE document SET status = 'ACCEPTED'
            WHERE id = %(id)s AND status = 'NEEDS_REVIEW' AND NOT EXISTS (
                SELECT FROM review_item WHERE document_id = %(id)s AND resolved_at IS NULL)
            """,
            {"id": document_id},
        )


def reject(conn: Connection, document_id: UUID, reviewer: str, reason: str) -> None:
    """Turn down a whole document that is waiting for review."""
    if not reviewer.strip() or not reason.strip():
        raise InvalidCorrection("give the reviewer's name and a reason")
    with conn.transaction():
        rejected = conn.execute(
            """
            UPDATE document SET status = 'REJECTED', rejected_by = %s, rejection_reason = %s
            WHERE id = %s AND status = 'NEEDS_REVIEW'
            """,
            (reviewer, reason, document_id),
        )
        if not rejected.rowcount:
            raise NothingToReview("only a document waiting for review can be rejected")
        conn.execute(
            """
            UPDATE review_item SET resolved_by = %s, resolved_at = now()
            WHERE document_id = %s AND resolved_at IS NULL
            """,
            (reviewer, document_id),
        )
        # Do not pay for work not yet started. A task with a job under way is left
        # to finish, so that its cost is recorded.
        conn.execute(
            """
            UPDATE chunk_task t SET status = 'FAILED'
            WHERE document_id = %s AND status = 'PENDING' AND NOT EXISTS (
                SELECT FROM provider_attempt a
                WHERE a.chunk_task_id = t.id AND a.state IN ('SUBMITTING', 'SUBMITTED'))
            """,
            (document_id,),
        )


def apply(result: dict, corrections: dict[str, object]) -> dict:
    """The result with the corrections made. The original is left alone."""
    corrected = copy.deepcopy(result)
    # Whole fields first, so that a new list of items can then be corrected too.
    for name in sorted(corrections, key=lambda name: bool(_ITEM_FIELD.fullmatch(name))):
        if match := _ITEM_FIELD.fullmatch(name):
            corrected["line_items"][int(match[1])][match[2]] = corrections[name]
        else:
            corrected[name] = copy.deepcopy(corrections[name])
    return corrected


def _schema(doc_type: str, version: str) -> dict:
    path = sarvam.SCHEMAS / f"{doc_type}-{version}.json"
    return json.loads(path.read_text())["properties"]


def _check_correction(fields: dict, result: dict, name: str, value: object) -> None:
    item_fields = fields["line_items"]["items"]["properties"]
    if match := _ITEM_FIELD.fullmatch(name):
        index, key = int(match[1]), match[2]
        if key not in item_fields or index >= len(result.get("line_items") or []):
            raise InvalidCorrection(f"there is no field {name}")
        _check_type(item_fields[key]["type"], name, value)
    elif name == "line_items":
        if not isinstance(value, list):
            raise InvalidCorrection("line_items must be a list")
        for item in value:
            if not isinstance(item, dict) or not set(item) <= set(item_fields):
                raise InvalidCorrection(f"each line item may only have: {', '.join(item_fields)}")
            for key, entry in item.items():
                _check_type(item_fields[key]["type"], f"line_items.{key}", entry)
    elif name in fields:
        _check_type(fields[name]["type"], name, value)
    else:
        raise InvalidCorrection(f"there is no field {name}")


def _check_type(kind: str, name: str, value: object) -> None:
    if kind == "number":
        valid = isinstance(value, int | float) and not isinstance(value, bool)
    else:
        valid = isinstance(value, str)
    if not valid:
        raise InvalidCorrection(f"{name} must be a {kind}")
