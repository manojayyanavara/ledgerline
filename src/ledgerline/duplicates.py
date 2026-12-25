"""The same invoice sent in as two different files, such as a scan and a photo.

Identical files are already one document. This compares what was read from them.
"""

from uuid import UUID

from psycopg import Connection

from ledgerline.validate import Issue

LOCK_ID = 7_204_513  # arbitrary; so two copies finishing together cannot both pass


def check(
    conn: Connection, document_id: UUID, data: dict, before: int | None = None
) -> list[Issue]:
    """Flag an invoice whose supplier, number and total match an earlier document.

    Call inside a transaction. `before` is the id of the result being looked at, so
    that only results saved ahead of it count as earlier.
    """
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_ID,))
    if not _text(data.get("invoice_number")) or data.get("grand_total") in (None, ""):
        return []
    # Other documents as they stand after review.
    others = conn.execute(
        """
        SELECT r.document_id, r.result_json || coalesce(
            (SELECT jsonb_object_agg(i.field, i.resolved_value) FROM review_item i
             WHERE i.extraction_result_id = r.id AND i.resolved_value IS NOT NULL), '{}')
        FROM extraction_result r JOIN document d ON d.id = r.document_id
        WHERE r.document_id <> %(document)s AND d.status <> 'REJECTED'
          AND (%(before)s::bigint IS NULL OR r.id < %(before)s)
        ORDER BY r.id
        """,
        {"document": document_id, "before": before},
    )
    for other_id, other in others:
        if _same_invoice(data, other):
            reason = f"same supplier, number and total as document {other_id}"
            return [Issue("invoice_number", reason)]
    return []


def _same_invoice(one: dict, other: dict) -> bool:
    if _text(one.get("invoice_number")) != _text(other.get("invoice_number")):
        return False
    if one.get("grand_total") != other.get("grand_total"):
        return False
    # By GSTIN where both have one, as names are written in many ways.
    for field in ("supplier_gstin", "supplier_name"):
        first, second = _text(one.get(field)), _text(other.get(field))
        if first and second:
            return first == second
    return False


def _text(value: object) -> str:
    """Without differences of case and spacing."""
    return "".join(str(value or "").split()).casefold()
