# ruff: noqa: F811  (tests take the imported fixtures as arguments)
import copy
import json
from datetime import date

import pytest
from fake_sarvam import FIXTURES, VALID_GSTIN, Partial
from rows import add_document, add_task, document
from test_worker import client, make_worker  # noqa: F401  (fixtures)

from ledgerline import documents, duplicates, results
from ledgerline.results import Chunk, merge_fields
from ledgerline.validate import check_invoice, gstin_check_digit

# A real response for the sample invoice.
REAL = json.loads((FIXTURES / "extract-results.json").read_text())
REAL["result"]["supplier_gstin"] = VALID_GSTIN
TODAY = date(2026, 12, 25)


def checked(changes, confidence=None):
    issues = check_invoice(REAL["result"] | changes, confidence or {}, TODAY)
    return {issue.field for issue in issues}


def saved(db):
    status, count = db.execute(
        "SELECT min(validation_status), count(*) FROM extraction_result"
    ).fetchone()
    return status, count


def test_real_invoice_passes():
    result, confidence, issues = merge_fields([Chunk(1, REAL)])

    assert issues == []
    assert check_invoice(result, confidence, TODAY) == []
    assert result == REAL["result"]


@pytest.mark.parametrize(
    ("changes", "field"),
    [
        ({"invoice_number": ""}, "invoice_number"),
        ({"supplier_gstin": "09ABCDE1234"}, "supplier_gstin"),
        ({"supplier_gstin": "09ABCDE1234F1Z5"}, "supplier_gstin"),
        ({"invoice_date": "12/11/2026"}, "invoice_date"),
        ({"invoice_date": "2027-01-01"}, "invoice_date"),
        ({"taxable_value": 63000, "grand_total": 66195}, "taxable_value"),
        ({"grand_total": 68000}, "grand_total"),
        ({"grand_total": "67,095"}, "grand_total"),
        ({"sgst": 0, "grand_total": 65497.5}, "sgst"),
        ({"igst": 100, "grand_total": 67195}, "igst"),
        ({"line_items": []}, "line_items"),
    ],
)
def test_wrong_figures_are_flagged(changes, field):
    assert checked(changes) == {field}


def test_round_off_is_allowed():
    assert checked({"grand_total": 67096}) == set()


def test_low_confidence_is_flagged():
    confidence = {
        "grand_total": {"confidence": 0.4},
        "line_items": [{"quantity": {"confidence": 0.2}}],
    }
    assert checked({}, confidence) == {"grand_total", "line_items[0].quantity"}


def test_tax_that_is_not_on_the_invoice_is_not_doubtful():
    unread = {"confidence": 0}
    assert checked({"igst": None}, {"igst": unread}) == set()
    # A tax that was printed but missed still shows up in the total.
    assert "grand_total" in checked({"cgst": None, "sgst": None}, {"cgst": unread, "sgst": unread})
    # Other empty fields are still doubtful, and so is a tax that was read badly.
    assert checked({"supplier_gstin": ""}, {"supplier_gstin": unread}) == {"supplier_gstin"}
    assert checked({}, {"cgst": {"confidence": 0.2}}) == {"cgst"}


def part(first_page, **fields):
    body = copy.deepcopy(REAL)
    body["result"] |= fields
    return Chunk(first_page, body)


def test_parts_of_a_long_invoice_are_combined():
    items = REAL["result"]["line_items"]
    first = part(1, line_items=items[:2], taxable_value=0, cgst=0, sgst=0, grand_total=0)
    last = part(21, line_items=items[2:], supplier_name="", invoice_number="")
    result, confidence, issues = merge_fields([first, last])

    assert issues == []
    assert result == REAL["result"]
    assert confidence["grand_total"]["page"] is None or confidence["grand_total"]["page"] >= 21
    assert [item["quantity"]["page"] for item in confidence["line_items"]] == [1, 1, 21, 21]
    assert check_invoice(result, confidence, TODAY) == []


def test_parts_that_disagree_are_flagged():
    _, _, issues = merge_fields([part(1), part(21, invoice_number="ST/9")])

    assert [issue.field for issue in issues] == ["invoice_number"]


def test_finished_document_is_accepted(db, make_worker, add_pdf):
    doc = add_pdf(1)
    add_task(db, doc, 1, 1)
    make_worker().run_once()

    assert document(db) == ("ACCEPTED", None)
    assert saved(db) == ("PASSED", 1)
    summary = documents.get(db, doc)
    assert summary.results[0].data["grand_total"] == 67095
    assert summary.results[0].open_reviews == []


def test_document_waits_for_all_its_tasks_then_needs_review(db, make_worker, add_pdf):
    doc = add_pdf(2)
    add_task(db, doc, 1, 1)
    add_task(db, doc, 2, 2)
    worker = make_worker()

    worker.run_once()
    assert saved(db) == (None, 0)
    worker.run_once()

    # The fake gives both pages the whole invoice, so the items are counted twice.
    assert document(db) == ("NEEDS_REVIEW", None)
    reviews = documents.get(db, doc).results[0].open_reviews
    assert [review.field for review in reviews] == ["taxable_value"]


def test_resent_pages_are_included(db, sarvam, make_worker, add_pdf):
    add_task(db, add_pdf(3), 1, 3)
    sarvam.outcomes.append(Partial((2,)))
    worker = make_worker()
    worker.run_once()
    assert saved(db) == (None, 0)
    worker.run_once()

    assert saved(db)[1] == 1
    items = db.execute("SELECT result_json->'line_items' FROM extraction_result").fetchone()[0]
    assert len(items) == 8


def test_results_left_by_a_crash_are_combined_later(
    db,
    store,
    make_worker,
    add_pdf,
    monkeypatch,
):
    add_task(db, add_pdf(1), 1, 1)
    with monkeypatch.context() as patched:
        patched.setattr(results, "finish_ready", lambda *_: None)
        make_worker().run_once()
    assert document(db) == ("PROCESSING", None)

    results.finish_ready(db, store)
    results.finish_ready(db, store)

    assert document(db) == ("ACCEPTED", None)
    assert saved(db) == ("PASSED", 1)


def test_gstin_check_digit():
    # A widely published example of a valid GSTIN.
    assert gstin_check_digit("27AAPFU0939F1Z") == "V"
    assert gstin_check_digit(VALID_GSTIN[:14]) == VALID_GSTIN[14]


def arrive(db, number, **changes):
    """A new document whose invoice has been read. Returns its status."""
    doc = add_document(db, f"{number:064x}")
    group = (doc, "sarvam", "extract_basic", "v1")
    with db.transaction():
        data = REAL["result"] | changes
        results._save(db, group, data, {}, duplicates.check(db, doc, data))
    return db.execute("SELECT status FROM document WHERE id = %s", (doc,)).fetchone()[0]


@pytest.mark.parametrize(
    ("changes", "status"),
    [
        ({}, "NEEDS_REVIEW"),
        ({"invoice_number": "st/2026-27/0148 ", "supplier_name": "S. Traders"}, "NEEDS_REVIEW"),
        ({"supplier_gstin": ""}, "NEEDS_REVIEW"),  # falls back to the name
        ({"invoice_number": "ST/2026-27/0149"}, "ACCEPTED"),
        ({"grand_total": 100}, "ACCEPTED"),
        ({"supplier_gstin": "27AAPFU0939F1ZV"}, "ACCEPTED"),
    ],
)
def test_duplicate_invoices_are_flagged(db, changes, status):
    assert arrive(db, 1) == "ACCEPTED"
    assert arrive(db, 2, **changes) == status
