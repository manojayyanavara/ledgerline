import copy
import json
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import psycopg
import pytest
from fake_sarvam import FIXTURES, VALID_GSTIN
from fastapi.testclient import TestClient
from rows import add_document, add_task, document, tasks

from ledgerline import duplicates, review
from ledgerline.api import create_app
from ledgerline.results import _save, finish_ready
from ledgerline.validate import Issue

REAL = json.loads((FIXTURES / "extract-results.json").read_text())["result"] | {
    "supplier_gstin": VALID_GSTIN
}
WRONG = REAL | {"grand_total": 68000}


@pytest.fixture
def api(database, store):
    with TestClient(create_app(database, store)) as client:
        yield client


@pytest.fixture
def flagged(db):
    """A document whose total was misread."""
    doc = add_document(db)
    add_task(db, doc)
    group = (doc, "sarvam", "extract_basic", "v1")
    _save(db, group, WRONG, {}, [Issue("grand_total", "does not add up")])
    return doc


def approve(api, doc, **body):
    return api.post(f"/documents/{doc}/approve", json={"reviewer": "asha"} | body)


def test_flagged_documents_are_listed(api, flagged):
    [pending] = api.get("/reviews").json()

    assert (pending["document_id"], pending["open_items"]) == (str(flagged), 1)


def test_correction_is_saved_beside_the_original(api, db, flagged):
    response = approve(api, flagged, corrections={"grand_total": 67095})

    assert response.status_code == 200, response.text
    [result] = response.json()["results"]
    assert response.json()["status"] == "ACCEPTED"
    assert result["data"]["grand_total"] == 68000
    assert result["corrected_data"] == REAL
    assert (result["validation_status"], result["reviewed_by"]) == ("PASSED", "asha")
    assert result["open_reviews"] == []
    assert api.get("/reviews").json() == []


def test_wrong_figures_cannot_be_approved_by_accident(api, db, flagged):
    response = approve(api, flagged)

    assert response.status_code == 422
    assert "grand_total" in response.json()["detail"]
    assert document(db)[0] == "NEEDS_REVIEW"

    accepted = approve(api, flagged, accept_anyway=True).json()
    assert accepted["status"] == "ACCEPTED"
    assert accepted["results"][0]["corrected_data"] == WRONG


@pytest.mark.parametrize(
    "corrections",
    [
        {"grand_totl": 67095},
        {"grand_total": "67095"},
        {"grand_total": True},
        {"line_items[9].quantity": 1},
        {"line_items[0].colour": "red"},
        {"line_items": [{"colour": "red"}]},
    ],
)
def test_bad_corrections_change_nothing(api, db, flagged, corrections):
    assert approve(api, flagged, corrections=corrections, accept_anyway=True).status_code == 422
    assert document(db)[0] == "NEEDS_REVIEW"
    assert len(api.get("/reviews").json()) == 1


def test_fields_that_were_not_flagged_can_be_corrected(api, flagged):
    items = copy.deepcopy(REAL["line_items"])
    corrections = {
        "grand_total": 67095,
        "line_items": items,
        "line_items[0].description": "Rice",
    }
    result = approve(api, flagged, corrections=corrections).json()["results"][0]

    assert result["corrected_data"]["line_items"][0]["description"] == "Rice"
    assert result["corrected_data"]["line_items"][1:] == items[1:]
    assert result["data"]["line_items"] == items


def test_only_one_approval_wins(database, db, flagged):
    def attempt(name):
        with psycopg.connect(database, autocommit=True) as conn:
            try:
                review.approve(conn, flagged, name, {"grand_total": 67095})
                return True
            except review.NothingToReview:
                return False

    with ThreadPoolExecutor(4) as pool:
        assert sum(pool.map(attempt, ["a", "b", "c", "d"])) == 1


def test_failed_document_stays_failed(api, db, flagged):
    db.execute("UPDATE document SET status = 'FAILED'")

    assert approve(api, flagged, corrections={"grand_total": 67095}).status_code == 200
    assert document(db)[0] == "FAILED"


def test_missing_documents_and_nothing_to_review(api, db, flagged):
    assert approve(api, uuid4()).status_code == 404
    approve(api, flagged, corrections={"grand_total": 67095})
    assert approve(api, flagged).status_code == 409


def test_original_file_can_be_viewed(api):
    content = (FIXTURES / "sample-invoice.pdf").read_bytes()
    doc = api.post("/documents", files={"file": ("a.pdf", content)}).json()["document_id"]
    response = api.get(f"/documents/{doc}/file")

    assert (response.headers["content-type"], response.content) == ("application/pdf", content)
    assert api.get(f"/documents/{uuid4()}/file").status_code == 404


def test_correction_that_makes_a_duplicate_is_refused(api, db):
    def arrive(sha, data, issues):
        doc = add_document(db, sha * 64)
        _save(db, (doc, "sarvam", "extract_basic", "v1"), data, {}, issues)
        return doc

    earlier = arrive("b", REAL | {"invoice_number": "ST/1"}, [])
    later = arrive("c", WRONG, [Issue("grand_total", "does not add up")])
    corrections = {"grand_total": 67095, "invoice_number": "ST/1"}
    response = approve(api, later, corrections=corrections)

    assert response.status_code == 422
    assert str(earlier) in response.json()["detail"]


def reject(api, doc, reason="not an invoice"):
    return api.post(f"/documents/{doc}/reject", json={"reviewer": "asha", "reason": reason})


def test_rejected_document_leaves_the_queue(api, db, flagged):
    response = reject(api, flagged)

    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["status"], body["rejected_by"], body["rejection_reason"]) == (
        "REJECTED",
        "asha",
        "not an invoice",
    )
    assert body["results"][0]["open_reviews"] == []
    assert api.get("/reviews").json() == []
    assert approve(api, flagged).status_code == 409
    assert reject(api, flagged).status_code == 409


def test_rejection_needs_a_reason_and_a_document(api, db, flagged):
    assert reject(api, flagged, reason="  ").status_code == 422
    assert reject(api, uuid4()).status_code == 404
    assert document(db)[0] == "NEEDS_REVIEW"


def test_rejection_cancels_work_not_yet_started(api, db, store, flagged):
    add_task(db, flagged, schema_version="v2")
    reject(api, flagged)

    # Both the fixture's task and the new one were still waiting.
    assert {status for status, _ in tasks(db)} == {"FAILED"}
    finish_ready(db, store)
    assert document(db)[0] == "REJECTED"


def test_rejected_file_is_not_queued_again(api, db, flagged):
    content = (FIXTURES / "sample-invoice.pdf").read_bytes()
    doc = api.post("/documents", files={"file": ("a.pdf", content)}).json()["document_id"]
    db.execute("UPDATE document SET status = 'NEEDS_REVIEW' WHERE id = %s", (doc,))
    reject(api, doc)

    again = api.post(
        "/documents",
        files={"file": ("a.pdf", content)},
        data={"operation": "extract_advanced"},
    )

    assert again.json()["tasks_added"] == 0


def test_rejected_document_does_not_make_others_duplicates(api, db, flagged):
    with db.transaction():
        assert duplicates.check(db, uuid4(), WRONG)
    reject(api, flagged)
    with db.transaction():
        assert duplicates.check(db, uuid4(), WRONG) == []
