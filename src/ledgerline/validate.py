"""Checks on an extracted invoice. Anything doubtful goes to a person."""

import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal

REQUIRED = ("supplier_name", "invoice_number", "invoice_date", "taxable_value", "grand_total")
TAXES = ("cgst", "sgst", "igst")
AMOUNTS = ("taxable_value", *TAXES, "grand_total")
GSTIN = re.compile(r"\d{2}[A-Z]{5}\d{4}[A-Z][1-9A-Z]Z[0-9A-Z]")
BASE36 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
TOLERANCE = Decimal(1)  # rupees, as invoices round off
MIN_CONFIDENCE = 0.7  # correct fields have scored 0.79 on real invoices


@dataclass(frozen=True)
class Issue:
    field: str
    reason: str


def check_invoice(result: dict, confidence: dict, today: date) -> list[Issue]:
    issues = [Issue(name, "is missing") for name in REQUIRED if result.get(name) in (None, "")]

    gstin = result.get("supplier_gstin")
    if gstin and not GSTIN.fullmatch(str(gstin)):
        issues.append(Issue("supplier_gstin", "is not a valid GSTIN"))
    elif gstin and gstin_check_digit(gstin[:14]) != gstin[14]:
        issues.append(Issue("supplier_gstin", "fails its check digit, so may be misread"))

    if text := result.get("invoice_date"):
        try:
            if date.fromisoformat(str(text)) > today:
                issues.append(Issue("invoice_date", "is in the future"))
        except ValueError:
            issues.append(Issue("invoice_date", "is not a date"))

    amounts = {}
    for name in AMOUNTS:
        value = result.get(name)
        if value in (None, ""):
            continue
        if (number := _number(value)) is None:
            issues.append(Issue(name, "is not a number"))
        else:
            amounts[name] = number
    issues += _check_sums(result.get("line_items") or [], amounts)

    for name, detail in confidence.items():
        # A tax that is not on the invoice comes back empty with no confidence. If it was
        # there but missed, the total does not add up.
        absent_tax = name in TAXES and result.get(name) in (None, "")
        if name != "line_items" and not absent_tax and _doubtful(detail):
            issues.append(Issue(name, "was read with low confidence"))
    for index, item in enumerate(confidence.get("line_items", [])):
        for name, detail in item.items():
            if _doubtful(detail):
                issues.append(Issue(f"line_items[{index}].{name}", "was read with low confidence"))
    return issues


def gstin_check_digit(first_14: str) -> str:
    """The 15th character that a GSTIN's first 14 call for."""
    total = 0
    for position, character in enumerate(first_14):
        product = BASE36.index(character) * (1 + position % 2)
        total += sum(divmod(product, 36))
    return BASE36[-total % 36]


def _check_sums(items: list[dict], amounts: dict[str, Decimal]) -> list[Issue]:
    issues = []
    taxable, total = amounts.get("taxable_value"), amounts.get("grand_total")
    cgst, sgst, igst = (amounts.get(name, Decimal(0)) for name in TAXES)

    lines = [_number(item.get("taxable_value")) for item in items]
    if not items:
        issues.append(Issue("line_items", "has no items"))
    elif None in lines:
        issues.append(Issue("line_items", "has an item with no amount"))
    elif taxable is not None and abs(sum(lines) - taxable) > TOLERANCE:
        issues.append(Issue("taxable_value", f"line items add up to {sum(lines)}, not {taxable}"))

    if taxable is not None and total is not None:
        expected = taxable + cgst + sgst + igst
        if abs(expected - total) > TOLERANCE:
            issues.append(Issue("grand_total", f"value plus tax is {expected}, not {total}"))
    if abs(cgst - sgst) > TOLERANCE:
        issues.append(Issue("sgst", "differs from CGST"))
    if igst and (cgst or sgst):
        issues.append(Issue("igst", "is charged along with CGST or SGST"))
    return issues


def _number(value: object) -> Decimal | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return Decimal(str(value))


def _doubtful(detail: dict) -> bool:
    score = detail.get("confidence")
    return score is not None and score < MIN_CONFIDENCE
