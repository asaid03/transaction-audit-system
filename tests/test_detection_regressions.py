import pandas as pd
import pytest

from transaction_audit.datasets import AuditBundle, AuditDataset, DatasetType
from transaction_audit.reconciliation import reconcile_bundle
from transaction_audit.api import analyse_data, inspect_data
from transaction_audit.config import ReviewThreshold, ValidationConfig


def review(frame):
    mapping = inspect_data(frame, "test.csv")["mapping"]
    return analyse_data(frame, "test.csv", mapping,
                        config=ValidationConfig(review_threshold=ReviewThreshold("USD", 10000)))


def test_bank_credit_with_zero_debit_and_ambiguous_entries():
    bank = pd.read_csv("sample_data/realistic_bank_export.csv", dtype=str, keep_default_na=False)
    bank.iloc[4:8, 2:4] = [["100", "0"], ["25", "80"], ["0", "12500"], ["oops", "0"]]
    rows = review(bank)["transactions"]
    assert rows[0]["transaction"]["amount"] == 100
    assert rows[2]["transaction"]["amount"] == -12500
    assert "large_amount" in {f["technical_issue_type"] for f in rows[2]["findings"]}
    for i in (1, 3):
        assert rows[i]["transaction"]["amount"] is None
        assert rows[i]["audit_band"].lower() == "high"
        assert "Debit=" in rows[i]["findings"][0]["evidence"]



def invoice_review(amounts, totals=1000):
    return review(pd.DataFrame(dict(
        transaction_id=[f"T{i}" for i in range(len(amounts))],
        transaction_date="2026-05-01", account_id="A", counterparty="Beta",
        currency="USD", amount=amounts, invoice_reference="INV-1", invoice_amount=totals,
    )))


def test_single_payment_excess():
    case, = invoice_review([1200])["review_cases"]
    assert float(case["invoice_summary"]["excess"]) == 200
    assert case["findings"][0]["technical_issue_type"] == "invoice_overpayment"


def test_invoice_conflicting_totals():
    case, = invoice_review([700, 550], [1000, 1050])["review_cases"]
    assert case["invoice_summary"] is None
    assert {f["technical_issue_type"] for f in case["findings"]} == {"invoice_total_conflict"}


def test_single_payment_within_tolerance():
    assert invoice_review([1000.01])["finding_count"] == 0


def reconcile(transactions, **references):
    def dataset(name, frame):
        return AuditDataset(DatasetType(name), pd.DataFrame(frame), name)

    return reconcile_bundle(AuditBundle(
        dataset("transactions", transactions),
        **{key: dataset(key, frame) for key, frame in references.items()},
    ))


def test_known_vendor_id_cannot_override_another_vendors_exact_name():
    result = reconcile(
        dict(transaction_id=["A", "B", "C"], vendor_id="V1", counterparty=["Beta", " Alpha ", "Alias"]),
        vendors=dict(vendor_id=["V1", "V2"], vendor_name=["Alpha", "Beta"]),
    )
    issue, = result.issues
    assert (issue.transaction_id, issue.issue_type, issue.related_record_id) == (
        "A", "vendor_reference_mismatch", "V2",
    )
    assert "not found" not in issue.message



def limits(amounts, limit, currency="GBP"):
    return reconcile(
        dict(transaction_id=[str(i) for i in range(len(amounts))], amount=amounts,
             currency="GBP", beneficiary_id="B1", budget_line_id="L1"),
        beneficiaries=dict(beneficiary_id=["B1"], expected_amount=limit, currency=currency),
        budget=dict(budget_line_id=["L1"], approved_amount=limit, currency=currency),
    )


def test_limit_comparisons_keep_one_penny_but_ignore_float_noise():
    assert not limits(["0.10", "0.20"], "0.30").issues
    assert {i.issue_type for i in limits(["0.10", "0.21"], "0.30").issues} == {
        "beneficiary_overpaid", "budget_line_overspent",
    }


@pytest.mark.parametrize("limit", ["bad", "", None])
def test_invalid_limits_are_explicitly_unassessed(limit):
    result = limits([120], limit)
    assert not result.issues
    reasons = {s.dataset: s.reason for s in result.skipped_checks}
    assert "B1" in reasons["beneficiaries"] and "expected_amount" in reasons["beneficiaries"]
    assert "L1" in reasons["budget"] and "approved_amount" in reasons["budget"]


def test_missing_entitlement_context_is_visible():
    result = limits([120], 100, "USD")
    assert any(s.dataset == "beneficiaries" and "GBP" in s.reason for s in result.skipped_checks)
    assert [i.issue_type for i in result.issues] == ["unknown_budget_line"]



def test_matching_credits_still_get_duplicate_screening():
    rows = invoice_review([-100, -100])["transactions"]
    assert all(any(f["technical_issue_type"] == "possible_duplicate_payment"
                   for f in row["findings"]) for row in rows)


def test_unusable_limits_do_not_hide_other_comparisons():
    result = reconcile(
        dict(transaction_id=["1", "2", "3"], amount=[100, 120, 75],
             beneficiary_id=["B1", "B2", ""], budget_line_id=["L1", "L2", "L3"]),
        beneficiaries=dict(beneficiary_id=["B1", "B2"], expected_amount=["bad", "100"]),
        budget=dict(budget_line_id=["L1", "L2"], approved_amount=["", "100"]),
    )
    assert {i.issue_type for i in result.issues} == {
        "beneficiary_overpaid", "budget_line_overspent", "unknown_budget_line",
    }
    assert {s.dataset for s in result.skipped_checks} == {"vendors", "beneficiaries", "budget"}


@pytest.mark.parametrize("totals", [[1000, 1000.01], [1000.01, 1000]])
def test_invoice_tolerance_is_independent_of_source_order(totals):
    case, = invoice_review([500, 500.02], totals)["review_cases"]
    assert case["title"] == "Invoice settled in instalments"
    assert float(case["invoice_summary"]["invoice"]) == 1000.01
    assert float(case["invoice_summary"]["excess"]) == 0


@pytest.mark.parametrize("amounts,totals", [
    ([700, 550, -50], 1000),
    ([700, 550, -250], 1000),
    ([-50, 700, 550], ["", 1000, 1000]),
    ([-50, 700, 550], ["bad", 1000, 1000]),
    ([-50, 700, 550], ["", "", 1000]),
    ([500, 500, -100], 1000),
    ([-1200], 1000),
])
def test_negative_invoice_requires_review_without_netting(amounts, totals):
    case, = invoice_review(amounts, totals)["review_cases"]
    assert case["invoice_summary"] is None
    assert case["totals"] == [{"currency": "USD", "amount": None}]
    assert [m["transaction"]["amount"] for m in case["members"]] == amounts
    finding, = case["findings"]
    assert finding["technical_issue_type"] == "negative_invoice_amount"
    assert finding["transaction_id"] == f"T{next(i for i, v in enumerate(amounts) if v < 0)}"
    assert case["audit_band"] == "medium"


def test_negative_invoice_without_total_column_stays_with_its_payee_and_currency():
    run = review(pd.DataFrame(dict(
        transaction_id=["A", "B", "C", "D"], amount=[700, -50, 200, 300],
        transaction_date="2026-05-01", account_id="AP",
        invoice_reference=["INV-01", "inv 1", "INV-01", "INV-01"],
        currency=["USD", "USD", "GBP", "USD"], counterparty=["X", "X", "X", "Y"],
    )))
    case, = run["review_cases"]
    assert [m["transaction"]["transaction_id"] for m in case["members"]] == ["A", "B"]
    assert case["invoice_summary"] is None


def test_negative_invoice_preserves_independent_total_conflict():
    case, = invoice_review([700, 550, -50], [1000, 1050, ""])["review_cases"]
    assert {f["technical_issue_type"] for f in case["findings"]} == {
        "negative_invoice_amount", "invoice_total_conflict",
    }
    assert case["invoice_summary"] is None


@pytest.mark.parametrize("reference,currency,payee,expected", [
    ("ops 012 034", "GBP", "A", True),
    ("OPS-1-234", "GBP", "A", False),
    ("OPS-12-34", "USD", "A", False),
    ("OPS-12-34", "GBP", "B", False),
    ("", "GBP", "A", False),
])
def test_cross_account_matching_requires_invoice_identity(reference, currency, payee, expected):
    run = review(pd.DataFrame({
        "transaction_id": ["P1", "P2"],
        "transaction_date": ["2026-05-01", "2026-07-01"],
        "account_id": ["AP", "OPS"],
        "counterparty": ["A", payee],
        "currency": ["GBP", currency],
        "invoice_reference": ["OPS-12-34", reference],
        "amount": [340, 340],
    }))
    duplicates = [case for case in run["review_cases"] if case["title"] == "Possible duplicate payment"]
    assert len(duplicates) == int(expected)
    if expected:
        assert len(duplicates[0]["members"]) == 2
        assert duplicates[0]["invoice_summary"] is None


def test_missing_negative_id_still_prevents_an_overpayment_conclusion():
    run = review(pd.DataFrame(dict(
        transaction_id=["A", "B", ""], amount=[700, 550, -50],
        transaction_date="2026-05-01", account_id="AP", counterparty="X",
        invoice_reference="INV-1", invoice_amount=1000, currency="USD",
    )))
    case, = run["review_cases"]
    assert len(case["members"]) == 3
    assert case["invoice_summary"] is None
    assert case["totals"][0]["amount"] is None
    assert {f["technical_issue_type"] for f in case["findings"]} == {
        "missing_value", "negative_invoice_amount",
    }


@pytest.mark.parametrize("payments,expected,excess", [
    ([700, 550], "Possible invoice overpayment", 250),
    ([400, 600], "Invoice settled in instalments", 0),
    ([1200], "Possible invoice overpayment", 200),
])
def test_zero_row_keeps_its_warning_and_does_not_hide_positive_payments(payments, expected, excess):
    result = invoice_review([0, *payments], ["", *([1000] * len(payments))])
    zero = result["transactions"][0]
    assert [f["technical_issue_type"] for f in zero["findings"]] == ["zero_amount"]
    settlement, = [case for case in result["review_cases"] if case["invoice_summary"]]
    assert settlement["title"] == expected
    assert float(settlement["invoice_summary"]["excess"]) == excess
    assert [m["transaction"]["amount"] for m in settlement["members"]] == payments


@pytest.mark.parametrize("third,total", [(10, ""), (10, "bad"), (0, 1000), ("bad", 1000)])
def test_partial_invoice_still_exposes_known_conflicting_totals(third, total):
    result = invoice_review([700, 550, third], [1000, 1050, total])
    assert any(f["technical_issue_type"] == "invoice_total_conflict"
               for t in result["transactions"] for f in t["findings"])
    assert all(case["invoice_summary"] is None for case in result["review_cases"])


def test_zero_row_cannot_override_negative_invoice_review():
    case, = invoice_review([700, 550, 0, -50])["review_cases"]
    assert len(case["members"]) == 4
    assert case["invoice_summary"] is None
    assert case["totals"][0]["amount"] is None
    assert {f["technical_issue_type"] for f in case["findings"]} == {
        "zero_amount", "negative_invoice_amount",
    }


@pytest.mark.parametrize("amounts", [[700, 550, 10], [600, 600, 100], [400, 600, 20]])
@pytest.mark.parametrize("invalid", ["", "unreadable", 0, -1])
def test_incomplete_total_keeps_all_payments_without_calculating_settlement(amounts, invalid):
    case, = invoice_review(amounts, [1000, 1000, invalid])["review_cases"]
    assert [m["transaction"]["amount"] for m in case["members"]] == amounts
    assert case["invoice_summary"] is None
    assert case["totals"] == [{"currency": "USD", "amount": None}]
    types = {f["technical_issue_type"] for f in case["findings"]}
    expected = {"incomplete_invoice_total"}
    if amounts[0] == amounts[1]:
        expected.add("possible_duplicate_payment")
    assert types == expected
    warning, = [f for f in case["findings"] if f["technical_issue_type"] == "incomplete_invoice_total"]
    assert warning["transaction_id"] == "T2"
    assert warning["field"] == "invoice_amount"
    assert warning["review_priority_band"].lower() == "medium"


def test_incomplete_invoice_preserves_normalised_identity_and_separates_other_groups():
    result = review(pd.DataFrame(dict(
        transaction_id=["A", "B", "C", "D", "E", "F"], amount=[10, 550, 700, 100, 200, 300],
        transaction_date="2026-05-01", account_id=["AP", "OPS", "AP", "AP", "AP", "AP"],
        invoice_reference=["inv 01", "INV-1", "INV-1", "INV-1", "INV-1", "INV-2"],
        invoice_amount=["", "", 1000, 1000, 1000, 1000],
        currency=["USD", "USD", "USD", "GBP", "USD", "USD"],
        counterparty=["X", "X", "X", "X", "Y", "X"],
    )))
    case, = result["review_cases"]
    assert [m["transaction"]["transaction_id"] for m in case["members"]] == ["A", "B", "C"]
    assert {f["transaction_id"] for f in case["findings"]} == {"A", "B"}
    assert case["invoice_summary"] is None


def test_optional_totals_absent_for_every_payment_keep_existing_duplicate_checks():
    assert not invoice_review([700, 550, 10], ["", "", ""])["review_cases"]
    duplicate, = invoice_review([600, 600], ["", ""])["review_cases"]
    assert {f["technical_issue_type"] for f in duplicate["findings"]} == {"possible_duplicate_payment"}


@pytest.mark.parametrize("ids", [["A", "B", ""], ["A", "", "C"], ["A", "A", "C"], ["A,1", "B", "C"]])
def test_incomplete_total_with_unreliable_ids_cannot_leave_a_partial_excess(ids):
    result = review(pd.DataFrame(dict(
        transaction_id=ids, amount=[700, 550, 10], transaction_date="2026-05-01",
        account_id="AP", invoice_reference="INV-1", invoice_amount=[1000, 1000, ""],
        currency="USD", counterparty="X",
    )))
    case, = [c for c in result["review_cases"] if c["kind"] == "payments"]
    assert [m["transaction"]["transaction_id"] for m in case["members"]] == ids
    assert not case["unresolved_links"]
    assert "incomplete_invoice_total" in {f["technical_issue_type"] for f in case["findings"]}
    assert case["invoice_summary"] is None
