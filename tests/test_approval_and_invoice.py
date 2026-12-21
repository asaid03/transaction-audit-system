"""Synthetic approval and linked invoice checks through the upload mapping path."""

from decimal import Decimal

import pandas as pd
import pytest

from transaction_audit.api import analyse_data, inspect_data


def review(amounts, **columns):
    frame = pd.DataFrame({
        "transaction_id": [f"P{i}" for i in range(len(amounts))],
        "transaction_date": "2026-01-02", "counterparty": "Example", "account_id": "AP",
        "currency": "GBP", "amount": amounts,
        "invoice_reference": [f"INV-{i}" for i in range(len(amounts))],
        **columns,
    })
    return analyse_data(frame, "payments.csv", inspect_data(frame, "payments.csv")["mapping"])


def test_approval_boundaries_and_source_evidence():
    data = review(["49999.99", "50000.00", "50000.01"], approval_limit_gbp="£50,000.00")
    case, = data["review_cases"]
    assert case["title"] == "Payment exceeds approval authority"
    assert case["audit_score"] == 75
    assert case["invoice_summary"] is None
    assert case["members"][0]["transaction"]["transaction_id"] == "P2"
    assert "excess GBP 0.01" in case["primary_finding"]["evidence"]


def test_policy_cannot_override_authority_or_change_model():
    amounts = [str(5050 + i) for i in range(101)]
    base = review(amounts)
    limits = [10000] * len(amounts)
    limits[50] = 5000
    data = review(amounts, approval_limit_gbp=limits, approved_by="Department Manager")
    assert [t["model"] for t in base["transactions"]] == [t["model"] for t in data["transactions"]]
    payment = data["transactions"][50]
    assert payment["model"]["status"] == "scored" and not payment["model"]["flagged"]
    assert payment["audit_score"] == 75
    assert "excess GBP 100.00" in payment["findings"][0]["evidence"]
    assert payment in data["cases"]


@pytest.mark.parametrize("amount,policy,issues", [
    (6000, "yes", {"approval_limit_exceeded", "approval_policy_mismatch"}),
    (4000, "no", {"approval_policy_mismatch"}),
    (6000, "no", {"approval_limit_exceeded"}),
    (5000, "yes", set()),
])
def test_reported_policy_is_cross_checked(amount, policy, issues):
    data = review([amount], approval_limit_gbp=5000, approval_policy_met=policy)
    assert {f["technical_issue_type"] for f in data["transactions"][0]["findings"]} == issues


@pytest.mark.parametrize("limit,currency", [
    ("", "GBP"), ("bad", "GBP"), ("USD 100", "GBP"), ("-100", "GBP"), ("100", "EUR"),
])
def test_incomparable_authority_requires_evidence(limit, currency):
    record, = review([200], approval_limit_gbp=limit, currency=currency)["transactions"]
    assert {f["technical_issue_type"] for f in record["findings"]} == {"approval_evidence_gap"}


def test_only_verified_applicable_delegation_is_used():
    data = review([5100, 5200, 5300, 5400], approval_limit_gbp=5000,
                  delegated_approval_limit_gbp=5350, delegation_verified=["no", "yes", "yes", "yes"],
                  delegation_applicable=["yes", "no", "yes", "yes"])
    assert [t["audit_score"] for t in data["transactions"]] == [75, 75, 0, 75]
    assert "excess GBP 50.00" in data["transactions"][3]["findings"][0]["evidence"]


@pytest.mark.parametrize("reference", ["INV-007", "INV007", "inv 007"])
def test_linked_invoice_penny_and_audit_only_path(reference):
    inputs = dict(invoice_reference=["INV-007", reference], invoice_amount=1000)
    settled, = review([600, 400], **inputs)["review_cases"]
    assert settled["title"] == "Invoice settled in instalments"
    case, = review([600, "400.01"], **inputs)["review_cases"]
    assert case["title"] == "Possible invoice overpayment"
    assert len(case["members"]) == len(case["findings"]) == 2
    assert case["audit_score"] == 70 and not case["model"]["flagged"]
    assert Decimal(case["invoice_summary"]["excess"]) == Decimal("0.01")


@pytest.mark.parametrize("convention,reference", [
    ("vendor_invoice_zero_padding_rule", "INV-7"),
    ("vendor_invoice_punctuation_rule", "INV007"),
])
def test_vendor_specific_reference_convention(convention, reference):
    data = review([999, 998], invoice_reference=["INV-007", reference],
                  invoice_amount=1000, **{convention: "preserve"})
    assert not data["review_cases"]


def test_unresolved_credit_does_not_justify_a_settlement_calculation():
    case, = review([900, 400], invoice_reference="INV-7", invoice_amount=1000,
                   credit_note_amount=["300.00", "0"])["review_cases"]
    assert case["title"] == "Invoice credit needs verification"
    assert len(case["members"]) == 2
    assert case["invoice_summary"] is None


def test_incomplete_delegation_does_not_hide_recorded_limit():
    payment, = review([5100], approval_limit_gbp=5000, delegation_verified="yes",
                      delegation_applicable="yes")["transactions"]
    assert {f["technical_issue_type"] for f in payment["findings"]} == {
        "approval_limit_exceeded", "approval_evidence_gap"
    }


def test_approval_document_without_authority_is_an_evidence_gap():
    record, = review([100], approval_document_present="yes")["transactions"]
    assert record["findings"][0]["technical_issue_type"] == "approval_evidence_gap"
