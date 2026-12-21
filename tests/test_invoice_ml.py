"""Transaction-only model tests. All populations here are synthetic."""

from decimal import Decimal
from random import Random

import numpy as np
import pandas as pd
import pytest

from transaction_audit.anomaly import (
    ANOMALY_COLUMNS,
    AnomalyConfig,
    _feature_matrix,
    _prepare_features,
    fit_anomaly_model,
    score_transaction_anomalies,
)
from transaction_audit.rules import invoice_match_key


def batch(seed, count=500):
    """Return payments and separate invoice-level labels for unseen batches."""
    random = Random(seed)
    rows = []
    labels = {}

    def add(i, amount, total, reference):
        rows.append({
            "transaction_id": f"P-{seed}-{len(rows)}",
            "counterparty": f"Supplier {i % 30}",
            "vendor_id": f"V{i % 30}",
            "currency": "GBP",
            "invoice_reference": reference,
            "amount": amount / 100,
            "invoice_amount": total / 100,
        })

    for i in range(count):
        ref = f"INV-{seed}-{i}"
        total = random.randint(5000, 750000)
        if i % 20 == 0:
            labels[ref] = "excess"
            add(i, total, total, ref)
            add(i, total - random.randint(1, total // 10), total, f"inv {seed}/{i}")
        elif i % 10 == 1:
            labels[ref] = "instalment"
            first = total // 2 if i % 20 == 1 else random.randint(total // 4, total * 3 // 4)
            add(i, first, total, ref)
            add(i, total - first, total, ref)
        else:
            labels[ref] = "ordinary"
            add(i, total, total, ref)
    return pd.DataFrame(rows), labels


def pair(**changes):
    return pd.DataFrame({
        "transaction_id": ["A", "B"], "vendor_id": "V1", "currency": "GBP",
        "invoice_reference": ["INV-0091", "inv 0091"],
        "amount": [820, 812], "invoice_amount": 820,
        **changes,
    })


@pytest.mark.parametrize("refs", [
    ["P-71", "P-71"], ["INV-001", "INV001"], ["INV-32", "inv 32"],
])
def test_relationship_is_shared_without_identical_amounts(refs):
    frame = _prepare_features(pair(invoice_reference=refs))
    assert frame.invoice_paid.tolist() == [Decimal("1632")] * 2
    matrix = _feature_matrix(frame, frame)
    np.testing.assert_allclose(matrix.paid_invoice_ratio, 1632 / 820)
    assert not matrix.repeated_invoice.any()


@pytest.mark.parametrize("change", [
    {"vendor_id": ["V1", "V2"]}, {"currency": ["USD", "GBP"]},
    {"transaction_id": ["A", "A"]}, {"transaction_id": ["A", ""]},
    {"invoice_reference": ["INV-12-34", "INV-1-234"]},
    {"invoice_reference": ["INV-001", "INV-1"], "vendor_invoice_zero_padding_rule": "preserve"},
    {"invoice_reference": ["", ""]}, {"invoice_amount": ["", 820]},
    {"invoice_amount": [820, 821]}, {"invoice_amount": [0, 820]},
    {"amount": [820, -812]}, {"amount": [820, 0]}, {"amount": [820, np.nan]},
    {"credit_note_amount": [5, 0]}, {"vendor_identity_verified": ["yes", "no"]},
])
def test_unreliable_relationships_have_no_invoice_signal(change):
    features = _prepare_features(pair(**change))
    assert not features.invoice_count.any()
    assert features.invoice_paid.isna().all()
    assert features.paid_invoice_ratio.eq(1).all()


def test_ratio_uses_decimal_sum_and_preserves_penny_difference():
    for second, paid in [(0.20, "0.30"), (0.21, "0.31")]:
        f = _prepare_features(pair(amount=[0.10, second], invoice_amount=0.30))
        assert f.invoice_paid.iloc[0] == Decimal(paid)
        assert f.paid_invoice_ratio.iloc[0] == pytest.approx(float(Decimal(paid) / Decimal("0.30")))


def test_fitted_relationships_are_reproducible_and_do_not_use_audit_or_label_fields():
    frame, _ = batch(391, 120)
    model = fit_anomaly_model(frame)
    assert len(model.training_decisions) == 120
    names = model.isolation_forest.feature_names_in_
    assert {"paid_invoice_ratio", "invoice_difference"}.issubset(names)
    assert "amount_rank" not in names
    scored = score_transaction_anomalies(frame, model)
    selected = scored[scored.ml_model_flag]
    assert selected.ml_anomaly_drivers.str.contains("one stated invoice").any()
    modified = frame.assign(
        is_anomaly=1, anomaly_type="duplicate", review_priority_score=100,
        approval_policy_met="no", approval_limit_gbp=1, payment_schedule_approved="yes",
    ).sample(frac=1, random_state=12)
    repeated = score_transaction_anomalies(modified)
    for result in (repeated, score_transaction_anomalies(frame.iloc[[0, 3]], model)):
        expected = scored.set_index("transaction_id").loc[result.transaction_id, ANOMALY_COLUMNS]
        actual = result.set_index("transaction_id")[ANOMALY_COLUMNS]
        pd.testing.assert_frame_equal(expected, actual)
    assert scored.ml_model_flag.equals(scored.ml_model_decision.lt(0))
    assert scored.ml_model_flag.equals(scored.ml_anomaly_score.ge(50))


def test_small_groups_do_not_fill_training_minimum_with_invoice_members():
    frame, _ = batch(4, 49)
    assert len(frame) > 50
    assert score_transaction_anomalies(frame).ml_model_status.eq("insufficient_data").all()


def test_no_flag_is_forced_by_a_relationship():
    frame, _ = batch(5, 100)
    result = score_transaction_anomalies(frame, config=AnomalyConfig(invoice_isolation_margin=0.9))
    assert not result.ml_model_flag.any()
    assert result.ml_model_status.eq("scored").all()


def test_unseen_invoice_groups_and_review_workload():
    training, _ = batch(733)
    unseen, labels = batch(971)
    scored = score_transaction_anomalies(unseen, fit_anomaly_model(training))
    selected = scored.groupby(scored.invoice_reference.map(invoice_match_key)).ml_model_flag.any()
    category = {invoice_match_key(ref): label for ref, label in labels.items()}
    rates = selected.groupby(selected.index.map(category)).mean()
    assert rates["excess"] >= 0.90
    assert rates["instalment"] <= 0.15
    assert rates["ordinary"] <= 0.05


@pytest.mark.parametrize("total", [800, 1000, 1250])
def test_settlement_difference_is_signed_and_currency_relative(total):
    group = pair(amount=[300, 700], invoice_amount=total)
    larger = group.assign(currency="USD", amount=group.amount * 100, invoice_amount=total * 100)
    frame = _prepare_features(pd.concat([group, larger], ignore_index=True))
    matrix = _feature_matrix(frame, frame)
    expected = np.sign(1000 - total) * np.log1p(abs(1000 - total) / 500)
    np.testing.assert_allclose(matrix.invoice_difference, expected)


def test_balanced_only_population_keeps_amount_rank():
    frame, _ = batch(823, 100)
    frame = frame.loc[~frame.invoice_reference.str.startswith("inv ")]
    names = fit_anomaly_model(frame).isolation_forest.feature_names_in_
    assert "amount_rank" in names
    assert "invoice_difference" not in names
    assert "paid_invoice_ratio" not in names


def test_upload_workload_with_random_supplier_frequencies():
    selected = []
    for seed in (3002, 3003, 3004):
        data, labels = batch(seed)
        rng = Random(seed + 1)
        vendors = {invoice_match_key(ref): str(rng.randrange(30)) for ref in labels}
        keys = data.invoice_reference.map(invoice_match_key)
        data["vendor_id"] = keys.map(vendors)
        data["counterparty"] = "Payee " + data.vendor_id
        scored = score_transaction_anomalies(data)
        cases = scored.ml_model_flag.groupby(keys).any()
        categories = {invoice_match_key(ref): label for ref, label in labels.items()}
        selected.append(cases.groupby(cases.index.map(categories)).sum())
    totals = sum(selected)
    assert totals["excess"] == 75
    assert totals["ordinary"] <= 25
    assert totals["instalment"] <= 5
