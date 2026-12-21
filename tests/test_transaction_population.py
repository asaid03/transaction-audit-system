"""Synthetic transaction-only benchmark. Expected outcomes stay outside the CSV."""

from datetime import date, timedelta
from random import Random

import pandas as pd

from transaction_audit.validation import validate_transactions


def population():
    random = Random(82)
    rows = []
    expected = set()

    def add(vendor, reference, amount, total, finding=None, account="AP", currency="GBP"):
        key = f"TX-{len(rows) + 1:04}"
        rows.append({
            "transaction_id": key,
            "transaction_date": (date(2026, 1, 1) + timedelta(days=len(rows) % 180)).isoformat(),
            "account_id": account,
            "counterparty": f"Supplier {vendor}",
            "vendor_id": f"V{vendor}",
            "currency": currency,
            "amount": amount,
            "invoice_reference": reference,
            "invoice_amount": total,
        })
        if finding:
            expected.add((key, finding))

    for i in range(1800):
        amount = random.randint(500, 800000) / 100
        add(random.randrange(1, 81), f"PO-{i+1}", amount, amount,
            currency=random.choice(["GBP", "GBP", "USD", "EUR"]))

    for i in range(10):
        vendor = i + 1
        ref = f"INV-{i+1}"
        duplicate = "possible_duplicate_payment"
        add(vendor, ref, 735, "", duplicate)
        add(vendor, f"inv 00{i+1}", 735, "", duplicate, account="OPS")
        # Separate numbered sections, same digits when concatenated.
        add(vendor, "OPS-12-34", 400, 400)
        add(vendor, "OPS-1-234", 650, 650)
        for name, negative in [("NET", -50), ("OFFSET", -250)]:
            add(vendor, name, 700, 1000)
            add(vendor, name, 550, 1000)
            add(vendor, name, negative, "", "negative_invoice_amount")
        for amount in (400, 600):
            add(vendor, "PART", amount, 1000, "possible_split_payment")
        for amount in (550, 550):
            add(vendor, "REPEAT", amount, 550, duplicate)
        for supplier in (vendor, vendor + 20):
            add(supplier, "DISTINCT", 190, 190)
        for currency in ("GBP", "USD"):
            add(vendor, "FX", 285, 285, currency=currency)
        add(vendor, "EXCESS", 1200, 1000, "invoice_overpayment")
        add(vendor, "EXACT", 1000, 1000)

    random.shuffle(rows)
    return pd.DataFrame(rows), expected


def test_transaction_population():
    frame, expected = population()
    result = validate_transactions(frame)
    actual = {(issue.transaction_id, issue.issue_type) for issue in result.issues}
    assert actual == expected
    assert len(result.issues) == len(expected)
