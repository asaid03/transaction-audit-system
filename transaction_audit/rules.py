from __future__ import annotations

import re
from decimal import Decimal
from typing import Any, Hashable, NamedTuple

import pandas as pd

from transaction_audit.config import REQUIRED_COLUMNS, ValidationConfig
from transaction_audit.provenance import source_row_number_at_position, source_row_numbers
from transaction_audit.types import ValidationIssue


def check_required_columns(transactions: pd.DataFrame) -> list[ValidationIssue]:
    missing_columns = [column for column in REQUIRED_COLUMNS if column not in transactions.columns]
    return [
        make_issue(
            row_number=None,
            transaction_id=None,
            field=column,
            issue_type="missing_column",
            severity="error",
            message=f"Required column '{column}' is missing.",
        )
        for column in missing_columns
    ]


def check_missing_values(original: pd.DataFrame, checked: pd.DataFrame) -> list[ValidationIssue]:
    issues = []
    for column in REQUIRED_COLUMNS:
        missing_mask = _missing_mask(original[column])
        for position, row in rows_matching(checked, missing_mask):
            issues.append(
                make_issue(
                    row_number=position,
                    row=row,
                    field=column,
                    issue_type="missing_value",
                    severity="error",
                    message=f"'{column}' is required.",
                )
            )
    return issues


def _gbp_amount(value: object) -> Decimal | None:
    """Only compare unambiguous sterling amounts. Keep pennies exact."""
    raw = _clean_optional(value) or ""
    match = re.fullmatch(r"(?:GBP\s*|£\s*)?(\d{1,3}(?:,\d{3})+|\d+)(\.\d{1,2})?", raw, re.I)
    if not match:
        return None
    return Decimal(match[1].replace(",", "") + (match[2] or ""))


def check_approval_authority(original: pd.DataFrame, checked: pd.DataFrame) -> list[ValidationIssue]:
    fields = {"approval_limit_gbp", "approval_policy_met", "approval_document_present", "delegated_approval_limit_gbp"}
    if fields.isdisjoint(checked.columns):
        return []

    issues = []
    payments = checked["amount"].gt(0)
    for position, row in rows_matching(original, payments):
        currency = (_clean_optional(row["currency"]) or "").upper()
        amount = _gbp_amount(row["amount"])
        limit = _gbp_amount(row.get("approval_limit_gbp"))
        field = "approval_limit_gbp"
        # A named approver or a positive policy flag alone cannot raise authority.
        if all((_clean_optional(row.get(key)) or "").lower() in {"yes", "true", "1"}
               for key in ("delegation_verified", "delegation_applicable")):
            delegated = _gbp_amount(row.get("delegated_approval_limit_gbp"))
            if delegated is not None:
                field = "delegated_approval_limit_gbp"
                limit = delegated
            elif limit is not None:
                issues.append(make_issue(
                    row_number=position, row=row, field="delegated_approval_limit_gbp", severity="warning",
                    issue_type="approval_evidence_gap",
                    message="The applicable delegation has no usable GBP limit. The recorded limit was checked.",
                ))

        if currency != "GBP" or amount is None or limit is None:
            reason = (
                "The payment currency is missing or cannot be compared with a GBP limit."
                if currency != "GBP" else
                "The payment or applicable GBP limit is missing or invalid."
            )
            issues.append(make_issue(
                row_number=position, row=row, field=field, severity="warning",
                issue_type="approval_evidence_gap", message=reason,
            ))
            continue

        exceeded = amount > limit
        authority = "verified delegated limit" if field.startswith("delegated") else "recorded limit"
        evidence = f"Payment GBP {amount:,.2f}, {authority} GBP {limit:,.2f}"
        if exceeded:
            issues.append(make_issue(
                row_number=position, row=row, field=field, severity="warning",
                issue_type="approval_limit_exceeded",
                message=f"{evidence}, excess GBP {amount - limit:,.2f}.",
            ))
        policy = (_clean_optional(row.get("approval_policy_met")) or "").lower()
        if (exceeded and policy in {"yes", "true", "1"}) or (not exceeded and policy in {"no", "false", "0"}):
            issues.append(make_issue(
                row_number=position, row=row, field="approval_policy_met", severity="warning",
                issue_type="approval_policy_mismatch",
                message=f"{evidence}. Recorded approval policy status '{policy}' differs from the limit check.",
            ))
    return issues


def check_amounts(
    original: pd.DataFrame,
    checked: pd.DataFrame,
    config: ValidationConfig,
) -> list[ValidationIssue]:
    issues = []
    amount_missing = _missing_mask(original["amount"])
    invalid_amount = checked["amount"].isna() & ~amount_missing
    zero_amount = checked["amount"].eq(0)
    large_amount = config.threshold_matches(checked["amount"], checked["currency"])

    for position, row in rows_matching(original, invalid_amount):
        raw_amount = str(row["amount"])
        message = "Amount must be numeric."
        if raw_amount.startswith("Debit=") and ", Credit=" in raw_amount:
            message = f"Cannot determine a single amount from {raw_amount}. Check both statement columns."
        issues.append(
            make_issue(
                row_number=position,
                row=row,
                field="amount",
                issue_type="invalid_amount",
                severity="error",
                message=message,
            )
        )

    for position, row in rows_matching(checked, zero_amount):
        issues.append(
            make_issue(
                row_number=position,
                row=row,
                field="amount",
                issue_type="zero_amount",
                severity="warning",
                message="Amount is zero.",
            )
        )

    for position, row in rows_matching(checked, large_amount):
        issues.append(
            make_issue(
                row_number=position,
                row=row,
                field="amount",
                issue_type="large_amount",
                severity="warning",
                message=f"Absolute transaction amount meets or exceeds the review threshold of {config.review_threshold.amount:,} {row['currency']}.",
            )
        )

    return issues


def check_dates(original: pd.DataFrame, checked: pd.DataFrame) -> list[ValidationIssue]:
    issues = []
    date_missing = _missing_mask(original["transaction_date"])
    invalid_date = checked["transaction_date"].isna() & ~date_missing

    for position, row in rows_matching(checked, invalid_date):
        issues.append(
            make_issue(
                row_number=position,
                row=row,
                field="transaction_date",
                issue_type="invalid_date",
                severity="error",
                message="Transaction date could not be parsed.",
            )
        )

    return issues


def check_currencies(
    original: pd.DataFrame,
    checked: pd.DataFrame,
    config: ValidationConfig,
) -> list[ValidationIssue]:
    issues = []
    currency_missing = _missing_mask(original["currency"])
    unsupported_currency = ~checked["currency"].isin(config.allowed_currencies) & ~currency_missing

    for position, row in rows_matching(checked, unsupported_currency):
        issues.append(
            make_issue(
                row_number=position,
                row=row,
                field="currency",
                issue_type="unsupported_currency",
                severity="warning",
                message=f"Currency '{row['currency']}' is not in the expected currency list.",
            )
        )

    return issues


def check_missing_invoice_references(original: pd.DataFrame, checked: pd.DataFrame) -> list[ValidationIssue]:
    if "invoice_reference" not in original:
        return []

    return [
        make_issue(
            row_number=position,
            row=row,
            field="invoice_reference",
            issue_type="missing_invoice_reference",
            severity="warning",
            message="Invoice/reference field is blank.",
        )
        for position, row in rows_matching(checked, _missing_mask(original["invoice_reference"]))
    ]


def check_duplicate_transaction_ids(checked: pd.DataFrame) -> list[ValidationIssue]:
    issues = []
    duplicate_mask = (
        checked["transaction_id"].notna()
        & checked["transaction_id"].ne("")
        & checked["transaction_id"].duplicated(keep=False)
    )

    duplicate_rows: dict[str, list[int]] = {}
    for position, row in rows_matching(checked, duplicate_mask):
        transaction_id = _clean_optional(row["transaction_id"])
        if transaction_id is not None:
            duplicate_rows.setdefault(transaction_id, []).append(position)

    for position, row in rows_matching(checked, duplicate_mask):
        transaction_id = _clean_optional(row["transaction_id"])
        matching_rows = [
            row_number
            for row_number in duplicate_rows.get(transaction_id or "", [])
            if row_number != position
        ]
        row_text = ", ".join(str(row_number) for row_number in matching_rows)
        issues.append(
            make_issue(
                row_number=position,
                row=row,
                field="transaction_id",
                issue_type="duplicate_transaction_id",
                severity="error",
                message=f"This transaction ID is also used on source row(s) {row_text}.",
                related_record_id=transaction_id,
            )
        )

    return issues


class InvoiceGroup(NamedTuple):
    rows: pd.DataFrame
    total: Decimal | None
    paid: Decimal | None
    conflicting_totals: bool
    incomplete_totals: bool = False
    credit_review: bool = False

    def settlement_tolerance(self, tolerance: float) -> Decimal:
        # Agreed totals on linked payments provide an exact settlement target.
        if len(self.rows) > 1 and self.rows["invoice_amount"].nunique() == 1:
            return Decimal(0)
        return Decimal(str(tolerance))


def check_possible_duplicate_payments(
    checked: pd.DataFrame,
    config: ValidationConfig,
    invoice_groups: list[InvoiceGroup] | None = None,
) -> list[ValidationIssue]:
    matches: dict[Hashable, set[Hashable]] = {}
    match_reasons: dict[Hashable, set[str]] = {}

    def add_match(left: Hashable, right: Hashable, reason: str) -> None:
        matches.setdefault(left, set()).add(right)
        matches.setdefault(right, set()).add(left)
        match_reasons.setdefault(left, set()).add(reason)
        match_reasons.setdefault(right, set()).add(reason)

    if invoice_groups is None:
        invoice_groups = reconcilable_invoice_groups(checked, config.invoice_amount_tolerance)
    invoice_managed_indexes = {
        index
        for invoice in invoice_groups
        if invoice.total is not None and len(invoice.rows) > 1
        for index in invoice.rows.index[invoice.rows["amount"].gt(0)]
    }
    issues = []
    for invoice in invoice_groups:
        group = invoice.rows
        invoice_total = invoice.total
        combined_amount = invoice.paid
        if invoice.credit_review:
            message = (
                f"Credit evidence for {_invoice_reference_description(group)} needs verification. "
                "No credit was applied or excess calculated."
            )
            issues.extend(_invoice_findings(checked, group, "invoice_credit_review", message))
            continue
        if invoice.incomplete_totals:
            message = (
                f"Only some payments for {_invoice_reference_description(group)} have a usable "
                "invoice total. No settlement or excess was calculated."
            )
            issues.extend(_invoice_findings(checked, group, "incomplete_invoice_total", message))
            continue
        if combined_amount is None and group["amount"].lt(0).any():
            message = (
                f"A negative transaction is linked to {_invoice_reference_description(group)}. "
                "Its effect on settlement is unknown. No invoice balance or excess was calculated."
            )
            issues.extend(_invoice_findings(checked, group, "negative_invoice_amount", message))
        if invoice.conflicting_totals:
            totals = ", ".join(f"{v:,.2f}" for v in sorted(group.loc[group["invoice_amount"].gt(0), "invoice_amount"].unique()))
            message = (
                f"Conflicting totals for {_invoice_reference_description(group)} "
                f"({group['currency'].iloc[0]} {totals}). Cannot determine the excess."
            )
            issues.extend(_invoice_findings(checked, group, "invoice_total_conflict", message))
            continue
        if combined_amount is None or invoice_total is None:
            continue
        if combined_amount <= invoice_total + invoice.settlement_tolerance(config.invoice_amount_tolerance):
            continue

        currency = str(group["currency"].iloc[0]).strip()
        invoice_reference = _invoice_reference_description(group)
        excess = combined_amount - invoice_total
        reason = (
            f"payments totalling {currency} {combined_amount:,.2f} against "
            f"{invoice_reference}, exceeding its invoice total of {currency} {invoice_total:,.2f} "
            f"by {currency} {excess:,.2f}"
        )
        if len(group) == 1:
            message = f"Recorded {reason}."
            issues.extend(_invoice_findings(checked, group, "invoice_overpayment", message))
            continue
        invoice_indexes = list(group.index)
        for offset, left_index in enumerate(invoice_indexes):
            for right_index in invoice_indexes[offset + 1 :]:
                add_match(left_index, right_index, reason)

    checked = checked.assign(_payee_key=_payee_match_keys(checked))
    payment_keys = ["_payee_key", "amount", "currency"]
    usable = checked[
        checked[payment_keys + ["transaction_id"]].notna().all(axis=1)
        & checked[["_payee_key", "currency", "transaction_id"]].ne("").all(axis=1)
        & ~checked.index.isin(invoice_managed_indexes)
    ].copy()

    # An invoice can be paid from different accounts. Only the time-window
    # fallback needs a common account and two valid dates.
    if "invoice_reference" in usable:
        usable["_invoice_key"] = invoice_keys_for_frame(usable)
        invoice_keys = [*payment_keys, "_invoice_key"]
        repeats = usable[usable.duplicated(invoice_keys, keep=False)]
        for _, group in repeats.groupby(invoice_keys, sort=False):
            reason = _invoice_reference_description(group)
            entries = list(group["transaction_id"].items())
            for offset, (left, left_id) in enumerate(entries):
                for right, right_id in entries[offset + 1:]:
                    if left_id != right_id:
                        add_match(left, right, reason)

    window_keys = ["account_id", *payment_keys]
    dated = usable[
        usable["account_id"].notna() & usable["account_id"].ne("")
        & usable["transaction_date"].notna()
        & usable.duplicated(window_keys, keep=False)
    ]
    for _, group in dated.groupby(window_keys, sort=False):
        ordered = group.sort_values("transaction_date")
        ordered_indexes = list(ordered.index)
        ordered_dates = ordered["transaction_date"].tolist()
        ordered_ids = ordered["transaction_id"].tolist()

        for offset in range(1, len(ordered)):
            days_between = (ordered_dates[offset] - ordered_dates[offset - 1]).days
            if (
                ordered_ids[offset] != ordered_ids[offset - 1]
                and days_between <= config.duplicate_payment_window_days
            ):
                add_match(
                    ordered_indexes[offset - 1],
                    ordered_indexes[offset],
                    (
                        "the same account, payee, amount and currency within "
                        f"{config.duplicate_payment_window_days} days"
                    ),
                )

    if not matches:
        return issues
    for index in checked.index:
        if index not in matches:
            continue

        row = checked.loc[index].to_dict()
        peer_ids = [
            _clean_optional(checked.loc[peer_index, "transaction_id"])
            for peer_index in matches[index]
        ]
        peer_ids = sorted({peer_id for peer_id in peer_ids if peer_id is not None})
        reasons = sorted(match_reasons.get(index, set()))
        related_ids = ", ".join(peer_ids)
        reason_text = " and ".join(reasons)
        position_index = checked.index.get_loc(index)
        position = source_row_number_at_position(checked, int(position_index))
        issues.append(
            make_issue(
                row_number=int(position),
                row=row,
                field="transaction_id",
                issue_type="possible_duplicate_payment",
                severity="warning",
                message=f"Resembles transaction(s) {related_ids} because it has {reason_text}.",
                related_record_id=related_ids,
            )
        )

    return issues


def _invoice_findings(
    checked: pd.DataFrame, group: pd.DataFrame, issue_type: str, message: str,
):
    affected = group
    if issue_type == "negative_invoice_amount":
        affected = group[group["amount"].lt(0)]
    elif issue_type == "incomplete_invoice_total":
        affected = group[group["amount"].gt(0) & ~group["invoice_amount"].gt(0).fillna(False)]
    for index, row in affected.iterrows():
        peers = group.loc[group.index != index, "transaction_id"].dropna()
        yield make_issue(
            row_number=source_row_number_at_position(checked, int(checked.index.get_loc(index))),
            row=row.to_dict(),
            field="invoice_amount" if issue_type in {"invoice_total_conflict", "incomplete_invoice_total"} else "amount",
            issue_type=issue_type,
            severity="warning",
            message=message,
            related_record_id=", ".join(sorted(filter(None, peers))) or None,
        )


def check_possible_split_payments(
    checked: pd.DataFrame,
    config: ValidationConfig,
    invoice_groups: list[InvoiceGroup] | None = None,
) -> list[ValidationIssue]:
    tolerance = float(config.invoice_amount_tolerance)
    if tolerance < 0:
        return []

    issues = []
    if invoice_groups is None:
        invoice_groups = reconcilable_invoice_groups(checked, tolerance)
    for invoice in invoice_groups:
        group = invoice.rows
        invoice_total = invoice.total
        combined_amount = invoice.paid
        if len(group) < 2 or invoice_total is None or combined_amount is None:
            continue
        transaction_ids = sorted(
            {
                transaction_id
                for transaction_id in group["transaction_id"].map(_clean_optional)
                if transaction_id is not None
            }
        )
        if len(transaction_ids) < 2:
            continue

        payment_amounts = pd.to_numeric(group["amount"], errors="coerce")
        settlement_tolerance = invoice.settlement_tolerance(tolerance)
        if max(payment_amounts.map(lambda v: Decimal(str(v)))) >= invoice_total - settlement_tolerance:
            continue

        if abs(combined_amount - invoice_total) > settlement_tolerance:
            continue

        currency = str(group["currency"].iloc[0]).strip()
        invoice_reference = _invoice_reference_description(group)
        for index, row in group.to_dict("index").items():
            transaction_id = _clean_optional(row["transaction_id"])
            related_ids = ", ".join(
                peer_id for peer_id in transaction_ids if peer_id != transaction_id
            )
            position = source_row_number_at_position(
                checked,
                int(checked.index.get_loc(index)),
            )
            issues.append(
                make_issue(
                    row_number=position,
                    row=row,
                    field="amount",
                    issue_type="possible_split_payment",
                    severity="warning",
                    message=(
                        f"This payment and transaction(s) {related_ids} share {invoice_reference}, "
                        f"payee and currency. Their combined payments of "
                        f"{currency} {combined_amount:,.2f} match the invoice total of "
                        f"{currency} {invoice_total:,.2f}, while no individual payment settles "
                        "the full invoice."
                    ),
                    related_record_id=related_ids,
                )
            )

    return issues


def credit_needs_review(values: pd.Series) -> pd.Series:
    credit = values.astype("string").fillna("").str.strip()
    return credit.ne("") & ~credit.str.fullmatch(r"[+-]?0+(?:[.]0+)?")


def reconcilable_invoice_groups(
    checked: pd.DataFrame,
    tolerance: float,
) -> list[InvoiceGroup]:
    required_columns = {
        "transaction_id",
        "amount",
        "currency",
        "counterparty",
        "invoice_reference",
    }
    if tolerance < 0 or not required_columns.issubset(checked.columns):
        return []

    working = checked.copy()
    for source, target in (
        ("counterparty", "_counterparty_key"),
        ("currency", "_currency_key"),
    ):
        working[target] = (
            working[source]
            .astype("string")
            .str.strip()
            .str.lower()
            .str.replace(r"\s+", " ", regex=True)
        )
    working["_counterparty_key"] = _payee_match_keys(checked)
    working["_invoice_key"] = invoice_keys_for_frame(working)
    working["_missing_id"] = _missing_mask(working["transaction_id"])

    usable = working[
        working["_counterparty_key"].notna()
        & working["_counterparty_key"].ne("")
        & working["_currency_key"].notna()
        & working["_currency_key"].ne("")
        & working["_invoice_key"].notna()
        & working["_invoice_key"].ne("")
    ]

    if "invoice_amount" not in usable:
        if not usable["amount"].lt(0).any():
            return []
        usable = usable.assign(invoice_amount=float("nan"))

    if "credit_note_amount" in usable:
        usable = usable.assign(_credit_review=credit_needs_review(usable["credit_note_amount"]))
    groups = []
    group_columns = ["_counterparty_key", "_currency_key", "_invoice_key"]
    for _, group in usable.groupby(group_columns, dropna=False, sort=False):
        amounts = group["amount"]
        negative = amounts.lt(0).any()
        supplied = group["invoice_amount"]
        valid = supplied.gt(0).fillna(False)
        totals = [Decimal(str(value)) for value in supplied[valid]]
        # Known totals can disagree even when another row cannot be assessed.
        if totals and max(totals) - min(totals) > Decimal(str(tolerance)):
            groups.append(InvoiceGroup(group, None, None, True))
            continue

        payment_totals = valid[amounts.gt(0)]
        complete = payment_totals.all()
        total = max(totals) if totals and complete else None
        if negative:
            # Preserve all evidence without deciding what the negative entry means.
            groups.append(InvoiceGroup(group, total, None, False))
            continue
        if not complete and payment_totals.any():
            # Never calculate settlement from just the rows that repeat a total.
            groups.append(InvoiceGroup(group, None, None, False, incomplete_totals=True))
            continue
        if total is None or amounts.isna().any():
            continue

        # Zero entries keep their own warning and contribute no payment.
        if amounts.eq(0).any():
            group = group[amounts.gt(0)]
            if group.empty:
                continue
            total = max(Decimal(str(value)) for value in group["invoice_amount"])
        if "_credit_review" in group and group["_credit_review"].any():
            groups.append(InvoiceGroup(group, total, None, False, credit_review=True))
            continue
        if group["_missing_id"].any():
            continue
        if len(group) > 1 and group["transaction_id"].nunique() < 2:
            continue
        paid = sum(Decimal(str(value)) for value in group["amount"])
        groups.append(InvoiceGroup(group, total, paid, False))

    return groups


def _payee_match_keys(checked: pd.DataFrame) -> pd.Series:
    """Prefer explicit vendor identity; never bridge missing IDs to known IDs by name."""
    names = checked["counterparty"].astype("string").str.strip().str.lower()
    names = names.str.replace(r"\s+", " ", regex=True).replace("", pd.NA)
    keys = "name:" + names
    if "vendor_id" in checked:
        # Preserve case and punctuation in identifiers to avoid merging distinct IDs.
        ids = checked["vendor_id"].astype("string").str.strip().replace("", pd.NA)
        keys = keys.where(ids.isna(), "id:" + ids)
    return keys


def rows_matching(dataframe: pd.DataFrame, mask: pd.Series):
    matched_mask = mask.fillna(False).astype(bool).to_numpy()
    positions = source_row_numbers(dataframe).loc[matched_mask].tolist()
    records = dataframe.loc[matched_mask].to_dict("records")

    for position, row in zip(positions, records):
        yield position, row


def invoice_key_for_row(row: dict) -> str | None:
    reference = _clean_optional(row.get("invoice_reference"))
    if not reference:
        return None
    if (_clean_optional(row.get("vendor_invoice_punctuation_rule")) or "").lower() == "preserve":
        return "literal:" + reference.upper()
    padding = (_clean_optional(row.get("vendor_invoice_zero_padding_rule")) or "").lower()
    return invoice_match_key(reference, preserve_padding=padding == "preserve")


def invoice_keys_for_frame(frame: pd.DataFrame) -> pd.Series:
    conventions = ["vendor_invoice_zero_padding_rule", "vendor_invoice_punctuation_rule"]
    if frame.columns.isin(conventions).any():
        fields = ["invoice_reference", *[key for key in conventions if key in frame]]
        return pd.Series([invoice_key_for_row(row) for row in frame[fields].to_dict("records")],
                         index=frame.index, dtype=object)
    return frame["invoice_reference"].map(invoice_match_key)


def invoice_match_key(value: object, *, preserve_padding: bool = False) -> str | None:
    """Return a comparison key without changing the invoice reference shown to users."""
    invoice_reference = _clean_optional(value)
    if invoice_reference is None:
        return None

    parts = re.findall(r"[A-Z]+|\d+", invoice_reference.upper())
    if not parts:
        return None

    # Keep boundaries between numeric sections (12-34 and 1-234 are distinct).
    key = []
    previous_number = False
    for part in parts:
        number = part.isdecimal()
        if previous_number and number:
            key.append("-")
        key.append((part.lstrip("0") or "0") if number and not preserve_padding else part)
        previous_number = number
    return "".join(key)


def _invoice_reference_description(group: pd.DataFrame) -> str:
    references = sorted(
        {
            reference
            for reference in group["invoice_reference"].map(_clean_optional)
            if reference is not None
        }
    )
    if len(references) == 1:
        return f"invoice/reference {references[0]}"

    joined_references = " and ".join(references)
    return (
        f"equivalent invoice/reference values {joined_references} "
        "after normalising punctuation, spacing, case and leading zeros"
    )


def make_issue(
    row_number: int | None,
    field: str,
    issue_type: str,
    severity: str,
    message: str,
    row: dict[str, Any] | None = None,
    transaction_id: str | None = None,
    dataset: str = "transactions",
    related_dataset: str | None = None,
    related_record_id: str | None = None,
) -> ValidationIssue:
    if row is not None:
        transaction_id = _clean_optional(row["transaction_id"])

    return ValidationIssue(
        row_number=row_number,
        transaction_id=transaction_id,
        field=field,
        issue_type=issue_type,
        severity=severity,
        message=message,
        dataset=dataset,
        related_dataset=related_dataset,
        related_record_id=related_record_id,
    )


def sort_issues(issues: list[ValidationIssue]) -> list[ValidationIssue]:
    return sorted(
        issues,
        key=lambda issue: (
            -1 if issue.row_number is None else issue.row_number,
            issue.field,
            issue.issue_type,
        ),
    )


def _missing_mask(series: pd.Series) -> pd.Series:
    return series.isna() | series.astype(str).str.strip().eq("")


def _clean_optional(value: object) -> str | None:
    if pd.isna(value):
        return None
    cleaned = str(value).strip()
    return cleaned or None
