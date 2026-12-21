# Audit Rules and Risk Levels

Last updated: 2026-12-21

## Amount review threshold

Reviewers can choose one amount and currency for a run. The check selects each matching-currency transaction whose absolute amount meets or exceeds that value, including credits and receipts. The demo uses a labelled GBP 10,000 preset. Uploads with a blank amount skip this check and continue all other checks. A match adds the existing 65-point medium review signal. CSV and workbook exports record the applied settings.

This file lists the checks currently implemented by the audit engine. It is meant to make the review scope clear for developers, testers, and non-technical reviewers.

## Review Priority

The workbook now includes deterministic review-priority fields:

| Field | Meaning |
| --- | --- |
| `review_priority_score` | Rule-based score from 0-100. Multiple drivers add together and cap at 100. |
| `review_priority_band` | Low, medium, or high. The highest-risk signal controls the band. |
| `review_priority_drivers` | Human-readable reasons behind the score. |

These scores are audit-support review drivers, not fraud probabilities or audit conclusions.
High priority can mean an urgent data correction, not suspected wrongdoing.
Reconciled instalments alone contribute 10 points with a low band; other findings
can still raise priority. Finding severity and review-priority band are separate:
instalment observations retain their warning issue type for compatibility, but are
not automatically urgent.
Low-priority pattern drivers, such as a one-off counterparty, are only applied when the file has enough rows for the pattern to be meaningful.
For bank-style exports, the cleaner extracts a concise counterparty from narration text and preserves the full source narration in `description` for evidence.

## Risk Levels

| Severity / Signal | Workbook priority | Meaning |
| --- | --- | --- |
| `error` | High | Blocking or high-risk issue. The record or reference should be reviewed before relying on the audit output. |
| `warning` | Issue-specific | Usually medium; reconciled instalments and zero amounts are low-priority observations. The data may be valid. |

The workbook combines technical severities with issue-specific scoring rules in `review_findings` and `transaction_review`.

## ML / Anomaly Review

The `ml_anomalies` output is a separate anomaly-screening layer for review support. Its score is derived from a deterministic `scikit-learn` Isolation Forest; validation findings do not add points to the model score. It is not a fraud probability and should not be treated as an audit conclusion.

The model needs at least 50 usable training observations per currency. Identical signed amounts with the same currency, payee and normalised invoice reference count once for fitting. Each source row retains its result. Rows with invalid amounts or missing or malformed currencies have an unavailable assessment. A currency group with too few observations or no variation in its model inputs is also unavailable and is excluded from fitting.

Isolation Forest uses a 5% setting on training observations. The percentage of source rows flagged can differ when scores tie or a repeat has several source rows. Scores of 50 or above identify model flags. Scores are relative to the fitted population. Use `ml_model_status` and the decision value to identify available assessments in exports.

Current transaction-level drivers:

| Model feature / explanation | Meaning |
| --- | --- |
| Amount and amount rank | Model compares absolute amounts to the median positive magnitude and the distribution in the same currency. The 95th percentile provides separate context for selected rows, with no fixed amount floor. |
| Repeated invoice/reference | Same payee, normalised invoice reference, signed amount (rounded to two decimals) and currency. Both rows get the same repeat indicator. |
| Missing invoice/reference | The transaction has no invoice/reference value where that field exists. |
| Payee frequency | Share of usable reference transactions for the payee in the same currency. |

The synthetic benchmark (`sample_data/reduced_transactions_200_with_anomalies.csv`) selects 10 of 15 labelled rows, plus four unlabelled originals paired with labelled copies. It selects four of five duplicate pairs, two of five large amounts and four of five missing references. These results describe this fixture only. The context notes describe observed facts for investigation.

## Single-File Transaction Rules

These checks run against the transactions file.

| Rule | Issue type | Severity | What it detects | Reviewer action |
| --- | --- | --- | --- | --- |
| Required column check | `missing_column` | error | A required transaction column is not present. | Map the correct source column or request a corrected export. |
| Required value check | `missing_value` | error | A required field is blank on a transaction row. | Fill from source records or request a corrected export. |
| Amount parsing | `invalid_amount` | error | Amount cannot be parsed as money. In split bank columns a zero placeholder preserves the nonzero side (debit positive, credit negative). Two nonzero sides or an unreadable side require manual review. | Correct the amount format and rerun the audit. |
| Zero amount | `zero_amount` | warning | Amount is exactly zero. | Confirm whether it is a reversal, placeholder, or export error. |
| Large amount | `large_amount` | warning | Amount meets/exceeds the configured large-amount threshold. | Check approval evidence and supporting documents. |
| Date parsing | `invalid_date` | error | Transaction date cannot be parsed. | Correct the date format and rerun the audit. |
| Currency scope | `unsupported_currency` | warning | Currency is outside the configured allowed list. | Confirm whether the currency is valid for this audit. |
| Missing invoice/reference | `missing_invoice_reference` | warning | Optional invoice/reference column exists but is blank for the transaction. | Request the invoice, voucher, or payment reference and document the review outcome. |
| Duplicate transaction ID | `duplicate_transaction_id` | error | Same transaction ID appears more than once. | Check whether rows are duplicates, corrections, or separate payments with wrong IDs. |
| Possible duplicate payment | `possible_duplicate_payment` | warning | When a consistent invoice total is available, positive payments for the same payee, invoice, and currency exceed that total when combined. Invoice matching normalises case, spacing, punctuation and leading zeros while preserving separate number sections. For example, OPS-12-34 matches ops 012 034 but differs from OPS-1-234. Without usable totals, the same payee, currency, reference and signed amount can match across accounts and dates. The short-window check still requires the same account, payee, amount and currency and valid dates. | Compare the named payments with the invoice and payment evidence, then confirm whether every payment should exist. |
| Possible invoice overpayment | `invoice_overpayment` | warning | A single positive payment exceeds its invoice total by more than the configured tolerance (default 0.01). High priority, 70 points. | Verify the invoice and payment evidence. |
| Negative invoice entry needs review | `negative_invoice_amount` | warning | A negative transaction has an invoice reference, payee identity and currency. Medium priority, 60 points. | Check the sign convention and source records to establish what the entry changes before assessing settlement. |
| Incomplete invoice total | `incomplete_invoice_total` | warning | Some positive payments for one invoice have a usable positive invoice total while others have a blank, malformed, zero or negative total. Medium priority, 60 points. | Check the source invoice, correct the affected totals and rerun the review. |
| Conflicting invoice totals | `invoice_total_conflict` | warning | Positive invoice totals for the same payee, reference and currency differ by more than the tolerance. Medium priority, 60 points. | Verify amendments and correct the totals before estimating an excess. |
| Possible split payment | `possible_split_payment` | warning | Two or more positive payments have different transaction IDs but share a nonblank invoice/reference, payee, currency, and consistent invoice total. No individual payment equals the invoice total, but the payments reconcile to it when combined. Payment dates may differ. | Compare the named payments with the invoice and approval evidence, then confirm why the invoice was settled in parts. |
| Running balance integrity | `balance_movement_mismatch` | warning | A reported balance movement does not agree with the transaction amount after the statement sign convention is inferred from at least five reliable transitions. Ambiguous statements are not guessed. | Compare the row and preceding row with the source statement and check for omitted, duplicated, or incorrectly signed entries. |
| Payee concentration | `vendor_concentration` | warning | One payee represents at least the configured share of transaction value in a sufficiently large, varied currency population. Defaults: 40% share, at least 20 transactions, and at least 3 payees. Currencies are assessed separately. | Review procurement evidence, competitive sourcing, approvals, and the reason for the concentration. |

The reviewer sees one warning per negative entry and the linked rows for that invoice, even when the invoice total is absent. The system preserves the signed amounts and leaves the case total, amount paid, excess and remaining balance blank. It does not infer a refund, reversal or credit note, or classify the group as settled in instalments. Independent checks such as repeated transactions, conflicting invoice totals and the individual amount threshold can still apply.

For incomplete totals, the reviewer sees all rows for the payee, currency and normalised invoice reference. The warning identifies each affected positive payment. Case totals, paid amounts, excess and remaining balances stay blank, even when repeated amounts trigger an independent duplicate warning. Negative entries and conflicting supplied totals retain their existing review paths. If no payment has a usable total, the optional invoice comparison remains unavailable and duplicate checks still run.

Positive-only comparisons require a nonblank reference, usable amounts and a positive invoice total on each payment. Zero-value entries keep their own warning and are excluded from settlement calculations. Conflicting positive totals are reported even if another row has a missing or malformed value. When payment totals differ within tolerance, the highest supplied invoice total on a payment is used regardless of row order.

Duplicate and split-payment grouping prefers a nonblank `vendor_id` (trimmed,
with case and punctuation preserved). Rows without an ID fall back to payee names
normalised for case and whitespace. Different IDs are kept separate, and a row
without an ID is not linked to an identified vendor by name alone. Currency and
the existing invoice/account conditions still apply. This grouping uses supplied
identity data; it does not independently verify the vendor.

### Transaction-only regression sample

Upload `sample_data/detection_checks/transactions_2000.csv` without an amount threshold. The expected 90 row findings form 60 rule-based cases (20 negative invoice reviews, 20 possible invoice overpayments, 10 possible duplicates, 10 instalments). Separate model cases also appear. The synthetic scenarios and expected row IDs are defined in `tests/test_transaction_population.py`. These counts measure this fixture only.

## Multi-File Reconciliation Rules

These checks run when reference files are uploaded with transactions.

| Rule | Issue type | Severity | What it detects | Reviewer action |
| --- | --- | --- | --- | --- |
| Unknown vendor reference | `unknown_vendor_reference` | error | Transaction references a vendor missing from the vendor file. | Confirm whether the vendor should be approved or investigate the payment. |
| Possible vendor match | `possible_vendor_match` | warning | Exact vendor match failed, but a similar vendor name was found above the confidence threshold. | Review the suggested match and confirm whether the transaction should be linked to that vendor. |
| Vendor ID/name mismatch | `vendor_reference_mismatch` | warning | The payee name uniquely matches an approved vendor and the supplied ID is unknown or belongs to a different vendor. | Confirm the intended vendor and correct the transaction or vendor master reference. |
| Duplicate vendor key/name | `duplicate_vendor_reference` | error | Vendor file has duplicate normalized vendor IDs or names. | Correct or merge duplicate vendor master records. |
| Unknown beneficiary reference | `unknown_beneficiary_reference` | error | Transaction references a beneficiary missing from the beneficiary register. | Confirm beneficiary identity before approving payment. |
| Duplicate beneficiary key | `duplicate_beneficiary_reference` | error | Beneficiary file has duplicate beneficiary IDs. | Correct duplicate beneficiary records and check for overpayment risk. |
| Beneficiary overpayment | `beneficiary_overpaid` | error | Total payments to a beneficiary exceed `expected_amount` in the beneficiary register. | Confirm entitlement, approvals, and whether the excess payment should be recovered or explained. |
| Unknown budget line | `unknown_budget_line` | error | Transactions reference a budget line/category missing from the budget file. | Confirm the correct budget line or update the approved budget file. |
| Budget overspend | `budget_line_overspent` | error | Actual spend for a budget line exceeds `approved_amount`. | Review donor approval, budget amendments, and support for the overspend. |
| Duplicate budget key | `duplicate_budget_reference` | error | Budget file has duplicate budget line/category references. | Keep one authoritative row per budget reference. |

Beneficiary entitlement and budget comparisons use shared context fields when both files provide them: `currency`, `period`, `programme_id`, `project_id`, `donor`, and `location`. This prevents unrelated currencies, periods, programmes, or locations from being combined. The mapping layer recognizes common headers for these fields.

## Skipped Checks

Skipped checks are not findings. They tell reviewers which optional checks did not run.

| Check | When skipped | Meaning |
| --- | --- | --- |
| Vendor reconciliation | Vendors file not uploaded or no usable vendor columns found. | Vendor reference assurance is incomplete. |
| Beneficiary reconciliation | Beneficiary file not uploaded, required fields missing, or no usable expected amount matches a beneficiary and shared context. | Beneficiary reference assurance is incomplete. |
| Budget reconciliation | Budget file not uploaded, no usable budget line/category exists, or an approved amount is missing or invalid. | Budget-vs-actual assurance is incomplete. |

Entitlement and budget comparisons sum parsed amounts using decimal arithmetic. A missing or invalid limit skips the affected comparison and identifies the reference in `skipped_checks`. Other usable limits are still assessed.

## Current Scope Limitations

The system currently answers:

- whether transaction data is usable,
- whether common transaction quality issues exist,
- whether vendors and beneficiaries referenced by transactions exist in uploaded reference files,
- whether unmatched vendor references have a likely fuzzy name match that needs review,
- whether reference files contain duplicate keys.
- whether beneficiaries received more than expected.
- whether spend exceeds approved budget lines.
- whether running balances reconcile when the statement provides enough evidence to infer its sign convention.
- whether one payee represents a high share of transaction value within a currency population.
- whether partial payments for one payee and invoice reconcile to the invoice total.
- which findings and transaction rows should be reviewed first using deterministic priority scores.
- which transactions look unusual compared with the uploaded transaction population, using the separate ML/anomaly review output.

It does not establish that the uploaded population is complete unless a usable running balance is present. It also does not inspect approvals or source documents, confirm bank balances externally, test segregation of duties, or conclude whether fraud occurred.

## Planned Next Rules

| Planned rule | Risk question |
| --- | --- |
| Broader threshold structuring | Are payments without a shared invoice clustered just below review thresholds? |
| Timing anomalies | Are payments clustered around weekends, month-end, or project closeout? |
