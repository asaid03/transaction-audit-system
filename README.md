# Transaction Audit System

React investigation workspace backed by a FastAPI service and a pure-Python audit engine.

The web app supports transaction uploads, column mapping, a review queue, linked
payment evidence, separate audit/model scores, and reversible session decisions.
See [frontend/README.md](frontend/README.md) for setup and deployment.

Multi-file reconciliation, import profiles, and audit workbook generation remain
available in the Python engine and CLI; they are not yet exposed in the web app.

## What It Does

- Loads transaction files from CSV or Excel.
- Preserves raw values during ingestion so validation can report parsing issues clearly.
- Auto-detects common column names and supports manual schema mapping.
- Recognises vendor/supplier name columns as payees and keeps vendor metadata and credit-note amounts out of unrelated mapping suggestions.
- Applies conservative cleanup for bank-style transaction exports, including narration-based counterparty extraction.
- Saves dataset-scoped import profiles for repeat file formats.
- Runs single-file transaction validation checks.
- Preserves source-file row numbers through cleaning, findings, priority scoring, and anomaly output.
- Runs multi-file reconciliation against vendors, beneficiaries, and budgets.
- Suggests possible vendor matches when exact vendor matching fails but a high-confidence fuzzy name match exists.
- Adds deterministic review-priority scores, bands, and drivers for exception review.
- Checks positive GBP payments against recorded approval authority when approval fields are supplied. See [audit rules](AUDIT_RULES.md) for the optional columns and delegation requirements.
- Adds a separate transaction-level ML/anomaly review output whose score comes from `scikit-learn` Isolation Forest independently of deterministic audit findings. With consistent invoice totals, the model can compare combined payments against one invoice even when the payments differ in amount.
- Groups compatible rule-linked payments into review cases without changing detection or ML scores.
- Shows a case queue and nonmodal investigation workspace with invoice calculations, all linked payments, source rows, uncertainty, and next actions.
- Preserves search/filter context and case note drafts during navigation. Review decisions and saved notes are session-only, with Undo and case/member CSV exports.
- Records skipped checks when optional reference files are missing.
- Produces reviewer-friendly audit workbooks with findings, risk levels, recommended actions, and raw evidence.

## Current Workflows

### Single-File Validation

Use this when you only have a transaction file.

Checks include:

- missing required columns
- missing required values
- invalid amounts
- zero amounts and transactions meeting one optional same-currency amount threshold (the demo uses a visible GBP 10,000 preset)
- invalid dates
- unsupported currencies
- duplicate transaction IDs
- possible duplicate payments, including cumulative payments above a shared invoice total
- possible split payments where partial payments for the same vendor and invoice reconcile to the invoice total
- missing invoice/reference values when an invoice/reference column is present
- running-balance movements that do not reconcile, when a usable balance column exists
- high payee concentration in sufficiently large, varied populations, assessed separately by currency

Bank-style CSV exports with preamble rows, debit/credit split columns, narration fields, and footer totals can be cleaned before validation. See the realistic fixtures in `sample_data/realistic_bank_export.csv`, `sample_data/realistic_bank_export_29.csv`, `sample_data/realistic_mobile_money_export.csv`, and `sample_data/realistic_ledger_export.csv`.

### Multi-File Reconciliation

Use this when you have transactions plus reference files.

Supported files:

- transactions, required
- vendors/suppliers, optional
- beneficiaries, optional
- budget, optional

Checks include:

- transactions referencing vendors not found in the vendor file
- possible vendor matches that need human review
- transactions referencing beneficiaries not found in the beneficiary register
- duplicate vendor reference keys
- duplicate beneficiary reference keys
- beneficiaries paid more than their expected amount, when `expected_amount` is provided
- spend over approved budget lines, when a budget file is uploaded
- vendor ID/name disagreements and duplicate vendor names
- entitlement and budget comparisons separated by shared currency, period, programme, project, donor, or location context

Broader threshold structuring and timing anomaly checks are planned later.

## Audit Workbook

The multi-file audit workbook includes:

- `read_me`
- `summary`
- `review_findings`
- `finding_summary`
- `transaction_review`
- `ml_anomalies`
- `dataset_summary`
- `issue_counts`
- `transaction_issues`
- `reference_issues`
- `raw_issues`
- `skipped_checks`
- `schema_mappings`
- uploaded input datasets such as `transactions`, `vendors`, `beneficiaries`, and `budget`

Start with `review_findings`. It is the human-facing sheet with review-priority score, band, drivers, review status, finding explanation, recommended action, and evidence. Use `transaction_review` when you want a row-level priority queue, including rows with no technical issue. Use `ml_anomalies` for population-relative anomaly review, not as a fraud conclusion.

## Rules Reference

See [AUDIT_RULES.md](AUDIT_RULES.md) for the current rule list, risk levels, issue types, reviewer actions, skipped checks, and planned next rules.

## AI Agent Guidance

See [AGENTS.md](AGENTS.md) for repo-specific instructions for Codex, Claude, Cursor, and other coding agents. It captures the project rules around simplicity, surgical changes, testing, audit explainability, and the current roadmap.

## Run Locally

Create and activate a virtual environment, then install dependencies:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Build the frontend, then start the combined React/API service:

```powershell
npm --prefix frontend ci
npm --prefix frontend run build
.\run_app.ps1
```

Open http://127.0.0.1:8000. For frontend development with live reload, use the
[two-server setup](frontend/README.md#run-locally).

Run tests:

```powershell
.\.venv\Scripts\python.exe -B -m pytest -q
```

Run the Phase 2 sample CLI:

```powershell
.\.venv\Scripts\python.exe -m transaction_audit.bundle_cli `
  --transactions sample_data\phase2_transactions.csv `
  --vendors sample_data\phase2_vendors.csv `
  --beneficiaries sample_data\phase2_beneficiaries.csv `
  --budget sample_data\phase2_budget.csv
```

## Design Principles

- Keep React and FastAPI as UI and HTTP adapters.
- Keep validation and reconciliation as pure Python dataframe logic.
- Prefer deterministic, explainable rules before ML or AI.
- Avoid silently dropping bad data; return audit issues or skipped checks.
- Keep uploaded datasets separate until a specific reconciliation rule needs a join.
