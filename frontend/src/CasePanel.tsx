import { useEffect, useRef, useState } from "react";
import {
  ArrowLeft,
  ArrowRight,
  Check,
  ChevronDown,
  Expand,
  FileText,
  Minimize,
  Sparkles,
  Undo2,
} from "lucide-react";
import { date, humanField, money, statusLabels, text } from "./format";
import { Priority } from "./Queue";
import type {
  AuditRun,
  Decision,
  PaymentRecord,
  ReviewCase,
  ReviewStatus,
} from "./types";

function modelAvailability(payment: PaymentRecord): string {
  if (payment.model.decision != null) return `${payment.model.score} / 100`;
  const reasons: Record<string, string> = {
    insufficient_data: "too few usable comparison transactions",
    invalid_amount: "amount is not usable",
    missing_currency: "currency is missing",
    constant_population: "comparison transactions have no model feature variation",
  };
  const reason = payment.model.status && reasons[payment.model.status];
  return reason ? `Unavailable: ${reason}` : "Unavailable for this payment";
}

function PaymentTable({
  payments,
  context = false,
}: {
  payments: PaymentRecord[];
  context?: boolean;
}) {
  const [expanded, setExpanded] = useState<string | null>(null);
  return (
    <div className="case-payment-table">
      <table
        aria-label={context ? "Context payments" : "Payments in this case"}
      >
        <thead>
          <tr>
            <th>Transaction / source row</th>
            <th>Date</th>
            <th>Invoice reference</th>
            <th className="align-right">Payment</th>
            <th>Evidence</th>
          </tr>
        </thead>
        <tbody>
          {payments.map((payment) => (
            <PaymentRows
              key={payment.id}
              payment={payment}
              expanded={expanded === payment.id}
              onToggle={() =>
                setExpanded(expanded === payment.id ? null : payment.id)
              }
            />
          ))}
        </tbody>
      </table>
    </div>
  );
}

function PaymentRows({
  payment,
  expanded,
  onToggle,
}: {
  payment: PaymentRecord;
  expanded: boolean;
  onToggle: () => void;
}) {
  const transaction = payment.transaction;
  return (
    <>
      <tr>
        <th scope="row">
          <span className="mono">{text(transaction.transaction_id)}</span>
          <small>Source row {payment.row_number}</small>
        </th>
        <td>{date(transaction.transaction_date)}</td>
        <td className="mono">{text(transaction.invoice_reference)}</td>
        <td className="align-right">
          {money(transaction.amount, transaction.currency)}
          <small>{text(transaction.currency)}</small>
        </td>
        <td>
          <button
            className="case-text-button"
            onClick={onToggle}
            aria-expanded={expanded}
            aria-controls={`source-${payment.id}`}
          >
            {expanded ? "Hide" : "View"} imported row
            <ChevronDown size={13} />
          </button>
        </td>
      </tr>
      {expanded && (
        <tr>
          <td colSpan={5}>
            <div id={`source-${payment.id}`} className="member-source">
              <h4>Source row {payment.row_number} - imported values</h4>
              <p>
                Amounts, dates and mapped fields are normalised by the import
                process. This is not a literal copy of the original file.
              </p>
              <dl>
                {Object.entries(transaction).map(([field, value]) => (
                  <div key={field}>
                    <dt>{humanField(field)}</dt>
                    <dd>
                      {field.includes("amount")
                        ? money(value, transaction.currency)
                        : text(value)}
                    </dd>
                  </div>
                ))}
              </dl>
              <p>
                Rule-based review priority: {payment.audit_score} / 100.{" "}
                {payment.audit_drivers}
              </p>
              <p>
                Relative model score: {modelAvailability(payment)}
                . {payment.model.context}
              </p>
            </div>
          </td>
        </tr>
      )}
    </>
  );
}

export default function CasePanel({
  item,
  run,
  decision,
  draft,
  onDraft,
  onNote,
  onDecision,
  onClose,
  onNavigate,
  position,
  count,
  outside,
  focusMode,
  onFocusMode,
  canUndo,
  onUndo,
  onOpenCase,
}: {
  item: ReviewCase;
  run: AuditRun;
  decision?: Decision;
  draft: string;
  onDraft: (value: string) => void;
  onNote: () => void;
  onDecision: (value: ReviewStatus) => void;
  onClose: () => void;
  onNavigate: (value: "previous" | "next") => void;
  position: number;
  count: number;
  outside: boolean;
  focusMode: boolean;
  onFocusMode: () => void;
  canUndo: boolean;
  onUndo: () => void;
  onOpenCase: (id: string) => void;
}) {
  const heading = useRef<HTMLHeadingElement>(null);
  const scroll = useRef<HTMLDivElement>(null);
  useEffect(() => {
    scroll.current?.scrollTo(0, 0);
    heading.current?.focus({ preventScroll: true });
  }, [item.id]);
  const summary = item.invoice_summary;
  const primary = item.primary_finding;
  const primaryIsPayment =
    primary &&
    ["possible_split_payment", "possible_duplicate_payment"].includes(
      primary.technical_issue_type,
    );
  const types = new Set(item.findings.map((f) => f.technical_issue_type));
  const incomplete = item.findings.find(
    (finding) => finding.technical_issue_type === "incomplete_invoice_total",
  );
  const reasonCount = types.size;
  const split = types.has("possible_split_payment");
  const excess = summary && Number(summary.excess) > 0;
  const modelMembers = item.members.filter((member) => member.model.flagged);
  const unavailableMembers = item.members.filter((member) => member.model.decision == null);
  const status = decision?.status ?? "needs_review";
  const dates = item.members
    .map((m) => m.transaction.transaction_date)
    .filter(Boolean)
    .map(String)
    .sort();
  return (
    <section className="investigation" aria-label="Case investigation">
      <header className="investigation-toolbar">
        <button className="case-text-button" onClick={onClose}>
          <ArrowLeft size={15} />
          Back to cases
        </button>
        <label className="toolbar-review-decision">
          <span>Review decision</span>
          <select
            aria-label="Review decision"
            value={status}
            onChange={(event) => onDecision(event.target.value as ReviewStatus)}
          >
            {Object.entries(statusLabels).map(([value, label]) => (
              <option key={value} value={value}>
                {label}
              </option>
            ))}
          </select>
        </label>
        <div className="investigation-navigation">
          <button
            className="icon-button"
            aria-label="Previous case"
            title="Previous case"
            disabled={position <= 0}
            onClick={() => onNavigate("previous")}
          >
            <ArrowLeft size={16} />
          </button>
          <span>
            {position < 0 ? "Outside results" : `${position + 1} of ${count}`}
          </span>
          <button
            className="icon-button"
            aria-label="Next case"
            title="Next case"
            disabled={position < 0 || position >= count - 1}
            onClick={() => onNavigate("next")}
          >
            <ArrowRight size={16} />
          </button>
          <button
            className="icon-button focus-case"
            aria-label={
              focusMode ? "Show case navigator" : "Focus on this case"
            }
            title={focusMode ? "Show case navigator" : "Focus on this case"}
            onClick={onFocusMode}
          >
            {focusMode ? <Minimize size={16} /> : <Expand size={16} />}
          </button>
        </div>
      </header>
      {outside && (
        <div className="case-context-message" role="status">
          This case no longer matches your filters. Your evidence stays open
          until you choose another case.
        </div>
      )}
      <div className="investigation-scroll" ref={scroll}>
        <div className="investigation-heading">
          <div className="case-heading-meta">
            <Priority item={item} />
            <span>{item.category}</span>
            <span>{item.members.length} payments</span>
            <span>
              {reasonCount} review {reasonCount === 1 ? "reason" : "reasons"}
            </span>
          </div>
          <h2 ref={heading} tabIndex={-1}>
            {item.title}
          </h2>
          <p>
            {text(item.transaction.counterparty)}
            {item.transaction.invoice_reference
              ? ` / ${item.transaction.invoice_reference}`
              : ""}
          </p>
          {dates.length > 0 && (
            <small>
              {date(dates[0])}
              {dates[dates.length - 1] !== dates[0]
                ? ` to ${date(dates[dates.length - 1])}`
                : ""}
            </small>
          )}
        </div>
        <section className="investigation-section observed-section">
          <h3>What we observed</h3>
          {summary ? (
            <>
              {primary && !primaryIsPayment && (
                <p className="observed-fact">{primary.evidence}</p>
              )}
              <p className="observed-fact">
                {item.members.length === 1
                  ? "The recorded payment is"
                  : `${item.members.length} recorded payments total`}{" "}
                <strong>{money(summary.paid, summary.currency)}</strong> against
                a supplied invoice amount of{" "}
                <strong>{money(summary.invoice, summary.currency)}</strong>.
              </p>
              <div className="case-calculation">
                <div>
                  <span>Invoice amount</span>
                  <strong>{money(summary.invoice, summary.currency)}</strong>
                </div>
                <div>
                  <span>Total paid</span>
                  <strong>{money(summary.paid, summary.currency)}</strong>
                </div>
                <div
                  className={
                    excess ? "calculation-excess" : "calculation-balanced"
                  }
                >
                  <span>
                    {excess
                      ? "Potential excess"
                      : Number(summary.remaining) > 0
                        ? "Remaining amount"
                        : "Difference"}
                  </span>
                  <strong>
                    {money(
                      excess ? summary.excess : summary.remaining,
                      summary.currency,
                    )}
                  </strong>
                </div>
              </div>
            </>
          ) : (
            <>
              <p className="observed-fact">
                {primary
                  ? primary.evidence
                  : "The anomaly model identified a payment pattern that differs from other transactions in this file. No audit rule established an error."}
              </p>
              {types.has("negative_invoice_amount") && primary?.technical_issue_type !== "negative_invoice_amount" && (
                <p className="case-muted">
                  This invoice includes a negative entry. Settlement and excess are undetermined.
                </p>
              )}
              {incomplete && primary?.technical_issue_type !== "incomplete_invoice_total" && (
                <p className="case-muted">{incomplete.evidence}</p>
              )}
              {!incomplete && !types.has("negative_invoice_amount") && item.totals.map((total) => (
                <p className="case-value" key={total.currency}>
                  Recorded payment value{" "}
                  <strong>{money(total.amount, total.currency)}</strong>{" "}
                  <span>{total.currency}</span>
                </p>
              ))}
              {!incomplete && item.members.length > 1 &&
                types.has("possible_duplicate_payment") && (
                  <p className="case-muted">
                    A reliable invoice comparison is unavailable for this group.
                    Payment value is not an estimate of loss.
                  </p>
                )}
            </>
          )}
          {types.has("large_amount") && run.threshold_amount != null && (
            <p className="case-muted">
              The individual transaction reached the review threshold of {run.threshold_currency} {run.threshold_amount.toLocaleString("en-GB", { maximumFractionDigits: 20 })} by absolute value.
            </p>
          )}
        </section>
        <section className="investigation-section">
          <div className="section-heading">
            <h3>Payments in this case</h3>
            <span>{item.members.length} source rows</span>
          </div>
          {item.members.length ? (
            <PaymentTable key={item.id} payments={item.members} />
          ) : (
            <p>
              This finding concerns the file rather than an identifiable payment
              row.
            </p>
          )}
          {item.unresolved_links.length > 0 && (
            <div className="case-warning">
              <strong>Some linked evidence could not be included safely</strong>
              <p>
                {item.unresolved_links.join(", ")}. These references are
                unavailable, ambiguous or incompatible with this group. They
                were not used to combine payments or calculate potential excess.
              </p>
            </div>
          )}
        </section>
        <section className="investigation-section explanation-grid">
          <div>
            <h3>Why it may matter</h3>
            <p>
              {primary && !primaryIsPayment
                ? primary.why_it_matters
                : excess
                  ? "Recorded settlement exceeds the supplied invoice amount. If the records are complete and authoritative, the difference may require correction."
                  : split
                    ? "An invoice was settled in parts. That can be legitimate; the pattern alone does not establish an approval breach."
                    : (primary?.why_it_matters ??
                      "Unusual patterns can be legitimate. The model signal is a prompt for review, not evidence of fraud.")}
            </p>
          </div>
          <div>
            <h3>What remains uncertain</h3>
            <p>
              {summary
                ? "Invoice amendments, credits, reversals or an approved payment schedule may explain these records. Supporting documents have not been independently checked. This is not a confirmed loss."
                : types.has("missing_invoice_reference")
                  ? "A blank reference does not prove that no invoice or approved exception exists."
                  : "Source documents and approvals have not been independently verified. A finding does not establish that a payment is invalid."}
            </p>
          </div>
        </section>
        <section className="investigation-section">
          <h3>What to check next</h3>
          <ul className="case-next-actions">
            {[...new Set(item.findings.map((f) => f.recommended_action))].map(
              (action) => (
                <li key={action}>{action}</li>
              ),
            )}
            {!item.findings.length && (
              <>
                <li>Check the invoice, approval and business purpose against the imported payment.</li>
                <li>Compare the payment with similar transactions in the same currency and record why the pattern is expected or needs follow-up.</li>
              </>
            )}
          </ul>
        </section>
        {item.context_members.length > 0 && (
          <section className="investigation-section">
            <h3>Context payments</h3>
            <p className="case-muted">
              Supporting comparison rows, excluded from this case's payment
              totals.
            </p>
            <PaymentTable payments={item.context_members} context />
          </section>
        )}
        {item.related_case_ids.length > 0 && (
          <section className="investigation-section">
            <h3>Other cases involving these payments</h3>
            <p className="case-muted">
              Different review questions. Decisions and notes are kept
              separately.
            </p>
            {item.related_case_ids.map((id) => (
              <div key={id}>
                <button
                  className="case-text-button"
                  onClick={() => onOpenCase(id)}
                >
                  {run.review_cases.find((c) => c.id === id)?.title ?? id}
                  <ArrowRight size={13} />
                </button>
              </div>
            ))}
          </section>
        )}
        <section className="investigation-section">
          <details>
            <summary>
              <FileText size={15} />
              All original audit findings ({item.findings.length})
            </summary>
            {item.findings.map((finding) => (
              <article className="original-finding" key={finding.finding_id}>
                <h4>{finding.finding}</h4>
                <p>{finding.evidence}</p>
                <small>
                  Source row {finding.row_number ?? "not available"} /{" "}
                  {finding.finding_id}
                </small>
              </article>
            ))}
          </details>
          <details className="model-disclosure">
            <summary>
              <Sparkles size={15} />
              Supporting model evidence{" "}
              <span>
                {modelMembers.length
                  ? `${modelMembers.length} flagged payments`
                  : unavailableMembers.length === item.members.length && item.members.length > 0
                    ? "Assessment unavailable"
                    : "No flagged payments"}
              </span>
            </summary>
            <p>
              Audit priority reflects rule findings and review criteria. Model
              scores describe relative unusualness in the comparison population;
              neither score is a fraud probability. Each payment keeps its own
              model score. Do not add it to audit priority or compare it across
              uploads. Context notes describe observed characteristics, not
              measured contributions to the model decision. Amounts are not
              exchange-rate converted.
            </p>
            {unavailableMembers.length > 0 && (
              <p className="case-muted">
                {unavailableMembers.length} of {item.members.length} payments could
                not be assessed by the model. An unavailable assessment is not a
                low-risk result; audit findings still apply.
              </p>
            )}
            {item.members.map((member) => (
              <div className="member-model" key={member.id}>
                <strong>{text(member.transaction.transaction_id)}</strong>
                <span>
                  {modelAvailability(member)}
                </span>
                <p>{member.model.context}</p>
              </div>
            ))}
          </details>
        </section>
        <section className="investigation-section case-review-section">
          <h3>Review this case</h3>
          <p className="case-muted">
            Reviewed records your work; it does not confirm fraud or loss.
            Decisions and notes last for this session only.
          </p>
          <p>
            Current status: <strong>{statusLabels[status]}</strong>
          </p>
          <label className="case-note-label">
            Review note
            <textarea
              aria-label="Review note"
              rows={4}
              value={draft}
              onChange={(event) => onDraft(event.target.value)}
              placeholder="Record your evidence, explanation or follow-up question."
            />
          </label>
          <div className="case-note-actions">
            <span role="status">
              {draft !== (decision?.note ?? "")
                ? "Unsaved note - kept while you navigate"
                : decision?.note
                  ? "Note saved for this session"
                  : "Included in review exports when saved"}
            </span>
            <button
              className="button small"
              onClick={onNote}
              disabled={draft === (decision?.note ?? "")}
            >
              <Check size={14} />
              Save note
            </button>
          </div>
          {canUndo && (
            <button className="case-text-button" onClick={onUndo}>
              <Undo2 size={14} />
              Undo last review action
            </button>
          )}
        </section>
      </div>
    </section>
  );
}
