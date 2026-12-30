import { useMemo, useState } from "react";
import { ArrowDownToLine, FileSpreadsheet, Search } from "lucide-react";
import { date, downloadCsv, money, text } from "./format";
import type { ModelRun, ModelPayment } from "./types";
import "./model-view.css";

const pageSize = 50;
const result = ({ model }: ModelPayment) =>
  model.decision == null
    ? "Unavailable"
    : model.flagged
      ? "Flagged"
      : "Unflagged";

function exportModel(rows: ModelPayment[]) {
  downloadCsv("ml-payments.csv", [
    [
      "source_row",
      "transaction_id",
      "transaction_date",
      "counterparty",
      "invoice_reference",
      "invoice_amount",
      "amount",
      "currency",
      "model_status",
      "model_score",
      "model_flagged",
      "model_decision",
      "model_context",
    ],
    ...rows.map(({ row_number, transaction: t, model: m }) => [
      row_number,
      t.transaction_id,
      t.transaction_date,
      t.counterparty,
      t.invoice_reference,
      t.invoice_amount,
      t.amount,
      t.currency,
      m.status,
      m.decision == null ? null : m.score,
      m.decision == null ? null : m.flagged,
      m.decision,
      m.context,
    ]),
  ]);
}

export default function ModelView({ run }: { run: ModelRun }) {
  const [search, setSearch] = useState("");
  const [filter, setFilter] = useState("All");
  const [sort, setSort] = useState("score");
  const [page, setPage] = useState(0);
  const payments = run.transactions;
  const rows = useMemo(() => {
    const query = search.trim().toLowerCase();
    return payments
      .filter((p) => {
        if (filter !== "All" && result(p) !== filter) return false;
        const t = p.transaction;
        return (
          !query ||
          [
            t.transaction_id,
            t.counterparty,
            t.invoice_reference,
            t.vendor_id,
          ].some((v) =>
            String(v ?? "")
              .toLowerCase()
              .includes(query),
          )
        );
      })
      .sort((a, b) => {
        const x = a.model.decision;
        const y = b.model.decision;
        const tie = a.row_number - b.row_number;
        if (x == null || y == null) return Number(x == null) - Number(y == null) || tie;
        if (sort === "closest") return Math.abs(x) - Math.abs(y) || tie;
        if (sort === "ascending") return x - y || tie;
        if (sort === "descending") return y - x || tie;
        return b.model.score - a.model.score || tie;
      });
  }, [payments, search, filter, sort]);
  const start = page * pageSize;
  const visible = rows.slice(start, start + pageSize);
  return (
    <section aria-label="ML results" className="ml-view">
      <div className="review-page-heading">
        <div>
          <h1>ML results</h1>
          <p>
            One result per payment. Scores reflect unusual patterns within this
            upload.
          </p>
        </div>
        <button
          className="button small"
          disabled={!rows.length}
          onClick={() => exportModel(rows)}
        >
          <ArrowDownToLine size={15} /> Export ML CSV
        </button>
      </div>
      <div className="review-source">
        <FileSpreadsheet size={16} />
        <strong>{run.filename}</strong>
        <span>{run.demo ? "Synthetic sample" : "Uploaded file"}</span>
        <span>Isolation Forest</span>
        <strong className="ml-off">Audit engine off</strong>
        <span>Flag threshold 50 / 100</span>
      </div>
      <details className="ml-help">
        <summary>How to read decision values</summary>
        <p>
          Zero is the cutoff. Negative values are flagged. Zero and positive values
          are unflagged. More negative values indicate more unusual payments in this upload.
          For example, −0.002 is just flagged and +0.002 is just unflagged.
        </p>
        <p>
          Choose “Closest to zero” for borderline results on both sides.
          The 0–100 ML score ranks payments within this upload. Neither value
          measures fraud probability or financial loss.
        </p>
      </details>
      <div className="case-controls">
        <label className="case-search">
          <Search size={16} />
          <input
            type="search"
            placeholder="Search payment, payee or invoice"
            aria-label="Search ML payments"
            value={search}
            onChange={(e) => {
              setSearch(e.target.value);
              setPage(0);
            }}
          />
        </label>
        <div
          className="case-source-filter"
          role="group"
          aria-label="ML selection"
        >
          {["All", "Flagged", "Unflagged", "Unavailable"].map((name) => (
            <button
              key={name}
              aria-pressed={filter === name}
              onClick={() => {
                setFilter(name);
                setPage(0);
              }}
            >
              {name}{" "}
              <b>
                {name === "All"
                  ? payments.length
                  : payments.filter((p) => result(p) === name).length}
              </b>
            </button>
          ))}
        </div>
      </div>
      <div className="ml-paging">
        <label>Sort by
          <select aria-label="Sort ML payments" value={sort} onChange={(event) => {
            setSort(event.target.value);
            setPage(0);
          }}>
            <option value="score">Highest ML score</option>
            <option value="closest">Closest to zero</option>
            <option value="ascending">Decision: lowest first</option>
            <option value="descending">Decision: highest first</option>
          </select>
        </label>
        <span role="status">
          {rows.length
            ? `${start + 1}–${start + visible.length} of ${rows.length} payments`
            : "No matching payments"}
        </span>
        {rows.length > pageSize && (
          <>
            <button
              className="button small"
              disabled={!page}
              onClick={() => setPage(page - 1)}
            >
              Previous
            </button>
            <button
              className="button small"
              disabled={start + pageSize >= rows.length}
              onClick={() => setPage(page + 1)}
            >
              Next
            </button>
          </>
        )}
      </div>
      <div
        className="ml-grid"
        key={JSON.stringify([search, filter, sort, page])}
        tabIndex={0}
        role="region"
        aria-label="Payment results"
      >
        <table aria-label="ML payments">
          <thead>
            <tr>
              <th>Payment</th>
              <th>Payee / invoice</th>
              <th>Amount</th>
              <th>ML score</th>
              <th>Decision value</th>
              <th>Model explanation</th>
            </tr>
          </thead>
          <tbody>
            {visible.map((p) => {
              const t = p.transaction;
              const m = p.model;
              return (
                <tr key={p.id}>
                  <td>
                    <strong>{text(t.transaction_id)}</strong>
                    <small>
                      {date(t.transaction_date)} · Row {p.row_number}
                    </small>
                  </td>
                  <td>
                    {text(t.counterparty)}
                    <small>{text(t.invoice_reference)}</small>
                  </td>
                  <td>
                    {money(t.amount, t.currency)}
                    <small>{text(t.currency)}</small>
                  </td>
                  <td>
                    <strong>{m.decision == null ? "—" : m.score}</strong>
                    <small className={m.flagged ? "ml-flag" : ""}>
                      {result(p)}
                    </small>
                  </td>
                  <td title={String(m.decision ?? "")}>
                    {m.decision == null ? "—" : m.decision.toPrecision(6)}
                  </td>
                  <td>{m.context}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      <p>
        Negative decisions are flagged. Unavailable payments have no score. The
        CSV includes all pages matching your filters.
      </p>
    </section>
  );
}
