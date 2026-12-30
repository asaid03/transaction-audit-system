export type Band = "high" | "medium" | "low";
export type ReviewStatus =
  "needs_review" | "needs_attention" | "reviewed" | "dismissed";
export type Scope = "all" | "audit" | "model";
export type Value = string | number | boolean | null;
export interface Finding {
  finding_id: string;
  finding: string;
  evidence: string;
  why_it_matters: string;
  recommended_action: string;
  technical_issue_type: string;
  related_record_id: string;
  related_dataset: string;
  review_priority_score: number;
  row_number: number;
  review_priority_band: string;
}
export interface ModelPayment {
  id: string;
  row_number: number;
  transaction: Record<string, Value>;
  model: {
    score: number;
    band: Band;
    flagged: boolean;
    decision: number | null;
    context: string;
    status?: string;
  };
}
export interface PaymentRecord extends ModelPayment {
  audit_score: number;
  audit_band: Band;
  audit_drivers: string;
  findings: Finding[];
}
export interface ModelRun {
  ml_only: true;
  filename: string;
  demo: boolean;
  row_count: number;
  transactions: ModelPayment[];
}
export interface ReviewCase extends PaymentRecord {
  primary_finding: Finding | null;
  category: string;
  kind: string;
  title: string;
  members: PaymentRecord[];
  context_members: PaymentRecord[];
  unresolved_links: string[];
  related_case_ids: string[];
  totals: { currency: string; amount: string | null }[];
  invoice_summary: null | {
    currency: string;
    invoice: string;
    paid: string;
    excess: string;
    remaining: string;
  };
}
export interface AuditRun {
  ml_only?: false;
  filename: string;
  demo: boolean;
  row_count: number;
  date_start: string | null;
  date_end: string | null;
  mapping: Record<string, string>;
  columns: string[];
  cases: PaymentRecord[];
  transactions: PaymentRecord[];
  review_cases: ReviewCase[];
  cleaning: string[];
  finding_count: number;
  threshold_amount: number | null;
  threshold_currency: string | null;
  threshold_basis: string;
  threshold_comparison: ">=";
  threshold_coverage: Record<string, number | null>;
  model_available: boolean;
  unlinked_findings: Finding[];
}
export interface FileInspection {
  threshold_preset: { currency: string; amount: number };
  filename: string;
  row_count: number;
  columns: string[];
  fields: string[];
  suggested_columns: Record<string, string[]>;
  mapping: Record<string, string>;
  missing_required: string[];
  sample: Record<string, Value>[];
  cleaning: string[];
}
export interface Decision {
  status: ReviewStatus;
  note: string;
}
