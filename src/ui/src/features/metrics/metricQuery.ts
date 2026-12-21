// The metrics builder's structured query model. Compiled to the Query IR by
// api/ir/metrics.ts — this module owns only the data shape, its URL
// round-trip, and the letter bookkeeping (ref assignment) shared by the
// query rows and the formula box.

import {
  FILTER_OPS,
  isValidLabelName,
  type LabelFilter,
} from "../../lib/filters";

export type SpaceAgg = "sum" | "avg" | "min" | "max" | "count";

export const SPACE_AGGS: SpaceAgg[] = ["sum", "avg", "min", "max", "count"];

/**
 * Per-series range functions the Query IR's `aggregate` stage can express
 * (see docs/users/querying-ir.md, "Counter rate: rate/increase (v6)" and
 * "More range functions, across, and window (v7)").
 */
export type RangeFn =
  | "rate"
  | "increase"
  | "irate"
  | "avg_over_time"
  | "min_over_time"
  | "max_over_time"
  | "sum_over_time"
  | "count_over_time";

export const RANGE_FNS: RangeFn[] = [
  "rate",
  "increase",
  "irate",
  "avg_over_time",
  "min_over_time",
  "max_over_time",
  "sum_over_time",
  "count_over_time",
];

export interface RangeFnSpec {
  fn: RangeFn;
  /** The `across` reducer folding per-series values into each `by` group
   * (IR v7). Defaults to `sum` — the historical behaviour — when absent. */
  across?: SpaceAgg;
  /** The `window` lookback (a duration string like `5m`, IR v7). Defaults
   * to the query's `step` when absent. */
  window?: string;
}

export interface SpaceAggSpec {
  op: SpaceAgg;
  /** Group-by labels; empty aggregates every series into one. */
  by: string[];
}

export interface MetricQuery {
  /** Query letter (a, b, …) — display/formula reference. */
  ref: string;
  /** Metric name (from the IR's `metricNames` discovery). */
  metric: string;
  filters: LabelFilter[];
  /** Optional counter-rate function applied to the raw series. */
  range?: RangeFnSpec;
  /** Optional space aggregation applied outermost. */
  agg?: SpaceAggSpec;
}

export function emptyQuery(ref: string): MetricQuery {
  return { ref, metric: "", filters: [] };
}

function isLabelFilter(value: unknown): value is LabelFilter {
  return (
    value !== null &&
    typeof value === "object" &&
    typeof (value as LabelFilter).label === "string" &&
    typeof (value as LabelFilter).value === "string" &&
    FILTER_OPS.includes((value as LabelFilter).op)
  );
}

function isRangeFnSpec(value: unknown): value is RangeFnSpec {
  if (
    value === null ||
    typeof value !== "object" ||
    !RANGE_FNS.includes((value as RangeFnSpec).fn)
  ) {
    return false;
  }
  const spec = value as RangeFnSpec;
  if (spec.across !== undefined && !SPACE_AGGS.includes(spec.across)) {
    return false;
  }
  if (spec.window !== undefined && typeof spec.window !== "string") {
    return false;
  }
  return true;
}

function isSpaceAggSpec(value: unknown): value is SpaceAggSpec {
  return (
    value !== null &&
    typeof value === "object" &&
    SPACE_AGGS.includes((value as SpaceAggSpec).op) &&
    Array.isArray((value as SpaceAggSpec).by) &&
    (value as SpaceAggSpec).by.every((b) => typeof b === "string")
  );
}

function isMetricQuery(value: unknown): value is MetricQuery {
  if (value === null || typeof value !== "object") return false;
  const q = value as MetricQuery;
  if (
    typeof q.ref !== "string" ||
    typeof q.metric !== "string" ||
    !Array.isArray(q.filters) ||
    !q.filters.every(isLabelFilter)
  ) {
    return false;
  }
  if (q.range !== undefined && !isRangeFnSpec(q.range)) return false;
  if (q.agg !== undefined && !isSpaceAggSpec(q.agg)) return false;
  return true;
}

export interface BuilderState {
  queries: MetricQuery[];
  formula: string;
}

/**
 * Defensive JSON parse for the builder state round-tripped through the URL
 * (`?mq=` — see lib/urlState.ts's `metricQuery`). Malformed JSON or a value
 * that isn't shaped like a `BuilderState` degrades to `null` rather than
 * throwing, so a corrupted/hand-edited link falls back to an empty builder
 * instead of crashing.
 *
 * Also accepts the pre-formula encoding — a single `MetricQuery` object, not
 * wrapped in `{queries, formula}` — so a link produced before this change
 * keeps loading, seeded as a one-query builder with no formula.
 */
export function parseBuilderState(raw: string): BuilderState | null {
  if (raw === "") return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return null;
  }
  if (parsed === null || typeof parsed !== "object") return null;

  if ("queries" in parsed) {
    const s = parsed as { queries: unknown; formula: unknown };
    if (!Array.isArray(s.queries) || !s.queries.every(isMetricQuery)) {
      return null;
    }
    const refs = new Set(s.queries.map((q) => q.ref));
    if (refs.size === 0 || refs.size !== s.queries.length) return null;
    if (typeof s.formula !== "string") return null;
    return { queries: s.queries, formula: s.formula };
  }

  // Legacy single-query encoding.
  if (!isMetricQuery(parsed)) return null;
  return { queries: [parsed], formula: "" };
}

/** The reference letters a query can take, in assignment order. */
export const QUERY_REFS = "abcdefghij".split("");

/** Next unused ref letter for a set of queries. */
export function nextRef(queries: MetricQuery[]): string | undefined {
  const used = new Set(queries.map((q) => q.ref));
  return QUERY_REFS.find((r) => !used.has(r));
}

/** Whether a filter's label is well-formed enough to compile — mirrors the
 * IR's own field-name validation, so a half-typed filter row is silently
 * dropped from the compiled document rather than sent as a broken `where`. */
export function isCompilableFilter(f: LabelFilter): boolean {
  return isValidLabelName(f.label);
}
