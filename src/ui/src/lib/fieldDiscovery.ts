import type { DiscoveredField, MetadataResult } from "../api/gen";

const percent = new Intl.NumberFormat(undefined, {
  style: "percent",
  maximumSignificantDigits: 3,
});

export function fieldHint(field: DiscoveredField) {
  const hints: string[] = [field.type, field.origin];
  if (field.coverage != null)
    hints.push(`${percent.format(field.coverage)} coverage`);
  if (field.cardinality) {
    const { estimate, at_least } = field.cardinality;
    hints.push(`${at_least ? "≥" : "≈"}${estimate.toLocaleString()} distinct`);
  }
  return hints.join(" · ");
}

export function discoveryHint({ cost, truncated }: MetadataResult) {
  const mode = {
    metadata: "Metadata",
    sampled_scan: "Sampled scan",
    none: "No statistics",
  };
  const hints = [
    mode[cost.mode],
    cost.window_scoped ? "selected window" : "tenant-wide",
  ];
  if (cost.as_of) hints.push(`as of ${cost.as_of}`);
  else if (cost.mode === "metadata") hints.push("no statistics yet");
  if (cost.approximate) hints.push("approximate");
  if (cost.partial) hints.push("partial");
  if (truncated) hints.push("truncated");
  return hints.join(" · ");
}
