import type { MetadataResult } from "../../api/gen";
import { discoveryHint, fieldHint } from "../../lib/fieldDiscovery";
import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { values as describeValues } from "../../api/ir/discovery";
import { QueryError } from "../../components/QueryError";
import { SemanticInfo } from "../../components/SemanticKey";
import { SidebarResizer } from "../../components/SidebarResizer";
import { sidebarWidth } from "../../lib/sidebarWidth";
import { useSemantics } from "../../hooks/useSemantics";
import {
  deprecationLabel,
  type AttributeSemantics,
  type SemanticsMap,
} from "../../lib/semantics";
import { toggleInSet } from "../../lib/collections";
import type { LabelFilter } from "../../lib/filters";
import type { ResolvedRange } from "../../lib/time";
import { groupFields, type FieldGroup } from "./fieldGroups";

interface Props {
  labels: string[];
  discovery?: MetadataResult | null;
  loading?: boolean;
  error?: unknown;
  range: ResolvedRange;
  rangeKey: string;
  onAddFilter: (filter: LabelFilter) => void;
}

export function FieldSidebar({
  labels,
  discovery,
  loading,
  error,
  range,
  rangeKey,
  onAddFilter,
}: Props) {
  const [open, setOpen] = useState<string | null>(null);
  const [filterText, setFilterText] = useState("");
  const [collapsed, setCollapsed] = useState<ReadonlySet<string>>(
    () => new Set(),
  );

  const selected = discovery?.fields?.find((f) => f.name === open);
  const semantics = useSemantics(labels);
  const groups = useMemo(
    () => groupFields(labels, semantics),
    [labels, semantics],
  );

  const needle = filterText.trim().toLowerCase();
  const filtering = needle.length > 0;
  const visibleGroups = filtering
    ? groups
        .map((g) => ({
          ...g,
          labels: g.title.toLowerCase().includes(needle)
            ? g.labels
            : g.labels.filter((l) => l.toLowerCase().includes(needle)),
        }))
        .filter((g) => g.labels.length > 0)
    : groups;
  // `groupFields` only ever emits the sentinel "all" group on its own.
  const flat = groups[0]?.id === "all";

  const toggleGroup = (id: string) =>
    setCollapsed((prev) => toggleInSet(prev, id));

  return (
    <aside className="sidebar" aria-label="Fields">
      <SidebarResizer panel={sidebarWidth} />
      <div className="sidebar-head">Fields</div>
      <input
        type="search"
        className="sidebar-search"
        placeholder="Filter fields…"
        aria-label="Filter fields"
        value={filterText}
        onChange={(e) => setFilterText(e.target.value)}
      />
      <div className="fieldlist">
        {discovery && (
          <div className="fieldvals-note">{discoveryHint(discovery)}</div>
        )}
        {loading && <div role="status">Loading fields…</div>}
        {error != null && <QueryError what="fields" error={error} />}
        {!loading &&
          error == null &&
          (labels.length === 0 || !visibleGroups.length) && (
            <div className="fieldlist-empty" role="status">
              {filtering ? "No matching fields" : "No fields in this range"}
            </div>
          )}
        {visibleGroups.map((group) => (
          <FieldGroupSection
            key={group.id}
            group={group}
            flat={flat}
            collapsed={!filtering && collapsed.has(group.id)}
            onToggle={() => toggleGroup(group.id)}
            semantics={semantics}
            hint={selected && fieldHint(selected)}
            open={open}
            setOpen={setOpen}
            range={range}
            rangeKey={rangeKey}
            onAddFilter={onAddFilter}
          />
        ))}
      </div>
    </aside>
  );
}

function FieldGroupSection({
  group,
  flat,
  collapsed,
  onToggle,
  semantics,
  hint,
  open,
  setOpen,
  range,
  rangeKey,
  onAddFilter,
}: {
  group: FieldGroup;
  flat: boolean;
  collapsed: boolean;
  onToggle: () => void;
  semantics: SemanticsMap;
  hint?: string;
  open: string | null;
  setOpen: (label: string | null) => void;
  range: ResolvedRange;
  rangeKey: string;
  onAddFilter: (filter: LabelFilter) => void;
}) {
  return (
    <div className={flat ? undefined : "fieldgroup"}>
      {!flat && (
        <button
          className="fieldgroup-head"
          aria-expanded={!collapsed}
          onClick={onToggle}
        >
          <span aria-hidden="true">{collapsed ? "▸" : "▾"}</span>
          {group.title}
          <span className="fieldgroup-count">{group.labels.length}</span>
        </button>
      )}
      {!collapsed &&
        group.labels.map((label) => (
          <FieldRow
            key={label}
            label={label}
            semantics={semantics.get(label)}
            hint={hint}
            open={open === label}
            onToggle={() => setOpen(open === label ? null : label)}
            range={range}
            rangeKey={rangeKey}
            onAddFilter={onAddFilter}
          />
        ))}
    </div>
  );
}

function FieldRow({
  label,
  semantics,
  hint,
  open,
  onToggle,
  range,
  rangeKey,
  onAddFilter,
}: {
  label: string;
  semantics: AttributeSemantics | undefined;
  hint?: string;
  open: boolean;
  onToggle: () => void;
  range: ResolvedRange;
  rangeKey: string;
  onAddFilter: (filter: LabelFilter) => void;
}) {
  const depLabel = deprecationLabel(semantics?.deprecated);
  return (
    <div>
      <div className="field-row">
        <button
          className={`field ${open ? "open" : ""}`}
          data-known={semantics ? "" : undefined}
          aria-expanded={open}
          onClick={onToggle}
        >
          {semantics?.deprecated ? (
            <>
              <s>{label}</s>
              {depLabel && <span className="field-dep">{depLabel}</span>}
            </>
          ) : (
            label
          )}
        </button>
        <SemanticInfo name={label} semantics={semantics} />
      </div>
      {open && hint && <div className="fieldvals-note">{hint}</div>}
      {open && (
        <FieldValues
          label={label}
          range={range}
          rangeKey={rangeKey}
          onAddFilter={onAddFilter}
        />
      )}
    </div>
  );
}

function FieldValues({
  label,
  range,
  rangeKey,
  onAddFilter,
}: {
  label: string;
  range: ResolvedRange;
  rangeKey: string;
  onAddFilter: (filter: LabelFilter) => void;
}) {
  const { data, isPending, isError } = useQuery({
    queryKey: ["ir-log-field-values", label, rangeKey],
    queryFn: () => describeValues("logs", label, range),
    staleTime: 30_000,
  });

  if (isPending) return <div className="fieldvals-note">Loading…</div>;
  if (isError)
    return <div className="fieldvals-note">Could not load values</div>;
  if (!data || data.length === 0)
    return <div className="fieldvals-note">No values in this window</div>;

  return (
    <div className="fieldvals">
      {data.some((v) => v.partial) && (
        <div className="fieldvals-note">partial list</div>
      )}
      {data.map(({ value }) => (
        <button
          key={value}
          className="fieldval"
          title={`Add filter ${label} = ${value}`}
          onClick={() => onAddFilter({ label, op: "=", value })}
        >
          {value}
        </button>
      ))}
    </div>
  );
}
