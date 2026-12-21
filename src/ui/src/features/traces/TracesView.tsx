import { useQuery } from "@tanstack/react-query";
import { type CSSProperties, useId, useMemo, useRef, useState } from "react";
import { useNavigate } from "react-router";
import {
  type AttrValue,
  type LinkedFromView,
  type ProfileSummaryView,
  type SpanEventView,
  type TempoSpan,
} from "../../api/traceTypes";
import { fields as describeFields } from "../../api/ir/discovery";
import { ApiError } from "../../api/http";
import { fetchLinkedFrom, fetchTraceDetail } from "../../api/traceDetail";
import { EmptyState } from "../../components/EmptyState";
import { QueryError } from "../../components/QueryError";
import { SourceSnippet } from "../../components/SourceSnippet";
import { StacktraceLines } from "../../components/StacktraceLines";
import {
  STATUS_COLORS,
  STATUS_ORDER,
  fetchTraceLatencyHeatmap,
  fetchTraceVolume,
} from "../../api/traceVolume";
import { SignalHistogram } from "../../components/SignalHistogram";
import { AttributeKeyInput } from "../../components/AttributeKeyInput";
import { AttributeValue } from "../../components/AttributeValue";
import {
  AttributeSection,
  AttributeSummary,
  AttributeTable,
  DescriptionsToggle,
  type AttributeRowAction,
} from "../../components/AttributeTable";
import {
  MobileFiltersToggle,
  MobileSidebarDrawer,
} from "../../components/MobileSidebarDrawer";
import { SidebarResizer } from "../../components/SidebarResizer";
import {
  useVizPointer,
  VizTooltip,
  type VizTooltipRow,
} from "../../components/VizTooltip";
import { useSemantics } from "../../hooks/useSemantics";
import { useMobileSidebar } from "../../hooks/useMobileSidebar";
import { useAttrDescriptions } from "../../lib/attrDescriptions";
import { pivotRowActions } from "../../lib/attrPivots";
import {
  RESOURCE_IDENTITY_FIELDS,
  summarizeAttributes,
  type SummaryField,
} from "../../lib/attrSummary";
import { spanDetailWidth } from "../../lib/sidebarWidth";
import { liveRefetchInterval } from "../../lib/live";
import { goBackOr } from "../../lib/router";
import {
  codeLocationFromAttributes,
  repositoryHints,
} from "../../lib/sourceLocation";
import { useSourceContextEnabled } from "../../lib/useSourceContextEnabled";
import {
  errorRateClass,
  formatErrorRate,
  pluralCount,
} from "../../lib/vizFormat";
import { TraceFacets } from "./TraceFacets";
import { TraceVolumeAreaChart } from "./TraceVolumeAreaChart";
import { TraceVolumeHeatmap } from "./TraceVolumeHeatmap";
import {
  KIND_VALUES,
  facetField,
  facetableField,
  removeTraceFilter,
  traceFilterToParam,
  upsertTraceFilter,
  withDefaultTraceFilters,
  type TraceFilter,
} from "../../lib/traceFilters";
import {
  durationToSeconds,
  formatTimestamp,
  nanosToMs,
  rangeScopeKey,
  resolveRange,
  resolveStep,
  stepOptionsForRange,
  type ResolvedRange,
  type TimeRange,
} from "../../lib/time";
import {
  BUILTIN_DIMENSIONS,
  compositeKey,
  formatRate,
  groupLabel,
  KEY_SEP,
  NOT_SET,
  parseCompositeKey,
  parseGroupBy,
} from "../../lib/traceGroups";
import {
  DEFAULT_GROUP_SORT,
  GROUP_BUDGET,
  fetchTraceGroups,
  groupPinStages,
  type GroupGrain,
  type GroupSort,
} from "../../api/traceGroups";
import { fetchTraceGroupMembers } from "../../api/traceGroupMembers";
import { SkeletonLines, SkeletonRows } from "../explore/Skeleton";
import type { ExploreState, UpdateFn } from "../../lib/urlState";
import {
  buildWaterfall,
  formatDurationMs,
  rulerTicks,
} from "../../lib/waterfall";
import { traceToGraph } from "../../lib/traceToGraph";
import {
  ServiceGraph,
  type ServiceGraphEdge,
  type ServiceGraphNode,
} from "../../components/ServiceGraph";
import { fetchWindowTotal, looksUnresolved } from "./unresolvedGroup";
import { describeService, groupSpanAttributes } from "./spanAttributes";
import { SortTh, useSort } from "../../lib/sortTable";
import { MemberTable } from "../../components/MemberTable";
// Shared explore-view chrome (`.traces-body`, sidebar/facets, chips, the
// mobile drawer, `.svol-*` volume chart, ...) — normally loaded once via
// ExploreView, but this view depends on those classnames directly, so it
// owns the import too rather than assuming a parent already loaded it.
import "../explore/explore.css";
import "./traces.css";
import { useBreadcrumbLeaf } from "../shell/breadcrumbLeaf";

interface Props {
  state: ExploreState;
  update: UpdateFn;
}

/** OTel span kind -> a stable slot in the shared --svc-a..e palette (the
 * same one FlameGraph uses), so a kind's color means the same thing across
 * the app rather than being hash-bucketed per span name. */
const KIND_CLASS: Record<string, string> = {
  SERVER: "kind-server",
  CLIENT: "kind-client",
  INTERNAL: "kind-internal",
  PRODUCER: "kind-producer",
  CONSUMER: "kind-consumer",
};

function kindClass(kind: string | undefined): string {
  if (!kind) return "";
  return KIND_CLASS[kind.toUpperCase()] ?? "";
}

/** The kind's palette colour (what `.span-bar.kind-*` and the legend use). */
const KIND_SWATCH: Record<string, string> = {
  SERVER: "var(--svc-a)",
  CLIENT: "var(--svc-b)",
  INTERNAL: "var(--svc-c)",
  PRODUCER: "var(--svc-d)",
  CONSUMER: "var(--svc-e)",
};

/**
 * Rows of the waterfall hover tooltip: who ran the span (service, namespace,
 * version from the resource), its kind, duration, and status. Absent
 * namespace/version/kind stay listed, muted, so the layout is stable while
 * the pointer moves between spans.
 */
function spanTooltipRows(
  span: TempoSpan,
  durationMs: number,
  kind: string | undefined,
): VizTooltipRow[] {
  const optional = (label: string, value: unknown): VizTooltipRow =>
    value === undefined || value === ""
      ? { label, value: "–", muted: true }
      : { label, value: String(value) };
  return [
    { label: "service", value: span.serviceName },
    optional("namespace", span.attributes["resource.service.namespace"]),
    optional("version", span.attributes["resource.service.version"]),
    kind
      ? { swatch: KIND_SWATCH[kind.toUpperCase()], label: "kind", value: kind }
      : { label: "kind", value: "–", muted: true },
    { label: "duration", value: formatDurationMs(durationMs) },
    { label: "status", value: span.status },
  ];
}

/** Maps the pure `traceToGraph` derivation onto `ServiceGraph`'s props —
 * the metric line is time spent in the service, the mockup's "time in
 * service" figure. */
function traceGraphView(spans: TempoSpan[]): {
  nodes: ServiceGraphNode[];
  edges: ServiceGraphEdge[];
} {
  const { nodes, edges } = traceToGraph(spans);
  return {
    nodes: nodes.map((n) => ({
      id: n.service,
      label: n.service,
      failed: n.failed,
      external: n.external,
      metricLine: `${formatDurationMs(n.durationMs)} in service`,
    })),
    edges: edges.map((e) => ({
      from: e.from,
      to: e.to,
      count: e.count,
      failed: e.failed,
    })),
  };
}

type TraceViewMode = "waterfall" | "map" | "both";

/** A stable string for a filter set, used only as a react-query cache key
 * (the queries below take `filters` directly — see api/traceGroups.ts,
 * api/traceGroupMembers.ts — this just tells the cache when they changed). */
function filterCacheKey(filters: TraceFilter[]): string {
  return filters.map(traceFilterToParam).join(",");
}

export function TracesView({ state, update }: Props) {
  if (state.trace !== "") {
    return <TraceDetail key={state.trace} state={state} update={update} />;
  }
  return <TraceSearch state={state} update={update} />;
}

function TraceSearch({ state, update }: Props) {
  const [volumeView, setVolumeView] = useState<
    "histogram" | "area" | "heatmap"
  >("histogram");
  const mobileSidebar = useMobileSidebar();
  const rangeKey = rangeScopeKey(state);
  // The state may carry no kind filter (a fresh URL, a link from another
  // view): the default kinds apply on read, and every update writes the
  // full, explicit set back.
  const filters = withDefaultTraceFilters(state.traceFilters);
  const filterKey = filterCacheKey(filters);
  const dims = parseGroupBy(state.groupBy);
  // When a group is drilled into, the volume/heatmap charts at the top must
  // describe that group's spans — the same ones `GroupDetail`'s member list
  // shows — not the whole traces tab (see `groupPinStages`).
  const groupPins =
    state.group === ""
      ? []
      : groupPinStages(dims, parseCompositeKey(state.group, dims));
  const groupPinKey =
    state.group === "" ? "" : `${dims.join(",")}=${state.group}`;

  const resolvedForStep = resolveRange(state.range, Date.now());
  const step = resolveStep(resolvedForStep, state.step);
  // Deliberately keyed without `state.limit`: the volume aggregate covers the
  // whole window and must not move when the trace list's limit changes. It
  // does follow the filters, so the chart describes what the table shows.
  const refetchInterval = liveRefetchInterval(state.live);
  const volume = useQuery({
    queryKey: ["trace-volume", rangeKey, step, filterKey, groupPinKey],
    queryFn: () =>
      fetchTraceVolume(
        resolveRange(state.range, Date.now()),
        step,
        filters,
        groupPins,
      ),
    refetchInterval,
  });
  const latencyHeatmap = useQuery({
    queryKey: ["trace-latency", rangeKey, step, filterKey, groupPinKey],
    queryFn: () =>
      fetchTraceLatencyHeatmap(
        resolveRange(state.range, Date.now()),
        step,
        filters,
        groupPins,
      ),
    enabled: volumeView === "heatmap",
    refetchInterval,
  });

  const addFilter = (f: TraceFilter) =>
    update({ traceFilters: upsertTraceFilter(filters, f), group: "" });
  const removeFilter = (f: TraceFilter) =>
    update({ traceFilters: removeTraceFilter(filters, f), group: "" });
  // Multi-value facets (kind) show their selection in the sidebar checkboxes;
  // as chips they would be permanent clutter (a default set is always on).
  const chips = filters.filter((f) => !facetField(f.field)?.multi);

  return (
    <div className="traces-search">
      <div className="histo-wrap">
        <div className="trace-volume-head">
          <span>Span volume</span>
          <div
            className="trace-volume-mode"
            role="group"
            aria-label="Trace volume visualization"
          >
            <button
              type="button"
              aria-pressed={volumeView === "histogram"}
              onClick={() => setVolumeView("histogram")}
            >
              Histogram
            </button>
            <button
              type="button"
              aria-pressed={volumeView === "area"}
              onClick={() => setVolumeView("area")}
            >
              Area
            </button>
            <button
              type="button"
              aria-pressed={volumeView === "heatmap"}
              onClick={() => setVolumeView("heatmap")}
            >
              Heatmap
            </button>
          </div>
        </div>
        {volumeView === "heatmap" ? (
          latencyHeatmap.data ? (
            <TraceVolumeHeatmap
              heatmap={latencyHeatmap.data}
              label="Span latency"
            />
          ) : latencyHeatmap.isPending ? (
            <div className="trace-heatmap-empty">Loading…</div>
          ) : latencyHeatmap.isError ? (
            <QueryError what="latency" error={latencyHeatmap.error} />
          ) : null
        ) : volume.data ? (
          volumeView === "histogram" ? (
            <SignalHistogram
              series={volume.data}
              order={STATUS_ORDER}
              colors={STATUS_COLORS}
              rangeMs={resolvedForStep}
              stepMs={(durationToSeconds(step) ?? 60) * 1000}
              scale={state.scale}
              unit="spans"
              label="Span volume over time by status"
              onScaleChange={(scale) => update({ scale })}
              step={state.step}
              stepOptions={stepOptionsForRange(resolvedForStep)}
              onStepChange={(step) => update({ step })}
            />
          ) : (
            <TraceVolumeAreaChart
              series={volume.data}
              order={STATUS_ORDER}
              colors={STATUS_COLORS}
              rangeMs={resolvedForStep}
              stepMs={(durationToSeconds(step) ?? 60) * 1000}
              unit="spans"
              label="Span volume"
            />
          )
        ) : volume.isPending ? (
          <div className="trace-heatmap-empty">Loading…</div>
        ) : volume.isError ? (
          <QueryError what="span volume" error={volume.error} />
        ) : null}
      </div>
      {chips.length > 0 && (
        <div className="filter-chips" aria-label="Active filters">
          {chips.map((f) => {
            // An absent-value filter (see CatalogView.tsx's drillFilters)
            // has no value to show — "(not set)" says what it actually
            // means, the same label the group table uses for the same case.
            const display = f.op === "absent" ? NOT_SET : f.value;
            return (
              <button
                className="filter-chip chip"
                key={`${f.field}|${f.value}`}
                aria-label={`Remove filter ${f.field} = ${display}`}
                onClick={() => removeFilter(f)}
              >
                <span className="filter-chip-k">{f.field}</span>
                <span className="filter-chip-v">{display}</span>
                <span className="filter-chip-x">×</span>
              </button>
            );
          })}
        </div>
      )}
      <MobileFiltersToggle
        open={mobileSidebar.open}
        onToggle={mobileSidebar.toggle}
      />

      <div className="traces-body">
        <MobileSidebarDrawer
          open={mobileSidebar.open}
          onClose={mobileSidebar.close}
        >
          <TraceFacets
            range={resolvedForStep}
            rangeKey={rangeKey}
            filters={filters}
            onAddFilter={addFilter}
            onRemoveFilter={removeFilter}
            refetchInterval={refetchInterval}
          />
        </MobileSidebarDrawer>
        <div className="traces-main">
          <div className="traces-toolbar">
            <form
              className="trace-id-form"
              onSubmit={(e) => {
                e.preventDefault();
                const id = new FormData(e.currentTarget).get("traceId");
                if (typeof id === "string" && id.trim() !== "") {
                  update({ trace: id.trim() }, { push: true });
                }
              }}
            >
              <input
                name="traceId"
                aria-label="Trace ID"
                placeholder="Open trace by ID…"
              />
              <button type="submit" className="btn btn-primary">
                Open
              </button>
            </form>
            {state.group === "" && (
              <>
                <DimensionPickers
                  groupBy={state.groupBy}
                  update={update}
                  range={resolvedForStep}
                  rangeKey={rangeKey}
                />
                <GrainToggle grain={state.grain} update={update} />
              </>
            )}
          </div>

          {state.group === "" ? (
            <GroupList
              dims={dims}
              filters={filters}
              filterKey={filterKey}
              timeRange={state.range}
              rangeKey={rangeKey}
              grain={state.grain}
              rangeSeconds={rangeSeconds(state)}
              live={state.live}
              update={update}
            />
          ) : (
            <GroupDetail state={state} update={update} />
          )}
        </div>
      </div>
    </div>
  );
}

function rangeSeconds(state: ExploreState): number {
  const r = resolveRange(state.range, Date.now());
  return Math.max(1, (r.toMs - r.fromMs) / 1000);
}

function DimensionPickers({
  groupBy,
  update,
  range,
  rangeKey,
}: {
  groupBy: string;
  update: UpdateFn;
  range: ResolvedRange;
  rangeKey: string;
}) {
  const dims = parseGroupBy(groupBy);
  const primary = dims[0] ?? "";
  const secondary = dims[1] ?? "";
  const setDims = (next: string[]) =>
    update({ groupBy: next.filter((d) => d !== "").join(","), group: "" });
  return (
    <div className="group-pickers">
      <label className="group-by">
        Group by
        <select
          aria-label="Group by"
          value={primary}
          onChange={(e) => {
            const v = e.currentTarget.value;
            setDims([v, secondary === v ? "" : secondary]);
          }}
        >
          {dimensionOptions(primary).map((d) => (
            <option key={d} value={d}>
              {d}
            </option>
          ))}
        </select>
      </label>
      <label className="group-by">
        Then by
        <select
          aria-label="Then by"
          value={secondary}
          onChange={(e) => setDims([primary, e.currentTarget.value])}
        >
          <option value="">—</option>
          {dimensionOptions(secondary)
            .filter((d) => d !== primary && d !== "")
            .map((d) => (
              <option key={d} value={d}>
                {d}
              </option>
            ))}
        </select>
      </label>
      <CustomDimensionInput
        range={range}
        rangeKey={rangeKey}
        onSubmit={(dim) => setDims([dim, secondary])}
      />
    </div>
  );
}

/**
 * Free-text "group by attribute" input: the group table is a server-side
 * aggregate with no trace sample to derive attribute names from, so this is
 * how a user reaches a field the built-in dimensions don't cover. Suggests
 * the attribute keys actually observed in the window (`/api/search/tags`,
 * #1073) merged with schema-registry hits, the same combobox as the logs
 * tab's filter-key input (`FilterChips`) — see `AttributeKeyInput`.
 */
// Stable empty list so a pending tag query does not hand the combobox a
// fresh array (and a fresh suggestion memo) on every render.
const NO_TAGS: string[] = [];

function CustomDimensionInput({
  range,
  rangeKey,
  onSubmit,
}: {
  range: ResolvedRange;
  rangeKey: string;
  onSubmit: (dim: string) => void;
}) {
  const [value, setValue] = useState("");
  const tags = useQuery({
    queryKey: ["ir-trace-fields", rangeKey],
    queryFn: () =>
      describeFields("traces", range).then((fs) => fs.map((f) => f.name)),
    staleTime: 60_000,
  });

  const submit = (dim: string) => {
    const trimmed = dim.trim();
    if (trimmed === "") return;
    onSubmit(trimmed);
    setValue("");
  };

  return (
    <form
      className="group-custom"
      onSubmit={(e) => {
        e.preventDefault();
        submit(value);
      }}
    >
      <AttributeKeyInput
        value={value}
        onChange={setValue}
        onPick={submit}
        observed={tags.data ?? NO_TAGS}
        ariaLabel="Custom dimension"
        placeholder="Group by attribute…"
      />
    </form>
  );
}

/**
 * Options offered by a dimension picker: the built-ins, plus the currently
 * picked dimension if it isn't one of them — otherwise switching this picker
 * away and back would lose a dimension typed into the custom field.
 */
function dimensionOptions(picked: string): string[] {
  return picked === "" || (BUILTIN_DIMENSIONS as string[]).includes(picked)
    ? BUILTIN_DIMENSIONS
    : [...BUILTIN_DIMENSIONS, picked].sort();
}

function GrainToggle({
  grain,
  update,
}: {
  grain: GroupGrain;
  update: UpdateFn;
}) {
  return (
    <label className="group-by">
      Grain
      <select
        aria-label="Grain"
        value={grain}
        onChange={(e) =>
          update({ grain: e.currentTarget.value as GroupGrain, group: "" })
        }
      >
        <option value="traces">Traces</option>
        <option value="spans">Spans</option>
      </select>
    </label>
  );
}

function GroupList({
  dims,
  filters,
  filterKey,
  timeRange,
  rangeKey,
  grain,
  rangeSeconds,
  live,
  update,
}: {
  dims: string[];
  filters: TraceFilter[];
  filterKey: string;
  timeRange: TimeRange;
  rangeKey: string;
  grain: GroupGrain;
  rangeSeconds: number;
  live: boolean;
  update: UpdateFn;
}) {
  // Sorting is a server-side `order` stage (see api/traceGroups), so a new
  // sort must refetch rather than re-rank the fetched page.
  const [sort, toggle] = useSort(
    DEFAULT_GROUP_SORT.key,
    DEFAULT_GROUP_SORT.dir,
  );
  // Rate is count over a fixed window: it keeps its own header key so the
  // arrow follows the clicked column, but shares the count query and cache.
  const querySort: GroupSort = {
    key: sort.key === "rate" ? "n" : sort.key,
    dir: sort.dir,
  };
  const refetchInterval = liveRefetchInterval(live);
  const result = useQuery({
    queryKey: [
      "trace-groups",
      rangeKey,
      dims.join(","),
      grain,
      filterKey,
      querySort.key,
      querySort.dir,
    ],
    // Resolved fresh on every fetch (as the volume chart does), not hoisted
    // from a render captured before this call — a live refetch of a relative
    // range must slide the window forward with it, not repeat the exact same
    // one every 15s. The resolved bounds are carried on the result (rather
    // than re-resolved by the window-total query below) so a relative
    // range's shifting "now" can't put the two queries on different windows.
    queryFn: async () => {
      const range = resolveRange(timeRange, Date.now());
      const groups = await fetchTraceGroups(
        dims,
        range,
        filters,
        grain,
        querySort,
      );
      return { ...groups, range };
    },
    refetchInterval,
  });

  // #1070: an unresolvable dimension answers 200 with a single null-labelled
  // group holding the window total rather than erroring. A dimension that
  // resolves but that every remaining record simply lacks produces the same
  // *shape* legitimately, so the shape alone (`looksUnresolved`) only makes
  // it a suspect — confirming it needs the window total under the same
  // scope, fetched only when suspect.
  const suspect = result.data ? looksUnresolved(result.data.groups) : false;
  const resolvedRange = result.data?.range;
  const windowTotal = useQuery({
    // Keyed on the group query's own resolved bounds (not a fresh
    // `resolveRange` call) so this query only ever runs against the exact
    // window the group counts came from, and refetches in lockstep whenever
    // that window moves.
    queryKey: [
      "trace-window-total",
      rangeKey,
      grain,
      filterKey,
      resolvedRange?.fromMs,
      resolvedRange?.toMs,
    ],
    queryFn: () => fetchWindowTotal(resolvedRange!, filters, grain),
    enabled: suspect && resolvedRange !== undefined,
    refetchInterval,
  });
  const unresolved =
    suspect &&
    windowTotal.data !== undefined &&
    windowTotal.data === result.data!.groups[0]!.count;

  const pending = result.isPending || (suspect && windowTotal.isPending);
  const groups = unresolved ? [] : (result.data?.groups ?? []);
  const columns = dims.length + 6;
  const countLabel = grain === "spans" ? "Spans" : "Traces";
  const done = !pending && result.data !== undefined;
  // Trace grain scopes the aggregate to root spans only; a filter on a field
  // that only ever appears on a child span legitimately matches nothing.
  const rootGrainOnly =
    grain === "traces" && filters.some((f) => !facetField(f.field)?.multi);
  // Kind is a selection that is always on (Server/Client/Producer/Consumer
  // by default): when it hides everything, say so rather than "no groups".
  const kindsNarrowed =
    filters.filter((f) => f.field === "kind").length < KIND_VALUES.length;

  return (
    <>
      {result.isError && (
        <QueryError what="trace groups" error={result.error} />
      )}
      <div
        className="table-scroll"
        role="region"
        aria-label="Trace groups, scroll for more columns"
        tabIndex={0}
      >
        <table className="trace-table" aria-busy={pending}>
          <thead>
            <tr>
              {dims.map((d, i) => (
                <SortTh
                  key={d}
                  label={d}
                  sortKey={`dim:${i}`}
                  sort={sort}
                  toggle={toggle}
                />
              ))}
              <SortTh
                label={countLabel}
                sortKey="n"
                sort={sort}
                toggle={toggle}
                numeric
              />
              <SortTh
                label="Rate"
                sortKey="rate"
                sort={sort}
                toggle={toggle}
                numeric
                className="col-secondary"
              />
              <SortTh
                label="Errors"
                sortKey="errors"
                sort={sort}
                toggle={toggle}
                numeric
              />
              <SortTh
                label="P50"
                sortKey="p50"
                sort={sort}
                toggle={toggle}
                numeric
                className="col-secondary"
              />
              <SortTh
                label="P95"
                sortKey="p95"
                sort={sort}
                toggle={toggle}
                numeric
              />
              <SortTh
                label="Last seen"
                sortKey="last"
                sort={sort}
                toggle={toggle}
                firstDir="desc"
                className="col-secondary"
              />
            </tr>
          </thead>
          <tbody>
            {pending ? (
              <SkeletonRows
                rows={8}
                columns={columns}
                numericFrom={dims.length}
              />
            ) : (
              groups.map((g) => {
                const key = compositeKey(g.values);
                return (
                  <tr
                    key={key}
                    onClick={() => update({ group: key }, { push: true })}
                  >
                    <td>
                      <button className="trace-open">
                        {g.values[0] ?? NOT_SET}
                      </button>
                    </td>
                    {g.values.slice(1).map((v, i) => (
                      <td key={dims[i + 1]}>{v ?? NOT_SET}</td>
                    ))}
                    <td className="num">{g.count}</td>
                    <td className="num col-secondary">
                      {formatRate(g.count, rangeSeconds)}
                    </td>
                    <td
                      className={`num ${g.count > 0 ? errorRateClass(g.errors / g.count) : ""}`}
                    >
                      {formatErrorRate(g.errors, g.count)}
                    </td>
                    <td className="num col-secondary">
                      {formatDurationMs(g.p50Ms)}
                    </td>
                    <td className="num">{formatDurationMs(g.p95Ms)}</td>
                    <td className="col-secondary">
                      {formatTimestamp(nanosToMs(g.lastNs))}
                    </td>
                  </tr>
                );
              })
            )}
          </tbody>
        </table>
      </div>
      {unresolved && (
        <div className="view-note">
          &ldquo;{dims.join(", ")}&rdquo; isn&rsquo;t queryable for this tenant
          or window right now — pick a different dimension.
        </div>
      )}
      {done && !unresolved && groups.length === 0 && rootGrainOnly && (
        <EmptyState title="No groups in this range">
          Trace grain only inspects each trace's root span, and one of the
          active filters is on a field that only appears on a child span. Switch
          to span grain to see it.
        </EmptyState>
      )}
      {done && !unresolved && groups.length === 0 && !rootGrainOnly && (
        <EmptyState title="No groups in this range">
          {kindsNarrowed &&
            "Only the selected span kinds are included — Internal spans are off by default; adjust span.kind in the sidebar."}
        </EmptyState>
      )}
      {result.data?.truncated && (
        <div className="view-note">
          Showing the top {GROUP_BUDGET} groups by the current sort — narrow the
          time range or filters to see the rest.
        </div>
      )}
    </>
  );
}

function GroupDetail({
  state,
  update,
}: {
  state: ExploreState;
  update: UpdateFn;
}) {
  const rangeKey = rangeScopeKey(state);
  // Same default-kind read as the group table (see TraceSearch): the state
  // may name no kind filter, in which case the default remote-boundary
  // kinds apply. Both the key and the drill-in members query must agree
  // with the group table on what "this group" means.
  const filters = withDefaultTraceFilters(state.traceFilters);
  const filterKey = filterCacheKey(filters);
  const dims = parseGroupBy(state.groupBy);
  const values = parseCompositeKey(state.group, dims);

  // The dimension pins are server-side now (see api/traceGroupMembers) — this
  // returns exactly the group's members, newest first, bounded by the same
  // limit the rest of the traces tab uses.
  const membersQuery = useQuery({
    queryKey: [
      "trace-group-members",
      rangeKey,
      dims.join(","),
      values.join(KEY_SEP),
      state.grain,
      filterKey,
      state.limit,
    ],
    // Resolved fresh on every fetch, not once per render — a live refetch of
    // a relative range must slide the window forward with it (see GroupList
    // above for the same fix on the group table's own queries).
    queryFn: () =>
      fetchTraceGroupMembers(
        dims,
        values,
        resolveRange(state.range, Date.now()),
        filters,
        state.grain,
        state.limit,
      ),
    refetchInterval: liveRefetchInterval(state.live),
  });

  // At trace grain the root-span predicate makes every row a whole trace,
  // shown by its root span. At span grain a row is whatever span matched —
  // not necessarily the root — so labeling it "Root" would assert something
  // the data doesn't guarantee (exactly the misleading-label class #1070
  // exists to avoid).
  const isSpanGrain = state.grain === "spans";
  const memberNoun = isSpanGrain ? "span" : "trace";

  return (
    <>
      <div className="trace-head">
        <button className="backbtn" onClick={() => update({ group: "" })}>
          ← groups
        </button>
        <h3>{groupLabel(state.group)}</h3>
        <span className="tmeta">{dims.join(", ")}</span>
      </div>
      <MemberTable
        members={membersQuery.data}
        error={membersQuery.error}
        what={`${memberNoun}s`}
        identityLabel={isSpanGrain ? "Span" : "Root"}
        emptyMessage={`No ${memberNoun}s in this range`}
        // Always true (the query always applies a limit) — states the bound
        // rather than claiming truncation we can't detect here.
        footnote={`Showing up to ${pluralCount(state.limit, memberNoun)}, newest first.`}
        onOpenTrace={(traceId) => update({ trace: traceId }, { push: true })}
      />
    </>
  );
}

function TraceDetail({ state, update }: Props) {
  useBreadcrumbLeaf(state.trace.slice(0, 8));
  const [selected, setSelected] = useState<string | null>(null);
  const [viewMode, setViewMode] = useState<TraceViewMode>("waterfall");
  // Set by clicking a service node in the map; narrows the waterfall to
  // that service's spans until cleared (waterfall/both modes only — the
  // map itself always shows the whole trace).
  const [serviceFilter, setServiceFilter] = useState<string | null>(null);
  const mobileDetail = useMobileSidebar();
  // Waterfall hover tooltip: the shared VizTooltip, hosted on the (non-
  // scrolling) trace body so it can overlap the detail pane and isn't
  // affected by the waterfall's own scroll offset.
  const bodyRef = useRef<HTMLDivElement>(null);
  const pointer = useVizPointer(bodyRef);
  const [hoveredSpanId, setHoveredSpanId] = useState<string | null>(null);
  const tipId = useId();
  const navigate = useNavigate();
  // A trace opened by push (from the search list, a group, a log row, …)
  // leaves in-app history behind it; stepping out with Back rather than a
  // fresh `update({ trace: "" })` returns to wherever it was opened from
  // instead of always landing on the bare /traces list.
  const backToTraces = () => goBackOr(navigate, () => update({ trace: "" }));
  const clearHover = () => {
    setHoveredSpanId(null);
    pointer.clear();
  };
  // One Query IR read for the whole trace: spans with kind, status,
  // attribute containers, and events, plus the profiles captured during it.
  // The viewer's range is tried first; a trace opened by ID that lies
  // outside it is retried over a wide window (see fetchTraceDetail). The
  // range rides in the key so widening it (per the not-found copy below)
  // actually refetches instead of serving the same empty result.
  const trace = useQuery({
    queryKey: ["trace-detail", state.trace, rangeScopeKey(state)],
    queryFn: () =>
      fetchTraceDetail(state.trace, resolveRange(state.range, Date.now())),
  });
  // Spans of other traces that link into this one (a job's consumer span
  // pointing back at the request that enqueued it). Best effort: a failure
  // only drops the "Linked from" markers, never the trace itself.
  // "0" is the decoder's sentinel for a trace with no usable start time;
  // a lookup from the epoch would only miss the links.
  const linkedFromStart =
    trace.data?.startNs && trace.data.startNs !== "0"
      ? trace.data.startNs
      : undefined;
  const linkedFromQuery = useQuery({
    queryKey: ["trace-linked-from", state.trace, linkedFromStart],
    queryFn: () => fetchLinkedFrom(state.trace, linkedFromStart!),
    enabled: linkedFromStart != null,
  });
  const linkedFrom = useMemo(() => {
    const bySpan = new Map<string, LinkedFromView[]>();
    const spans = trace.data?.spans ?? [];
    if (spans.length === 0) return bySpan;
    const ids = new Set(spans.map((s) => s.spanId));
    // A link whose target span isn't in the trace (or names none) lands on
    // the root span rather than vanishing.
    const root = (spans.find((s) => s.parentSpanId === null) ?? spans[0]!)
      .spanId;
    for (const entry of linkedFromQuery.data ?? []) {
      const key = ids.has(entry.targetSpanId) ? entry.targetSpanId : root;
      bySpan.set(key, [...(bySpan.get(key) ?? []), entry]);
    }
    return bySpan;
  }, [trace.data, linkedFromQuery.data]);
  const spanKinds = useMemo(() => {
    const kinds: Record<string, string> = {};
    for (const s of trace.data?.spans ?? []) {
      if (s.kind) kinds[s.spanId] = s.kind;
    }
    return kinds;
  }, [trace.data]);
  const waterfall = useMemo(
    () => (trace.data ? buildWaterfall(trace.data.spans) : undefined),
    [trace.data],
  );
  // Built from the already-loaded spans — no extra request for the map.
  const graph = useMemo(
    () => (trace.data ? traceGraphView(trace.data.spans) : undefined),
    [trace.data],
  );
  const visibleRows = useMemo(
    () =>
      serviceFilter
        ? (waterfall?.rows.filter(
            (r) => r.span.serviceName === serviceFilter,
          ) ?? [])
        : (waterfall?.rows ?? []),
    [waterfall, serviceFilter],
  );

  if (trace.isError || (trace.isSuccess && trace.data === null)) {
    const notFound =
      !trace.isError ||
      (trace.error instanceof ApiError && trace.error.status === 404);
    return (
      <div className="trace-not-found" role={notFound ? "alert" : undefined}>
        <button className="backbtn" onClick={backToTraces}>
          ← traces
        </button>
        {notFound ? (
          <>
            <h3>Trace not found</h3>
            <p>
              <code>{state.trace}</code> wasn&rsquo;t found in the selected time
              window or the last 30 days. Trace storage is scoped by time — if
              you know roughly when it happened, widen the range and try again.
            </p>
          </>
        ) : (
          <QueryError what="the trace" error={trace.error} />
        )}
      </div>
    );
  }
  if (trace.isPending) {
    return (
      <div className="traceview" aria-busy="true">
        <SkeletonLines lines={10} />
      </div>
    );
  }

  if (!waterfall || !trace.data) return null;
  const traceData = trace.data;

  const openTraceLogs = () => {
    // A trace found by the wider ID lookup may be outside the visible range.
    // Leave room on both sides for clock skew between services.
    const current = resolveRange(state.range, Date.now());
    const start = waterfall.traceStartNs;
    const end = start + waterfall.traceDurationNs;
    const fromMs = Number(start / 1_000_000n);
    const toMs = Number((end + 999_999n) / 1_000_000n);
    const outside =
      start > 0n && (fromMs < current.fromMs || toMs > current.toMs);
    const paddingMs = 60_000;
    update(
      {
        signal: "logs",
        trace: "",
        raw: "",
        search: "",
        group: "",
        traceFilters: [],
        filters: [{ label: "trace_id", op: "=", value: traceData.traceId }],
        ...(outside && {
          range: {
            type: "absolute" as const,
            fromMs: Math.max(0, fromMs - paddingMs),
            toMs: toMs + paddingMs,
          },
        }),
      },
      { push: true },
    );
  };

  const hoveredRow = hoveredSpanId
    ? waterfall.rows.find((r) => r.span.spanId === hoveredSpanId)
    : undefined;
  const selectedRow =
    visibleRows.find((r) => r.span.spanId === selected) ??
    // An error span with no recorded exception (e.g. a root span that only
    // propagates a child's failure) would open to an empty Events section,
    // hiding the exception on whichever span actually recorded it.
    visibleRows.find(
      (r) =>
        r.span.status === "error" &&
        r.span.events.some((e) => e.name === "exception"),
    ) ??
    visibleRows.find((r) => r.span.status === "error") ??
    visibleRows[0];

  return (
    <div className="traceview">
      <div className="trace-head">
        <button className="backbtn" onClick={backToTraces}>
          ← traces
        </button>
        <h3>{traceData.rootTraceName}</h3>
        <span className="tmeta">
          {formatDurationMs(
            // The search API truncates durationMs; span extents are exact.
            traceData.durationMs > 0
              ? traceData.durationMs
              : Number(waterfall.traceDurationNs) / 1e6,
          )}{" "}
          · {pluralCount(waterfall.rows.length, "span")} ·{" "}
          {pluralCount(waterfall.services.length, "service")}
          {waterfall.errorCount > 0 && (
            <em className="tmeta-err error-text">
              {" "}
              · {pluralCount(waterfall.errorCount, "error")}
            </em>
          )}
        </span>
        <span className="trace-id">{traceData.traceId}</span>
        <div className="trace-volume-mode" role="group" aria-label="Trace view">
          <button
            type="button"
            aria-pressed={viewMode === "waterfall"}
            onClick={() => setViewMode("waterfall")}
          >
            Waterfall
          </button>
          <button
            type="button"
            aria-pressed={viewMode === "map"}
            onClick={() => setViewMode("map")}
          >
            Map
          </button>
          <button
            type="button"
            aria-pressed={viewMode === "both"}
            onClick={() => setViewMode("both")}
          >
            Both
          </button>
        </div>
        {viewMode !== "map" && selectedRow && (
          <MobileFiltersToggle
            open={mobileDetail.open}
            onToggle={mobileDetail.toggle}
            label="Details"
          />
        )}
      </div>
      {serviceFilter && viewMode !== "map" && (
        <div className="filter-chips" aria-label="Active filters">
          <button
            className="filter-chip chip"
            aria-label={`Clear service filter ${serviceFilter}`}
            onClick={() => setServiceFilter(null)}
          >
            <span className="filter-chip-k">service</span>
            <span className="filter-chip-v">{serviceFilter}</span>
            <span className="filter-chip-x">×</span>
          </button>
        </div>
      )}
      {(viewMode === "map" || viewMode === "both") && graph && (
        <div
          className="trace-map"
          role="group"
          aria-label="Services in this trace"
        >
          <h4 className="trace-map-title">Services in this trace</h4>
          <ServiceGraph
            nodes={graph.nodes}
            edges={graph.edges}
            selected={serviceFilter}
            onNodeClick={(id) =>
              setServiceFilter((current) => (current === id ? null : id))
            }
          />
        </div>
      )}
      {viewMode !== "map" && Object.keys(spanKinds).length > 0 && (
        <div className="span-kind-legend" aria-label="Span kind legend">
          {Array.from(new Set(Object.values(spanKinds)))
            .sort()
            .map((kind) => (
              <span key={kind} className={`legend-chip ${kindClass(kind)}`}>
                {kind}
              </span>
            ))}
        </div>
      )}
      {viewMode !== "map" && (
        <div className="trace-body viz-host" ref={bodyRef}>
          {/* A labelled group of native buttons, not a listbox: a proper
            listbox owes its `option`s a roving-focus keyboard pattern
            (arrow-key navigation, one tab stop) that this doesn't implement
            yet — that lands in a later pass. `aria-pressed` states each
            span's selection without asserting a pattern the markup doesn't
            back up. */}
          <div
            className="waterfall"
            role="group"
            aria-label="Spans"
            onPointerLeave={clearHover}
          >
            <div className="wf-ruler" aria-hidden="true">
              <span className="span-label" />
              <span className="wf-ruler-track">
                {rulerTicks(waterfall.traceDurationNs).map((tick) => (
                  <span
                    key={tick.pct}
                    className="wf-tick"
                    style={{ "--pct": tick.pct } as CSSProperties}
                  >
                    {tick.label}
                  </span>
                ))}
              </span>
              <span className="span-dur" />
            </div>
            {visibleRows.map((row) => (
              <button
                key={row.span.spanId}
                className="span-row"
                aria-pressed={selectedRow?.span.spanId === row.span.spanId}
                aria-describedby={
                  hoveredSpanId === row.span.spanId ? tipId : undefined
                }
                onClick={() => {
                  setSelected(row.span.spanId);
                  mobileDetail.show();
                }}
                onPointerMove={(e) => {
                  setHoveredSpanId(row.span.spanId);
                  pointer.track(e);
                }}
                onFocus={(e) => {
                  setHoveredSpanId(row.span.spanId);
                  pointer.anchorTo(e.currentTarget);
                }}
                onBlur={clearHover}
              >
                <span
                  className="span-label"
                  style={{ paddingLeft: row.depth * 16 }}
                >
                  <span className="span-svc">{row.span.serviceName}</span>
                  <span className="span-name">{row.span.name}</span>
                  <LinkMarks
                    outgoing={row.span.links?.length ?? 0}
                    incoming={linkedFrom.get(row.span.spanId)?.length ?? 0}
                  />
                </span>
                <span className="span-track">
                  <span
                    className={`span-bar ${kindClass(spanKinds[row.span.spanId])}${row.span.status === "error" ? " error" : ""}${row.extentInferred ? " inferred" : ""}`}
                    title={
                      row.extentInferred
                        ? "No duration recorded; drawn over its child spans"
                        : undefined
                    }
                    style={{
                      left: `${row.leftPct}%`,
                      width: `${row.widthPct}%`,
                    }}
                  />
                </span>
                <span
                  className={`span-dur${row.span.status === "error" ? " error" : ""}`}
                >
                  {formatDurationMs(row.durationMs)}
                </span>
              </button>
            ))}
          </div>
          {selectedRow && (
            <>
              <SidebarResizer panel={spanDetailWidth} />
              <MobileSidebarDrawer
                open={mobileDetail.open}
                onClose={mobileDetail.close}
                side="right"
              >
                <SpanDetail
                  span={selectedRow.span}
                  onOpenTraceLogs={openTraceLogs}
                  profiles={traceData.profiles}
                  kind={spanKinds[selectedRow.span.spanId]}
                  update={update}
                  traceFilters={state.traceFilters}
                  tenant={state.tenant}
                  linkedFrom={linkedFrom.get(selectedRow.span.spanId) ?? []}
                />
              </MobileSidebarDrawer>
            </>
          )}
          {hoveredRow && pointer.anchor && (
            <VizTooltip
              id={tipId}
              anchor={pointer.anchor}
              host={pointer.host}
              title={hoveredRow.span.name}
              rows={spanTooltipRows(
                hoveredRow.span,
                hoveredRow.durationMs,
                spanKinds[hoveredRow.span.spanId],
              )}
            />
          )}
        </div>
      )}
    </div>
  );
}

/** Collapsed Resource-section summary, in preference order — the first
 * present spelling of each field wins, then `+ N more`; the SDK language and
 * version are shown together as one `sdk go 1.28.0` entry. Built from the
 * shared resource-identity fields (`lib/attrSummary.ts`) plus the service
 * version (ahead of the pod/host/region identity fields), the k8s node, and
 * the sdk pair (trailing). */
const RESOURCE_SUMMARY_FIELDS: SummaryField[] = [
  ...RESOURCE_IDENTITY_FIELDS.slice(0, 3),
  { keys: ["service.version"] },
  RESOURCE_IDENTITY_FIELDS[3]!,
  { keys: ["k8s.node.name"] },
  ...RESOURCE_IDENTITY_FIELDS.slice(4),
  {
    keys: ["telemetry.sdk.language", "telemetry.sdk.version"],
    render: (found) => ({
      key: "sdk",
      value: [
        found.get("telemetry.sdk.language"),
        found.get("telemetry.sdk.version"),
      ]
        .filter(Boolean)
        .join(" "),
    }),
  },
];

function stringEntries(entries: [string, AttrValue][]): [string, string][] {
  return entries.map(([k, v]) => [k, String(v)]);
}

function SpanDetail({
  span,
  onOpenTraceLogs,
  profiles,
  kind,
  update,
  traceFilters,
  tenant,
  linkedFrom,
}: {
  span: TempoSpan;
  onOpenTraceLogs: () => void;
  profiles: ProfileSummaryView[];
  /** OTel span kind, when the IR row carried one. */
  kind: string | undefined;
  update: UpdateFn;
  /** The URL's raw trace filters, for the "+ filter" row action. */
  traceFilters: TraceFilter[];
  tenant: string;
  /** Spans of other traces linking to this span. */
  linkedFrom: LinkedFromView[];
}) {
  const groups = useMemo(
    () => groupSpanAttributes(span.attributes),
    [span.attributes],
  );
  const attributeKeys = useMemo(
    () => groups.flatMap((g) => g.entries.map(([k]) => k)),
    [groups],
  );
  const semantics = useSemantics(attributeKeys);
  // Every span/scope/resource attribute on this span, for a catalog pivot's
  // identity check (lib/attrPivots.ts) — it needs an entity's full identity,
  // not just the one row's own key/value.
  const attributeBag = useMemo(
    (): ReadonlyMap<string, string> =>
      new Map(groups.flatMap((g) => stringEntries(g.entries))),
    [groups],
  );
  const spanProfiles = profiles.filter((p) => p.spanId === span.spanId);
  const [showDescriptions, toggleDescriptions] = useAttrDescriptions();
  const [scopeExpanded, setScopeExpanded] = useState(false);
  const [resourceExpanded, setResourceExpanded] = useState(false);

  const spanGroup = groups.find((g) => g.label === "Span");
  const scopeGroup = groups.find((g) => g.label === "Scope");
  const resourceGroup = groups.find((g) => g.label === "Resource");
  const spanEntries = useMemo(
    () => (spanGroup ? stringEntries(spanGroup.entries) : []),
    [spanGroup],
  );
  const scopeEntries = useMemo(
    () => (scopeGroup ? stringEntries(scopeGroup.entries) : []),
    [scopeGroup],
  );
  const resourceEntries = useMemo(
    () => (resourceGroup ? stringEntries(resourceGroup.entries) : []),
    [resourceGroup],
  );
  const resourceSummary = useMemo(
    () => summarizeAttributes(resourceEntries, RESOURCE_SUMMARY_FIELDS),
    [resourceEntries],
  );
  // The span's own `code.file.path`/`code.line.number` (or pre-1.30
  // spelling), when the instrumentation recorded one — see
  // docs/users/explore-ui.md's "View source (GitHub)".
  // The wrapper label only makes sense when a snippet can actually be
  // offered; `SourceSnippet` gates itself the same way (react-query dedupes
  // the probe).
  const sourceContextEnabled = useSourceContextEnabled(tenant);
  const codeLocation = useMemo(
    () => codeLocationFromAttributes(span.attributes),
    [span.attributes],
  );
  const repoHints = useMemo(
    () => repositoryHints(span.attributes),
    [span.attributes],
  );

  const rowActions = (key: string, value: string): AttributeRowAction[] => {
    const actions: AttributeRowAction[] = [
      {
        label: "group by",
        ariaLabel: `Group by ${key}`,
        onClick: () =>
          update({ trace: "", groupBy: key, group: "" }, { push: true }),
      },
    ];
    const field = facetableField(key);
    if (field) {
      actions.push({
        label: "+ filter",
        ariaLabel: `Filter for ${key} = ${value}`,
        onClick: () =>
          update(
            {
              trace: "",
              traceFilters: upsertTraceFilter(traceFilters, { field, value }),
              group: "",
            },
            { push: true },
          ),
      });
    }
    actions.push(
      ...pivotRowActions(
        key,
        value,
        semantics.get(key),
        attributeBag,
        "traces",
        update,
      ),
    );
    return actions;
  };

  return (
    <aside className="span-detail" aria-label="Span details">
      <h4>{span.name}</h4>
      <div className="span-detail-sub">
        {kind && <span className={`kind-chip ${kindClass(kind)}`}>{kind}</span>}
        {describeService(span.serviceName, span.attributes)}
        {span.status === "error" && (
          <em className="tmeta-err error-text"> · error</em>
        )}
      </div>
      <button
        className="act-primary btn btn-primary"
        onClick={onOpenTraceLogs}
      >
        Logs for this trace →
      </button>
      {spanProfiles.map((p) => (
        <button
          key={p.profileId}
          className="btn"
          onClick={() =>
            update(
              {
                signal: "profiles",
                trace: "",
                profileId: p.profileId,
                profileUnit: p.sampleUnit,
              },
              { push: true },
            )
          }
        >
          Profile: {p.sampleType} →
        </button>
      ))}
      {span.events.length > 0 && (
        <>
          <AttributeSection title="Events" />
          <ul className="span-events">
            {span.events.map((event, i) => (
              <SpanEventItem
                key={i}
                event={event}
                spanStartNs={span.startNs}
                hints={repoHints}
                tenant={tenant}
              />
            ))}
          </ul>
        </>
      )}
      {span.links && span.links.length > 0 && (
        <>
          <AttributeSection title="Links" count={span.links.length} />
          <ul className="span-links" aria-label="Links">
            {span.links.map((link, i) => (
              <li key={i} className="span-link">
                <button
                  type="button"
                  className="span-link-open"
                  aria-label={`Open linked trace ${link.traceId}`}
                  onClick={() =>
                    update({ trace: link.traceId }, { push: true })
                  }
                >
                  <span className="span-link-trace">
                    {link.traceId.slice(0, 8)}
                  </span>
                  <span className="span-link-span">
                    span {link.spanId.slice(0, 8)}
                  </span>
                  <span aria-hidden="true">→</span>
                </button>
                {Object.entries(link.attributes).map(([k, v]) => (
                  <div className="span-event-attr" key={k}>
                    <span>{k}</span>
                    <AttributeValue
                      value={String(v)}
                      label={`value for ${k}`}
                    />
                  </div>
                ))}
              </li>
            ))}
          </ul>
        </>
      )}
      {linkedFrom.length > 0 && (
        <>
          <AttributeSection title="Linked from" count={linkedFrom.length} />
          <ul className="span-links" aria-label="Linked from">
            {linkedFrom.map((entry) => (
              <li
                key={`${entry.traceId}/${entry.spanId}`}
                className="span-link"
              >
                <button
                  type="button"
                  className="span-link-open"
                  aria-label={`Open linking trace ${entry.traceId}`}
                  onClick={() =>
                    update({ trace: entry.traceId }, { push: true })
                  }
                >
                  <span className="span-link-trace">
                    {entry.serviceName} {entry.name}
                  </span>
                  <span className="span-link-span">
                    {entry.traceId.slice(0, 8)}
                  </span>
                  <span aria-hidden="true">→</span>
                </button>
              </li>
            ))}
          </ul>
        </>
      )}
      <AttributeSection title="Span">
        <DescriptionsToggle
          checked={showDescriptions}
          onToggle={toggleDescriptions}
        />
      </AttributeSection>
      {codeLocation && sourceContextEnabled && (
        <div className="span-code-location">
          <span className="span-code-location-label">Code location</span>
          <SourceSnippet
            tenant={tenant}
            repository={repoHints.repository}
            gitRef={repoHints.ref}
            path={codeLocation.path}
            line={codeLocation.line}
          />
        </div>
      )}
      {spanGroup ? (
        <AttributeTable
          entries={spanEntries}
          semantics={semantics}
          layout="stacked"
          showDescriptions={showDescriptions}
          actions={rowActions}
        />
      ) : (
        <div className="view-note">No attributes recorded.</div>
      )}
      {scopeGroup && (
        <>
          <AttributeSection
            title="Scope"
            count={scopeGroup.entries.length}
            expanded={scopeExpanded}
            onToggle={() => setScopeExpanded((current) => !current)}
          />
          {scopeExpanded && (
            <AttributeTable
              entries={scopeEntries}
              semantics={semantics}
              layout="stacked"
              showDescriptions={showDescriptions}
              actions={rowActions}
            />
          )}
        </>
      )}
      {resourceGroup && (
        <>
          <AttributeSection
            title="Resource"
            count={resourceGroup.entries.length}
            expanded={resourceExpanded}
            onToggle={() => setResourceExpanded((current) => !current)}
          />
          {resourceExpanded ? (
            <AttributeTable
              entries={resourceEntries}
              semantics={semantics}
              layout="stacked"
              showDescriptions={showDescriptions}
              actions={rowActions}
            />
          ) : (
            <AttributeSummary summary={resourceSummary} />
          )}
        </>
      )}
    </aside>
  );
}

/** Time from span start to the event, e.g. "+15 ms"; null when the event
 * carries no timestamp (or one that doesn't parse) rather than showing NaN. */
function eventOffsetLabel(
  spanStartNs: string,
  eventTimeNs: string,
): string | null {
  if (!eventTimeNs) return null;
  try {
    const offsetMs = nanosToMs(eventTimeNs) - nanosToMs(spanStartNs);
    const sign = offsetMs < 0 ? "-" : "+";
    return `${sign}${formatDurationMs(Math.abs(offsetMs))}`;
  } catch {
    return null;
  }
}

/** When an event happened: wall-clock time (ms precision, local zone) with
 * the exact nanosecond timestamp on hover, and the offset from the span's
 * start. Timing marks such as the browser's `fetchStart`/`responseEnd`
 * carry nothing but this. */
function EventTime({
  spanStartNs,
  eventTimeNs,
}: {
  spanStartNs: string;
  eventTimeNs: string;
}) {
  const offset = eventOffsetLabel(spanStartNs, eventTimeNs);
  if (!eventTimeNs) return null;
  let clock: string | null;
  try {
    clock = formatTimestamp(nanosToMs(eventTimeNs));
  } catch {
    clock = null;
  }
  return (
    <span className="span-event-time">
      {clock && (
        <span
          data-testid="span-event-clock"
          title={`${eventTimeNs} ns since the epoch`}
        >
          {clock}
        </span>
      )}
      {clock && offset && " · "}
      {offset && <span>{offset}</span>}
    </span>
  );
}

/** One span event. Exceptions (name === "exception") get an error treatment
 * with message/type promoted and the stacktrace shown as preformatted text. */
/** Waterfall row marker for span links: an outgoing arrow when the span
 * links elsewhere, an incoming one when another trace links to it. */
function LinkMarks({
  outgoing,
  incoming,
}: {
  outgoing: number;
  incoming: number;
}) {
  if (outgoing === 0 && incoming === 0) return null;
  const label = [
    outgoing > 0 ? pluralCount(outgoing, "outgoing link") : null,
    incoming > 0 ? pluralCount(incoming, "incoming link") : null,
  ]
    .filter(Boolean)
    .join(", ");
  return (
    <span
      className="span-link-mark"
      title={label}
      role="img"
      aria-label={label}
    >
      {outgoing > 0 && "↗"}
      {incoming > 0 && "↙"}
    </span>
  );
}

function SpanEventItem({
  event,
  spanStartNs,
  hints,
  tenant,
}: {
  event: SpanEventView;
  spanStartNs: string;
  /** The span's own `vcs.*`/`service.version` hints for a "View source"
   * lookup, computed once by `SpanDetail` (`repositoryHints`) rather than
   * re-derived per event. */
  hints: { repository?: string; ref?: string };
  tenant: string;
}) {
  const isException = event.name === "exception";
  if (isException) {
    const message = event.attributes["exception.message"];
    const type = event.attributes["exception.type"];
    const stacktrace = event.attributes["exception.stacktrace"];
    const shown = new Set([
      "exception.message",
      "exception.type",
      "exception.stacktrace",
    ]);
    const rest = Object.entries(event.attributes).filter(
      ([k]) => !shown.has(k),
    );
    return (
      <li className="span-event span-event-err">
        <div className="span-event-head">
          <span className="span-event-name">exception</span>
          <EventTime
            spanStartNs={spanStartNs}
            eventTimeNs={event.timeUnixNano}
          />
          {type !== undefined && (
            <span className="span-event-type">
              <AttributeValue
                value={String(type)}
                label="value for exception.type"
              />
            </span>
          )}
        </div>
        {message !== undefined && (
          <div className="span-event-msg">
            <AttributeValue
              value={String(message)}
              label="value for exception.message"
            />
          </div>
        )}
        {stacktrace !== undefined && String(stacktrace) !== "" && (
          <div className="span-event-trace">
            <AttributeValue
              value={String(stacktrace)}
              label="value for exception.stacktrace"
            />
            <StacktraceLines
              text={String(stacktrace)}
              tenant={tenant}
              hints={hints}
            />
          </div>
        )}
        {rest.map(([k, v]) => (
          <div className="span-event-attr" key={k}>
            <span>{k}</span>
            <AttributeValue value={String(v)} label={`value for ${k}`} />
          </div>
        ))}
      </li>
    );
  }
  return (
    <li className="span-event">
      <div className="span-event-head">
        <span className="span-event-name">{event.name}</span>
        <EventTime spanStartNs={spanStartNs} eventTimeNs={event.timeUnixNano} />
      </div>
      {Object.entries(event.attributes).map(([k, v]) => (
        <div className="span-event-attr" key={k}>
          <span>{k}</span>
          <AttributeValue value={String(v)} label={`value for ${k}`} />
        </div>
      ))}
    </li>
  );
}
