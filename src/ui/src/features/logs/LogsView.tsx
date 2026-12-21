import { useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useState } from "react";
import { fieldMetadata } from "../../api/ir/discovery";
import {
  buildLogTailDoc,
  runLogRows,
  runLogVolume,
  toLogRows,
} from "../../api/ir/logs";
import {
  MobileFiltersToggle,
  MobileSidebarDrawer,
} from "../../components/MobileSidebarDrawer";
import { QueryError } from "../../components/QueryError";
import { useIrTail } from "../../hooks/useIrTail";
import { useMobileSidebar } from "../../hooks/useMobileSidebar";
import { upsertFilter, type LabelFilter } from "../../lib/filters";
import { pluralCount } from "../../lib/vizFormat";
import { liveRefetchInterval } from "../../lib/live";
import {
  durationToSeconds,
  rangeScopeKey,
  resolveRange,
  resolveStep,
  stepOptionsForRange,
} from "../../lib/time";
import type { ExploreState, UpdateFn } from "../../lib/urlState";
import { FieldSidebar } from "./FieldSidebar";
import { FilterChips } from "../../components/FilterChips";
import { Histogram } from "./Histogram";
import { LogList } from "./LogList";
// Shared explore-view chrome (`.logsview`, `.querybar`, `.logs-body`, the
// mobile drawer, ...) — normally loaded once via ExploreView, but this view
// depends on those classnames directly, so it owns the import too rather
// than assuming a parent already loaded it.
import "../explore/explore.css";

interface Props {
  state: ExploreState;
  update: UpdateFn;
  refreshRevision?: number;
}

export function LogsView({ state, update, refreshRevision = 0 }: Props) {
  const [searchDraft, setSearchDraft] = useState(state.search);
  const mobileSidebar = useMobileSidebar();

  // Re-clicking the Logs tab (crossSignalSearch drops `q`) or Back/Forward
  // change `state.search` without this component remounting; the draft must
  // follow rather than keep showing stale text over now-unfiltered rows.
  useEffect(() => {
    setSearchDraft(state.search);
  }, [state.search]);

  // Cache scope: time range plus tenant context, so switching tenants
  // refetches instead of serving another tenant's cached results.
  const rangeKey = rangeScopeKey(state);
  // Relative ranges resolve "now" per fetch so live mode slides forward.
  const range = () => resolveRange(state.range, Date.now());
  // Tighter than every other signal's default 15s poll — a live log tail
  // reads as broken if a burst of lines takes noticeably longer than a
  // glance to show up.
  const refetchInterval = liveRefetchInterval(state.live, 2_000);

  // Live mode over a relative range tails the IR endpoint: each poll reads
  // only what arrived since the last one, instead of re-running the window.
  const tailSeconds =
    state.live && state.range.type === "relative" ? state.range.seconds : null;
  const tailDoc = useMemo(
    () =>
      tailSeconds === null
        ? null
        : buildLogTailDoc(
            state.filters,
            state.search,
            tailSeconds,
            state.limit,
          ),
    [tailSeconds, state.filters, state.search, state.limit],
  );
  const tail = useIrTail(tailDoc, toLogRows, state.limit, {
    scope: JSON.stringify([rangeKey, refreshRevision]),
  });
  const tailing = tailDoc !== null;

  const logs = useQuery({
    queryKey: ["ir-logs", state.filters, state.search, rangeKey, state.limit],
    queryFn: () =>
      runLogRows(state.filters, state.search, range(), state.limit),
    enabled: !tailing,
  });
  const rows = useMemo(() => {
    if (tailSeconds === null) return logs.data;
    if (!tail.started) return undefined;
    // Cursor polls scan only the delta. Age out older lines even on idle polls.
    const cutoff = tail.serverNowMs - tailSeconds * 1_000;
    const visible = tail.rows.filter((row) => row.tsMs >= cutoff);
    return tail.error && !visible.length ? undefined : visible;
  }, [
    tailSeconds,
    logs.data,
    tail.started,
    tail.serverNowMs,
    tail.rows,
    tail.error,
  ]);
  const rowsError = tailing ? tail.error : logs.isError ? logs.error : null;

  const resolvedForStep = resolveRange(state.range, Date.now());
  const step = resolveStep(resolvedForStep, state.step);
  const histogram = useQuery({
    queryKey: ["ir-log-volume", state.filters, state.search, rangeKey, step],
    queryFn: () => runLogVolume(state.filters, state.search, range(), step),
    refetchInterval,
  });

  const fields = useQuery({
    queryKey: ["ir-log-fields", rangeKey],
    queryFn: () => fieldMetadata("logs", range()),
    staleTime: 60_000,
  });
  const labelNames = useMemo(
    () => fields.data?.fields?.filter((f) => f.filterable).map((f) => f.name) ?? [],
    [fields.data],
  );

  const addFilter = (f: LabelFilter) =>
    update({ filters: upsertFilter(state.filters, f) });

  const openTrace = (traceId: string) =>
    update({ signal: "traces", trace: traceId }, { push: true });

  return (
    <div className="logsview">
      <div className="querybar">
        <MobileFiltersToggle
          open={mobileSidebar.open}
          onToggle={mobileSidebar.toggle}
          label="Fields"
        />
        <FilterChips
          filters={state.filters}
          labels={labelNames}
          discovery={fields.data}
          onChange={(filters) => update({ filters })}
        />
        <form
          className="search-form"
          onSubmit={(e) => {
            e.preventDefault();
            update({ search: searchDraft });
          }}
        >
          <input
            type="search"
            className="search-input"
            placeholder="Search in log lines…"
            aria-label="Search in log lines"
            value={searchDraft}
            onChange={(e) => {
              const next = e.target.value;
              setSearchDraft(next);
              // The native "×" clears the box without firing submit;
              // an empty draft over a non-empty query would otherwise
              // leave stale rows filtered by a query the box no longer
              // shows.
              if (next === "" && state.search !== "") {
                update({ search: "" });
              }
            }}
          />
          {searchDraft !== state.search && (
            <button type="submit" className="btn btn-primary">Search</button>
          )}
        </form>
      </div>

      <div className="logs-body">
        <MobileSidebarDrawer
          open={mobileSidebar.open}
          onClose={mobileSidebar.close}
        >
          <FieldSidebar
            labels={labelNames}
            discovery={fields.data}
            loading={fields.isPending}
            error={fields.error}
            range={resolvedForStep}
            rangeKey={rangeKey}
            onAddFilter={addFilter}
          />
        </MobileSidebarDrawer>
        <div className="logs-main">
          {/* The row count describes the list below, not the chart: the
              histogram is a separate unlimited aggregate, so keeping the two
              in one box made a flat chart read as "truncated by the limit". */}
          <div className="logs-rowcount">
            <span className="logs-rowcount-n">
              {rows ? pluralCount(rows.length, "row") : "…"}
              {rows && rows.length === state.limit
                ? ` (latest ${state.limit}; narrow the time range or add filters to find older logs)`
                : ""}
            </span>
            {logs.isFetching && <span className="histo-note">updating…</span>}
          </div>
          {histogram.isError && !rowsError && (
            <QueryError what="log volume" error={histogram.error} />
          )}
          {histogram.data && (
            <div className="histo-wrap">
              <Histogram
                series={histogram.data}
                rangeMs={resolvedForStep}
                stepMs={(durationToSeconds(step) ?? 60) * 1000}
                scale={state.scale}
                onScaleChange={(scale) => update({ scale })}
                step={state.step}
                stepOptions={stepOptionsForRange(resolvedForStep)}
                onStepChange={(step) => update({ step })}
              />
            </div>
          )}
          {tailing &&
            tail.warnings.map((w, index) => (
              <div key={`${w.code}-${index}`} className="view-note" role="status">
                {w.message}
              </div>
            ))}
          {rowsError != null && <QueryError what="logs" error={rowsError} />}
          {!rows && rowsError == null && (
            <div className="loglist-empty">Loading…</div>
          )}
          {rows && (rows.length > 0 || !rowsError) && (
            <LogList
              filtered={state.filters.length > 0 || state.search !== ""}
              rows={rows}
              onAddFilter={addFilter}
              onOpenTrace={openTrace}
              update={update}
            />
          )}
        </div>
      </div>
    </div>
  );
}
