import { useReducer } from "react";
import { RefreshButton } from "../../components/RefreshButton";
import { TimeRangePicker } from "../../components/TimeRangePicker";
import { CatalogView } from "../catalog/CatalogView";
import { ErrorsView } from "../errors/ErrorsView";
import { LogsView } from "../logs/LogsView";
import { MetricsView } from "../metrics/MetricsView";
import { ProfilesView } from "../profiles/ProfilesView";
import { TracesView } from "../traces/TracesView";
import { QueryView } from "../query/QueryView";
import { supportsLive } from "../../lib/live";
import { DEFAULT_RANGE } from "../../lib/time";
import type { ExploreState } from "../../lib/urlState";
import "./explore.css";

interface Props {
  state: ExploreState;
  update: (patch: Partial<ExploreState>) => void;
}

export function ExploreView({ state, update }: Props) {
  const [refreshRevision, refreshTail] = useReducer((n: number) => n + 1, 0);
  // Checked against a relative placeholder range so this isolates the
  // signal-only half of supportsLive's check, kept distinct from the range
  // check below so the button's title can name the actual reason.
  const liveUnsupportedView =
    !supportsLive(state.signal, DEFAULT_RANGE) ||
    (state.signal === "traces" && state.trace !== "") ||
    (state.signal === "profiles" &&
      (state.profileCompare || state.profileId !== ""));
  const liveUnsupportedRange = state.range.type === "absolute";
  const liveDisabled = liveUnsupportedView || liveUnsupportedRange;
  const liveTitle = liveUnsupportedView
    ? "Live tail isn't available on this view"
    : liveUnsupportedRange
      ? "Live tail needs a relative time range"
      : undefined;
  // Views read `state.live` straight from what they're handed to decide
  // whether to poll; when Live isn't actually available (wrong signal or an
  // absolute range) that must read false there too, or a view can keep
  // polling a fixed window after the toggle itself goes disabled.
  const viewState: ExploreState = liveDisabled
    ? { ...state, live: false }
    : state;
  return (
    <div className="explore">
      <div className="explore-controls">
        <div className="explore-controls-right">
          <TimeRangePicker
            range={state.range}
            onChange={(range) => update({ range })}
          />
          <RefreshButton onRefresh={refreshTail} />
          <button
            className="livebtn btn"
            aria-pressed={liveDisabled ? false : state.live}
            aria-disabled={liveDisabled}
            disabled={liveDisabled}
            title={liveTitle}
            onClick={() => update({ live: !state.live })}
          >
            <span className="live-pip" /> Live
          </button>
        </div>
      </div>

      {state.signal === "catalog" && (
        <CatalogView state={viewState} update={update} />
      )}
      {state.signal === "logs" && (
        <LogsView
          state={viewState}
          update={update}
          refreshRevision={refreshRevision}
        />
      )}
      {state.signal === "traces" && (
        <TracesView state={viewState} update={update} />
      )}
      {state.signal === "metrics" && (
        <MetricsView state={viewState} update={update} />
      )}
      {state.signal === "profiles" && (
        <ProfilesView state={viewState} update={update} />
      )}
      {state.signal === "errors" && (
        <ErrorsView state={viewState} update={update} />
      )}
      {state.signal === "query" && (
        <QueryView state={viewState} update={update} />
      )}
    </div>
  );
}
