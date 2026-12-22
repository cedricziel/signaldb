import { useState, type ReactNode } from "react";
import { useQueries } from "@tanstack/react-query";
import { runIrQuery } from "../../api/queryIr";
import { CATALOG_SOURCES } from "../../api/sourceFields";
import { formatDate, formatTimestamp } from "../../lib/time";
import type { ExploreState } from "../../lib/urlState";

async function history(source: string, type: string) {
  const result = await runIrQuery({
    irVersion: 17,
    from: source,
    result: "metadata",
    // The IR requires a range. Entity history is explicitly unwindowed.
    range: { from: "now-1h", to: "now" },
    pipeline: [
      { describe: { target: "entities", entity_type: type || undefined } },
    ],
  });
  if (result.metadata?.kind !== "entities")
    throw new Error("Missing entity metadata");
  return result.metadata;
}

function timestamp(micros: number) {
  const ms = micros / 1000;
  return `${formatDate(ms)} ${formatTimestamp(ms)}`;
}

function attributes(value: unknown) {
  if (!value || typeof value !== "object" || !Object.keys(value).length)
    return "—";
  return Object.entries(value).map(([key, v]) => (
    <div key={key}>
      <span className="catalog-sub">{key}</span> {JSON.stringify(v)}
    </div>
  ));
}

export function EntityHistory({
  state,
  viewSwitch,
}: {
  state: ExploreState;
  viewSwitch: ReactNode;
}) {
  const [type, setType] = useState("");
  const results = useQueries({
    queries: CATALOG_SOURCES.map((source) => ({
      queryKey: ["catalog-history", state.tenant, state.dataset, source, type],
      queryFn: () => history(source, type),
      staleTime: 30_000,
    })),
  });
  const pending = results.some((r) => r.isPending);
  const unavailable = CATALOG_SOURCES.filter((_, i) => results[i]?.isError);
  const truncated = CATALOG_SOURCES.filter(
    (_, i) => results[i]?.data?.truncated,
  );
  const rows = results
    .flatMap((r, i) =>
      (r.data?.entities ?? []).map((row) => ({
        ...row,
        source: CATALOG_SOURCES[i],
      })),
    )
    .sort((a, b) => b.last_seen - a.last_seen);
  return (
    <div className="catalog">
      <div className="catalog-main">
        <div className="catalog-headline">
          <span className="catalog-title">Entity history</span>
          <span className="catalog-sub">
            All retained observations by signal, independent of the time picker
          </span>
          <div className="catalog-headline-switch">{viewSwitch}</div>
        </div>
        <form
          className="catalog-headline"
          onSubmit={(event) => {
            event.preventDefault();
            setType(
              String(
                new FormData(event.currentTarget).get("type") ?? "",
              ).trim(),
            );
          }}
        >
          <input
            type="search"
            className="search-input"
            name="type"
            placeholder="Registry type, e.g. process"
            aria-label="Registry entity type"
          />
          <button className="btn" type="submit">
            Apply
          </button>
          <button className="btn" type="reset" onClick={() => setType("")}>
            Clear
          </button>
        </form>
        {unavailable.length > 0 && (
          <p role="alert">Unavailable signals — {unavailable.join(", ")}</p>
        )}
        {truncated.length > 0 && (
          <p role="status">
            Truncated at 1,000 instances per signal — {truncated.join(", ")}.
            Filter by registry type to narrow the results.
          </p>
        )}
        {pending && <p role="status">Loading entity history…</p>}
        {!pending && !rows.length && !unavailable.length && (
          <p>
            No retained instances. Use List to search older telemetry or
            resources without complete identifying attributes.
          </p>
        )}
        {rows.length > 0 && (
          <div className="table-scroll">
            <table
              className="trace-table entity-history"
              aria-label="Retained entity instances"
            >
              <thead>
                <tr>
                  <th>Type</th>
                  <th>Identity</th>
                  <th>Signal</th>
                  <th>First seen</th>
                  <th>Last seen</th>
                  <th>Latest attributes</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((row) => (
                  <tr
                    key={JSON.stringify([
                      row.source,
                      row.entity_type,
                      row.resource_identity,
                    ])}
                  >
                    <td>{row.entity_type}</td>
                    <td>{attributes(row.identity)}</td>
                    <td>{row.source}</td>
                    <td>{timestamp(row.first_seen)}</td>
                    <td>{timestamp(row.last_seen)}</td>
                    <td>{attributes(row.descriptive)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
}
