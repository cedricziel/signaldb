import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { DEFAULT_STATE, type ExploreState } from "../../lib/urlState";
import { DEFAULT_KIND_FILTERS } from "../../lib/traceFilters";
import { renderWithClient, stubFetchRoutes } from "../../test/render";
import { resetSemanticsCache } from "../../hooks/useSemantics";
import { spanDetailWidth } from "../../lib/sidebarWidth";
import { TracesView } from "./TracesView";
import * as traceDetailApi from "../../api/traceDetail";
import * as traceGroupsApi from "../../api/traceGroups";
import type { TraceGroup } from "../../api/traceGroups";
import * as traceGroupMembersApi from "../../api/traceGroupMembers";
import type { TraceGroupMember } from "../../api/traceGroupMembers";
import * as unresolvedGroupApi from "./unresolvedGroup";
import * as traceVolumeApi from "../../api/traceVolume";

// The group table is a server-side aggregate (see api/traceGroups) — mocked
// at the module boundary rather than at the network layer, the way the rest
// of this file mocks `fetchTraceVolume` via `stubFetchRoutes`.
// `importOriginal` keeps the real `groupsFromIrResponse`/`buildGroupDoc` etc.
// (covered by api/traceGroups.test.ts) and swaps only the network-touching
// entry point.
vi.mock("../../api/traceGroups", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/traceGroups")>();
  return { ...actual, fetchTraceGroups: vi.fn() };
});

// Same treatment for the group drill-in (api/traceGroupMembers.test.ts covers
// buildMembersDoc/membersFromIrResponse) and the #1070 unresolved-dimension
// guard's window-total query (unresolvedGroup.test.ts covers its doc/shape).
vi.mock("../../api/traceGroupMembers", async (importOriginal) => {
  const actual =
    await importOriginal<typeof import("../../api/traceGroupMembers")>();
  return { ...actual, fetchTraceGroupMembers: vi.fn() };
});
vi.mock("./unresolvedGroup", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./unresolvedGroup")>();
  return { ...actual, fetchWindowTotal: vi.fn() };
});

const fetchTraceGroups = vi.mocked(traceGroupsApi.fetchTraceGroups);
const fetchTraceGroupMembers = vi.mocked(
  traceGroupMembersApi.fetchTraceGroupMembers,
);
const fetchWindowTotal = vi.mocked(unresolvedGroupApi.fetchWindowTotal);

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  localStorage.clear();
  document.documentElement.style.removeProperty("--span-detail-w");
  resetSemanticsCache();
});

beforeEach(() => {
  fetchTraceGroups.mockReset();
  fetchTraceGroupMembers.mockReset();
  fetchWindowTotal.mockReset();
  // Quiet defaults so tests that don't care about a particular query (trace
  // detail, facet sidebar, ...) don't each have to stub it.
  fetchTraceGroups.mockResolvedValue({ groups: [], truncated: false });
  fetchTraceGroupMembers.mockResolvedValue([]);
  fetchWindowTotal.mockResolvedValue(0);
});

function group(
  values: (string | null)[],
  count: number,
  errors: number,
  p50Ms: number,
  p95Ms: number,
  lastNs: string,
): TraceGroup {
  return { values, count, errors, p50Ms, p95Ms, lastNs };
}

function member(
  traceId: string,
  spanId: string,
  spanName: string,
  serviceName: string,
  startNs: string,
  durationMs: number,
  statusCode = "Ok",
): TraceGroupMember {
  return {
    traceId,
    spanId,
    parentSpanId: null,
    spanName,
    serviceName,
    startNs,
    durationNanos: String(durationMs * 1e6),
    statusCode,
  };
}

const TRACE_BODY = {
  traceID: "t1cafe",
  rootServiceName: "gateway",
  rootTraceName: "POST /api/checkout",
  startTimeUnixNano: "1000",
  durationMs: 412,
  spanSets: [
    {
      matched: 3,
      spans: [
        {
          spanID: "root",
          startTimeUnixNano: "1000000000",
          durationNanos: "412000000",
          name: "POST /api/checkout",
          serviceName: "gateway",
          status: "ok",
          attributes: {},
        },
        {
          spanID: "charge",
          parentSpanID: "root",
          startTimeUnixNano: "1040000000",
          durationNanos: "258000000",
          name: "charge",
          serviceName: "payments",
          status: "error",
          attributes: {
            "payment.provider": {
              key: "payment.provider",
              value: { stringValue: "stripe" },
            },
          },
          events: [
            {
              name: "exception",
              timeUnixNano: "1055000000",
              attributes: {
                "exception.type": {
                  key: "exception.type",
                  value: { stringValue: "PaymentError" },
                },
                "exception.message": {
                  key: "exception.message",
                  value: { stringValue: "card declined" },
                },
                "exception.stacktrace": {
                  key: "exception.stacktrace",
                  value: { stringValue: "Error: card declined" },
                },
              },
            },
          ],
        },
      ],
    },
  ],
};

// The trace detail is read over the Query IR (api/traceDetail.ts). The
// fixtures below keep the compact Tempo-like shape they always had;
// `traceRoutes` turns one into the two IR responses the detail view issues
// (spans, profiles), matched by request body since both hit /api/v1/query.
type WireAttrs = Record<
  string,
  { key: string; value: Record<string, unknown> } | undefined
>;
type WireSpanFixture = {
  spanID: string;
  parentSpanID?: string;
  startTimeUnixNano: string;
  durationNanos: string;
  name?: string;
  serviceName?: string;
  status?: string;
  attributes?: WireAttrs;
  events?: { name: string; timeUnixNano?: string; attributes?: WireAttrs }[];
};
type WireTraceFixture = {
  /** Kept on the fixtures for readability; the IR reads span rows only. */
  traceID?: string;
  rootServiceName?: string;
  rootTraceName?: string;
  startTimeUnixNano?: string;
  durationMs?: number;
  spanSets?: { matched?: number; spans: WireSpanFixture[] }[];
  profiles?: {
    profileID: string;
    timeUnixNano: string;
    durationNano: string;
    sampleType: string;
    sampleUnit: string;
    serviceName: string;
    spanID?: string;
  }[];
};

const flatAttrs = (attrs: WireAttrs | undefined) =>
  Object.fromEntries(
    Object.entries(attrs ?? {}).flatMap(([k, a]) =>
      a ? [[k, String(Object.values(a.value)[0] ?? "")]] : [],
    ),
  );

function irSpansBody(trace: WireTraceFixture, kinds: Record<string, string>) {
  const spans = (trace.spanSets ?? []).flatMap((s) => s.spans);
  return {
    result: "rows",
    window: { start_ns: 0, end_ns: 0 },
    columns: [
      { name: "trace_id", type: "string" },
      { name: "span_id", type: "string" },
      { name: "parent_span_id", type: "string" },
      { name: "span_name", type: "string" },
      { name: "service_name", type: "string" },
      { name: "status_code", type: "string" },
      { name: "status_message", type: "string" },
      { name: "start_time_unix_nano", type: "timestamp_ns" },
      { name: "duration_nanos", type: "duration_ns" },
      { name: "span_kind", type: "string" },
      { name: "span_attributes", type: "map<string,string>" },
      { name: "scope_attributes", type: "map<string,string>" },
      { name: "resource_attributes", type: "map<string,string>" },
      { name: "span_events", type: "string" },
    ],
    rows: spans.map((sp) => {
      const all = flatAttrs(sp.attributes);
      const span: Record<string, string> = {};
      const resource: Record<string, string> = {};
      for (const [k, v] of Object.entries(all)) {
        if (k.startsWith("resource.")) resource[k.slice(9)] = v;
        else span[k] = v;
      }
      const events = (sp.events ?? []).map((e) => ({
        name: e.name,
        timestamp_unix_nano: Number(e.timeUnixNano ?? sp.startTimeUnixNano),
        attributes: flatAttrs(e.attributes),
      }));
      return [
        "trace",
        sp.spanID,
        sp.parentSpanID ?? null,
        sp.name ?? "",
        sp.serviceName ?? "",
        (sp.status ?? "unset").toUpperCase(),
        null,
        Number(sp.startTimeUnixNano),
        Number(sp.durationNanos),
        kinds[sp.spanID] ?? null,
        span,
        {},
        resource,
        events.length > 0 ? JSON.stringify(events) : null,
      ];
    }),
  };
}

function irProfilesBody(trace: WireTraceFixture) {
  return {
    result: "rows",
    window: { start_ns: 0, end_ns: 0 },
    columns: [
      { name: "profile_id", type: "string" },
      { name: "timestamp", type: "timestamp_ns" },
      { name: "duration_nano", type: "int64" },
      { name: "sample_type", type: "string" },
      { name: "sample_unit", type: "string" },
      { name: "period_type", type: "string" },
      { name: "period_unit", type: "string" },
      { name: "period", type: "int64" },
      { name: "service_name", type: "string" },
      { name: "trace_id", type: "string" },
      { name: "span_id", type: "string" },
    ],
    rows: (trace.profiles ?? []).map((pr) => [
      pr.profileID,
      Number(pr.timeUnixNano),
      Number(pr.durationNano),
      pr.sampleType,
      pr.sampleUnit,
      "",
      "",
      0,
      pr.serviceName,
      "trace",
      pr.spanID ?? null,
    ]),
  };
}

const isTraceDetailQuery = (from: string) => (b: unknown) => {
  const body = b as { from?: string; pipeline?: unknown };
  return (
    body?.from === from && /"trace[._]id"/.test(JSON.stringify(body.pipeline))
  );
};

/** IR routes serving one trace's detail (spans + profiles). */
function traceRoutes(
  trace: WireTraceFixture,
  kinds: Record<string, string> = {},
) {
  return [
    {
      match: "/api/v1/query",
      bodyMatch: isTraceDetailQuery("traces"),
      body: irSpansBody(trace, kinds),
    },
    {
      match: "/api/v1/query",
      bodyMatch: isTraceDetailQuery("profiles"),
      body: irProfilesBody(trace),
    },
  ];
}

function renderView(state: Partial<ExploreState> = {}) {
  const update = vi.fn();
  renderWithClient(
    <MemoryRouter>
      <TracesView
        state={{ ...DEFAULT_STATE, signal: "traces", ...state }}
        update={update}
      />
    </MemoryRouter>,
  );
  return update;
}

describe("TracesView group list", () => {
  // Every test here renders the group table, which fires the (unrelated)
  // span-volume aggregate too — an unmatched fetch 404s harmlessly, so an
  // empty stub is enough unless a test cares about the volume response.
  beforeEach(() => {
    stubFetchRoutes([]);
  });

  it("renders the server's aggregates verbatim", async () => {
    fetchTraceGroups.mockResolvedValue({
      groups: [
        group(["POST /api/checkout"], 42, 3, 12, 91, "1700000000000000000"),
        group(["GET /login"], 7, 0, 4, 9, "1700000030000000000"),
      ],
      truncated: false,
    });
    renderView();
    // `findAllByRole` would race the pending skeleton rows (also role="row")
    // — wait for real content first.
    await screen.findByText("POST /api/checkout");
    const rows = screen.getAllByRole("row");
    // Header row + one row per group.
    expect(rows).toHaveLength(3);
    expect(rows[1]).toHaveTextContent("POST /api/checkout");
    expect(rows[1]).toHaveTextContent("42");
    expect(rows[1]).toHaveTextContent("7%"); // 3 errors / 42 = 7%, rounded
    expect(rows[1]).toHaveTextContent("12 ms");
    expect(rows[1]).toHaveTextContent("91 ms");
    expect(rows[2]).toHaveTextContent("GET /login");
    expect(rows[2]).toHaveTextContent("7");
  });

  it("keeps a group with zero errors listed, showing a dash", async () => {
    fetchTraceGroups.mockResolvedValue({
      groups: [group(["GET /health"], 5, 0, 1, 2, "1700000000000000000")],
      truncated: false,
    });
    renderView();
    await screen.findByText("GET /health");
    const row = screen.getAllByRole("row")[1]!;
    expect(row).toHaveTextContent("GET /health");
    expect(row).toHaveTextContent("–");
  });

  it("does not change the displayed aggregates when the row limit changes", async () => {
    fetchTraceGroups.mockResolvedValue({
      groups: [
        group(["POST /api/checkout"], 42, 0, 12, 91, "1700000000000000000"),
      ],
      truncated: false,
    });
    const small = renderWithClient(
      <TracesView
        state={{ ...DEFAULT_STATE, signal: "traces", limit: 10 }}
        update={vi.fn()}
      />,
    );
    await within(small.container).findByText("POST /api/checkout");
    expect(
      within(small.container).getByRole("row", {
        name: /POST \/api\/checkout/,
      }),
    ).toHaveTextContent("42");
    small.unmount();

    const big = renderWithClient(
      <TracesView
        state={{ ...DEFAULT_STATE, signal: "traces", limit: 5000 }}
        update={vi.fn()}
      />,
    );
    await within(big.container).findByText("POST /api/checkout");
    expect(
      within(big.container).getByRole("row", { name: /POST \/api\/checkout/ }),
    ).toHaveTextContent("42");
  });

  it("drills into a group on click, building the composite key from group values", async () => {
    fetchTraceGroups.mockResolvedValue({
      groups: [
        group(
          ["POST /api/checkout", "gateway"],
          2,
          0,
          10,
          20,
          "1700000000000000000",
        ),
      ],
      truncated: false,
    });
    const update = renderView({ groupBy: "span.name,service.name" });
    await userEvent.click(
      await screen.findByRole("button", { name: "POST /api/checkout" }),
    );
    expect(update).toHaveBeenCalledWith(
      { group: "POST /api/checkoutgateway" },
      { push: true },
    );
  });

  it("maps a null dimension value to the not-set sentinel in the drill-in key", async () => {
    fetchTraceGroups.mockResolvedValue({
      groups: [group([null], 3, 0, 5, 6, "1700000000000000000")],
      truncated: false,
    });
    const update = renderView();
    await userEvent.click(
      await screen.findByRole("button", { name: "(not set)" }),
    );
    expect(update).toHaveBeenCalledWith({ group: "(not set)" }, { push: true });
  });

  it("issues a new query with a different sort on header click, rather than re-sorting the page", async () => {
    fetchTraceGroups.mockResolvedValue({
      groups: [
        group(["POST /api/checkout"], 2, 0, 10, 20, "1700000000000000000"),
      ],
      truncated: false,
    });
    renderView();
    await screen.findByText("POST /api/checkout");
    expect(fetchTraceGroups).toHaveBeenCalledTimes(1);
    expect(fetchTraceGroups).toHaveBeenLastCalledWith(
      expect.anything(),
      expect.anything(),
      expect.anything(),
      expect.anything(),
      { key: "n", dir: "desc" },
    );

    await userEvent.click(screen.getByRole("button", { name: "P95" }));
    expect(fetchTraceGroups).toHaveBeenCalledTimes(2);
    expect(fetchTraceGroups).toHaveBeenLastCalledWith(
      expect.anything(),
      expect.anything(),
      expect.anything(),
      expect.anything(),
      { key: "p95", dir: "desc" },
    );

    await userEvent.click(screen.getByRole("button", { name: "P95" }));
    expect(fetchTraceGroups).toHaveBeenCalledTimes(3);
    expect(fetchTraceGroups).toHaveBeenLastCalledWith(
      expect.anything(),
      expect.anything(),
      expect.anything(),
      expect.anything(),
      { key: "p95", dir: "asc" },
    );
  });

  it("marks only the active sort column, moving the mark to Rate when clicked", async () => {
    renderView();
    await screen.findByLabelText("Group by");
    const sorted = () =>
      screen
        .getAllByRole("columnheader")
        .filter((th) => th.hasAttribute("aria-sort"))
        .map((th) => th.textContent);
    expect(sorted()).toEqual(["Traces"]);

    await userEvent.click(screen.getByRole("button", { name: "Rate" }));
    expect(sorted()).toEqual(["Rate"]);
    expect(fetchTraceGroups).toHaveBeenLastCalledWith(
      expect.anything(),
      expect.anything(),
      expect.anything(),
      expect.anything(),
      { key: "n", dir: "desc" },
    );
  });

  it("shows a truncation note only when the result is truncated", async () => {
    fetchTraceGroups.mockResolvedValue({
      groups: [group(["a"], 1, 0, 1, 1, "1")],
      truncated: true,
    });
    const truncated = renderWithClient(
      <TracesView
        state={{ ...DEFAULT_STATE, signal: "traces" }}
        update={vi.fn()}
      />,
    );
    expect(
      await within(truncated.container).findByText(/top 500 groups/i),
    ).toBeInTheDocument();
    truncated.unmount();

    fetchTraceGroups.mockResolvedValue({
      groups: [group(["a"], 1, 0, 1, 1, "1")],
      truncated: false,
    });
    const full = renderWithClient(
      <TracesView
        state={{ ...DEFAULT_STATE, signal: "traces" }}
        update={vi.fn()}
      />,
    );
    await within(full.container).findByText("a");
    expect(
      within(full.container).queryByText(/top 500 groups/i),
    ).not.toBeInTheDocument();
  });

  it("renders skeleton rows while the query is pending", async () => {
    fetchTraceGroups.mockImplementation(() => new Promise(() => {}));
    const { container } = renderWithClient(
      <TracesView
        state={{ ...DEFAULT_STATE, signal: "traces" }}
        update={vi.fn()}
      />,
    );
    expect(await screen.findByRole("table")).toHaveAttribute(
      "aria-busy",
      "true",
    );
    expect(container.querySelectorAll(".skeleton-bar").length).toBeGreaterThan(
      0,
    );
  });

  it("labels the count column by grain and refetches when the grain toggle changes", async () => {
    const update = renderView();
    expect(
      await screen.findByRole("columnheader", { name: "Traces" }),
    ).toBeInTheDocument();
    await userEvent.selectOptions(screen.getByLabelText("Grain"), "spans");
    expect(update).toHaveBeenCalledWith({ grain: "spans", group: "" });
  });

  it("shows the Spans column label at span grain", async () => {
    renderView({ grain: "spans" });
    expect(
      await screen.findByRole("columnheader", { name: "Spans" }),
    ).toBeInTheDocument();
  });

  it("suggests span grain when trace grain finds nothing under active filters", async () => {
    renderView({
      grain: "traces",
      traceFilters: [{ field: "name", value: "charge" }],
    });
    expect(await screen.findByText(/root span/i)).toBeInTheDocument();
    expect(screen.getByText(/span grain/i)).toBeInTheDocument();
  });

  it("does not suggest span grain when nothing is filtered", async () => {
    renderView();
    await screen.findByText(/no groups in this range/i);
    expect(screen.queryByText(/span grain/i)).not.toBeInTheDocument();
  });

  it("adds a secondary dimension via the then-by picker", async () => {
    const update = renderView();
    await screen.findByLabelText("Then by");
    await userEvent.selectOptions(
      screen.getByLabelText("Then by"),
      "service.name",
    );
    expect(update).toHaveBeenCalledWith({
      groupBy: "span.name,service.name",
      group: "",
    });
  });

  it("lets a user type a custom attribute as a grouping dimension", async () => {
    const update = renderView();
    await userEvent.type(
      screen.getByLabelText("Custom dimension"),
      "http.route{enter}",
    );
    expect(update).toHaveBeenCalledWith({ groupBy: "http.route", group: "" });
  });

  // #1073: the custom dimension input suggests attribute keys actually
  // observed in the window (via the querier's tag discovery), merged with
  // schema-registry hits — the traces-tab analog of the logs tab's
  // FilterChips key autocomplete.
  it("suggests observed tag names merged with registry hits for the custom dimension", async () => {
    stubFetchRoutes([
      {
        match: "/api/v1/query",
        bodyMatch: (b) =>
          (b as { pipeline?: { describe?: { target?: string } }[] })
            .pipeline?.[0]?.describe?.target === "fields",
        body: {
          result: "metadata",
          window: { start_ns: 0, end_ns: 1 },
          metadata: {
            kind: "fields",
            truncated: false,
            cost: {
              mode: "metadata",
              window_scoped: false,
              sampled: false,
              approximate: false,
            },
            fields: ["http.route", "http.retries", "deployment.env"].map(
              (name) => ({
                name,
                type: "string",
                filterable: true,
                origin: "observed",
              }),
            ),
          },
        },
      },
      {
        match: "/api/v1/schema/attributes",
        body: {
          hits: [
            {
              key: "http.route",
              brief: "The matched route.",
              type: "string",
              group_id: "registry.http",
              namespace: "otel",
              version: "1.43.0",
              source: "bundled",
            },
          ],
        },
      },
    ]);
    const update = renderView();
    await userEvent.type(screen.getByLabelText("Custom dimension"), "http.re");

    // The registry hit and the observed-tags list land via independent
    // async fetches; wait for the registry hit's brief specifically so the
    // list below is read after both have merged in, not just whichever
    // landed first.
    await screen.findByText("The matched route.");
    const list = screen.getByRole("listbox", {
      name: "Attribute key suggestions",
    });
    const options = within(list).getAllByRole("option");
    expect(options.map((o) => o.getAttribute("data-key"))).toEqual([
      "http.route",
      "http.retries",
    ]);
    expect(options[0]).toHaveTextContent("The matched route.");
    expect(options[0]).toHaveTextContent("string · observed");
    expect(list).toHaveTextContent("Metadata · tenant-wide · no statistics yet");

    await userEvent.click(options[1]!);
    expect(update).toHaveBeenCalledWith({
      groupBy: "http.retries",
      group: "",
    });
    expect(
      screen.queryByRole("listbox", { name: "Attribute key suggestions" }),
    ).not.toBeInTheDocument();
  });

  it("keeps a non-builtin groupBy selectable in the picker", async () => {
    renderView({ groupBy: "resource.env" });
    expect(await screen.findByLabelText("Group by")).toHaveValue(
      "resource.env",
    );
  });

  it("surfaces group aggregate errors", async () => {
    fetchTraceGroups.mockRejectedValue(new Error("boom"));
    renderView();
    expect(await screen.findByRole("alert")).toHaveTextContent(/boom/);
  });

  it("opens a trace by pasted id", async () => {
    const update = renderView();
    await userEvent.type(screen.getByLabelText("Trace ID"), "  deadbeef  ");
    await userEvent.click(screen.getByRole("button", { name: "Open" }));
    expect(update).toHaveBeenCalledWith({ trace: "deadbeef" }, { push: true });
  });
});

describe("TracesView unresolvable-dimension guard (#1070)", () => {
  beforeEach(() => {
    stubFetchRoutes([]);
  });

  it("reports an unresolvable dimension instead of rendering the bogus row", async () => {
    // Signature: exactly one null-labelled group whose count equals the
    // window total under the same scope.
    fetchTraceGroups.mockResolvedValue({
      groups: [group([null], 1000, 0, 1, 1, "1")],
      truncated: false,
    });
    fetchWindowTotal.mockResolvedValue(1000);
    renderView({ groupBy: "http.rotue" });
    // The picked dimension also shows up in the "Group by" select and the
    // (now moot) column header, so scope the name check to the note itself.
    const note = await screen.findByText(/isn.t queryable/i);
    expect(note).toHaveTextContent("http.rotue");
    expect(screen.queryByText("(not set)")).not.toBeInTheDocument();
  });

  it("still renders a genuine null group whose count is under the window total", async () => {
    // Same shape (one null group), but its count is a strict subset of the
    // window — a real "(not set)" bucket, not an unresolved field.
    fetchTraceGroups.mockResolvedValue({
      groups: [group([null], 3, 0, 1, 1, "1")],
      truncated: false,
    });
    fetchWindowTotal.mockResolvedValue(1000);
    renderView();
    expect(await screen.findByText("(not set)")).toBeInTheDocument();
    expect(screen.queryByText(/isn.t queryable/i)).not.toBeInTheDocument();
  });

  it("renders normally, without checking the window total, when a null group sits alongside real groups", async () => {
    fetchTraceGroups.mockResolvedValue({
      groups: [
        group([null], 1000, 0, 1, 1, "1"),
        group(["GET /health"], 5, 0, 1, 1, "1"),
      ],
      truncated: false,
    });
    renderView();
    await screen.findByText("(not set)");
    expect(screen.getByText("GET /health")).toBeInTheDocument();
    // The result already isn't the unresolved shape, so the companion
    // window-total query must never fire.
    expect(fetchWindowTotal).not.toHaveBeenCalled();
  });
});

describe("TracesView live refetch resolves a fresh window", () => {
  beforeEach(() => {
    stubFetchRoutes([]);
  });

  /** Renders with an isolated `QueryClient` (rather than `renderWithClient`)
   * so a test can force a refetch directly via `client.refetchQueries` —
   * exactly what a live-tail interval does — without waiting on real timers. */
  function renderWithOwnClient(state: Partial<ExploreState> = {}) {
    const client = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    render(
      <QueryClientProvider client={client}>
        <MemoryRouter>
          <TracesView
            state={{ ...DEFAULT_STATE, signal: "traces", live: true, ...state }}
            update={vi.fn()}
          />
        </MemoryRouter>
      </QueryClientProvider>,
    );
    return client;
  }

  it("re-resolves the group list's window on each refetch instead of reusing the window captured at render", async () => {
    const client = renderWithOwnClient();
    await waitFor(() => expect(fetchTraceGroups).toHaveBeenCalled());
    const [, firstRange] = fetchTraceGroups.mock.calls[0]!;

    vi.spyOn(Date, "now").mockReturnValue(Date.now() + 5 * 60_000);
    await client.refetchQueries({ queryKey: ["trace-groups"] });

    await waitFor(() =>
      expect(fetchTraceGroups.mock.calls.length).toBeGreaterThan(1),
    );
    const [, secondRange] = fetchTraceGroups.mock.calls.at(-1)!;
    // A tighter bound than "not equal": natural re-renders can jitter the
    // resolved window by a few ms on their own, so the assertion checks the
    // shift tracks the deliberate 5-minute jump in `Date.now()`, not that.
    expect(secondRange.toMs - firstRange.toMs).toBeGreaterThan(200_000);
  });

  it("scopes the window total to the exact bounds the group counts came from", async () => {
    // Each query used to resolve `resolveRange(timeRange, Date.now())`
    // independently, so a relative range's shifting "now" could put the
    // group counts and the window total on different windows and corrupt
    // the #1070 unresolved-dimension comparison. The window-total query must
    // reuse the bounds the group query itself resolved, not recompute its own.
    fetchTraceGroups.mockResolvedValue({
      groups: [group([null], 1000, 0, 1, 1, "1")],
      truncated: false,
    });
    fetchWindowTotal.mockResolvedValue(1000);
    const client = renderWithOwnClient();
    await waitFor(() => expect(fetchWindowTotal).toHaveBeenCalled());
    const [, firstGroupRange] = fetchTraceGroups.mock.calls[0]!;
    const [firstTotalRange] = fetchWindowTotal.mock.calls[0]!;
    expect(firstTotalRange).toEqual(firstGroupRange);

    // Live windows must keep advancing: a refetch of the group query still
    // re-resolves fresh, and the window-total query must follow it exactly.
    vi.spyOn(Date, "now").mockReturnValue(Date.now() + 5 * 60_000);
    await client.refetchQueries({ queryKey: ["trace-groups"] });

    await waitFor(() =>
      expect(fetchWindowTotal.mock.calls.length).toBeGreaterThan(1),
    );
    const [, secondGroupRange] = fetchTraceGroups.mock.calls.at(-1)!;
    const [secondTotalRange] = fetchWindowTotal.mock.calls.at(-1)!;
    expect(secondTotalRange).toEqual(secondGroupRange);
    // A tighter bound than "not equal": natural re-renders can jitter the
    // resolved window by a few ms on their own, so the assertion checks the
    // shift tracks the deliberate 5-minute jump in `Date.now()`, not that.
    expect(secondTotalRange.toMs - firstTotalRange.toMs).toBeGreaterThan(
      200_000,
    );
  });

  it("re-resolves a group's member list window on each refetch", async () => {
    fetchTraceGroupMembers.mockResolvedValue([]);
    const client = renderWithOwnClient({
      groupBy: "http.route",
      group: "GET /health",
    });
    await waitFor(() => expect(fetchTraceGroupMembers).toHaveBeenCalled());
    const [, , firstRange] = fetchTraceGroupMembers.mock.calls[0]!;

    vi.spyOn(Date, "now").mockReturnValue(Date.now() + 5 * 60_000);
    await client.refetchQueries({ queryKey: ["trace-group-members"] });

    await waitFor(() =>
      expect(fetchTraceGroupMembers.mock.calls.length).toBeGreaterThan(1),
    );
    const [, , secondRange] = fetchTraceGroupMembers.mock.calls.at(-1)!;
    // A tighter bound than "not equal": natural re-renders can jitter the
    // resolved window by a few ms on their own, so the assertion checks the
    // shift tracks the deliberate 5-minute jump in `Date.now()`, not that.
    expect(secondRange.toMs - firstRange.toMs).toBeGreaterThan(200_000);
  });
});

describe("TracesView group detail", () => {
  it("lists the group's members, newest first", async () => {
    fetchTraceGroupMembers.mockResolvedValue([
      member("t1cafe", "s1", "POST /api/checkout", "gateway", "100", 412),
      member("t2feed", "s2", "POST /api/checkout", "gateway", "200", 88),
    ]);
    renderView({ group: "POST /api/checkout" });
    // `findAllByRole` would race the pending skeleton rows (also
    // role="row") — wait for real content first.
    await screen.findByText("t2feed");
    const rows = screen.getAllByRole("row");
    expect(rows).toHaveLength(3);
    expect(rows[1]).toHaveTextContent("t2feed");
    expect(rows[2]).toHaveTextContent("t1cafe");
  });

  it("parses a resolvable group key into per-dimension values for the members query", async () => {
    renderView({
      groupBy: "span.name,service.name",
      group: "POST /api/checkoutgateway",
    });
    await screen.findByRole("heading", {
      name: "POST /api/checkout · gateway",
    });
    expect(fetchTraceGroupMembers).toHaveBeenCalledWith(
      ["span.name", "service.name"],
      ["POST /api/checkout", "gateway"],
      expect.anything(),
      DEFAULT_KIND_FILTERS,
      "traces",
      500,
    );
  });

  // #… the group table's default kind selection applies whenever the state
  // names none (see withDefaultTraceFilters); the drill-in members query
  // must agree, or it would show a different set of members than the group
  // row it was opened from.
  it("applies the default kind filter to the members query when the state names none", async () => {
    renderView({ group: "POST /api/checkout" });
    await screen.findByRole("heading", { name: "POST /api/checkout" });
    expect(fetchTraceGroupMembers).toHaveBeenCalledWith(
      expect.anything(),
      expect.anything(),
      expect.anything(),
      DEFAULT_KIND_FILTERS,
      expect.anything(),
      expect.anything(),
    );
  });

  it("maps the not-set sentinel back to null for the members query", async () => {
    renderView({ groupBy: "resource.env", group: "(not set)" });
    await screen.findByRole("heading", { name: "(not set)" });
    expect(fetchTraceGroupMembers).toHaveBeenCalledWith(
      ["resource.env"],
      [null],
      expect.anything(),
      DEFAULT_KIND_FILTERS,
      "traces",
      500,
    );
  });

  it("opens a trace on click", async () => {
    fetchTraceGroupMembers.mockResolvedValue([
      member("t1cafe", "s1", "POST /api/checkout", "gateway", "100", 412),
    ]);
    const update = renderView({ group: "POST /api/checkout" });
    await userEvent.click(await screen.findByText("t1cafe"));
    expect(update).toHaveBeenCalledWith({ trace: "t1cafe" }, { push: true });
  });

  it("navigates back to the group list", async () => {
    const update = renderView({ group: "POST /api/checkout" });
    await userEvent.click(
      await screen.findByRole("button", { name: "← groups" }),
    );
    expect(update).toHaveBeenCalledWith({ group: "" });
  });

  it("notes when the group has no traces in range", async () => {
    renderView({ group: "POST /api/checkout" });
    expect(await screen.findByText(/no traces/i)).toBeInTheDocument();
  });

  it("states the list is bounded by the row limit", async () => {
    fetchTraceGroupMembers.mockResolvedValue([
      member("t1cafe", "s1", "POST /api/checkout", "gateway", "100", 412),
    ]);
    renderView({ group: "POST /api/checkout", limit: 250 });
    await screen.findByText("t1cafe");
    expect(screen.getByText(/up to 250 traces/i)).toBeInTheDocument();
  });

  it("labels the identity column Root at trace grain — a row is a whole trace", async () => {
    fetchTraceGroupMembers.mockResolvedValue([
      member("t1cafe", "s1", "POST /api/checkout", "gateway", "100", 412),
    ]);
    renderView({ group: "POST /api/checkout", grain: "traces" });
    await screen.findByText("t1cafe");
    expect(
      screen.getByRole("columnheader", { name: "Root" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("columnheader", { name: "Span" }),
    ).not.toBeInTheDocument();
  });

  it("labels the identity column Span at span grain — a row is a matching span, not necessarily the root", async () => {
    fetchTraceGroupMembers.mockResolvedValue([
      member("t1cafe", "s1", "charge", "payments", "100", 42),
    ]);
    renderView({ group: "charge", grain: "spans" });
    await screen.findByText("t1cafe");
    expect(
      screen.getByRole("columnheader", { name: "Span" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("columnheader", { name: "Root" }),
    ).not.toBeInTheDocument();
  });

  it("states the bound in spans at span grain, not traces", async () => {
    fetchTraceGroupMembers.mockResolvedValue([
      member("t1cafe", "s1", "charge", "payments", "100", 42),
    ]);
    renderView({ group: "charge", grain: "spans", limit: 250 });
    await screen.findByText("t1cafe");
    expect(screen.getByText(/up to 250 spans/i)).toBeInTheDocument();
    expect(screen.queryByText(/up to 250 traces/i)).not.toBeInTheDocument();
  });

  it("notes no spans (not traces) for an empty group at span grain", async () => {
    renderView({ group: "charge", grain: "spans" });
    expect(
      await screen.findByText(/no spans in this range/i),
    ).toBeInTheDocument();
  });

  it("renders skeleton rows while the drill-in query is pending", async () => {
    fetchTraceGroupMembers.mockImplementation(() => new Promise(() => {}));
    const { container } = renderWithClient(
      <TracesView
        state={{
          ...DEFAULT_STATE,
          signal: "traces",
          group: "POST /api/checkout",
        }}
        update={vi.fn()}
      />,
    );
    expect(screen.getByRole("table")).toHaveAttribute("aria-busy", "true");
    expect(container.querySelectorAll(".skeleton-bar").length).toBeGreaterThan(
      0,
    );
  });

  it("surfaces member query errors", async () => {
    fetchTraceGroupMembers.mockRejectedValue(new Error("boom"));
    renderView({ group: "POST /api/checkout" });
    expect(await screen.findByRole("alert")).toHaveTextContent(/boom/);
  });

  it("sorts the member list by a clicked column", async () => {
    fetchTraceGroupMembers.mockResolvedValue([
      member("t1cafe", "s1", "POST /api/checkout", "gateway", "100", 412),
      member("t2feed", "s2", "POST /api/checkout", "gateway", "200", 88),
    ]);
    renderView({ group: "POST /api/checkout" });
    await screen.findByText("t1cafe");
    // Newest first by default; duration sorts descending first.
    expect(screen.getAllByRole("row")[1]).toHaveTextContent("t2feed");
    await userEvent.click(screen.getByRole("button", { name: "Duration" }));
    expect(screen.getAllByRole("row")[1]).toHaveTextContent("t1cafe");
    await userEvent.click(screen.getByRole("button", { name: "Duration" }));
    expect(screen.getAllByRole("row")[1]).toHaveTextContent("t2feed");
  });
});

describe("TracesView detail", () => {
  it("renders the waterfall with the error span preselected", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    renderView({ trace: "t1cafe" });
    const spans = await within(
      await screen.findByRole("group", { name: "Spans" }),
    ).findAllByRole("button");
    expect(spans).toHaveLength(2);
    // Error span is preselected, so its attributes show in the detail panel.
    expect(screen.getByText("payment.provider")).toBeInTheDocument();
    expect(screen.getByText("stripe")).toBeInTheDocument();
    expect(screen.getByText(/1 error/)).toBeInTheDocument();
  });

  it("clicking a span row selects it and opens its details, not just a hover card", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    renderView({ trace: "t1cafe" });
    const spans = await within(
      await screen.findByRole("group", { name: "Spans" }),
    ).findAllByRole("button");

    // The error span ("charge") is preselected, so its attribute shows.
    expect(screen.getByText("payment.provider")).toBeInTheDocument();
    const toggleBtn = screen.getByRole("button", { name: "Details" });
    expect(toggleBtn).toHaveAttribute("aria-expanded", "false");

    // Clicking the other row ("root") must select it — opening the details
    // drawer for that span — not merely show a hover card.
    await userEvent.click(spans[0]!);

    expect(toggleBtn).toHaveAttribute("aria-expanded", "true");
    expect(
      within(screen.getByLabelText("Span details")).getByText(
        "POST /api/checkout",
      ),
    ).toBeInTheDocument();
    expect(screen.queryByText("payment.provider")).not.toBeInTheDocument();
  });

  it("opens and closes the mobile span-detail drawer", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    renderView({ trace: "t1cafe" });
    await screen.findByRole("group", { name: "Spans" });

    const toggleBtn = screen.getByRole("button", { name: "Details" });
    expect(toggleBtn).toHaveAttribute("aria-expanded", "false");

    await userEvent.click(toggleBtn);
    expect(toggleBtn).toHaveAttribute("aria-expanded", "true");
    const closeBtn = screen.getByRole("button", { name: /close/i });

    await userEvent.click(closeBtn);
    expect(toggleBtn).toHaveAttribute("aria-expanded", "false");
    expect(
      screen.queryByRole("button", { name: /close/i }),
    ).not.toBeInTheDocument();
  });

  it("colors waterfall bars by span kind and shows a legend, fetched over Query IR", async () => {
    stubFetchRoutes(
      traceRoutes(TRACE_BODY, { root: "SERVER", charge: "CLIENT" }),
    );
    renderView({ trace: "t1cafe" });
    await screen.findByRole("group", { name: "Spans" });

    const legend = await screen.findByLabelText("Span kind legend");
    expect(within(legend).getByText("CLIENT")).toBeInTheDocument();
    expect(within(legend).getByText("SERVER")).toBeInTheDocument();

    // The preselected span ("charge", the error span) shows its kind chip
    // in the detail panel too.
    expect(
      within(screen.getByLabelText("Span details")).getByText("CLIENT"),
    ).toBeInTheDocument();
  });

  it("shows a rich tooltip with service, namespace, version, and kind when hovering a span", async () => {
    const chargeSpan = TRACE_BODY.spanSets[0]!.spans[1]!;
    stubFetchRoutes([
      ...traceRoutes(
        {
          ...TRACE_BODY,
          spanSets: [
            {
              matched: 2,
              spans: [
                TRACE_BODY.spanSets[0]!.spans[0]!,
                {
                  ...chargeSpan,
                  attributes: {
                    ...chargeSpan.attributes,
                    "resource.service.namespace": {
                      key: "resource.service.namespace",
                      value: { stringValue: "shop" },
                    },
                    "resource.service.version": {
                      key: "resource.service.version",
                      value: { stringValue: "2.4.1" },
                    },
                  },
                },
              ],
            },
          ],
        },
        { root: "SERVER", charge: "CLIENT" },
      ),
    ]);
    renderView({ trace: "t1cafe" });
    const spans = await within(
      await screen.findByRole("group", { name: "Spans" }),
    ).findAllByRole("button");
    // Wait for the kinds enrichment to land (legend appears with it).
    await screen.findByLabelText("Span kind legend");

    expect(screen.queryByRole("tooltip")).toBeNull();
    fireEvent.pointerMove(spans[1]!, { clientX: 200, clientY: 40 });
    const tip = screen.getByRole("tooltip");
    expect(within(tip).getByText("charge")).toBeInTheDocument();
    const rows = within(tip).getAllByTestId("viz-tip-row");
    expect(rows.map((r) => r.textContent)).toEqual([
      "servicepayments",
      "namespaceshop",
      "version2.4.1",
      "kindCLIENT",
      "duration258 ms",
      "statuserror",
    ]);
    // Kind swatch matches the bar colour for CLIENT spans.
    expect(
      within(rows[3]!).getByTestId("viz-tip-swatch").style.background,
    ).toBe("var(--svc-b)");
    expect(spans[1]).toHaveAttribute("aria-describedby", tip.id);

    // A span without namespace/version keeps the rows, muted, and no kind
    // swatch before enrichment for an unknown kind.
    fireEvent.pointerMove(spans[0]!, { clientX: 200, clientY: 20 });
    const rootRows = within(screen.getByRole("tooltip")).getAllByTestId(
      "viz-tip-row",
    );
    expect(rootRows[1]).toHaveTextContent("namespace–");
    expect(rootRows[1]).toHaveClass("viz-tip-muted");
    expect(rootRows[2]).toHaveTextContent("version–");

    fireEvent.pointerLeave(screen.getByRole("group", { name: "Spans" }));
    expect(screen.queryByRole("tooltip")).toBeNull();
  });

  it("shows each event's time offset from the span start", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    renderView({ trace: "t1cafe" });

    // charge span starts at 1_040_000_000ns; the exception event fires at
    // 1_055_000_000ns — 15ms later.
    expect(await screen.findByText("+15 ms")).toBeInTheDocument();
  });

  it("shows each event's absolute time next to its offset", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    renderView({ trace: "t1cafe" });
    await screen.findByText("+15 ms");
    // 1_055_000_000ns = 1.055s after the epoch, rendered as wall-clock time
    // (local zone) with millisecond precision.
    const clock = screen.getByTestId("span-event-clock");
    expect(clock).toHaveTextContent(/^\d{2}:\d{2}:\d{2}\.055$/);
    expect(clock).toHaveAttribute(
      "title",
      expect.stringContaining("1055000000"),
    );
  });

  it("prefers preselecting an error span that recorded an exception over one that didn't", async () => {
    stubFetchRoutes([
      ...traceRoutes({
        ...TRACE_BODY,
        traceID: "tpropagated",
        spanSets: [
          {
            matched: 2,
            spans: [
              {
                spanID: "root",
                startTimeUnixNano: "1000000000",
                durationNanos: "412000000",
                name: "POST /api/checkout",
                serviceName: "gateway",
                status: "error",
                attributes: {},
              },
              {
                spanID: "charge",
                parentSpanID: "root",
                startTimeUnixNano: "1040000000",
                durationNanos: "258000000",
                name: "charge",
                serviceName: "payments",
                status: "error",
                attributes: {},
                events: [
                  {
                    name: "exception",
                    attributes: {
                      "exception.message": {
                        key: "exception.message",
                        value: { stringValue: "card declined" },
                      },
                    },
                  },
                ],
              },
            ],
          },
        ],
      }),
    ]);
    renderView({ trace: "tpropagated" });

    expect(
      await screen.findByRole("heading", { name: "charge", level: 4 }),
    ).toBeInTheDocument();
  });

  it("selects a span on click and shows its details", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    renderView({ trace: "t1cafe" });
    const rows = await within(
      await screen.findByRole("group", { name: "Spans" }),
    ).findAllByRole("button");
    await userEvent.click(rows[0]!);
    expect(rows[0]).toHaveAttribute("aria-pressed", "true");
    expect(
      screen.getByRole("heading", { name: "POST /api/checkout", level: 4 }),
    ).toBeInTheDocument();
  });

  it("copies span and promoted exception attribute values", async () => {
    const writeText = vi.fn();
    vi.stubGlobal("navigator", { clipboard: { writeText } });
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    renderView({ trace: "t1cafe" });

    await screen.findByText("payment.provider");
    await userEvent.click(
      screen.getByRole("button", { name: "Copy value for payment.provider" }),
    );
    await userEvent.click(
      screen.getByRole("button", {
        name: "Copy value for exception.type",
      }),
    );
    await userEvent.click(
      screen.getByRole("button", {
        name: "Copy value for exception.message",
      }),
    );
    await userEvent.click(
      screen.getByRole("button", {
        name: "Copy value for exception.stacktrace",
      }),
    );

    expect(writeText).toHaveBeenNthCalledWith(1, "stripe");
    expect(writeText).toHaveBeenNthCalledWith(2, "PaymentError");
    expect(writeText).toHaveBeenNthCalledWith(3, "card declined");
    expect(writeText).toHaveBeenNthCalledWith(4, "Error: card declined");
  });

  it("groups span attributes separately from resource attributes, sorted within each", async () => {
    stubFetchRoutes([
      ...traceRoutes({
        ...TRACE_BODY,
        traceID: "tgrouped",
        spanSets: [
          {
            matched: 1,
            spans: [
              {
                spanID: "root",
                startTimeUnixNano: "1000000000",
                durationNanos: "412000000",
                name: "POST /api/checkout",
                serviceName: "gateway",
                status: "ok",
                attributes: {
                  "url.full": {
                    key: "url.full",
                    value: { stringValue: "https://x" },
                  },
                  "session.id": {
                    key: "session.id",
                    value: { stringValue: "abc" },
                  },
                  "resource.telemetry.sdk.version": {
                    key: "resource.telemetry.sdk.version",
                    value: { stringValue: "2.1.0" },
                  },
                  "resource.service.name": {
                    key: "resource.service.name",
                    value: { stringValue: "signaldb-ui" },
                  },
                },
              },
            ],
          },
        ],
      }),
    ]);
    renderView({ trace: "tgrouped" });

    const spanSection = await screen.findByText("Span");
    const resourceToggle = await screen.findByRole("button", {
      name: /Resource/,
    });
    // Span section (with keys as sent, unprefixed) precedes Resource.
    expect(
      spanSection.compareDocumentPosition(resourceToggle) &
        Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();

    // Resource is collapsed behind a summary by default; its keys join the
    // term list only once expanded.
    expect(screen.getAllByRole("term").map((el) => el.textContent)).toEqual([
      "session.id",
      "url.full",
    ]);
    await userEvent.click(resourceToggle);
    expect(screen.getAllByRole("term").map((el) => el.textContent)).toEqual([
      "session.id",
      "url.full",
      "service.name",
      "telemetry.sdk.version",
    ]);
  });

  it("enriches resolved attribute keys with brief, title and namespace; unknown keys stay bare", async () => {
    const podUid = {
      key: "k8s.pod.uid",
      brief: "The UID of the Pod.",
      type: "string",
      group_id: "registry.k8s.pod",
      group_display_name: "Kubernetes Attributes",
      namespace: "otel",
      version: "1.43.0",
      source: "bundled",
    };
    // A second Kubernetes key alongside k8s.pod.uid: a titled group left with
    // only one row folds into "Other" (see foldSingletonGroups) rather than
    // keeping its own heading, so this test needs two resolved rows in the
    // group to exercise the heading.
    const podName = {
      ...podUid,
      key: "k8s.pod.name",
      brief: "The name of the Pod.",
    };
    stubFetchRoutes([
      {
        match: "/api/v1/schema/attributes",
        body: {
          hits: [],
          resolutions: [
            { key: "k8s.pod.uid", hits: [podUid], primary: podUid },
            { key: "k8s.pod.name", hits: [podName], primary: podName },
            { key: "app.order.id", hits: [] },
            { key: "payment.provider", hits: [] },
          ],
        },
      },
      ...traceRoutes({
        ...TRACE_BODY,
        traceID: "tsem",
        spanSets: [
          {
            matched: 1,
            spans: [
              {
                spanID: "root",
                startTimeUnixNano: "1000000000",
                durationNanos: "412000000",
                name: "POST /api/checkout",
                serviceName: "gateway",
                status: "ok",
                attributes: {
                  "payment.provider": {
                    key: "payment.provider",
                    value: { stringValue: "stripe" },
                  },
                  "resource.k8s.pod.uid": {
                    key: "resource.k8s.pod.uid",
                    value: { stringValue: "275ecb36" },
                  },
                  "resource.k8s.pod.name": {
                    key: "resource.k8s.pod.name",
                    value: { stringValue: "web-1" },
                  },
                  "resource.app.order.id": {
                    key: "resource.app.order.id",
                    value: { stringValue: "o-1" },
                  },
                },
              },
            ],
          },
        ],
      }),
    ]);
    renderView({ trace: "tsem" });

    const detail = await screen.findByLabelText("Span details");
    // The Span section had nothing resolvable, so it renders as before: no
    // sub-heading, key text only, visible without expanding anything.
    expect(
      within(detail)
        .getAllByRole("term")
        .find((el) => el.textContent === "payment.provider"),
    ).toBeDefined();

    // k8s.pod.uid/app.order.id are Resource attributes, collapsed by default.
    await userEvent.click(
      await within(detail).findByRole("button", { name: /Resource/ }),
    );
    // Enrichment shows on the group heading (title + namespace, once) and a
    // dotted-underline key — no inline brief without the descriptions
    // toggle (see the log-detail equivalent for that behavior).
    expect(await within(detail).findByText("Kubernetes")).toBeInTheDocument();
    expect(within(detail).getByText("otel")).toBeInTheDocument();
    expect(
      within(detail).queryByText("The UID of the Pod."),
    ).not.toBeInTheDocument();
    expect(
      within(detail).getByText("k8s.pod.uid", { selector: ".semkey-name" }),
    ).toHaveAttribute("data-known", "");
    // Unknown keys stay bare, grouped under "Other" after the titled group.
    expect(within(detail).getByText("Other")).toBeInTheDocument();
    const orderTerm = within(detail)
      .getAllByRole("term")
      .find((el) => el.textContent === "app.order.id");
    expect(orderTerm).toBeDefined();

    await userEvent.click(within(detail).getByLabelText("Show descriptions"));
    expect(within(detail).getByText("The UID of the Pod.")).toBeInTheDocument();
  });

  it("shows the Resource section collapsed behind a one-line summary by default", async () => {
    stubFetchRoutes([
      ...traceRoutes({
        ...TRACE_BODY,
        traceID: "tresource",
        spanSets: [
          {
            matched: 1,
            spans: [
              {
                spanID: "root",
                startTimeUnixNano: "1000000000",
                durationNanos: "412000000",
                name: "POST /api/checkout",
                serviceName: "gateway",
                status: "ok",
                attributes: {
                  "resource.service.name": {
                    key: "resource.service.name",
                    value: { stringValue: "checkout-svc" },
                  },
                  "resource.k8s.pod.name": {
                    key: "resource.k8s.pod.name",
                    value: { stringValue: "checkout-7" },
                  },
                  "resource.telemetry.sdk.language": {
                    key: "resource.telemetry.sdk.language",
                    value: { stringValue: "go" },
                  },
                  "resource.telemetry.sdk.version": {
                    key: "resource.telemetry.sdk.version",
                    value: { stringValue: "1.28.0" },
                  },
                  // Not one of RESOURCE_SUMMARY_FIELDS's curated fields — the
                  // one that stays behind the "+1 more" until expanded.
                  "resource.container.name": {
                    key: "resource.container.name",
                    value: { stringValue: "checkout-container" },
                  },
                },
              },
            ],
          },
        ],
      }),
    ]);
    renderView({ trace: "tresource" });

    const toggle = await screen.findByRole("button", { name: /Resource/ });
    expect(toggle).toHaveAttribute("aria-expanded", "false");
    expect(screen.getByText("service.name")).toBeInTheDocument();
    expect(screen.getByText("checkout-svc")).toBeInTheDocument();
    expect(screen.getByText("sdk")).toBeInTheDocument();
    expect(screen.getByText("go 1.28.0")).toBeInTheDocument();
    expect(screen.getByText("+1 more")).toBeInTheDocument();
    expect(screen.queryByText("checkout-container")).not.toBeInTheDocument();

    await userEvent.click(toggle);
    expect(toggle).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByText("checkout-container")).toBeInTheDocument();
  });

  it("groups by a span attribute from its row action", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    const update = renderView({ trace: "t1cafe" });
    await screen.findByText("payment.provider");
    await userEvent.click(
      screen.getByRole("button", { name: "Group by payment.provider" }),
    );
    expect(update).toHaveBeenCalledWith(
      { trace: "", groupBy: "payment.provider", group: "" },
      { push: true },
    );
  });

  it("filters from a facetable resource attribute's row action, navigating to the list", async () => {
    stubFetchRoutes([
      ...traceRoutes({
        ...TRACE_BODY,
        traceID: "tfacet",
        spanSets: [
          {
            matched: 1,
            spans: [
              {
                spanID: "root",
                startTimeUnixNano: "1000000000",
                durationNanos: "412000000",
                name: "POST /api/checkout",
                serviceName: "gateway",
                status: "ok",
                attributes: {
                  "resource.service.name": {
                    key: "resource.service.name",
                    value: { stringValue: "checkout-svc" },
                  },
                },
              },
            ],
          },
        ],
      }),
    ]);
    const update = renderView({
      trace: "tfacet",
      traceFilters: [{ field: "status", value: "error" }],
    });
    await userEvent.click(
      await screen.findByRole("button", { name: /Resource/ }),
    );
    await userEvent.click(
      screen.getByRole("button", {
        name: "Filter for service.name = checkout-svc",
      }),
    );
    expect(update).toHaveBeenCalledWith(
      {
        trace: "",
        traceFilters: [
          { field: "status", value: "error" },
          { field: "service.name", value: "checkout-svc" },
        ],
        group: "",
      },
      { push: true },
    );
  });

  it("offers logs and catalog pivots for an identifying resource attribute", async () => {
    const serviceName = {
      key: "service.name",
      brief: "",
      type: "string",
      group_id: "registry.service",
      namespace: "otel",
      version: "1.43.0",
      source: "bundled",
      entity_roles: [
        { namespace: "otel", entity: "service", role: "identifying" },
      ],
    };
    stubFetchRoutes([
      {
        match: "/api/v1/schema/attributes",
        body: {
          hits: [],
          resolutions: [
            { key: "service.name", hits: [serviceName], primary: serviceName },
          ],
        },
      },
      ...traceRoutes({
        ...TRACE_BODY,
        traceID: "tpivot",
        spanSets: [
          {
            matched: 1,
            spans: [
              {
                spanID: "root",
                startTimeUnixNano: "1000000000",
                durationNanos: "412000000",
                name: "POST /api/checkout",
                serviceName: "gateway",
                status: "ok",
                attributes: {
                  "resource.service.name": {
                    key: "resource.service.name",
                    value: { stringValue: "checkout-svc" },
                  },
                  "resource.service.namespace": {
                    key: "resource.service.namespace",
                    value: { stringValue: "shop" },
                  },
                },
              },
            ],
          },
        ],
      }),
    ]);
    const update = renderView({ trace: "tpivot" });
    await userEvent.click(
      await screen.findByRole("button", { name: /Resource/ }),
    );

    await userEvent.click(
      await screen.findByRole("button", {
        name: "Logs with service.name = checkout-svc",
      }),
    );
    expect(update).toHaveBeenCalledWith(
      {
        signal: "logs",
        trace: "",
        raw: "",
        search: "",
        group: "",
        traceFilters: [],
        filters: [{ label: "service.name", op: "=", value: "checkout-svc" }],
      },
      { push: true },
    );

    await userEvent.click(
      screen.getByRole("button", {
        name: "Open service checkout-svc in the catalog",
      }),
    );
    expect(update).toHaveBeenLastCalledWith(
      {
        signal: "catalog",
        trace: "",
        group: "",
        // Trace/log-only params must not ride into /catalog either.
        search: "",
        traceFilters: [],
        filters: [],
        raw: "",
        catalogEntity: "service",
        // Composite key in identity order: service.name then service.namespace.
        catalogPrimary: "checkout-svcshop",
        catalogSecondary: "",
      },
      { push: true },
    );
  });

  it("renders raw keys and no error when the schema endpoint fails", async () => {
    stubFetchRoutes([
      {
        match: "/api/v1/schema/attributes",
        body: { error: "boom" },
        status: 500,
      },
      ...traceRoutes(TRACE_BODY),
    ]);
    renderView({ trace: "t1cafe" });
    const detail = await screen.findByLabelText("Span details");
    expect(
      await within(detail).findByText("payment.provider"),
    ).toBeInTheDocument();
    await new Promise((r) => setTimeout(r, 60));
    expect(within(detail).queryByText(/boom/)).not.toBeInTheDocument();
    expect(within(detail).getByText("payment.provider").textContent).toBe(
      "payment.provider",
    );
  });

  it("resizes the span-detail sidebar by dragging the resizer, clamped and persisted", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    // The CSS var lives on <html> (shared PanelWidth), applied at startup by
    // main.tsx; mimic that bootstrap here since this test renders in
    // isolation.
    spanDetailWidth.init();
    renderView({ trace: "t1cafe" });

    const resizer = await screen.findByRole("separator", {
      name: "Resize span details",
    });
    const cssVar = () =>
      document.documentElement.style.getPropertyValue("--span-detail-w");
    expect(cssVar()).toBe("320px");
    // Model an uncapped pane instead of jsdom's fixed 1200px test rect.
    vi.spyOn(
      screen.getByRole("complementary", { name: "Span details" }),
      "getBoundingClientRect",
    ).mockImplementation(() => new DOMRect(0, 0, parseFloat(cssVar()), 800));

    // Dragging left (negative dx) widens the sidebar, which sits to its right.
    fireEvent.pointerDown(resizer, { clientX: 500 });
    fireEvent.pointerMove(resizer, { clientX: 400 });
    fireEvent.pointerUp(resizer);
    expect(cssVar()).toBe("420px");
    expect(spanDetailWidth.read()).toBe(420);

    // Clamped to the configured max (320 + 1000 would be 1320, way over 640).
    fireEvent.pointerDown(resizer, { clientX: 500 });
    fireEvent.pointerMove(resizer, { clientX: -500 });
    fireEvent.pointerUp(resizer);
    expect(cssVar()).toBe("640px");
  });

  it("pivots to logs filtered by trace_id, dropping trace-only params", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    const update = renderView({
      trace: "t1cafe",
      range: { type: "absolute", fromMs: 500, toMs: 2000 },
      search: "stale",
      group: "stale-group",
      traceFilters: [{ field: "service.name", value: "gateway" }],
    });
    await userEvent.click(
      await screen.findByRole("button", { name: "Logs for this trace →" }),
    );
    expect(update).toHaveBeenCalledWith(
      {
        signal: "logs",
        trace: "",
        raw: "",
        search: "",
        group: "",
        traceFilters: [],
        filters: [{ label: "trace_id", op: "=", value: "t1cafe" }],
      },
      { push: true },
    );
  });

  it("opens logs around the whole trace when it falls outside the current window", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    const update = renderView({ trace: "t1cafe" });
    // The error span is selected, but the root extends beyond it on both sides.
    await userEvent.click(
      await screen.findByRole("button", { name: "Logs for this trace →" }),
    );
    expect(update).toHaveBeenCalledWith(
      expect.objectContaining({
        signal: "logs",
        range: { type: "absolute", fromMs: 0, toMs: 61_412 },
        filters: [{ label: "trace_id", op: "=", value: "t1cafe" }],
      }),
      { push: true },
    );
  });

  it("links to a profile captured during the selected span", async () => {
    stubFetchRoutes([
      ...traceRoutes({
        ...TRACE_BODY,
        profiles: [
          {
            profileID: "prof-1",
            timeUnixNano: "1040000000",
            durationNano: "258000000",
            sampleType: "cpu",
            sampleUnit: "nanoseconds",
            serviceName: "payments",
            spanID: "charge",
          },
        ],
      }),
    ]);
    // "charge" (the error span with a recorded exception) is preselected.
    const update = renderView({ trace: "t1cafe" });

    await userEvent.click(
      await screen.findByRole("button", { name: "Profile: cpu →" }),
    );
    expect(update).toHaveBeenCalledWith(
      {
        signal: "profiles",
        trace: "",
        profileId: "prof-1",
        profileUnit: "nanoseconds",
      },
      { push: true },
    );
  });

  it("shows no profile link when the selected span has none", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    renderView({ trace: "t1cafe" });
    await screen.findByRole("button", { name: "Logs for this trace →" });
    expect(
      screen.queryByRole("button", { name: /^Profile:/ }),
    ).not.toBeInTheDocument();
  });

  it("navigates back to the search list", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    const update = renderView({ trace: "t1cafe" });
    await userEvent.click(
      await screen.findByRole("button", { name: "← traces" }),
    );
    expect(update).toHaveBeenCalledWith({ trace: "" });
  });

  it("shows a dedicated not-found page for a 404, with a way back to search", async () => {
    // The IR answers with no rows in the viewer's window and in the wide
    // retry alike: the trace does not exist in reachable storage.
    stubFetchRoutes(traceRoutes({ spanSets: [] }));
    const update = renderView({ trace: "missing" });
    expect(
      await screen.findByRole("heading", { name: "Trace not found" }),
    ).toBeInTheDocument();
    // The raw API error body isn't dumped onto the page.
    expect(screen.queryByText(/errorType/)).toBeNull();
    // Says where it looked: the selected window and the 30-day wide retry
    // fetchTraceDetail already performs — not just "the selected window".
    expect(
      screen.getByText(
        /wasn.t found in the selected time window or the last 30 days/i,
      ),
    ).toBeInTheDocument();

    await userEvent.click(screen.getByRole("button", { name: "← traces" }));
    expect(update).toHaveBeenCalledWith({ trace: "" });
  });

  it("surfaces non-404 trace lookup failures verbatim, with a way back to search", async () => {
    // 500 is not retried by `retryingFetch` (only 429 and, for GET,
    // 502/503/504 are), so the failure surfaces immediately.
    stubFetchRoutes([
      {
        match: "/api/v1/query",
        body: { error: "Flight backend unavailable" },
        status: 500,
      },
    ]);
    const update = renderView({ trace: "broken" });
    expect(await screen.findByRole("alert")).toHaveTextContent(
      /Flight backend unavailable/,
    );
    await userEvent.click(screen.getByRole("button", { name: "← traces" }));
    expect(update).toHaveBeenCalledWith({ trace: "" });
  });

  it("steps back through in-app history instead of always landing on the bare list", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    const update = vi.fn();
    // `goBackOr` reads `window.history.state.idx` (a real browser-history
    // concern — `MemoryRouter` never touches it), so the shape a trace
    // opened by push leaves behind is simulated here directly: idx 1, one
    // in-app entry behind the current one.
    window.history.replaceState({ idx: 1 }, "");
    try {
      renderWithClient(
        <MemoryRouter
          initialEntries={["/traces", "/traces/t1cafe"]}
          initialIndex={1}
        >
          <TracesView
            state={{ ...DEFAULT_STATE, signal: "traces", trace: "t1cafe" }}
            update={update}
          />
        </MemoryRouter>,
      );
      await userEvent.click(
        await screen.findByRole("button", { name: "← traces" }),
      );
      // Went back in history rather than issuing a fresh state patch.
      expect(update).not.toHaveBeenCalledWith({ trace: "" }, expect.anything());
      expect(update).not.toHaveBeenCalledWith({ trace: "" });
    } finally {
      window.history.replaceState(null, "");
    }
  });

  it("includes the time range in the trace-detail cache key so widening it refetches", async () => {
    const fetchSpy = vi
      .spyOn(traceDetailApi, "fetchTraceDetail")
      .mockResolvedValue(null);
    // A manually-managed client (rather than renderWithClient's, which is
    // fresh per call) so the same cache spans both renders below — proving
    // the range change is a new cache key, not just a new mount.
    const client = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const tree = (range: ExploreState["range"]) => (
      <QueryClientProvider client={client}>
        <MemoryRouter>
          <TracesView
            state={{
              ...DEFAULT_STATE,
              signal: "traces",
              trace: "missing",
              range,
            }}
            update={vi.fn()}
          />
        </MemoryRouter>
      </QueryClientProvider>
    );
    const { rerender } = render(tree({ type: "relative", seconds: 3600 }));
    await screen.findByRole("heading", { name: "Trace not found" });
    expect(fetchSpy).toHaveBeenCalledTimes(1);

    rerender(tree({ type: "relative", seconds: 7200 }));
    await waitFor(() => expect(fetchSpy).toHaveBeenCalledTimes(2));
  });

  it("renders a skeleton while the trace is loading", async () => {
    stubFetchRoutes(traceRoutes(TRACE_BODY));
    const { container } = renderWithClient(
      <MemoryRouter>
        <TracesView
          state={{ ...DEFAULT_STATE, signal: "traces", trace: "t1cafe" }}
          update={vi.fn()}
        />
      </MemoryRouter>,
    );
    expect(container.querySelector('[aria-busy="true"]')).toBeTruthy();
    expect(container.querySelectorAll(".skeleton-bar").length).toBeGreaterThan(
      0,
    );
  });

  describe("View source", () => {
    // A frame carrying a recognizable `path:line` and one that doesn't, so a
    // location-less line proves it gets no trigger.
    const STACKTRACE =
      "PaymentError: card declined\n    at src/handler.rs:42:9\n    at <anonymous>";

    function traceWithStacktrace(stacktrace: string) {
      const charge = TRACE_BODY.spanSets[0]!.spans[1]!;
      return {
        ...TRACE_BODY,
        spanSets: [
          {
            matched: 2,
            spans: [
              TRACE_BODY.spanSets[0]!.spans[0]!,
              {
                ...charge,
                events: [
                  {
                    ...charge.events![0]!,
                    attributes: {
                      ...charge.events![0]!.attributes,
                      "exception.stacktrace": {
                        key: "exception.stacktrace",
                        value: { stringValue: stacktrace },
                      },
                    },
                  },
                ],
              },
            ],
          },
        ],
      };
    }

    function availabilityRoute(configured: boolean, linked: boolean) {
      return {
        match: "/source-context",
        method: "GET",
        body: { configured, linked },
      };
    }

    // The per-frame gating and location parsing are StacktraceLines'/
    // SourceSnippet's own behavior (see their component tests); this only
    // checks that TracesView wires the exception stacktrace into
    // StacktraceLines with the right tenant so a trigger can appear at all.
    it("shows a View source trigger once GitHub is linked", async () => {
      stubFetchRoutes([
        ...traceRoutes(traceWithStacktrace(STACKTRACE)),
        availabilityRoute(true, true),
      ]);
      renderView({ trace: "t1cafe", tenant: "acme" });
      await screen.findByText("card declined");

      const triggers = await screen.findAllByRole("button", {
        name: "View source",
      });
      expect(triggers).toHaveLength(1);
      expect(triggers[0]).toHaveAttribute("title", "src/handler.rs:42");
    });

    it("shows no trigger when GitHub isn't linked for the tenant", async () => {
      stubFetchRoutes([
        ...traceRoutes(traceWithStacktrace(STACKTRACE)),
        availabilityRoute(true, false),
      ]);
      renderView({ trace: "t1cafe", tenant: "acme" });
      await screen.findByText("card declined");

      await waitFor(() =>
        expect(
          screen.queryByRole("button", { name: "View source" }),
        ).not.toBeInTheDocument(),
      );
    });
  });

  describe("trace map", () => {
    it("marks the failed call's node in the map", async () => {
      stubFetchRoutes(traceRoutes(TRACE_BODY));
      renderView({ trace: "t1cafe" });
      await screen.findByRole("group", { name: "Spans" });

      await userEvent.click(screen.getByRole("button", { name: "Map" }));
      expect(screen.queryByRole("button", { name: "Details" })).toBeNull();
      const paymentsNode = screen.getByRole("button", { name: /payments/ });
      expect(paymentsNode.querySelector(".sg-node-dot")).toHaveClass(
        "sg-node-dot-critical",
      );
      const gatewayNode = screen.getByRole("button", { name: /gateway/ });
      expect(gatewayNode.querySelector(".sg-node-dot")).toHaveClass(
        "sg-node-dot-healthy",
      );
    });

    it("keeps details on a visible span when the service hides the selected error", async () => {
      stubFetchRoutes(traceRoutes(TRACE_BODY));
      renderView({ trace: "t1cafe" });
      await screen.findByText("card declined");
      await userEvent.click(screen.getByRole("button", { name: "Both" }));
      const map = screen.getByRole("group", { name: "Services in this trace" });
      await userEvent.click(within(map).getByRole("button", { name: /gateway/ }));

      const spans = screen.getByRole("group", { name: "Spans" });
      expect(within(spans).getByRole("button")).toHaveAttribute(
        "aria-pressed",
        "true",
      );
      const details = screen.getByLabelText("Span details");
      expect(
        within(details).getByRole("heading", { name: "POST /api/checkout" }),
      ).toBeInTheDocument();
    });

    it("clears the service filter when navigating to another trace", async () => {
      stubFetchRoutes(traceRoutes(TRACE_BODY));
      const client = new QueryClient({
        defaultOptions: { queries: { retry: false } },
      });
      const tree = (trace: string) => (
        <QueryClientProvider client={client}>
          <MemoryRouter>
            <TracesView
              state={{ ...DEFAULT_STATE, signal: "traces", trace }}
              update={vi.fn()}
            />
          </MemoryRouter>
        </QueryClientProvider>
      );
      const { rerender } = render(tree("t1cafe"));
      await userEvent.click(await screen.findByRole("button", { name: "Both" }));
      const map = screen.getByRole("group", { name: "Services in this trace" });
      await userEvent.click(within(map).getByRole("button", { name: /payments/ }));
      expect(
        screen.getByRole("button", { name: /Clear service filter/ }),
      ).toBeInTheDocument();

      rerender(tree("another"));
      const spans = await screen.findByRole("group", { name: "Spans" });
      expect(within(spans).getAllByRole("button")).toHaveLength(2);
    });

    it("filters the waterfall to the clicked service until cleared", async () => {
      stubFetchRoutes(traceRoutes(TRACE_BODY));
      renderView({ trace: "t1cafe" });
      await screen.findByRole("group", { name: "Spans" });

      await userEvent.click(screen.getByRole("button", { name: "Both" }));
      const mapGroup = screen.getByRole("group", {
        name: "Services in this trace",
      });
      await userEvent.click(
        within(mapGroup).getByRole("button", { name: /payments/ }),
      );

      const spanGroup = screen.getByRole("group", { name: "Spans" });
      const spans = within(spanGroup).getAllByRole("button");
      expect(spans).toHaveLength(1);
      expect(spans[0]).toHaveTextContent("payments");

      await userEvent.click(
        screen.getByRole("button", { name: /Clear service filter/ }),
      );
      expect(
        within(screen.getByRole("group", { name: "Spans" })).getAllByRole(
          "button",
        ),
      ).toHaveLength(2);
    });
  });
});

const VOLUME_BODY = {
  result: "series",
  window: {
    start_ns: 1_700_000_000_000_000_000,
    end_ns: 1_700_003_600_000_000_000,
  },
  step_ns: 300_000_000_000,
  series: [
    {
      labels: { status_code: "Unspecified" },
      points: [
        [1_700_000_000_000_000_000, 2018],
        [1_700_000_300_000_000_000, 41],
      ],
    },
    {
      labels: { status_code: "Error" },
      points: [[1_700_000_300_000_000_000, 7]],
    },
  ],
};

describe("TracesView span-volume chart", () => {
  const routes = [{ match: "/api/v1/query", body: VOLUME_BODY }];

  it("renders span volume stacked by status", async () => {
    stubFetchRoutes(routes);
    renderView();
    await screen.findByRole("group", { name: /span volume/i });
    expect(screen.getByRole("button", { name: "Histogram" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
    const cols = screen.getAllByTestId("svol-col");
    expect(cols.length).toBeGreaterThan(1);
    // 2018 unset, then 41 unset + 7 error.
    expect(cols[0]).toHaveAccessibleName(/2,018 spans/);
  });

  it("switches the span volume visualization to an area chart without refetching", async () => {
    stubFetchRoutes(routes);
    renderView();
    await screen.findByRole("group", { name: /span volume/i });

    const volumeQueries = () =>
      vi
        .mocked(globalThis.fetch)
        .mock.calls.map(([input]) => input)
        .filter(
          (input): input is Request =>
            input instanceof Request && input.url.includes("/api/v1/query"),
        ).length;
    const queryCount = volumeQueries();

    await userEvent.click(screen.getByRole("button", { name: "Area" }));

    expect(screen.getByRole("button", { name: "Area" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
    expect(
      screen.getByRole("group", { name: /span volume area chart/i }),
    ).toBeInTheDocument();
    const area = screen.getByTestId("trace-volume-area");
    expect(
      area.querySelector('.trace-area-series[stroke="var(--err-bar)"]'),
    ).toBeInTheDocument();
    expect(screen.queryByTestId("svol-col")).not.toBeInTheDocument();
    expect(volumeQueries()).toBe(queryCount);
  });

  it("submits a v2 native IR heatmap only when switching views", async () => {
    stubFetchRoutes(routes);
    renderView();
    await screen.findByRole("group", { name: /span volume/i });
    const heatmapFetch = stubFetchRoutes([
      {
        match: "/api/v1/query",
        body: {
          result: "heatmap",
          window: { start_ns: 0, end_ns: 60_000_000_000 },
          heatmap: {
            x: { step_ns: 60_000_000_000, align: "epoch" },
            y: {
              of: "duration",
              type: "duration_ns",
              bounds: [10_000_000],
              overflow: true,
            },
            value: "count",
            cells: [{ time_bucket_ns: 0, duration_bucket: 0, count: 2 }],
          },
        },
      },
    ]);

    await userEvent.click(screen.getByRole("button", { name: "Heatmap" }));

    expect(screen.getByRole("button", { name: "Heatmap" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
    const heatmap = screen.getByTestId("trace-volume-heatmap");
    expect(heatmap).toHaveAccessibleName(/span latency heatmap/i);
    expect(
      within(heatmap).getAllByTestId("trace-volume-heatmap-cell").length,
    ).toBeGreaterThan(0);
    const cell = within(heatmap).getByLabelText(/2 spans/i);
    expect(cell).toHaveAttribute("fill", "var(--info-bar)");
    expect(
      within(heatmap).getByText(/intensity represents span count/i),
    ).toBeInTheDocument();
    const requests = heatmapFetch.mock.calls
      .map(([input]) => input)
      .filter(
        (input): input is Request =>
          input instanceof Request && input.url.includes("/api/v1/query"),
      );
    expect(requests).toHaveLength(1);
    const body = await requests[0]!.clone().json();
    expect(body).toEqual(
      expect.objectContaining({ irVersion: 2, result: "heatmap" }),
    );
    expect(body.pipeline.at(-1)).toEqual({
      heatmap: expect.objectContaining({
        x: { step: expect.any(String), align: "epoch" },
        y: expect.objectContaining({ of: "duration", overflow: true }),
        value: { fn: "count", as: "count" },
      }),
    });
  });

  it("scopes the span volume chart to the selected group, not the whole traces tab", async () => {
    fetchTraceGroupMembers.mockResolvedValue([
      member("t1cafe", "s1", "GET /device_index", "gateway", "100", 42),
    ]);
    const volumeSpy = vi
      .spyOn(traceVolumeApi, "fetchTraceVolume")
      .mockResolvedValue([]);
    renderView({ group: "GET device_index" });
    await screen.findByText("t1cafe");

    // The chart's filter must apply the same dimension pin the member list
    // uses (`groupBy` field = the drilled-in group's value), not the
    // unfiltered volume for the whole traces tab.
    expect(volumeSpy).toHaveBeenCalledWith(
      expect.anything(),
      expect.anything(),
      DEFAULT_KIND_FILTERS,
      [{ where: { field: "span.name", op: "eq", value: "GET device_index" } }],
    );
  });

  it("shows a loading indicator while the histogram volume query is pending", () => {
    vi.spyOn(traceVolumeApi, "fetchTraceVolume").mockReturnValue(
      new Promise(() => {}),
    );
    renderView();
    expect(screen.getByText("Loading…")).toBeInTheDocument();
  });

  it("shows a query error when the histogram volume query fails", async () => {
    vi.spyOn(traceVolumeApi, "fetchTraceVolume").mockRejectedValue(
      new Error("volume failed"),
    );
    renderView();
    expect(
      await screen.findByText("Could not load span volume: volume failed"),
    ).toBeInTheDocument();
  });

  it("shows a loading indicator while the heatmap query is pending", async () => {
    stubFetchRoutes(routes);
    renderView();
    await screen.findByRole("group", { name: /span volume/i });
    vi.spyOn(traceVolumeApi, "fetchTraceLatencyHeatmap").mockReturnValue(
      new Promise(() => {}),
    );

    await userEvent.click(screen.getByRole("button", { name: "Heatmap" }));

    expect(await screen.findByText("Loading…")).toBeInTheDocument();
  });

  it("shows a query error when the heatmap query fails", async () => {
    stubFetchRoutes(routes);
    renderView();
    await screen.findByRole("group", { name: /span volume/i });
    vi.spyOn(traceVolumeApi, "fetchTraceLatencyHeatmap").mockRejectedValue(
      new Error("heatmap failed"),
    );

    await userEvent.click(screen.getByRole("button", { name: "Heatmap" }));

    expect(
      await screen.findByText("Could not load latency: heatmap failed"),
    ).toBeInTheDocument();
  });

  it("renders the heatmap when the independent volume query fails", async () => {
    vi.spyOn(traceVolumeApi, "fetchTraceVolume").mockRejectedValue(
      new Error("volume failed"),
    );
    vi.spyOn(traceVolumeApi, "fetchTraceLatencyHeatmap").mockResolvedValue({
      window: { start_ns: 0, end_ns: 60_000_000_000 },
      x: { step_ns: 60_000_000_000, align: "epoch" },
      y: {
        of: "duration",
        type: "duration_ns",
        bounds: [10_000_000],
        overflow: true,
      },
      value: "count",
      cells: [{ time_bucket_ns: 0, duration_bucket: 0, count: 2 }],
    });
    renderView();

    await userEvent.click(screen.getByRole("button", { name: "Heatmap" }));

    expect(
      await screen.findByTestId("trace-volume-heatmap"),
    ).toBeInTheDocument();
  });

  it("asks for the volume aggregate without a row limit", async () => {
    stubFetchRoutes(routes);
    renderView({ limit: 25 });
    await screen.findByRole("group", { name: /span volume/i });
    // The facet sidebar (kind is expanded by default) also queries this
    // endpoint; pick the volume aggregate by its result shape.
    const requests = vi
      .mocked(globalThis.fetch)
      .mock.calls.map(([input]) => input)
      .filter(
        (i): i is Request =>
          i instanceof Request && i.url.includes("/api/v1/query"),
      );
    const docs = await Promise.all(requests.map((r) => r.clone().json()));
    const doc = docs.find((d) => d.result === "series");
    expect(doc).toBeDefined();
    expect(doc.from).toBe("traces");
    expect(JSON.stringify(doc)).not.toContain("limit");
  });

  it("keeps the chart visible when the group table has nothing to show", async () => {
    stubFetchRoutes(routes);
    renderView();
    await screen.findByRole("group", { name: /span volume/i });
    expect(screen.getByText(/no groups in this range/i)).toBeInTheDocument();
  });
});

describe("TracesView facet filtering", () => {
  const FACET_BODY = {
    result: "table",
    window: { start_ns: 0, end_ns: 1 },
    columns: [
      { name: "v", type: "string" },
      { name: "n", type: "int64" },
    ],
    rows: [["gateway", 2]],
  };
  const routes = [{ match: "/api/v1/query", body: FACET_BODY }];

  it("sends the compiled TraceQL selector as the active filter's query", async () => {
    fetchTraceGroups.mockResolvedValue({
      groups: [group(["POST /api/checkout"], 1, 0, 1, 1, "1")],
      truncated: false,
    });
    stubFetchRoutes(routes);
    renderView({ traceFilters: [{ field: "service.name", value: "gateway" }] });
    await screen.findByText("POST /api/checkout");
    // The default kind selection rides along with every filter set.
    expect(fetchTraceGroups).toHaveBeenLastCalledWith(
      expect.anything(),
      expect.anything(),
      [{ field: "service.name", value: "gateway" }, ...DEFAULT_KIND_FILTERS],
      expect.anything(),
      expect.anything(),
    );
  });

  it("shows an active filter as a removable chip", async () => {
    stubFetchRoutes(routes);
    const update = renderView({
      traceFilters: [{ field: "service.name", value: "gateway" }],
    });
    const chip = await screen.findByRole("button", {
      name: "Remove filter service.name = gateway",
    });
    await userEvent.click(chip);
    expect(update).toHaveBeenCalledWith({
      traceFilters: DEFAULT_KIND_FILTERS,
      group: "",
    });
  });

  it('labels an absent-value filter\'s chip "(not set)", not a blank value', async () => {
    stubFetchRoutes(routes);
    const update = renderView({
      traceFilters: [{ field: "host.name", value: "", op: "absent" }],
    });
    const chip = await screen.findByRole("button", {
      name: "Remove filter host.name = (not set)",
    });
    expect(chip).toHaveTextContent("(not set)");
    await userEvent.click(chip);
    expect(update).toHaveBeenCalledWith({
      traceFilters: DEFAULT_KIND_FILTERS,
      group: "",
    });
  });

  it("narrows the span-volume chart with the same filters", async () => {
    stubFetchRoutes(routes);
    renderView({ traceFilters: [{ field: "service.name", value: "gateway" }] });
    // Sync point: the group table's default (empty) mock has resolved once
    // this text is up, and the volume fetch fires alongside it.
    await screen.findByText(/no groups/i);
    const bodies = await Promise.all(
      vi
        .mocked(globalThis.fetch)
        .mock.calls.map(([i]) => i)
        .filter(
          (i): i is Request =>
            i instanceof Request && i.url.includes("/api/v1/query"),
        )
        .map((r) => r.clone().json()),
    );
    const volume = bodies.find((b) =>
      JSON.stringify(b).includes("status.code"),
    );
    expect(JSON.stringify(volume?.pipeline?.[0])).toContain("gateway");
  });
});

describe("TracesView span links", () => {
  const SPAN_COLUMNS = [
    "trace_id",
    "span_id",
    "parent_span_id",
    "span_name",
    "service_name",
    "status_code",
    "status_message",
    "start_time_unix_nano",
    "duration_nanos",
    "span_kind",
    "span_attributes",
    "scope_attributes",
    "resource_attributes",
    "span_events",
    "span_links",
  ].map((name) => ({ name, type: "string" }));

  const spanRow = (
    traceId: string,
    spanId: string,
    name: string,
    service: string,
    kind: string,
    links: unknown[] | null,
  ) => [
    traceId,
    spanId,
    null,
    name,
    service,
    "OK",
    null,
    1_700_000_000_000_000_000,
    5_000_000,
    kind,
    {},
    {},
    {},
    null,
    links ? JSON.stringify(links) : null,
  ];

  const rowsBody = (rows: unknown[][]) => ({
    result: "rows",
    window: { start_ns: 0, end_ns: 0 },
    columns: SPAN_COLUMNS,
    rows,
  });

  const pipelineHas = (needle: string) => (b: unknown) => {
    const body = b as { from?: string; pipeline?: unknown };
    return (
      body?.from === "traces" && JSON.stringify(body.pipeline).includes(needle)
    );
  };
  const isTrace = (id: string) =>
    pipelineHas(`"field":"trace_id","op":"eq","value":"${id}"`);
  const isLinkedFrom = (id: string) =>
    pipelineHas(`"field":"links.trace_id","op":"eq","value":"${id}"`);

  const emptyProfiles = {
    result: "rows",
    window: { start_ns: 0, end_ns: 0 },
    columns: [],
    rows: [],
  };

  const jobRoute = {
    match: "/api/v1/query",
    bodyMatch: isTrace("job1"),
    body: rowsBody([
      spanRow("job1", "consume", "process EmailJob", "worker", "CONSUMER", [
        {
          trace_id: "web1",
          span_id: "enqueue",
          attributes: { "messaging.system": "sidekiq" },
        },
      ]),
    ]),
  };
  const webRoute = {
    match: "/api/v1/query",
    bodyMatch: isTrace("web1"),
    body: rowsBody([
      spanRow("web1", "enqueue", "enqueue EmailJob", "web", "PRODUCER", null),
    ]),
  };
  const webLinkedFromRoute = {
    match: "/api/v1/query",
    bodyMatch: isLinkedFrom("web1"),
    body: rowsBody([
      spanRow("job1", "consume", "process EmailJob", "worker", "CONSUMER", [
        { trace_id: "web1", span_id: "enqueue", attributes: {} },
      ]),
    ]),
  };
  const profilesRoute = {
    match: "/api/v1/query",
    bodyMatch: (b: unknown) => (b as { from?: string })?.from === "profiles",
    body: emptyProfiles,
  };

  it("opens the enqueuing trace from a job span's Links", async () => {
    stubFetchRoutes([jobRoute, webRoute, webLinkedFromRoute, profilesRoute]);
    const update = renderView({ trace: "job1" });
    const links = await screen.findByRole("list", { name: "Links" });
    expect(within(links).getByText("messaging.system")).toBeInTheDocument();
    expect(
      screen.getByRole("img", { name: "1 outgoing link" }),
    ).toBeInTheDocument();
    await userEvent.click(
      within(links).getByRole("button", { name: "Open linked trace web1" }),
    );
    expect(update).toHaveBeenCalledWith({ trace: "web1" }, { push: true });
  });

  it("lists the consuming job under Linked from and opens it", async () => {
    stubFetchRoutes([jobRoute, webRoute, webLinkedFromRoute, profilesRoute]);
    const update = renderView({ trace: "web1" });
    const from = await screen.findByRole("list", { name: "Linked from" });
    expect(from).toHaveTextContent("worker process EmailJob");
    expect(
      screen.getByRole("img", { name: "1 incoming link" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("list", { name: "Links" }),
    ).not.toBeInTheDocument();
    await userEvent.click(
      within(from).getByRole("button", { name: "Open linking trace job1" }),
    );
    expect(update).toHaveBeenCalledWith({ trace: "job1" }, { push: true });
  });

  it("skips the linked-from lookup for a trace with no start time", async () => {
    const noStart = spanRow(
      "web1",
      "enqueue",
      "enqueue EmailJob",
      "web",
      "PRODUCER",
      null,
    );
    noStart[7] = null;
    stubFetchRoutes([
      {
        match: "/api/v1/query",
        bodyMatch: isTrace("web1"),
        body: rowsBody([noStart]),
      },
      webLinkedFromRoute,
      profilesRoute,
    ]);
    renderView({ trace: "web1" });
    await screen.findByRole("button", { name: "Logs for this trace →" });
    // The stubbed lookup would answer from any window, so a list here means
    // the query ran from the epoch.
    await new Promise((r) => setTimeout(r, 50));
    expect(screen.queryByRole("list", { name: "Linked from" })).toBeNull();
  });

  it("shows no link sections for a span without links", async () => {
    // The linked-from query 404s (no stub): the trace still renders.
    stubFetchRoutes([webRoute, profilesRoute]);
    renderView({ trace: "web1" });
    await screen.findByRole("button", { name: "Logs for this trace →" });
    expect(screen.queryByRole("list", { name: "Links" })).toBeNull();
    expect(screen.queryByRole("list", { name: "Linked from" })).toBeNull();
  });
});
