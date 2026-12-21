import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { DEFAULT_STATE, type ExploreState } from "../../lib/urlState";
import {
  describeFieldsResponse,
  emptyDescribeFields,
  emptyIrSeries,
  irLogRowsResponse,
  renderWithClient,
  stubFetchRoutes,
} from "../../test/render";
import { MemoryRouter } from "react-router";
import { ExploreView } from "../explore/ExploreView";
import { LogsView } from "./LogsView";

afterEach(() => {
  vi.unstubAllGlobals();
});

const isRowsQuery = (b: unknown) =>
  (b as { result?: string }).result === "rows";
const isSeriesQuery = (b: unknown) =>
  (b as { result?: string }).result === "series";
const isFieldsQuery = (b: unknown) =>
  (b as { pipeline?: { describe?: { target?: string } }[] }).pipeline?.[0]
    ?.describe?.target === "fields";

function routes(
  fields: unknown = describeFieldsResponse(["severity_text", "service.name"]),
) {
  return stubFetchRoutes([
    {
      match: "/api/v1/query",
      bodyMatch: isRowsQuery,
      body: irLogRowsResponse([
        {
          tsNs: "2000000000",
          body: "charge failed: card_declined",
          serviceName: "payments",
          severityText: "error",
        },
        {
          tsNs: "1000000000",
          body: "checkout started",
          serviceName: "checkout",
          severityText: "info",
        },
      ]),
    },
    { match: "/api/v1/query", bodyMatch: isSeriesQuery, body: emptyIrSeries },
    {
      match: "/api/v1/query",
      bodyMatch: isFieldsQuery,
      body: fields,
    },
  ]);
}

function renderView(state: Partial<ExploreState> = {}) {
  const update = vi.fn();
  const view = renderWithClient(
    <LogsView state={{ ...DEFAULT_STATE, ...state }} update={update} />,
  );
  return { update, view };
}

describe("LogsView", () => {
  it("shows discovery limits and excludes retrieval-only fields from filters", async () => {
    const { metadata } = emptyDescribeFields;
    routes({
      ...emptyDescribeFields,
      metadata: {
        ...metadata,
        truncated: true,
        cost: { ...metadata.cost, partial: true, as_of: "2026-08-01" },
        fields: [
          {
            name: "http.route",
            type: "string",
            origin: "observed",
            filterable: true,
            coverage: 0.25,
            cardinality: { estimate: 42, at_least: true },
          },
          {
            name: "http.raw",
            type: "bytes",
            origin: "declared",
            filterable: false,
          },
        ],
      },
    });
    renderView();
    await screen.findByText("http.route");
    expect(screen.queryByText("http.raw")).toBeNull();
    expect(
      screen.getByText(
        /Metadata · tenant-wide · as of 2026-08-01 · partial · truncated/,
      ),
    ).toBeVisible();
    await userEvent.click(screen.getByText("http.route"));
    expect(
      screen.getByText("string · observed · 25% coverage · ≥42 distinct"),
    ).toBeVisible();
    await userEvent.click(screen.getByText("+ filter"));
    await userEvent.type(screen.getByLabelText("Filter label"), "http.");
    const list = screen.getByRole("listbox");
    expect(list).toHaveTextContent("≥42 distinct");
    expect(list).not.toHaveTextContent("http.raw");
    await userEvent.type(screen.getByLabelText("Filter label"), "raw");
    expect(screen.getByText("Retrieval-only field")).toBeVisible();
    expect(screen.getByRole("button", { name: "Add" })).toBeDisabled();
  });

  it("tails new log lines in live mode instead of re-running the window", async () => {
    const bodies: unknown[] = [];
    stubFetchRoutes([
      {
        match: "/api/v1/query",
        bodyMatch: (b) => {
          bodies.push(b);
          return isRowsQuery(b);
        },
        body: {
          ...irLogRowsResponse([
            {
              tsNs: "1000000000",
              body: "tailed line",
              serviceName: "checkout",
              severityText: "info",
            },
          ]),
          tail: {
            cursor: "c1",
            settled_through_ns: 0,
            settle_ns: 10_000_000_000,
            caught_up: true,
          },
        },
      },
      { match: "/api/v1/query", bodyMatch: isSeriesQuery, body: emptyIrSeries },
      {
        match: "/api/v1/query",
        bodyMatch: isFieldsQuery,
        body: describeFieldsResponse([]),
      },
    ]);
    renderWithClient(
      <MemoryRouter>
        <ExploreView
          state={{ ...DEFAULT_STATE, live: true }}
          update={vi.fn()}
        />
      </MemoryRouter>,
    );
    expect(await screen.findByText("tailed line")).toBeInTheDocument();
    const tailDoc = bodies.find(isRowsQuery) as {
      irVersion: number;
      tail?: object;
      range: { to: string };
      pipeline: object[];
    };
    expect(tailDoc.irVersion).toBe(15);
    expect(tailDoc.tail).toEqual({});
    expect(tailDoc.range.to).toBe("now");
    expect(JSON.stringify(tailDoc.pipeline)).not.toContain("order");

    await userEvent.click(screen.getByRole("button", { name: "Refresh" }));
    await waitFor(() => expect(bodies.filter(isRowsQuery)).toHaveLength(2));
    expect(bodies.filter(isRowsQuery)[1]).toEqual(tailDoc);
  });

  it("expires rows outside the rolling range on an empty cursor poll", async () => {
    const tail = {
      cursor: "c1",
      settled_through_ns: 300_000_000_000,
      settle_ns: 10_000_000_000,
      caught_up: false,
    };
    stubFetchRoutes([
      {
        match: "/api/v1/query",
        bodyMatch: isRowsQuery,
        body: {
          ...irLogRowsResponse([
            { tsNs: "10000000000", body: "expired" },
            { tsNs: "11000000000", body: "boundary" },
          ]),
          tail,
        },
      },
      {
        match: "/api/v1/query",
        bodyMatch: (b) =>
          (b as { tail?: { cursor?: string } }).tail?.cursor === "c1",
        body: {
          ...irLogRowsResponse([]),
          tail: {
            ...tail,
            settled_through_ns: 301_000_000_000,
            caught_up: true,
          },
        },
      },
      { match: "/api/v1/query", bodyMatch: isSeriesQuery, body: emptyIrSeries },
      {
        match: "/api/v1/query",
        bodyMatch: isFieldsQuery,
        body: emptyDescribeFields,
      },
    ]);
    renderView({ live: true, range: { type: "relative", seconds: 300 } });
    expect(await screen.findByText("1 row")).toBeInTheDocument();
    expect(screen.getByText("boundary")).toBeInTheDocument();
    expect(screen.queryByText("expired")).toBeNull();
  });

  it("shows a failed first poll without claiming there are no logs", async () => {
    stubFetchRoutes([
      { match: "/api/v1/query", status: 400, body: { error: "bad filter" } },
      { match: "/api/v1/query", bodyMatch: isSeriesQuery, body: emptyIrSeries },
      {
        match: "/api/v1/query",
        bodyMatch: isFieldsQuery,
        body: emptyDescribeFields,
      },
    ]);
    renderWithClient(
      <MemoryRouter>
        <LogsView state={{ ...DEFAULT_STATE, live: true }} update={vi.fn()} />
      </MemoryRouter>,
    );
    expect(await screen.findByRole("alert")).toHaveTextContent("bad filter");
    expect(screen.queryByText("No log lines in this range")).toBeNull();
    expect(screen.queryByText("0 rows")).toBeNull();
  });

  it("renders fetched log rows and the row count", async () => {
    routes();
    renderView();
    expect(
      await screen.findByText("charge failed: card_declined"),
    ).toBeInTheDocument();
    expect(screen.getByText("checkout started")).toBeInTheDocument();
    expect(screen.getByText("2 rows")).toBeInTheDocument();
  });

  it("issues a series query for the volume histogram", async () => {
    const fetchFn = routes();
    renderView();
    await waitFor(() => {
      const bodies = fetchFn.mock.calls
        .filter((c) => c[0] instanceof Request)
        .map((c) => (c[0] as Request).clone().text());
      expect(bodies.length).toBeGreaterThan(0);
    });
    const bodies = await Promise.all(
      fetchFn.mock.calls
        .filter((c) => c[0] instanceof Request)
        .map((c) => (c[0] as Request).clone().text()),
    );
    expect(bodies.some((b) => JSON.parse(b).result === "series")).toBe(true);
  });

  it("adding a filter from a row updates state", async () => {
    routes();
    const { update } = renderView();
    await userEvent.click(
      await screen.findByText("charge failed: card_declined"),
    );
    // The resource section (where `service_name` lives) is collapsed
    // behind a summary by default — see LogList.tsx.
    await userEvent.click(screen.getByRole("button", { name: /Resource/ }));
    await userEvent.click(
      screen.getByRole("button", {
        name: "Filter for service.name = payments",
      }),
    );
    expect(update).toHaveBeenCalledWith({
      filters: [{ label: "service.name", op: "=", value: "payments" }],
    });
  });

  it("surfaces query errors", async () => {
    stubFetchRoutes([
      {
        match: "/api/v1/query",
        body: { error: "parse error: unexpected token" },
        status: 400,
      },
      {
        match: "/api/v1/query",
        bodyMatch: isFieldsQuery,
        body: emptyDescribeFields,
      },
    ]);
    renderView();
    expect(await screen.findByRole("alert")).toHaveTextContent(
      /Could not load logs:.*parse error/,
    );
  });

  it("opens and closes the mobile fields drawer from the query bar", async () => {
    routes();
    renderView();
    const toggleBtn = within(
      document.querySelector(".querybar") as HTMLElement,
    ).getByRole("button", { name: "Fields" });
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

  it("pivots to the trace view from a log row", async () => {
    stubFetchRoutes([
      {
        match: "/api/v1/query",
        bodyMatch: isRowsQuery,
        body: irLogRowsResponse([
          {
            tsNs: "2000000000",
            body: "traced line",
            severityText: "info",
            traceId: "abcd1234",
          },
        ]),
      },
      { match: "/api/v1/query", bodyMatch: isSeriesQuery, body: emptyIrSeries },
      {
        match: "/api/v1/query",
        bodyMatch: isFieldsQuery,
        body: emptyDescribeFields,
      },
    ]);
    const { update } = renderView();
    await userEvent.click(await screen.findByText("traced line"));
    await userEvent.click(
      screen.getByRole("button", { name: /View trace abcd1234/ }),
    );
    expect(update).toHaveBeenCalledWith(
      { signal: "traces", trace: "abcd1234" },
      { push: true },
    );
  });

  it("resyncs the search box when state.search changes externally", async () => {
    routes();
    const client = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const { rerender } = render(
      <QueryClientProvider client={client}>
        <LogsView
          state={{ ...DEFAULT_STATE, search: "checkout" }}
          update={vi.fn()}
        />
      </QueryClientProvider>,
    );
    const input = await screen.findByLabelText("Search in log lines");
    expect(input).toHaveValue("checkout");

    // A re-click of the Logs tab (crossSignalSearch drops `q`) or Back/
    // Forward changes state.search without remounting LogsView.
    rerender(
      <QueryClientProvider client={client}>
        <LogsView state={{ ...DEFAULT_STATE, search: "" }} update={vi.fn()} />
      </QueryClientProvider>,
    );
    expect(screen.getByLabelText("Search in log lines")).toHaveValue("");
  });

  it("clearing the native search box submits the empty query", async () => {
    routes();
    const { update } = renderView({ search: "checkout" });
    const input = await screen.findByLabelText("Search in log lines");
    expect(input).toHaveValue("checkout");
    fireEvent.change(input, { target: { value: "" } });
    expect(update).toHaveBeenCalledWith({ search: "" });
  });
});

it("offers Search only while a draft differs from the active query", async () => {
  routes();
  const { update } = renderView();
  const box = screen.getByLabelText("Search in log lines");
  fireEvent.change(box, { target: { value: "timeout" } });
  expect(update).not.toHaveBeenCalled();
  await userEvent.click(screen.getByRole("button", { name: "Search" }));
  expect(update).toHaveBeenCalledWith({ search: "timeout" });
});

it("clears a search and chips together after a filtered miss", async () => {
  stubFetchRoutes([
    { match: "/api/v1/query", bodyMatch: isRowsQuery, body: irLogRowsResponse([]) },
    { match: "/api/v1/query", bodyMatch: isSeriesQuery, body: emptyIrSeries },
    { match: "/api/v1/query", bodyMatch: isFieldsQuery, body: emptyDescribeFields },
  ]);
  const { update } = renderView({
    search: "timeout",
    filters: [{ label: "service.name", op: "=", value: "shop" }],
  });
  await userEvent.click(await screen.findByRole("button", { name: "Clear search and filters" }));
  expect(update).toHaveBeenCalledWith({ search: "", filters: [] });
});

it("shows discovery and volume failures alongside successful log rows", async () => {
  stubFetchRoutes([
    { match: "/api/v1/query", status: 400, body: { error: "unavailable" } },
    { match: "/api/v1/query", bodyMatch: isRowsQuery, body: irLogRowsResponse([
      { tsNs: "1000000000", body: "found", serviceName: "shop", severityText: "info" },
    ]) },
  ]);
  renderView();
  expect(await screen.findByText("found")).toBeInTheDocument();
  expect(await screen.findByText(/Could not load fields/)).toBeInTheDocument();
  expect(await screen.findByText(/Could not load log volume/)).toBeInTheDocument();
});
