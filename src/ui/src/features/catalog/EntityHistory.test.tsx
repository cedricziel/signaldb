import { fireEvent, screen, waitFor } from "@testing-library/react";
import { beforeEach, expect, it, vi } from "vitest";
import { runIrQuery } from "../../api/queryIr";
import { renderWithClient } from "../../test/render";
import {
  DEFAULT_STATE,
  buildSearch,
  parseExploreState,
} from "../../lib/urlState";
import { CatalogView } from "./CatalogView";

vi.mock("../../api/queryIr", () => ({ runIrQuery: vi.fn() }));
const query = vi.mocked(runIrQuery);
beforeEach(() => {
  query.mockReset();
});

function renderHistory() {
  const update = vi.fn();
  const state = parseExploreState(
    buildSearch({ ...DEFAULT_STATE, catalogView: "history" }),
  );
  expect(state.catalogView).toBe("history");
  renderWithClient(<CatalogView state={state} update={update} />);
  return update;
}

it("reads retained observations without running window aggregates or a registry query", async () => {
  query.mockImplementation(async (doc) => {
    const source = "from" in doc ? doc.from : "";
    if (source === "profiles") throw new Error("unavailable");
    return {
      metadata: {
        kind: "entities",
        truncated: source === "logs",
        entities:
          source === "logs"
            ? [
                {
                  entity_type: "process",
                  identity: {
                    "process.pid": 42,
                    "process.creation.time": "yesterday",
                  },
                  descriptive: { "process.title": "checkout" },
                  resource_identity: "digest",
                  first_seen: 1_000_000,
                  last_seen: 2_000_000,
                },
              ]
            : [],
      },
    } as Awaited<ReturnType<typeof runIrQuery>>;
  });
  const update = renderHistory();
  expect(await screen.findByText(/checkout/)).toBeInTheDocument();
  expect(screen.getByText(/process.pid/).parentElement).toHaveTextContent("42");
  expect(screen.getByText(/Unavailable.*profiles/)).toBeInTheDocument();
  expect(screen.getByText(/Truncated.*logs/)).toBeInTheDocument();
  expect(query).toHaveBeenCalledTimes(4);
  for (const [doc] of query.mock.calls)
    expect(doc).toMatchObject({
      irVersion: 17,
      result: "metadata",
      pipeline: [{ describe: { target: "entities" } }],
    });
  fireEvent.change(screen.getByLabelText("Registry entity type"), {
    target: { value: "service" },
  });
  fireEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => expect(query).toHaveBeenCalledTimes(8));
  expect(query.mock.calls[4]?.[0]).toMatchObject({
    pipeline: [{ describe: { target: "entities", entity_type: "service" } }],
  });
  fireEvent.click(screen.getByRole("button", { name: "List" }));
  expect(update).toHaveBeenCalledWith({ catalogView: "list" });
});

it("distinguishes no retained history from a failed read", async () => {
  query.mockRejectedValue(new Error("unavailable"));
  renderHistory();
  expect(await screen.findByText(/Unavailable/)).toBeInTheDocument();
  expect(screen.queryByText(/No retained/)).not.toBeInTheDocument();
});
