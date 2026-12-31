import { beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import { settleRequests } from "../test/settle";
import userEvent from "@testing-library/user-event";

/**
 * Covers the wiring, not the wording.
 *
 * `util/blocked.test.ts` already pins what each reason says. What it cannot
 * catch is a button being handed the *other* button's reason — which is exactly
 * the bug here: Preview showed Execute's "an import is already running" while
 * staying enabled, because both read one shared variable.
 */

const api = {
  config: vi.fn(),
  catalogs: vi.fn(),
  databases: vi.fn(),
  buckets: vi.fn(),
  list: vi.fn(),
  get: vi.fn(),
  getQueries: vi.fn(),
  saveQueries: vi.fn(),
  update: vi.fn(),
  status: vi.fn(),
  projects: vi.fn(),
  execute: vi.fn(),
  preview: vi.fn(),
};

// A STABLE tuple, deliberately. Returning `new URLSearchParams()` from the mock
// hands back a fresh object on every render, so an effect keyed on
// `[searchParams]` re-runs forever — the real `useSearchParams` returns a stable
// reference. That loop is what produced the "update not wrapped in act(...)"
// warnings, and it made a bare `act()` after mount hang.
let SEARCH_PARAMS: [URLSearchParams, () => void] = [
  new URLSearchParams('?projection=p-1'),
  () => {},
];

vi.mock("react-router", () => ({
  useSearchParams: () => SEARCH_PARAMS,
}));

vi.mock("../api", () => ({
  metadata: {
    config: () => api.config(),
    catalogs: () => api.catalogs(),
    databases: (...a: unknown[]) => api.databases(...a),
    buckets: () => api.buckets(),
  },
  projection: {
    list: () => api.list(),
    get: (...a: unknown[]) => api.get(...a),
    getQueries: (...a: unknown[]) => api.getQueries(...a),
    saveQueries: (...a: unknown[]) => api.saveQueries(...a),
    update: (...a: unknown[]) => api.update(...a),
    status: (...a: unknown[]) => api.status(...a),
    create: vi.fn(),
    execute: (...a: unknown[]) => api.execute(...a),
    preview: (...a: unknown[]) => api.preview(...a),
    translate: vi.fn(),
    validate: vi.fn(),
    validateQuery: vi.fn(),
  },
  projectApi: { list: () => api.projects() },
}));

const PROJECTION = {
  id: "p-1",
  project_id: "proj-1",
  graph_name: "demo",
  catalog: "AwsDataCatalog",
  database: "db",
  s3_staging_bucket: "s3://bucket/staging/",
  graph_memory_gb: 16,
  status: "draft",
  progress: 0,
  property_graph: null,
};

async function renderImport() {
  vi.resetModules();
  const { Import } = await import("./Import");
  const result = render(<Import />);
  // Import fires config, catalogs, databases, buckets, projects, list, get and
  // getQueries on mount. Without settling them here, the ones no assertion
  // waits on resolve after the test body ends.
  await settleRequests();
  return result;
}

describe("Import action reasons", () => {
  beforeEach(() => {
    Object.values(api).forEach((m) => m.mockReset());
    api.config.mockResolvedValue({ graph_prefix: "nxp-", region: "us-west-2" });
    // `{ name, status }`, matching metadata.catalogs(). Bare strings left
    // every `<option key={c.name}>` with an undefined key, so React warned
    // about duplicate keys and the catalog dropdown rendered blank.
    api.catalogs.mockResolvedValue({
      catalogs: [{ name: "AwsDataCatalog", status: "ACTIVE" }],
    });
    api.databases.mockResolvedValue({ databases: ["db"] });
    api.buckets.mockResolvedValue({ buckets: ["bucket"] });
    api.projects.mockResolvedValue([{ id: "proj-1", name: "P", status: "active" }]);
    api.list.mockResolvedValue([PROJECTION]);
    api.get.mockResolvedValue(PROJECTION);
    api.saveQueries.mockResolvedValue({});
    api.update.mockResolvedValue(PROJECTION);
    api.status.mockResolvedValue({ ...PROJECTION, status: "draft" });
  });

  it("tells the user to add a query when there are none", async () => {
    api.getQueries.mockResolvedValue({ node_queries: [], edge_queries: [] });

    await renderImport();

    const execute = await waitFor(() =>
      screen.getByRole("button", { name: /Execute/ }),
    );
    expect(execute).toBeDisabled();
    expect(execute).toHaveAttribute(
      "title",
      expect.stringContaining("node or edge query"),
    );
  });

  it("gives Preview and Execute the same reason when neither can run", async () => {
    api.getQueries.mockResolvedValue({ node_queries: [], edge_queries: [] });

    await renderImport();

    const preview = await waitFor(() =>
      screen.getByRole("button", { name: /Preview/ }),
    );
    const execute = screen.getByRole("button", { name: /Execute/ });

    expect(preview.getAttribute("title")).toBe(execute.getAttribute("title"));
    expect(preview).toBeDisabled();
  });

  it("does not tell Preview an import blocks it", async () => {
    // The regression: with queries present and nothing else pending, Preview is
    // enabled, so its title must not claim it is blocked. Handing it Execute's
    // reason produced an enabled button advertising a block.
    api.getQueries.mockResolvedValue({
      node_queries: [{ id: "n1", sql: "SELECT 1", position: 0 }],
      edge_queries: [],
    });

    await renderImport();

    const preview = await waitFor(() =>
      screen.getByRole("button", { name: /Preview/ }),
    );
    expect(preview).toBeEnabled();
    expect(preview.getAttribute("title")).not.toMatch(/already running/);
    expect(preview.getAttribute("title")).toMatch(/Preview the first rows/);
  });

  // NOT COVERED: the wiring under a live polling state. `blocked.test.ts` pins
  // that Execute's reason includes the running-import case and Preview's does
  // not, and the tests above pin the wiring when nothing is polling — but with
  // `polling` false both reasons are identical, so swapping the two variables
  // at the call site is invisible to every test here. An attempt to drive
  // Execute and assert mid-import did not reach a polling state in jsdom and
  // was removed rather than left passing vacuously.
});

describe("Import preview table", () => {
  it("keeps a long value whole, on one line, with the full value on hover", async () => {
    // The cell is cut with "..." by CSS only, so its text must stay complete.
    const long = "word ".repeat(200).trim();
    api.getQueries.mockResolvedValue({
      node_queries: [{ id: "n1", sql: "SELECT 1", position: 0 }],
      edge_queries: [],
    });
    api.preview.mockResolvedValue({
      results: [{ columns: ["~id", "description"], rows: [["1", long]] }],
    });

    await renderImport();
    const preview = await waitFor(() => screen.getByRole("button", { name: /Preview/ }));
    await waitFor(() => expect(preview).toBeEnabled());
    await userEvent.click(preview);

    const cell = await screen.findByTitle(long);
    expect(cell).toHaveTextContent(long);
    expect(cell).toHaveClass("whitespace-nowrap", "text-ellipsis");
  });
});

describe("Import vector dimension", () => {
  // Resolve the projection the page loads, with the given overrides.
  function loadProjection(overrides: Record<string, unknown> = {}) {
    const p = { ...PROJECTION, ...overrides };
    api.list.mockResolvedValue([p]);
    api.get.mockResolvedValue(p);
    api.update.mockResolvedValue(p);
    api.status.mockResolvedValue(p);
  }

  // The field sits in a collapsed "Optional Configuration" section. Open it
  // unless it opened itself (a saved dimension opens it).
  async function field() {
    const toggle = await waitFor(() =>
      screen.getByRole("button", { name: /Optional Configuration/ }),
    );
    if (toggle.getAttribute("aria-expanded") !== "true") {
      await userEvent.click(toggle);
    }
    return waitFor(() => screen.getByLabelText(/Vector Dimension/));
  }

  beforeEach(() => {
    Object.values(api).forEach((m) => m.mockReset());
    api.config.mockResolvedValue({ graph_prefix: "nxp-", region: "us-west-2" });
    api.catalogs.mockResolvedValue({
      catalogs: [{ name: "AwsDataCatalog", status: "ACTIVE" }],
    });
    api.databases.mockResolvedValue({ databases: ["db"] });
    api.buckets.mockResolvedValue({ buckets: ["bucket"] });
    api.projects.mockResolvedValue([{ id: "proj-1", name: "P", status: "active" }]);
    api.saveQueries.mockResolvedValue({});
    api.getQueries.mockResolvedValue({ node_queries: [], edge_queries: [] });
    loadProjection();
  });

  it("keeps the field hidden until Optional Configuration is opened", async () => {
    await renderImport();

    const toggle = await waitFor(() =>
      screen.getByRole("button", { name: /Optional Configuration/ }),
    );
    expect(toggle).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByLabelText(/Vector Dimension/)).not.toBeInTheDocument();
  });

  it("opens Optional Configuration by itself when a dimension is saved", async () => {
    loadProjection({ vector_dimension: 1536 });

    await renderImport();

    await waitFor(() =>
      expect(screen.getByLabelText(/Vector Dimension/)).toHaveValue("1536"),
    );
  });

  it("clears the dimension when the form is reset for a new import", async () => {
    loadProjection({ vector_dimension: 1536 });
    const initial = SEARCH_PARAMS;
    try {
      const { rerender } = await renderImport();
      await waitFor(() =>
        expect(screen.getByLabelText(/Vector Dimension/)).toHaveValue("1536"),
      );

      // Start a new import: a project, no projection.
      SEARCH_PARAMS = [new URLSearchParams("?project=proj-1"), () => {}];
      const { Import } = await import("./Import");
      rerender(<Import />);
      await settleRequests();

      const toggle = screen.getByRole("button", { name: /Optional Configuration/ });
      expect(toggle).toHaveAttribute("aria-expanded", "false");
      await userEvent.click(toggle);
      expect(screen.getByLabelText(/Vector Dimension/)).toHaveValue("");
    } finally {
      SEARCH_PARAMS = initial;
    }
  });

  it("clears Database and S3 Staging Bucket when the form is reset for a new import", async () => {
    // Both are searchable selects (comboboxes) that show the page's own state,
    // so a reset must take them back to their placeholders, not keep the old pick.
    loadProjection({ database: "db", s3_staging_bucket: "s3://bucket/" });
    const initial = SEARCH_PARAMS;
    try {
      const { rerender } = await renderImport();
      const database = () => screen.getByRole("combobox", { name: "Database" });
      const bucket = () => screen.getByRole("combobox", { name: "S3 Staging Bucket" });
      await waitFor(() => expect(database()).toHaveValue("db"));
      await waitFor(() => expect(bucket()).toHaveValue("s3://bucket/"));

      // Start a new import: a project, no projection.
      SEARCH_PARAMS = [new URLSearchParams("?project=proj-1"), () => {}];
      const { Import } = await import("./Import");
      rerender(<Import />);
      await settleRequests();

      await waitFor(() => expect(database()).toHaveValue(""));
      expect(database()).toHaveAttribute("placeholder", "Select database...");
      expect(bucket()).toHaveValue("");
      expect(bucket()).toHaveAttribute("placeholder", "Select bucket...");
    } finally {
      SEARCH_PARAMS = initial;
    }
  });

  it("is empty and editable when the projection has no vector dimension", async () => {
    await renderImport();

    const input = await field();
    expect(input).toHaveValue("");
    expect(input).toBeEnabled();
  });

  it("shows the saved dimension", async () => {
    loadProjection({ vector_dimension: 1536 });

    await renderImport();

    await waitFor(async () => expect(await field()).toHaveValue("1536"));
  });

  it.each([
    ["0", /between 1 and 65536/],
    ["65537", /between 1 and 65536/],
    ["abc", /whole number/],
    ["-5", /whole number/],
    ["1.5", /whole number/],
  ])("rejects %s", async (text, message) => {
    await renderImport();

    const input = await field();
    await userEvent.type(input, text);

    expect(input).toHaveAttribute("aria-invalid", "true");
    expect(screen.getByText(message)).toBeInTheDocument();
  });

  it.each(["1", "1536", "65536"])("accepts %s", async (text) => {
    await renderImport();

    const input = await field();
    await userEvent.type(input, text);

    expect(input).toHaveAttribute("aria-invalid", "false");
  });

  it("blocks Execute and names the field when the value is invalid", async () => {
    api.getQueries.mockResolvedValue({
      node_queries: [{ id: "n1", sql: "SELECT 1", position: 0 }],
      edge_queries: [],
    });
    await renderImport();

    await userEvent.type(await field(), "0");
    await userEvent.click(screen.getByRole("button", { name: /Execute/ }));

    expect(await screen.findByText(/Vector Dimension: Must be between/)).toBeInTheDocument();
    expect(api.execute).not.toHaveBeenCalled();
  });

  it("locks the field once the projection has a graph", async () => {
    loadProjection({ graph_id: "g-abc", vector_dimension: 1536, status: "complete" });

    await renderImport();

    const input = await field();
    await waitFor(() => expect(input).toBeDisabled());
    expect(input).toHaveValue("1536");
    expect(screen.getByText(/already has a graph/)).toBeInTheDocument();
  });
});
