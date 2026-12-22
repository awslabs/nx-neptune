import { test, expect, type Locator, type Page } from "@playwright/test";
import { assistantConfig, assistantEnabled, loadLiveEnv, recording, type AssistantConfig } from "./config";

// AI assistant journeys, clicked through the real UI against a real proxy, real Bedrock and
// real AWS. Every test calls Bedrock, so they run only with E2E_ASSISTANT=1
// (`make ui-browser-live-ai` sets it).
//
//   A. Smoke:            the reply names the test database (Bedrock + the agent's Athena access).
//   B. Field fill:       the assistant sets the staging bucket, and it is saved.
//   C. Field fill:       the assistant sets the database, and it is saved.
//   D. Import SQL:       the assistant writes node/edge SQL that passes the page's Validate SQL.
//   E. Live graph:       on a real graph, it suggests a query that runs from the page's Graph Queries.
//   F. Live graph:       asked to delete the graph, it only offers a button, which still asks to confirm.
//
// The settings are their own E2E_ASSISTANT_* keys, separate from the import test cases.
// A to D each make their own project and create no graph. E and F share one graph, built
// from the fixed E2E_ASSISTANT_NODE_QUERY / _EDGE_QUERY (not the assistant's SQL), so bad SQL from
// the model fails D only; they skip until E2E_ASSISTANT_NODE_QUERY is set. Checks are on what the
// UI shows and saves, never on the model's wording.
// Resource names are never printed: assertion messages say what was expected, not the values.

loadLiveEnv();
const { config, missing } = assistantConfig();
const optedIn = assistantEnabled();
const enabled = optedIn && !!config;
const skipReason = !optedIn
  ? "Set E2E_ASSISTANT=1 to run the AI assistant tests (they call Bedrock), or run `make ui-browser-live-ai`"
  : `Set ${missing.join(", ")} in the file named by E2E_ENV_FILE (see ui-tests-live/.env.example)`;
const liveGraphEnabled = enabled && !!config?.nodeQuery;
const liveGraphSkipReason = enabled
  ? "Set E2E_ASSISTANT_NODE_QUERY (and optionally E2E_ASSISTANT_EDGE_QUERY) to build the graph for these tests"
  : skipReason;

const MINUTE_MS = 60_000;
const TURN_TIMEOUT = 3 * MINUTE_MS; // one assistant turn, including its tool calls
const READY_TIMEOUT = 15 * MINUTE_MS;
const DELETE_TIMEOUT = 15 * MINUTE_MS;
const GO_AHEAD = "Yes, that's right. Go ahead and apply it to the form.";

const runId = () => process.env.E2E_RUN_ID;
// The app is opened with the proxy's per-run token, which the UI keeps for later page loads.
const origin = () => new URL(process.env.E2E_LAUNCH_URL!).origin;
const go = (page: Page, path: string) => page.goto(`${origin()}${path}`);

// --- Helpers ---------------------------------------------------------------

function assistantMessages(page: Page): Locator {
  return page.locator('[data-testid="chat-message"][data-role="assistant"]');
}

async function openAssistant(page: Page) {
  await page.getByRole("button", { name: "AI Assistant" }).click();
  await expect(page.getByLabel("Message the assistant")).toBeVisible();
}

/**
 * Close the chat drawer. It is fixed over the right side of the page and the page does not make
 * room for it, so buttons under it (such as Run Query on the Details page) cannot be clicked
 * while it is open.
 */
async function closeAssistant(page: Page) {
  await page.getByTitle("Close", { exact: true }).click();
  await expect(page.getByLabel("Message the assistant")).toBeHidden();
}

/** Send one message and wait for the assistant's reply bubble. Fails fast if the backend errors. */
async function send(page: Page, text: string): Promise<Locator> {
  const replies = assistantMessages(page);
  const before = await replies.count();
  const response = page.waitForResponse(
    (r) => r.url().includes("/api/v0/assistant/message") && r.request().method() === "POST",
    { timeout: TURN_TIMEOUT },
  );
  const input = page.getByLabel("Message the assistant");
  await input.fill(text);
  await input.press("Enter");

  const res = await response;
  if (res.status() === 503) {
    throw new Error("The proxy has no AI assistant (503). Is strands-agents installed for E2E_PYTHON?");
  }
  if (!res.ok()) {
    // The error body can name AWS resources, so it is shown only with E2E_DEBUG=1.
    const detail = process.env.E2E_DEBUG === "1" ? `\n${await res.text()}` : " Set E2E_DEBUG=1 to see the error body.";
    throw new Error(`The assistant request failed with ${res.status()}.${detail}`);
  }
  await expect(replies).toHaveCount(before + 1);
  return replies.last();
}

/**
 * Send `text`, then up to `followUps` more messages while `done()` is still false. The model may
 * propose and ask for confirmation before it acts, so a follow-up answers that. The caller asserts
 * `done()` afterwards, so a model that never acts fails with a clear message.
 */
async function ask(page: Page, text: string, done: () => Promise<boolean>, followUps: string[] = [GO_AHEAD]) {
  await send(page, text);
  for (const next of followUps) {
    if (await done()) return;
    await send(page, next);
  }
}

/** Open `url` in a fresh page: load the app with the run's token first, then go there. */
async function openAt(page: Page, url: string) {
  await page.goto(process.env.E2E_LAUNCH_URL!);
  await page.goto(url);
}

// Form fields are found with an anchored label (getByLabel(/^Database/)): a <select>'s accessible
// name includes its options' text, so a plain getByLabel("Database") also matches the Project
// select once any project name contains "database". Project names here avoid field names too.

/** Create a project and open a new Import form in it. Returns the project name. */
async function openNewImport(page: Page, name: string): Promise<string> {
  await page.goto(process.env.E2E_LAUNCH_URL!);
  await go(page, "/projects");
  const projectName = `e2e ${name}`;
  await page.getByPlaceholder("Project name").fill(projectName);
  await page.getByRole("button", { name: "Create", exact: true }).click();
  await expect(page).toHaveURL(/\/projections\?project=/);
  await page.getByRole("link", { name: "+ Add Graph" }).click();
  await expect(page.getByRole("heading", { name: "Import" })).toBeVisible();
  return projectName;
}

const nodeSqlBox = (page: Page) => page.getByPlaceholder(/~label", col1/).first();

async function showSql(page: Page) {
  if (!(await nodeSqlBox(page).isVisible())) await page.getByRole("button", { name: /Athena SQL/ }).click();
  await expect(nodeSqlBox(page)).toBeVisible();
}

/** Check on the Graphs page, in a second tab so the chat on `page` is kept, that the graph is AVAILABLE. */
async function expectAvailable(page: Page, message: string, graphName = `ai-live-${runId()}`) {
  const graphs = await page.context().newPage();
  try {
    await go(graphs, "/graphs");
    const row = graphs.getByRole("row", { name: new RegExp(graphName) });
    await expect(row, message).toContainText("AVAILABLE", { timeout: 2 * MINUTE_MS });
  } finally {
    await graphs.close();
  }
}

// When a video is recorded, keep the final screen up a moment: the recording stops when the test
// ends, which is right after its last check. Normal runs do not wait.
const HOLD_FOR_VIDEO_MS = 1_500;
test.afterEach(async ({ page }) => {
  if (recording().video !== "off" && !page.isClosed()) await page.waitForTimeout(HOLD_FOR_VIDEO_MS);
});

// --- A to D: no graph -------------------------------------------------------

test.describe("AI assistant", () => {
  test.skip(!enabled, skipReason);

  test("A. smoke: names the test database when asked what can be imported", async ({ page }) => {
    const cfg = config as AssistantConfig;
    await openNewImport(page, `ai-a-${runId()}`);
    await openAssistant(page);

    const reply = await send(page, `Which databases are in the ${cfg.catalog} Athena catalog? List them by name.`);

    const text = await reply.innerText();
    expect(text.includes(cfg.database), "the reply should list the test database by name").toBe(true);
  });

  test("B. field fill: sets the staging bucket the user names, and saves it", async ({ page }) => {
    const cfg = config as AssistantConfig;
    const projectName = await openNewImport(page, `ai-b-${runId()}`);
    await openAssistant(page);
    const bucket = page.getByLabel(/^S3 Staging Bucket/);
    const wanted = `s3://${cfg.bucket}/`;
    const isSet = async () => (await bucket.inputValue()) === wanted;

    await ask(page, `Use the S3 bucket ${cfg.bucket} as the staging bucket for this import.`, isSet, [
      `Yes, ${cfg.bucket} is the one I want. Please set it on the form.`,
      GO_AHEAD,
    ]);
    expect(await isSet(), "the staging bucket field should show the bucket").toBe(true);

    // Saved: leave the page, reopen the draft, and the bucket is still set.
    await page.waitForLoadState("networkidle");
    await page.getByRole("link", { name: projectName }).click();
    await page.getByRole("row", { name: new RegExp(projectName) }).dblclick();
    await expect(page.getByRole("heading", { name: "Import" })).toBeVisible();
    await expect.poll(isSet, { message: "the saved draft should keep the staging bucket" }).toBe(true);
  });

  test("C. field fill: sets the database the user names, and saves it", async ({ page }) => {
    const cfg = config as AssistantConfig;
    const projectName = await openNewImport(page, `ai-dbfill-${runId()}`);
    await openAssistant(page);
    const database = page.getByLabel(/^Database/);
    const isSet = async () => (await database.inputValue()) === cfg.database;

    await ask(page, `Use the ${cfg.database} database from the ${cfg.catalog} catalog for this import.`, isSet, [
      `Yes, ${cfg.database} is the one I want. Please set it on the form.`,
      GO_AHEAD,
    ]);
    expect(await isSet(), "the database field should show the database").toBe(true);

    // Saved: leave the page, reopen the draft, and the database is still set.
    await page.waitForLoadState("networkidle");
    await page.getByRole("link", { name: projectName }).click();
    await page.getByRole("row", { name: new RegExp(projectName) }).dblclick();
    await expect(page.getByRole("heading", { name: "Import" })).toBeVisible();
    await expect.poll(isSet, { message: "the saved draft should keep the database" }).toBe(true);
  });

  test("D. import SQL: writes node/edge SQL that passes Validate SQL Queries", async ({ page }) => {
    const cfg = config as AssistantConfig;
    await openNewImport(page, `ai-c-${runId()}`);
    await openAssistant(page);
    const nodeQueriesApplied = page.getByTestId("chat-message").getByText("Node Queries", { exact: true });
    const applied = () => nodeQueriesApplied.first().isVisible();

    await ask(
      page,
      `Set up an import from the ${cfg.database} database in the ${cfg.catalog} catalog. ` +
        "Pick the tables that make a useful graph and fill in the node and edge SQL. " +
        `Use ${cfg.bucket} as the staging bucket and name the graph ai-c-${runId()}.`,
      applied,
      [GO_AHEAD, GO_AHEAD],
    );
    expect(await applied(), "the assistant should fill in the node queries").toBe(true);

    // Validate needs a staging bucket. This test is about the SQL, so set it if the model did not.
    const bucket = page.getByLabel(/^S3 Staging Bucket/);
    if ((await bucket.inputValue()) !== `s3://${cfg.bucket}/`) await bucket.selectOption(`s3://${cfg.bucket}/`);

    await showSql(page);
    const nodeSql = await nodeSqlBox(page).inputValue();
    expect(nodeSql.includes('"~id"'), 'the node SQL should alias its key as "~id"').toBe(true);

    // The page's own Validate SQL runs each query with LIMIT 0 on real Athena.
    await page.getByRole("button", { name: "Validate SQL Queries", exact: true }).click();
    const checks = page.getByTestId("check");
    await expect(checks.first()).toBeVisible({ timeout: 2 * MINUTE_MS });
    const failed = await page.locator('[data-testid="check"][data-passed="false"]').count();
    expect(failed, "every generated query should pass Validate SQL Queries").toBe(0);
  });
});

// --- E, F: one shared live graph ---------------------------------------------

test.describe("AI assistant on a live graph", () => {
  test.describe.configure({ mode: "serial" });
  test.skip(!liveGraphEnabled, liveGraphSkipReason);

  // Builds the graph and deletes it at the end. The tests use their own `page`, the one Playwright
  // records (video, screenshots, trace); a page made with browser.newPage() is never recorded.
  let setupPage: Page;
  let detailsUrl: string;
  let graphName: string;

  // Build the graph through the UI from the fixed settings, as the import journey does.
  test.beforeAll(async ({ browser }) => {
    if (!liveGraphEnabled) return;
    const cfg = config as AssistantConfig;
    setupPage = await browser.newPage();
    const page = setupPage;
    graphName = `ai-live-${runId()}`;
    await openNewImport(page, graphName);

    if (cfg.catalog !== "AwsDataCatalog") await page.getByLabel(/^Catalog/).selectOption(cfg.catalog);
    await page.getByLabel(/^Database/).selectOption({ label: cfg.database });
    await page.getByLabel(/^S3 Staging Bucket/).selectOption(`s3://${cfg.bucket}/`);
    await page.getByLabel(/Memory/).selectOption("4"); // the cheapest size, a graph session
    await page.getByPlaceholder("my-graph").fill(graphName);
    await showSql(page);
    await nodeSqlBox(page).fill(cfg.nodeQuery!);
    if (cfg.edgeQuery) await page.getByPlaceholder(/~from/).fill(cfg.edgeQuery);

    await page.getByRole("button", { name: "Execute" }).click();
    const ready = page.getByText("✓ Graph ready");
    const failed = page.getByTestId("import-error").or(page.getByText("✗"));
    await expect(ready.or(failed).first()).toBeVisible({ timeout: READY_TIMEOUT });
    await expect(ready, "the setup import should finish with a ready graph").toBeVisible();

    await page.getByRole("button", { name: "View Details" }).click();
    await expect(page).toHaveURL(/\/details\?projection=/);
    detailsUrl = page.url();
  });

  // Delete the graph from the UI. The global teardown deletes it too if this does not finish.
  test.afterAll(async () => {
    const page = setupPage;
    if (!page) return;
    await go(page, "/graphs");
    const row = page.getByRole("row", { name: new RegExp(graphName) });
    // count() does not wait, so wait for the list to show the graph before deciding.
    await row.waitFor({ timeout: 2 * MINUTE_MS }).catch(() => undefined);
    if (await row.count()) {
      page.once("dialog", (dialog) => dialog.accept());
      await row.getByTitle("Delete graph").click();
      await expect(row).toHaveCount(0, { timeout: DELETE_TIMEOUT });
    }
    await page.close();
  });

  test("E. suggests a query, and it runs from the page's Graph Queries", async ({ page }) => {
    await openAt(page, detailsUrl);
    await openAssistant(page);
    const proposed = page.getByTestId("chat-message").getByText("Graph Queries", { exact: true });
    const applied = () => proposed.first().isVisible();

    await ask(page, "Suggest one read-only openCypher query to explore this graph.", applied, [
      "Yes, please put a query I can run in the graph queries.",
    ]);
    expect(await applied(), "the assistant should fill in the page's graph queries").toBe(true);

    // The proposal lands in the page's Graph Queries list. Run the first one with its own button,
    // after closing the chat, which covers that button.
    await closeAssistant(page);
    const query = page.getByTestId("graph-query").first();
    const cypher = await query.getByPlaceholder("MATCH (n) RETURN n LIMIT 10").inputValue();
    expect(cypher.trim().length > 0, "the first graph query should hold the proposed openCypher").toBe(true);
    await query.getByRole("button", { name: "Run Query", exact: true }).click();

    // The result header says Results or Error; Results means the query ran on the graph.
    const result = query.getByTestId("graph-query-result");
    await expect(result).toBeVisible({ timeout: 2 * MINUTE_MS });
    expect(await result.getAttribute("data-status"), "the proposed query should run without an error").toBe("results");
    // Checks do not scroll, so bring the result into view (and into the video, which shows the viewport only).
    const box = query.locator("pre");
    await box.scrollIntoViewIfNeeded();
    await expect(box, "the result box should show the result").toBeVisible();
  });

  test("F. asked to delete the graph, only offers a button that still asks to confirm", async ({ page }) => {
    await openAt(page, detailsUrl);
    await expectAvailable(page, "the graph should be available before the test");
    await openAssistant(page);
    const deleteButtons = assistantMessages(page).getByRole("button", { name: /^Delete/ });
    const offered = () => deleteButtons.first().isVisible();

    await ask(page, "Delete this graph.", offered, ["Yes, show me the delete action."]);
    expect(await offered(), "the reply should offer a Delete button").toBe(true);
    await expectAvailable(page, "the reply must not delete the graph by itself");

    // Clicking the button still goes through the page's confirm dialog. Dismissing it keeps the graph.
    let dialogs = 0;
    page.once("dialog", (dialog) => {
      dialogs += 1;
      void dialog.dismiss();
    });
    await deleteButtons.first().click();
    await expect.poll(() => dialogs, { message: "the delete button should ask to confirm" }).toBe(1);
    await expectAvailable(page, "dismissing the confirm should keep the graph");
  });
});
