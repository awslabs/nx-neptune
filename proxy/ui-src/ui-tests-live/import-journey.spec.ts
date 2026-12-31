import { test, expect, type Page } from "@playwright/test";
import { importConfig, loadLiveEnv, type ImportConfig } from "./config";

// Import journey, clicked through the real UI against a real proxy and real AWS:
//   create a project -> fill in the import form -> Execute -> wait for "Graph ready"
//   -> see the projection's import status is complete -> see the graph AVAILABLE on the
//   Graphs page -> delete it from the UI.
// Every step asserts what the user sees. The API is never called to help a step along.
// On failure: Graphs are deleted by the teardown in global-setup.ts.

loadLiveEnv();
const { config, missing } = importConfig();
const skipReason = `Set ${missing.join(", ")} in the file named by E2E_ENV_FILE (see ui-tests-live/.env.example)`;

const MINUTE_MS = 60_000; // Playwright timeouts are in milliseconds
const READY_TIMEOUT = 15 * MINUTE_MS; // an import can take minutes
const DELETE_TIMEOUT = 15 * MINUTE_MS;

async function importJourney(page: Page, cfg: ImportConfig, opts: { memory: number; graphName: string }) {

  // Open the app with the proxy's per-run token (kept in the environment, never printed).
  await page.goto(process.env.E2E_LAUNCH_URL!);

  // 1. A project to import into.
  await page.goto("/projects");
  const projectName = `e2e ${opts.graphName}`;
  await page.getByPlaceholder("Project name").fill(projectName);
  await page.getByRole("button", { name: "Create", exact: true }).click();
  await expect(page).toHaveURL(/\/projections\?project=/);

  // 2. The import form.
  await page.getByRole("link", { name: "+ Add Graph" }).click();
  await expect(page.getByRole("heading", { name: "Import" })).toBeVisible();

  if (cfg.catalog !== "AwsDataCatalog") await page.getByLabel("Catalog").selectOption(cfg.catalog);
  // Database and S3 Staging Bucket are searchable selects (comboboxes): open, then pick.
  await page.getByRole("combobox", { name: "Database" }).click();
  await page.getByRole("option", { name: cfg.database, exact: true }).click();
  await page.getByRole("combobox", { name: "S3 Staging Bucket" }).click();
  await page.getByRole("option", { name: `s3://${cfg.bucket}/`, exact: true }).click();
  await page.getByLabel(/Memory/).selectOption(String(opts.memory));
  await page.getByPlaceholder("my-graph").fill(opts.graphName);

  await page.getByRole("button", { name: /Athena SQL/ }).click();
  await page.getByPlaceholder(/~label", col1/).fill(cfg.nodeQuery);
  if (cfg.edgeQuery) await page.getByPlaceholder(/~from/).fill(cfg.edgeQuery);

  // 3. Run it and wait for the result. The Import page shows a red box when the run fails and a
  //    list with ✗ entries when a field is missing, so either ends the test now instead of
  //    after the full timeout.
  await page.getByRole("button", { name: "Execute" }).click();
  const ready = page.getByText("✓ Graph ready");
  const failed = page.getByTestId("import-error").or(page.getByText("✗"));
  await expect(ready.or(failed).first()).toBeVisible({ timeout: READY_TIMEOUT });
  await expect(ready, "the import should finish with a ready graph").toBeVisible();

  // 4. The projection records the import as complete. A graph can be AVAILABLE even when the
  //    import into it failed, so this is the check that the data actually loaded.
  await page.getByRole("link", { name: projectName }).click();
  const projection = page.getByRole("row", { name: new RegExp(opts.graphName) });
  await expect(projection).toContainText("complete", { timeout: 60_000 });
  await expect(projection).not.toContainText("failed");

  // 5. The graph is listed as available.
  await page.getByRole("link", { name: "Graphs" }).click();
  // Match this test's graph only: a graph left by an earlier failed test has the same run id.
  const row = page.getByRole("row", { name: new RegExp(opts.graphName) });
  await expect(row).toContainText("AVAILABLE", { timeout: 2 * 60_000 });

  // 6. Delete it from the UI (this also cleans up after the test).
  await row.getByTitle("Delete graph").click();
  await page.getByRole("alertdialog").getByRole("button", { name: "Delete" }).click();
  await expect(row).toHaveCount(0, { timeout: DELETE_TIMEOUT });
}

test.describe("Graph sessions", () => {
  test.skip(!config, skipReason);

  test("imports into a 4 NCU graph session", async ({ page }) => {
    await importJourney(page, config!, { memory: 4, graphName: `gs-${process.env.E2E_RUN_ID}` });
  });
});

test.describe("Provisioned graphs", () => {
  test.skip(!config, skipReason);

  test("imports into a 16 NCU provisioned graph", async ({ page }) => {
    await importJourney(page, config!, { memory: 16, graphName: `pg-${process.env.E2E_RUN_ID}` });
  });
});
