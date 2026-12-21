import { test as base, expect, type Page } from "@playwright/test";
import { createMockApi, type MockApi, type MockState } from "./mockApi";

// `api` is the fake proxy API. It is installed before the test body runs, and the
// test fails if the UI made a request the mock has no handler for.
// To start a test from different data, call `useApi({ projects: [] })` first.
type Fixtures = {
  api: MockApi;
  useApi: (overrides: Partial<MockState>) => Promise<MockApi>;
};

export const test = base.extend<Fixtures>({
  useApi: async ({ page }, use) => {
    let installed: MockApi | undefined;
    await use(async (overrides) => {
      installed = await createMockApi(page, overrides);
      return installed;
    });
    if (installed) expect(installed.unmocked, "API calls with no mock").toEqual([]);
  },
  api: async ({ page }, use) => {
    const api = await createMockApi(page);
    await use(api);
    expect(api.unmocked, "API calls with no mock").toEqual([]);
  },
});

export { expect };

/**
 * Pick `option` in a searchable select (a combobox, e.g. Database or S3 Staging
 * Bucket). It is not a native <select>, so selectOption() does not apply: open
 * it, then click the option. Waits for the option, so it also waits for the list
 * to load.
 */
export async function pickOption(page: Page, label: string, option: string) {
  await page.getByRole("combobox", { name: label }).click();
  await page.getByRole("option", { name: option, exact: true }).click();
}

/** Wait until the Import form has loaded its metadata (databases and buckets). */
export async function importFormReady(page: Page) {
  // The searchable selects render their options only while open, so open each
  // one, wait for an option from the mock API, and close it again.
  for (const [label, option] of [["Database", "finance"], ["S3 Staging Bucket", "s3://e2e-staging/"]]) {
    await page.getByRole("combobox", { name: label }).click();
    await expect(page.getByRole("option", { name: option, exact: true })).toBeVisible();
    await page.keyboard.press("Escape");
  }
}
