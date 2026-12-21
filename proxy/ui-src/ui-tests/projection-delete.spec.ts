import { test, expect } from "./fixtures";

// Deleting a projection whose graph no longer exists must move it to Archived.
// The mock API answers like the proxy does (see mockApi.ts, delete-graph).
test.describe("Delete the graph of a projection", () => {
  test("a projection whose graph is gone moves to Archived", async ({ page, useApi }) => {
    const api = await useApi({ graphs: [] }); // g-abc123 no longer exists

    await page.goto("/projections?project=p1");
    const row = page.getByRole("row", { name: /fraud-demo/ });
    await expect(row).toBeVisible();

    await row.getByTitle("Delete graph (archive projection)").click();
    await page.getByRole("alertdialog").getByRole("button", { name: "Delete graph" }).click();

    await expect.poll(() => api.find("POST", /\/delete-graph$/).length).toBe(1);
    // Gone from the active table, listed under Archived.
    await expect(page.getByText("Archived (1)")).toBeVisible();
    await page.getByText("Archived (1)").click();
    await expect(page.getByRole("row", { name: /fraud-demo.*archived/ })).toBeVisible();
    await expect(page.getByText("Action failed")).toHaveCount(0);
  });
});
