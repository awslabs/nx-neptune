import { test, expect } from "./fixtures";

// Security: the confirm prompts guard destructive calls on AWS resources.
// Backing out (Cancel, Escape, or a click outside) must send no request.
// If the `await` or the `!` around `confirm()` were dropped, these would fail.
test.describe("Confirm prompts", () => {
  for (const how of ["Cancel", "Escape"] as const) {
    test(`security: ${how} on delete graph (Graphs) sends no request`, async ({ page, api }) => {
      await page.goto("/graphs");
      const del = page.getByRole("row", { name: /nxp-fraud-demo/ }).getByLabel("Delete graph");
      await expect(del).toBeEnabled();
      await del.click();

      const dialog = page.getByRole("alertdialog");
      await expect(dialog).toContainText("Delete graph nxp-fraud-demo?");
      if (how === "Cancel") await dialog.getByRole("button", { name: "Cancel" }).click();
      else await page.keyboard.press("Escape");

      await expect(dialog).toBeHidden();
      expect(api.find("POST", /^\/graphs\/[^/]+\/delete$/)).toHaveLength(0);
    });
  }

  test("security: a click outside keeps the prompt open and sends no request", async ({ page, api }) => {
    await page.goto("/graphs");
    await page.getByRole("row", { name: /nxp-fraud-demo/ }).getByLabel("Delete graph").click();
    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toBeVisible();

    await page.mouse.click(5, 5);

    await expect(dialog).toBeVisible();
    expect(api.find("POST", /^\/graphs\/[^/]+\/delete$/)).toHaveLength(0);
  });

  test("security: Cancel on delete graph (Projections) sends no request", async ({ page, api }) => {
    await page.goto("/projections?project=p1");
    await page.getByRole("row", { name: /fraud-demo/ }).getByTitle("Delete graph (archive projection)").click();
    const dialog = page.getByRole("alertdialog");
    await dialog.getByRole("button", { name: "Cancel" }).click();

    await expect(dialog).toBeHidden();
    expect(api.find("POST", /\/delete-graph$/)).toHaveLength(0);
  });

  test("security: Cancel on delete project (Sidebar) sends no request", async ({ page, api }) => {
    await page.goto("/projections");
    await page.getByRole("link", { name: "Alpha" }).hover();
    await page.getByTitle("Delete project").click();
    const dialog = page.getByRole("alertdialog");
    await dialog.getByRole("button", { name: "Cancel" }).click();

    await expect(dialog).toBeHidden();
    expect(api.find("DELETE", /^\/project\//)).toHaveLength(0);
  });

  test("gives focus back to the button that opened it", async ({ page, api }) => {
    await page.goto("/graphs");
    const del = page.getByRole("row", { name: /nxp-fraud-demo/ }).getByLabel("Delete graph");
    await del.click();
    await page.getByRole("alertdialog").getByRole("button", { name: "Cancel" }).click();

    await expect(del).toBeFocused();
  });
});
