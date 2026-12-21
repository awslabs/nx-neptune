import { test, expect } from "./fixtures";

// The left panel (shadcn Sidebar): collapse, the project tree and its actions.
test.describe("Sidebar", () => {
  test("collapses to icons and expands again with the button", async ({ page, api }) => {
    await page.goto("/projections");
    await expect(page.getByRole("link", { name: "Alpha" })).toBeVisible();

    await page.getByRole("button", { name: "Collapse sidebar" }).click();
    // The project tree has no icon form, so it hides; Graphs stays as an icon.
    await expect(page.getByRole("link", { name: "Alpha" })).toBeHidden();
    await expect(page.getByRole("link", { name: "Graphs" })).toBeVisible();

    await page.getByRole("button", { name: "Expand sidebar" }).click();
    await expect(page.getByRole("link", { name: "Alpha" })).toBeVisible();
  });

  test("toggles with the [ key", async ({ page, api }) => {
    await page.goto("/projections");
    await expect(page.getByRole("link", { name: "Alpha" })).toBeVisible();

    await page.keyboard.press("[");
    await expect(page.getByRole("button", { name: "Expand sidebar" })).toBeVisible();
    await page.keyboard.press("[");
    await expect(page.getByRole("button", { name: "Collapse sidebar" })).toBeVisible();
  });

  test("expands a project to its projections and + Add Graph", async ({ page, api }) => {
    await page.goto("/graphs");
    await expect(page.getByRole("link", { name: "fraud-demo" })).toHaveCount(0);

    await page.getByRole("button", { name: "Expand Alpha" }).click();
    await expect(page.getByRole("link", { name: "fraud-demo" })).toBeVisible();
    await expect(page.getByRole("link", { name: "+ Add Graph" })).toBeVisible();

    await page.getByRole("button", { name: "Collapse Alpha" }).click();
    await expect(page.getByRole("link", { name: "fraud-demo" })).toHaveCount(0);
  });

  test("opens the active project from the URL", async ({ page, api }) => {
    await page.goto("/projections?project=p1");
    await expect(page.getByRole("link", { name: "fraud-demo" })).toBeVisible();
  });

  test("marks Graphs as the active page", async ({ page, api }) => {
    await page.goto("/graphs");
    await expect(page.getByRole("link", { name: "Graphs" })).toHaveAttribute("data-active", "true");
  });

  test("asks before deleting a project, and Cancel keeps it", async ({ page, api }) => {
    await page.goto("/projections");
    await page.getByRole("link", { name: "Alpha" }).hover();
    await page.getByTitle("Delete project").click();

    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toContainText('Delete project "Alpha" and all its graphs?');
    await dialog.getByRole("button", { name: "Cancel" }).click();

    await expect(dialog).toBeHidden();
    await expect(page.getByRole("link", { name: "Alpha" })).toBeVisible();
    expect(api.find("DELETE", "/project/p1")).toHaveLength(0);
  });
});
