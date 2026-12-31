import type { Locator, Page } from "@playwright/test";
import { test, expect } from "./fixtures";

// A disabled action explains why in its `title` (see #700). The browser only
// shows that tooltip if the button itself gets the hover, so it must not have
// pointer-events: none. jsdom cannot check this; a real browser can.
async function getsTheHover(page: Page, button: Locator) {
  await button.hover();
  return button.evaluate((el) => {
    const r = el.getBoundingClientRect();
    const hit = document.elementFromPoint(r.x + r.width / 2, r.y + r.height / 2);
    return el === hit || el.contains(hit);
  });
}

test.describe("Disabled action reasons", () => {
  test("a disabled row action keeps its reason on hover (Graphs)", async ({ page, api }) => {
    // The mock graph is AVAILABLE and offers stop and delete, so Start is blocked.
    await page.goto("/graphs");
    const start = page.getByRole("row", { name: /nxp-fraud-demo/ }).getByLabel("Start graph");
    await expect(start).toBeDisabled();
    await expect(start).toHaveAttribute("title", /.+/);
    expect(await start.getAttribute("title")).not.toBe("Start graph");

    await expect(start).toHaveCSS("pointer-events", "auto");
    expect(await getsTheHover(page, start)).toBe(true);
  });

  test("a disabled button keeps its reason on hover (Import Execute)", async ({ page, api }) => {
    await page.goto("/import?project=p1");
    const execute = page.getByRole("button", { name: "Execute" });
    await expect(execute).toBeDisabled();
    await expect(execute).toHaveAttribute("title", /Add at least one node or edge query/);

    await expect(execute).toHaveCSS("pointer-events", "auto");
    expect(await getsTheHover(page, execute)).toBe(true);
  });

  test("a disabled button still does nothing when clicked", async ({ page, api }) => {
    await page.goto("/graphs");
    const start = page.getByRole("row", { name: /nxp-fraud-demo/ }).getByLabel("Start graph");
    await start.click({ force: true });

    expect(api.find("POST", /\/start$/)).toHaveLength(0);
  });
});
