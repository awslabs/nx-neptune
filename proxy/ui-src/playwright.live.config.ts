import { defineConfig, devices } from "@playwright/test";
import { livePort, loadLiveEnv, recording } from "./ui-tests-live/config";

// Load the settings file first, so E2E_PORT can come from it.
loadLiveEnv();

// Live browser tests: they drive the real UI against a real proxy and real AWS, and create
// real graphs. Run on demand with `make ui-browser-live`; CI does not run them.
// No screenshots, traces or videos are recorded by default, so no resource names are written to disk.
// Set E2E_SCREENSHOTS / E2E_VIDEO to record them (see recording() in ui-tests-live/config.ts), or pass
// --trace on in ARGS for a trace.
export default defineConfig({
  testDir: "./ui-tests-live",
  fullyParallel: false,
  workers: 1, // one graph at a time
  retries: 0,
  timeout: 30 * 60_000,
  expect: { timeout: 15_000 },
  reporter: "list",
  globalSetup: "./ui-tests-live/global-setup.ts",
  use: {
    baseURL: `http://127.0.0.1:${livePort()}`,
    ...recording(),
    trace: "off",
  },
  projects: [{ name: "chromium", use: { ...devices["Desktop Chrome"] } }],
});
