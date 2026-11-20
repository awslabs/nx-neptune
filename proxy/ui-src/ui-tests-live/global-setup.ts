import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { GRAPH_PREFIX, assistantConfig, assistantEnabled, importConfig, livePort, loadLiveEnv, recording } from "./config";

// Starts a real proxy for the live tests and removes the graphs they leave behind.
//  - The proxy listens on 127.0.0.1:E2E_PORT (18080 by default, not 8080) and uses a temporary database,
//    so a dev proxy and its data are not touched.
//  - Its per-run token is read from the launch URL it prints. The URL goes to the tests through
//    the environment only. It is never printed.
//  - Public connectivity on and deletion protection off, as for `make dev`, so the proxy can
//    reach and delete the graphs it creates.

const HEADERS = { "X-Requested-With": "nx-neptune" };

async function api(origin: string, token: string, method: string, apiPath: string) {
  const res = await fetch(`${origin}/api/v0${apiPath}`, {
    method,
    headers: { ...HEADERS, Authorization: `Bearer ${token}` },
  });
  if (!res.ok) throw new Error(`${method} ${apiPath} failed: ${res.status}`);
  return res.status === 204 ? undefined : res.json();
}

export default async function globalSetup() {
  loadLiveEnv();
  const { screenshot, video } = recording();
  if (screenshot !== "off" || video !== "off") {
    console.log(
      `Recording is on (screenshots: ${screenshot}, video: ${video}). The files go to test-results/ and ` +
        "show your resource names: keep them local and delete them when you are done.",
    );
  }
  // Start the proxy when at least one test case can run: the import cases, or the AI assistant
  // cases when they are switched on. Each case has its own keys.
  const importMissing = importConfig().missing;
  const assistant = assistantEnabled() ? assistantConfig() : undefined;
  const assistantMissing = assistant?.missing;
  const runnable = importMissing.length === 0 || assistantMissing?.length === 0;
  // Say why each test case is skipped. Playwright's list reporter does not print skip reasons.
  // Only key names are printed, never their values.
  const missingFor = (label: string, keys: string[]) => (keys.length ? `${label}: ${keys.join(", ")}` : "");
  const reasons = [
    missingFor("import tests", importMissing),
    missingFor("AI assistant tests", assistantMissing ?? []),
  ].filter(Boolean);
  if (!runnable) {
    console.log(`Live tests are skipped, so no proxy is started. Missing for the ${reasons.join("; for the ")}`);
    return;
  }
  if (!assistant) console.log("AI assistant tests are skipped: set E2E_ASSISTANT=1, or run `make ui-browser-live-ai`");
  for (const reason of reasons) console.log(`Skipped, missing for the ${reason}`);
  if (assistant?.config && !assistant.config.nodeQuery) {
    console.log("Skipped, missing for the AI assistant live-graph tests (E, F): E2E_ASSISTANT_NODE_QUERY");
  }

  const port = livePort();
  const runId = randomBytes(3).toString("hex");
  process.env.E2E_RUN_ID = runId;
  const dbDir = mkdtempSync(path.join(tmpdir(), "nx-e2e-"));

  const child = spawn(process.env.E2E_PYTHON || "python", ["-u", "-m", "nx_neptune_proxy"], {
    env: {
      ...process.env,
      PORT: String(port),
      GRAPH_PREFIX,
      NETWORKX_PUBLIC_CONNECTIVITY: "true",
      NETWORKX_DELETION_PROTECTION: "false",
      NX_NEPTUNE_DB_PATH: path.join(dbDir, "proxy.db"),
      LOG_FORMAT: "text",
      OPEN_BROWSER: "false",
    },
    stdio: ["ignore", "pipe", "pipe"],
  });

  // The proxy's stderr can name AWS resources (error messages, tracebacks), so it is added to a
  // setup error only when E2E_DEBUG=1.
  let stderrTail = "";
  child.stderr.on("data", (d) => (stderrTail = (stderrTail + d.toString()).slice(-2000)));
  const proxyStderr = () =>
    process.env.E2E_DEBUG === "1"
      ? `\nProxy stderr (last 2,000 characters):\n${stderrTail}`
      : "\nSet E2E_DEBUG=1 to include the proxy's stderr (it can contain resource names).";

  let launchUrl: string;
  try {
    launchUrl = await new Promise<string>((resolve, reject) => {
      let out = "";
      const timer = setTimeout(
        () => reject(new Error(`The test proxy printed no launch URL in 60 s.${proxyStderr()}`)),
        60_000,
      );
      const onData = (d: Buffer) => {
        // Keep only the tail: the URL is short, and the proxy keeps logging for the whole run.
        out = (out + d.toString()).slice(-500);
        const m = out.match(/http:\/\/127\.0\.0\.1:\d+\/\?token=[\w-]+/);
        if (m) {
          clearTimeout(timer);
          // Stop reading the log, but keep draining the pipe so the proxy never blocks on it.
          child.stdout.off("data", onData);
          child.stdout.resume();
          resolve(m[0]);
        }
      };
      child.stdout.on("data", onData);
      child.on("exit", (code) => {
        clearTimeout(timer);
        reject(
          new Error(
            `The test proxy exited with code ${code}. Is port ${port} free, and is nx_neptune_proxy ` +
              `installed for E2E_PYTHON?${proxyStderr()}`,
          ),
        );
      });
    });
  } catch (e) {
    // No teardown is returned when setup fails, so stop the proxy and remove its database here,
    // or it keeps holding the port and the next run fails.
    child.removeAllListeners("exit");
    child.kill();
    rmSync(dbDir, { recursive: true, force: true });
    throw e;
  }
  process.env.E2E_LAUNCH_URL = launchUrl;

  // Teardown: delete the graphs this run left behind (only names that carry this run's id).
  return async () => {
    const origin = new URL(launchUrl).origin;
    const token = new URL(launchUrl).searchParams.get("token")!;
    try {
      const { graphs } = await api(origin, token, "GET", "/metadata/neptune/graph-analytics");
      for (const g of graphs as { id: string; name: string; status: string }[]) {
        if (g.name.includes(runId) && g.status !== "DELETING") {
          console.log(`Cleaning up leftover graph ${g.id}`);
          await api(origin, token, "DELETE", `/metadata/neptune/graph-analytics/${g.id}`);
        }
      }
    } catch (e) {
      console.warn(`Cleanup could not finish (${(e as Error).message}). Check for graphs named *${runId}*.`);
    } finally {
      child.removeAllListeners("exit");
      // Wait for the proxy to exit, so the port is free for an immediate re-run.
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, 10_000);
        child.once("exit", () => {
          clearTimeout(timer);
          resolve();
        });
        child.kill();
      });
      rmSync(dbDir, { recursive: true, force: true });
    }
  };
}
