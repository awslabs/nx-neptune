import { existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

// Settings for the live browser tests. Real resource names come from the environment
// (the file named by E2E_ENV_FILE) and are never printed or written anywhere.
// Error messages list the NAMES of missing keys, never their values.

export const LIVE_DIR = path.dirname(fileURLToPath(import.meta.url));

/** Port of the test proxy. Call it after loadLiveEnv(), so E2E_PORT can come from the settings file. */
export function livePort(): number {
  const raw = process.env.E2E_PORT?.trim() || "18080";
  const port = Number(raw);
  if (!/^\d+$/.test(raw) || port < 1 || port > 65535) {
    throw new Error(`E2E_PORT must be a port number between 1 and 65535, got "${raw}"`);
  }
  return port;
}
// The test proxy only manages graphs with this prefix, so it ignores everything else in the account.
export const GRAPH_PREFIX = "nxp-e2e-";

/**
 * Load the settings file named by E2E_ENV_FILE. There is no search: if E2E_ENV_FILE is not set,
 * only variables already in the shell are used. If it is set but the file does not exist, fail
 * (a wrong path should not silently skip the tests). Variables already set in the shell win,
 * unless they are empty.
 */
export function loadLiveEnv(): void {
  // A variable that is set but empty is a leftover (for example from a shell export that failed),
  // never a real setting, so treat it as unset and let the file supply it.
  for (const key of Object.keys(process.env)) {
    if (key.startsWith("E2E_") && process.env[key] === "") delete process.env[key];
  }
  const file = process.env.E2E_ENV_FILE?.trim();
  if (!file) return;
  if (!existsSync(file)) throw new Error(`E2E_ENV_FILE points to a file that does not exist: ${file}`);
  process.loadEnvFile(file);
}

/** Accept "my-bucket", "s3://my-bucket" and "s3://my-bucket/": the tests need the bare name. */
function bareBucket(raw: string | undefined): string | undefined {
  return raw?.trim().replace(/^s3:\/\//, "").replace(/\/+$/, "") || undefined;
}

export interface ImportConfig {
  bucket: string;
  catalog: string;
  database: string;
  nodeQuery: string;
  edgeQuery?: string;
}

/** Settings for the import test cases, or the names of the keys that are missing. */
export function importConfig(): { config?: ImportConfig; missing: string[] } {
  const missing: string[] = [];
  const bucket = bareBucket(process.env.E2E_S3_BUCKET);
  const database = process.env.E2E_DATABASE?.trim();
  if (!bucket) missing.push("E2E_S3_BUCKET");
  if (!database) missing.push("E2E_DATABASE");

  const nodeQuery = process.env.E2E_IMPORT_NODE_QUERY?.trim();
  if (!nodeQuery) missing.push("E2E_IMPORT_NODE_QUERY");
  const edgeQuery = process.env.E2E_IMPORT_EDGE_QUERY?.trim() || undefined;

  if (missing.length) return { missing };
  return {
    missing,
    config: {
      bucket: bucket!,
      catalog: process.env.E2E_CATALOG?.trim() || "AwsDataCatalog",
      database: database!,
      nodeQuery: nodeQuery!,
      edgeQuery,
    },
  };
}

/** Whether the AI assistant test cases are switched on. They call Bedrock, so they are opt-in. */
export function assistantEnabled(): boolean {
  return process.env.E2E_ASSISTANT === "1";
}

export interface AssistantConfig {
  bucket: string;
  catalog: string;
  database: string;
  /** Builds the graph for the live-graph test cases. They skip without it; the others do not need it. */
  nodeQuery?: string;
  edgeQuery?: string;
}

/**
 * Settings for the AI assistant test cases, or the names of the keys that are missing. They have
 * their own keys (E2E_ASSISTANT_*) and share none with the import test cases, so they can use a
 * different database and bucket.
 */
export function assistantConfig(): { config?: AssistantConfig; missing: string[] } {
  const missing: string[] = [];
  const bucket = bareBucket(process.env.E2E_ASSISTANT_S3_BUCKET);
  const database = process.env.E2E_ASSISTANT_DATABASE?.trim();
  if (!bucket) missing.push("E2E_ASSISTANT_S3_BUCKET");
  if (!database) missing.push("E2E_ASSISTANT_DATABASE");
  if (missing.length) return { missing };
  return {
    missing,
    config: {
      bucket: bucket!,
      catalog: process.env.E2E_ASSISTANT_CATALOG?.trim() || "AwsDataCatalog",
      database: database!,
      nodeQuery: process.env.E2E_ASSISTANT_NODE_QUERY?.trim() || undefined,
      edgeQuery: process.env.E2E_ASSISTANT_EDGE_QUERY?.trim() || undefined,
    },
  };
}

/**
 * Recording settings for the live tests, off unless asked for: screenshots and videos show
 * resource names, so they are written (to test-results/, which is gitignored) only on request.
 *   E2E_SCREENSHOTS = on | only-on-failure
 *   E2E_VIDEO       = on | retain-on-failure
 * Any other non-empty value fails the run, so a typo does not silently record nothing.
 */
export function recording(): {
  screenshot: "off" | "on" | "only-on-failure";
  video: "off" | "on" | "retain-on-failure";
} {
  const pick = <T extends string>(key: string, allowed: readonly T[]): "off" | T => {
    const raw = process.env[key]?.trim();
    if (!raw || raw === "off") return "off";
    if (!(allowed as readonly string[]).includes(raw)) {
      throw new Error(`${key} must be one of: off, ${allowed.join(", ")} (got "${raw}")`);
    }
    return raw as T;
  };
  return {
    screenshot: pick("E2E_SCREENSHOTS", ["on", "only-on-failure"] as const),
    video: pick("E2E_VIDEO", ["on", "retain-on-failure"] as const),
  };
}
