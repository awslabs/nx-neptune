# nx-neptune Proxy UI

React frontend for the nx-neptune proxy server.

## Prerequisites

- Node.js 18+
- Python 3.11+ (for the backend)

## Quick start

```bash
# 1. Install backend
cd proxy && make install

# 2. Build the UI
make ui

# 3. Run everything on :8080
make dev
```

Open http://localhost:8080

## Development with hot-reload

If you're actively editing the frontend, use two terminals:

```bash
# Terminal 1 — backend on :8080
cd proxy && make dev

# Terminal 2 — Vite dev server on :5173 (proxies /api to :8080)
cd proxy/ui-src && npm run dev
```

Open http://localhost:5173 — changes to React code update instantly.

## Build for production

```bash
cd proxy && make ui
```

This runs `npm install && npm run build` in `ui-src/` and outputs static files to `proxy/ui/`. The FastAPI server serves them automatically.

## Browser tests

`ui-src/ui-tests` holds Playwright tests that run the built UI in a real browser with the proxy API faked (`ui-tests/mockApi.ts`), so they need no AWS. A request the mock doesn't handle fails the test.

```bash
cd proxy && make ui-browser
```

## Live browser tests

`ui-tests-live/` holds Playwright tests that click through the real UI against a real proxy and real AWS. They prove the product works end to end, which the mocked tests above cannot. They **create and delete real Neptune Analytics graphs**, so they run on demand and never in CI.

Test cases:

| Test case | What it does |
|---|---|
| Import into a graph session | Creates a project, imports your Athena data into a 4 NCU graph session, waits for "Graph ready", checks the projection's import status is `complete` (an `AVAILABLE` graph alone does not prove the import worked), checks the graph is `AVAILABLE`, deletes it from the UI. |
| Import into a provisioned graph | The same journey with a 16 NCU provisioned graph. This one is slower. |
| AI assistant (A–D) | Each makes a project and creates no graph. A: asks which databases exist and checks the reply names `E2E_ASSISTANT_DATABASE`. B: asks the assistant to use `E2E_ASSISTANT_S3_BUCKET` as the staging bucket, checks the field, and checks it is still set after reopening the draft. C: the same for `E2E_ASSISTANT_DATABASE` in the Database field. D: asks it to build the import, then checks the node SQL aliases `"~id"` and that the page's **Validate SQL Queries** passes on real Athena. |
| AI assistant on a live graph (E, F) | Builds one 4 NCU graph from `E2E_ASSISTANT_NODE_QUERY` / `E2E_ASSISTANT_EDGE_QUERY` (not the assistant's SQL), and skips until that query is set, then E: asks for a query and runs it with the Details page's **Run Query** button, checking the result box shows **Results**, and F: asks it to delete the graph and checks it only offers a button, which still asks to confirm (the test dismisses it). The graph is deleted at the end. |

**Set up**

Keep your settings in a file outside the repository, so no bucket, database or query is ever in the project folder. Copy `ui-tests-live/.env.example` there, fill it in, and point the tests at it:

```bash
cp proxy/ui-src/ui-tests-live/.env.example /path/to/e2e.env
chmod 600 /path/to/e2e.env          # then edit it
export E2E_ENV_FILE=/path/to/e2e.env
```

Settings come from your shell, then from the file named by `E2E_ENV_FILE` (no other file is searched; a missing file fails the run). Non-empty shell values win, so clear stale `E2E_*` exports. A secrets tool can inject the same variables instead (for example `op run -- make ui-browser-live`), and then no file is needed.

In the file, each test case has its own section, and its keys start with `E2E_<CASE>_`. Give the bucket by name (`s3://…/` is accepted). Write each Athena query on one line inside backticks, so it can contain `'` and `"`. Leave out `--` comments. Backtick quoting works only in the file, not in a shell `export`. A test case with missing keys is skipped.

AWS credentials and region come from your shell, as for the proxy itself. The shell also needs the Python environment that has `nx_neptune_proxy` installed, or set `E2E_PYTHON`.

**Run**

```bash
cd proxy
make ui-browser-live
make ui-browser-live-headed                       # same, with a visible browser window
make ui-browser-live ARGS='-g "Graph sessions"'   # one test case only (ARGS also works with -headed)
make ui-browser-live-ai                           # only the AI assistant tests (sets E2E_ASSISTANT=1)
make ui-browser-live-ai ARGS='-g "B. field fill"' # one AI test
```

The AI assistant tests have their own `E2E_ASSISTANT_*` keys and share none with the import tests, so they can use a different database and bucket (see the AI assistant section of `.env.example`). They need `strands-agents` installed for `E2E_PYTHON` and Bedrock access for the model. They call Bedrock on every test, so they are skipped unless `E2E_ASSISTANT=1`. They check what the UI shows and saves (form fields, the applied chips, Validate passing, a query running), never the model's wording. The model can ask before it acts, so each prompt allows one or two short follow-ups such as "Yes, go ahead".

**What to know**
- The tests start their own proxy on `127.0.0.1:18080`, so a dev proxy on 8080 keeps working. They use a temporary database, so your saved projects are not touched. Set `E2E_PORT` (in the file or the shell) to change the port.
- The test proxy only manages graphs named `nxp-e2e-*`. Public connectivity is on and deletion protection is off, as for `make dev`, so it can reach and delete its graphs.
- One graph exists at a time. A graph a failed run leaves behind is deleted when the run ends. If cleanup cannot finish, it prints the run id to look for in the graph names.
- Nothing is recorded by default. To debug, set `E2E_SCREENSHOTS` (`on` or `only-on-failure`) and/or `E2E_VIDEO` (`on` or `retain-on-failure`) in the file or the shell, or pass `ARGS='--trace on'`; they can be combined with `--headed`. The files go to `test-results/` (gitignored) and show your resource names, and a trace also holds the run's proxy token, so keep them local and delete them afterwards.
- The proxy token and your resource names are never printed. If the test proxy fails to start, set `E2E_DEBUG=1` to add its stderr to the error, which can contain resource names.
- The tests wait up to 15 minutes for an import, so a run can take a while and costs real money. A run stops early if the Import page shows a red error box or a ✗ check list.
- With `--headed`, leave the browser window alone, or the test fails (the graph is still cleaned up).
- If the port is busy, the run fails instead of choosing another port.

## Project structure

```
ui-src/
├── src/
│   ├── api/index.ts        # Typed API client
│   ├── components/
│   │   ├── Sidebar.tsx     # Navigation
│   │   └── ui.tsx          # Button, Select, ProgressBar, Card
│   ├── pages/
│   │   ├── Import.tsx      # Import wizard
│   │   ├── Projections.tsx  # Projection list
│   │   └── Graphs.tsx      # Neptune graphs
│   ├── App.tsx             # Layout + routes
│   ├── main.tsx            # Entry point
│   └── index.css           # Tailwind
├── package.json
├── vite.config.ts          # Build config + dev proxy
└── tsconfig.json
```

## Stack

- React 19
- Tailwind CSS 4 (Vite plugin)
- shadcn/ui on Radix (`components.json`; copied components go in `src/components/ui/`)
- Lucide icons
- React Router 7
- Vite 6
