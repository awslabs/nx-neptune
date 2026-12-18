# Vendored Neptune skill references — provenance

The Markdown files in this directory are a **snapshot copy** of selected
reference files from the AWS `amazon-neptune` agent skill. They are vendored
(not fetched at runtime, not a git submodule) so they ship inside the package
wheel and load via `importlib.resources`.

- **Upstream repo:** https://github.com/aws/agent-toolkit-for-aws
- **Upstream path:** `skills/specialized-skills/database-skills/amazon-neptune/references/`
- **Pinned commit:** `764fd353c7f221f5e59712ae9c0d40f7786135b0`
- **Snapshot taken:** 2026-09-21
- **License:** Apache-2.0 (see the repository `LICENSE`; attribution recorded in `NOTICE`)

## Files copied

| File | Purpose here |
|---|---|
| `querying.md` | openCypher syntax + Neptune-subset gotchas (Import Designer / Query Planner deep dive). **Trimmed**, see below. |
| `use-cases.md` | Concrete graph use-case patterns (capability catalog source) |
| `data-modeling.md` | Graph modeling rules (Import Designer guidance source) |

## Changes from upstream

- `querying.md` keeps only the openCypher material (common patterns, the Neo4j
  differences, and the `CALL { }` note). The Gremlin, SPARQL and pagination
  sections, the Neptune Database connection snippet and the write (`CREATE`)
  example were removed: this app runs read-only openCypher against Neptune
  Analytics.
- `use-cases.md` is openCypher-only: the fraud-ring Gremlin samples were
  rewritten as openCypher, and the Gremlin notes and common mistakes were
  rewritten or removed. The "Getting started" lines, the "Route to" column and
  the links to other upstream skills (`decision-guide`, `agentic-memory`,
  `graphrag`, ...) were removed because those files are not vendored. The
  "Harness Handoff Pattern" section (instructions to create a graph and write a
  file for an evaluation harness) was removed: the assistant only suggests.
- `graphrag.md` is not vendored: building a GraphRAG pipeline is outside what
  the assistant does. The use-case catalog still mentions the pattern and points
  to `use-cases.md`.

The remaining upstream references (`connectivity`, `migration`, `security`,
`decision-guide`, `analytics-vs-database`, `action-safety`, etc.) are
intentionally not copied — our path is fixed to Athena → Neptune Analytics and
the agents are suggest-only.

## Refreshing this snapshot

This is a manual copy. To update, re-copy the files above from the upstream path
at a newer commit and update the **Pinned commit** / **Snapshot taken** fields.
Automating this refresh is a future enhancement.
