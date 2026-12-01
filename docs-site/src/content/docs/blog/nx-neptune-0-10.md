---
title: "nx-neptune 0.10: Amazon Neptune Graph Sessions support"
date: 2026-11-30
excerpt: nx-neptune 0.10 adds support for Amazon Neptune Graph Sessions — lightweight, fast-starting graphs — across SessionManager, the NetworkX backend, and the Proxy UI. Here's what changed, and how to go from zero to a visualized graph in minutes.
authors: nxNeptuneTeam
tags:
  - release
  - graph-sessions
---

We are pleased to announce the release of [nx-neptune 0.10](https://github.com/awslabs/nx-neptune/releases/tag/v0.10.0). The headline feature is support for Amazon Neptune Graph Sessions, [generally available](https://aws.amazon.com/about-aws/whats-new/2026/11/amazon-neptune-graph-sessions-generally-available/) as of this release. `SessionManager`, the NetworkX backend, and the Proxy UI all support creating, importing into, and cleaning up a graph session, so you get the same workflow you already use with a provisioned graph, now backed by a lighter-weight, faster-starting one.

## Get started

```bash
pip install --upgrade nx-neptune
```

- [PyPI package](https://pypi.org/project/nx-neptune/)
- [v0.10.0 release notes](https://github.com/awslabs/nx-neptune/releases/tag/v0.10.0)
- [Neptune Graph Sessions GA announcement](https://aws.amazon.com/about-aws/whats-new/2026/11/amazon-neptune-graph-sessions-generally-available/)
- [Documentation](https://awslabs.github.io/nx-neptune/)

## Why use a graph session?

A graph session is a Neptune Analytics graph sized at 4 or 8 s-NCU — small and fast to start — as opposed to a provisioned graph, which starts at 16 m-NCU and up and is sized for steady, predictable throughput on a long-lived workload.

That difference matters because nx-neptune's own pipeline — `SessionManager`'s **create → import → analyze → export → destroy** — is built around graphs that exist only for the duration of a task, not a long-lived database. If your pipeline already follows that shape, a provisioned graph is usually more capacity than the job needs:

- **Idle sessions stop themselves.** A graph session that sits idle automatically stops its compute, so an exploratory run or a scheduled batch job doesn't keep paying for compute between uses even if you forget to tear it down yourself.
- **There's less to plan.** You pick 4 or 8 s-NCU and move on, instead of sizing a provisioned graph for a workload you may only run once or on a schedule. A graph session can also scale up to 2x its starting size on demand — 4 s-NCU up to 8, or 8 up to 16 — so a heavier-than-expected query or load doesn't require you to resize the graph yourself.
- **It fits ephemeral workflows as-is.** Fraud-ring detection on a data pull, a one-off centrality run, a demo for a new dataset — anything you'd normally spin up, use, and tear down maps directly onto a graph session, with the same `CleanupTask` and import/export calls you'd use on a provisioned graph.

None of this requires a different code path: you still call `get_or_create_graph()`, `import_from_csv`, and the rest of the `SessionManager`/NetworkX backend API. nx-neptune routes each call correctly for whichever size you asked for. If your workload instead needs sustained throughput over hours or days, or create-with-import, stay on a provisioned graph — that's still the right tool for that job.

## What changed for developers

- **Smaller sizes are now valid.** Pass a `computeConfiguration` with a `graphSession` of 4 or 8 s-NCU to `get_or_create_graph()` (via `SessionManager`) or `create_neptune_analytics_graph` and nx-neptune creates a graph session instead of a provisioned graph:

  ```python
  from nx_neptune.session_manager import CleanupTask, SessionManager

  async with SessionManager.session("quick-look", CleanupTask.DESTROY) as session:
      graph = await session.get_or_create_graph(
          config={"computeConfiguration": {"graphSession": {"minMemory": 4}}}
      )
      await session.import_from_csv(graph, "s3://my-bucket/import/")
      # ... run algorithms or openCypher queries ...
  ```

  `provisionedMemory=4` or `8` still works as shorthand — nx-neptune translates it into the `computeConfiguration` above for you — but AWS has deprecated `provisionedMemory` as a top-level `create_graph` parameter in favor of `computeConfiguration`, so new code should set it directly. Any value under 16 outside 4 or 8 s-NCU raises `ValueError`.

- **Import works differently on a session.** Graph sessions don't support `StartImportTask`. nx-neptune detects this (`GetGraph` now runs before every S3 import to tell a session apart from a provisioned graph) and instead stages your CSVs in S3 and loads them with the `neptune.load` openCypher procedure, using your own credentials rather than an import role. This is transparent if you're calling `import_from_csv` or `import_from_graph_schema` — the only visible difference is the permissions you need. See [Importing into a graph session](/nx-neptune/getting-started/prerequisites/#importing-into-a-graph-session) for the exact IAM actions.

- **Create-with-import stays provisioned-only.** `create_neptune_analytics_graph_with_import` (and the matching `CreateGraphUsingImportTask` path) still requires 16 m-NCU or above; passing a session size there raises `ValueError` rather than silently falling back.

- **One new permission to check.** Because every import now calls `neptune-graph:GetGraph` first, a role that was scoped tightly to the import actions alone needs `GetGraph` added, or imports start failing with `AccessDenied`. It's already covered if you're using the [example IAM policy](/nx-neptune/getting-started/prerequisites/#example-policy).

- **Cleanup is unchanged.** `SessionManager`'s `CleanupTask` (`STOP`, `RESET`, `DESTROY`) works the same way for a graph session as for a provisioned graph — it's still the easiest way to make sure nothing keeps billing after you're done.

For the full set of changes, see the [v0.10.0 release notes](https://github.com/awslabs/nx-neptune/releases/tag/v0.10.0).

## Quick start with the Proxy UI

If you haven't used nx-neptune before, a graph session is the fastest way to see it work, since there's no capacity planning to think about and nothing expensive left running if you forget to clean up. Here's the quickest path from nothing to a visualized graph:

1. **Clone and install.**

   ```bash
   git clone https://github.com/awslabs/nx-neptune.git
   cd nx-neptune
   python3 -m venv .venv && source .venv/bin/activate
   pip install -e .
   cd proxy
   make install && make ui
   ```

2. **Export short-lived AWS credentials and a region**, then start the proxy:

   ```bash
   export AWS_DEFAULT_REGION=us-east-1
   make dev
   ```

   Open the launch URL it prints — `make dev` also opens it for you.

3. **Create a graph session.** In the Proxy UI's graph creation step, choose the **4** or **8 s-NCU** size instead of a provisioned size. It starts in a fraction of the time a provisioned graph takes, which is most of the appeal when you're just trying things out.

4. **Point it at a table and import.** Browse your Athena catalogs in the UI, pick a table (or write a `CREATE PROPERTY GRAPH` statement if you want to define nodes and edges explicitly — see the [0.9 announcement](/nx-neptune/blog/nx-neptune-0-9/)), and import. On a graph session this runs over `neptune.load` instead of an import task, but from the UI it's the same **Translate and Validate → Import** flow.

   ![The Import page for a PaySim projection, with the Memory field set to 8 NCU and a tooltip reading "Session tier: faster start-up, fixed size."](./nx-neptune-0-10/neptune_graph_session_example.png)

5. **Visualize it.** Start [Graph Explorer](https://github.com/aws/graph-explorer) alongside the proxy (`make up-ge`) and open it from the UI's link to look at the graph you just loaded.

6. **Tear it down.** Delete the graph from the UI, or set a `CleanupTask` if you're driving the same graph from a notebook with `SessionManager`. Either way, a graph session's small footprint means there's very little left to clean up.

For the full setup details and prerequisites, start at [Proxy UI Setup](/nx-neptune/proxy/setup/) and the [end-to-end walkthrough](/nx-neptune/proxy/walkthrough/).

Questions or ideas? Open an [issue](https://github.com/awslabs/nx-neptune/issues). We'd love to hear how you use it.
