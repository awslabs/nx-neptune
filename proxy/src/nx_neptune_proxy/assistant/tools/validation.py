# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Validate-and-fix tools (supervisor job 4): check the form's Athena SQL and the
openCypher graph queries, and apply a corrected query. Never builds the import."""

from typing import Optional

from nx_neptune_proxy.assistant.aws.athena import (
    validate_sql_queries as _validate_sql_queries,
)
from nx_neptune_proxy.assistant.aws.graph import validate_opencypher
from nx_neptune_proxy.assistant.schemas import CypherQuery, SqlQuery
from nx_neptune_proxy.assistant.tools.context import TurnContext


def make_validation_tools(ctx: TurnContext) -> list:
    """Tools for validating queries and applying fixes."""

    def validate_graph_queries(queries: Optional[list[str]] = None) -> str:
        """Validate openCypher queries against the live graph using Neptune
        Analytics EXPLAIN (read-only — plans each query without running it).

        Use when the user asks to validate / verify / check / confirm the
        syntax of openCypher — whether queries just proposed by
        propose_queries or ones the user provided. Pass the exact query
        strings to check; or call with NO arguments to validate the graph
        queries currently on the page (read from page context) — use the
        no-arg form when the user says "validate/check the queries on the
        page" or right after fixing one with update_graph_queries.

        Requires a live graph: EXPLAIN always targets a graphIdentifier, so
        the page context must carry a graph_id and the graph must be
        available (import complete). Returns a per-query valid/invalid
        verdict; invalid queries include the engine's error message (bad
        syntax, unknown procedure, or bad algorithm parameter)."""
        pc = ctx.page_context
        graph_id = pc.graph_id if pc else None
        if pc is None or not graph_id or not pc.graph_available:
            return (
                "Cannot validate: openCypher validation runs EXPLAIN against "
                "a live Neptune Analytics graph, so it needs an imported, "
                "available graph. This page has no live graph yet — validation "
                "is only possible once the import is complete."
            )
        # No explicit list -> validate the page's current graph queries, so
        # "check the queries on the page" (and post-fix re-validation) works
        # the same way validate_sql_queries reads from page context.
        if queries is None:
            queries = [q.cypher for q in (pc.graph_queries if pc else [])]
        checked = [q for q in queries if q and q.strip()]
        if not checked:
            return "No openCypher queries to validate."
        lines: list[str] = []
        all_valid = True
        for q in checked:
            valid, err = validate_opencypher(graph_id, q)
            if valid:
                lines.append(f"✓ valid: {q}")
            else:
                all_valid = False
                lines.append(f"✗ invalid: {q}\n    {err}")
        header = (
            "All queries are valid."
            if all_valid
            else "Some queries failed validation — see the errors below."
        )
        return header + "\n" + "\n".join(lines)

    def validate_sql_queries() -> str:
        """Validate the Import form's node/edge Athena SQL, like pressing the
        page's Validate Query button.

        Reads the node/edge SQL, catalog, database, and staging bucket
        straight from the current page context — you do NOT pass the queries
        in. Each query is run with LIMIT 0 against the staging bucket and
        checked for the required output columns (``~id`` for nodes;
        ``~from``/``~to`` for edges).

        Use when the user asks to validate / verify / check their SQL (node
        or edge) queries on the import form. REFUSE (return the message
        explaining why) when the form has no staging bucket set — validation
        writes results to that bucket, so it cannot run without one. Also
        report plainly when there are no SQL queries on the form yet.
        Returns a per-query valid/invalid verdict with the engine's error
        message for any that fail."""
        pc = ctx.page_context
        bucket = (pc.s3_staging_bucket if pc else None) or ""
        if not bucket.strip():
            return (
                "I can't validate the SQL queries: the import form has no S3 "
                "staging bucket set. Validation runs each query against that "
                "bucket, so pick/set a staging bucket first, then ask again."
            )

        node_queries = list(pc.node_queries) if pc else []
        edge_queries = list(pc.edge_queries) if pc else []
        labeled = [
            (f"node query {i + 1}", q.sql, "node")
            for i, q in enumerate(node_queries)
            if q.sql and q.sql.strip()
        ] + [
            (f"edge query {i + 1}", q.sql, "edge")
            for i, q in enumerate(edge_queries)
            if q.sql and q.sql.strip()
        ]
        if not labeled:
            return "There are no node or edge SQL queries on the form to validate."

        catalog = (pc.catalog if pc else None) or "AwsDataCatalog"
        database = (pc.database if pc else None) or ""
        checks = _validate_sql_queries(labeled, catalog, database, bucket)
        failed = [c for c in checks if not c["passed"]]
        if not failed:
            return "All SQL queries are valid: " + "; ".join(
                f'{c["check"]}: {c["message"]}' for c in checks
            )
        return "Some SQL queries failed validation: " + "; ".join(
            f'{c["check"]}: {c["message"]}' for c in failed
        )

    def update_sql_queries(query_type: str, index: int, sql: str) -> str:
        """Apply a corrected node/edge SQL query to the import form.

        Use this to actually FIX a query on the form — e.g. after
        validate_sql_queries reports a syntax error, call this with the
        corrected SQL so the form is updated (finding the bug is not enough;
        you MUST call this to change the form). Do NOT claim you fixed a
        query unless you called this tool.

        - query_type: "node" or "edge" — which list the query is in.
        - index: 1-based position within that list (the same numbering
          validate_sql_queries reports, e.g. "node query 1" -> index 1).
        - sql: the full corrected SQL for that one query.

        Only the single targeted query changes; every other node/edge query
        (and its description) on the form is preserved. Read the current
        queries from page context — this replaces just the one at ``index``."""
        qtype = (query_type or "").strip().lower()
        if qtype not in ("node", "edge"):
            return 'query_type must be "node" or "edge".'
        if not sql or not sql.strip():
            return "No SQL provided; pass the full corrected query."

        pc = ctx.page_context
        nodes = list(pc.node_queries) if pc else []
        edges = list(pc.edge_queries) if pc else []
        target = nodes if qtype == "node" else edges
        # 1-based index mirrors what validate_sql_queries reports.
        pos = index - 1
        if pos < 0 or pos >= len(target):
            return (
                f"There is no {qtype} query {index} on the form "
                f"(it has {len(target)} {qtype} query(ies))."
            )
        # Preserve the query's description; only the SQL text changes.
        target[pos] = SqlQuery(sql=sql, description=target[pos].description)

        # Reflect the fix in the page-context snapshot too, so a follow-up
        # validate_sql_queries call *in this same turn* checks the corrected
        # SQL rather than the stale text (validation reads from page
        # context, while the client applies changes from ctx.proposal).
        if pc is not None:
            if qtype == "node":
                pc.node_queries = nodes
            else:
                pc.edge_queries = edges

        # Merge onto any proposal already built this turn; send the FULL
        # node/edge lists because the client replaces each array wholesale
        # (a partial list would drop the other queries).
        ctx.merge_proposal(
            node_queries=[q.model_dump() for q in nodes] or None,
            edge_queries=[q.model_dump() for q in edges] or None,
        )
        return f"Updated {qtype} query {index} on the form."

    def update_graph_queries(index: int, cypher: str) -> str:
        """Apply a corrected openCypher graph query to the page.

        Use this to actually FIX a graph query on the Details page — e.g.
        after validate_graph_queries reports a syntax error, call this with
        the corrected openCypher so the page is updated (finding the bug is
        not enough; you MUST call this to change the page). Do NOT claim you
        fixed a query unless you called this tool.

        - index: 1-based position in the page's graph-query list (the same
          order shown on the page / reported by validation).
        - cypher: the full corrected openCypher for that one query.

        Only the single targeted query changes; every other graph query
        (and its description) is preserved. The corrected query is applied
        to the page and persisted; after fixing you should re-run
        validate_graph_queries to confirm it now plans cleanly."""
        if not cypher or not cypher.strip():
            return "No openCypher provided; pass the full corrected query."

        pc = ctx.page_context
        queries = list(pc.graph_queries) if pc else []
        # 1-based index mirrors what the page shows / validation reports.
        pos = index - 1
        if pos < 0 or pos >= len(queries):
            return (
                f"There is no graph query {index} on the page "
                f"(it has {len(queries)} graph query(ies))."
            )
        # Preserve the query's description; only the openCypher text changes.
        queries[pos] = CypherQuery(cypher=cypher, description=queries[pos].description)

        # Reflect the fix in the page-context snapshot too, so a follow-up
        # validate_graph_queries call *in this same turn* plans the corrected
        # openCypher rather than the stale text.
        if pc is not None:
            pc.graph_queries = queries

        # Merge onto any proposal already built this turn; send the FULL
        # graph-query list because the client replaces the array wholesale
        # (a partial list would drop the other queries).
        ctx.merge_proposal(graph_queries=[q.model_dump() for q in queries] or None)
        return f"Updated graph query {index} on the page."

    return [
        validate_graph_queries,
        validate_sql_queries,
        update_sql_queries,
        update_graph_queries,
    ]
