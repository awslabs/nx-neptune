# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Import-setup tools (supervisor job 3): build the import mapping, or propose
openCypher queries for a graph that already exists."""

import logging

from nx_neptune_proxy.assistant.aws.athena import discover_schema
from nx_neptune_proxy.assistant.aws.graph import fetch_graph_schema
from nx_neptune_proxy.assistant.schemas import (
    ChatAction,
    FieldProposal,
    JumpAction,
    SqlMappingResult,
)
from nx_neptune_proxy.assistant.tools.context import TurnContext

logger = logging.getLogger(__name__)


def _query_bullets(queries) -> str:
    """Render each query's plain-language description as a bulleted block so the
    supervisor can relay per-query intent (not just an overall summary). Queries
    without a description are skipped; returns "" when none have one."""
    lines = [f"- {q.description}" for q in queries if getattr(q, "description", None)]
    return "\n".join(lines)


def make_import_setup_tools(ctx: TurnContext, sup) -> list:
    """Tools for generating an import and for proposing queries against a live graph."""

    def generate_import(
        request: str,
        catalog: str,
        database: str,
        bucket: str = "",
        graph_name: str = "",
    ) -> str:
        """Propose the import mapping for the given Athena catalog:
        schema discovery, node/edge SQL, and optional openCypher graph
        queries. ``database`` is required: if you do not know it, call
        list_databases first and pick the best fit for the request."""
        if not catalog:
            ctx.question = "Which Athena catalog should I import from?"
            return "Need the catalog before generating an import."
        if not database:
            return (
                "Need a database. Call list_databases, pick the best fit for "
                "the request, then call generate_import again with it."
            )

        # An import always belongs to a project (the projection is created
        # under one). Without a project in context there is nowhere to save
        # the import, so ask the user to create a project first and offer the
        # jump rather than generating a proposal that cannot be saved.
        project_id = ctx.page_context.project_id if ctx.page_context else None
        if not project_id:
            ctx.question = (
                "You'll need a project before I can set up an import. "
                "Create a new project first, then ask me again."
            )
            ctx.jumps.append(
                JumpAction(kind="new-project", label="Create a new project")
            )
            return "No project in context; asked the user to create one first."

        discovery = ctx.session.get_discovery(catalog, database)
        if discovery is None:
            discovery = discover_schema(catalog, database)
            if not discovery.tables:
                return f"Database {database} has no tables; nothing to map."
            ctx.session.cache_discovery(catalog, database, discovery)

        # One call designs the node/edge SQL and the openCypher together, so the
        # queries target exactly the labels and properties the SQL creates.
        design = sup._import_designer.design(discovery, request)

        ctx.proposal = FieldProposal(
            catalog=catalog,
            database=database or None,
            bucket=bucket or None,
            graph_name=graph_name or None,
            node_queries=design.node_queries or None,
            edge_queries=design.edge_queries or None,
            graph_queries=design.graph_queries or None,
        )
        # Relay the agent's plain-language intent — the overall model plus a
        # per-query purpose — so the supervisor passes it on to the user
        # rather than just the query counts.
        summary = (
            f"Proposed an import: {len(design.node_queries)} node and "
            f"{len(design.edge_queries)} edge query(ies)."
        )
        if design.description:
            summary += f"\nGraph model: {design.description}"
        node_bullets = _query_bullets(design.node_queries)
        if node_bullets:
            summary += f"\nNode queries:\n{node_bullets}"
        edge_bullets = _query_bullets(design.edge_queries)
        if edge_bullets:
            summary += f"\nEdge queries:\n{edge_bullets}"
        if design.graph_queries:
            if design.graph_description:
                summary += f"\nSuggested queries: {design.graph_description}"
            query_bullets = _query_bullets(design.graph_queries)
            if query_bullets:
                summary += f"\n{query_bullets}"
        return summary

    def propose_queries(request: str) -> str:
        """Propose openCypher graph queries to run against the existing
        graph, WITHOUT regenerating the import.

        Use this — not generate_import — when a graph/projection already
        exists (the page context has a projection_id, graph_status, or
        node/edge queries) and the user wants to query, explore, or analyze
        it. When the graph is already live (a graph_id is present) its real
        schema is read from the database and used as the authoritative
        model; otherwise the page's node/edge queries define the predicted
        model, or the planner proposes general-purpose queries if none are
        present. Works regardless of whether the import has finished
        running."""
        pc = ctx.page_context
        node_queries = list(pc.node_queries) if pc else []
        edge_queries = list(pc.edge_queries) if pc else []
        mapping = SqlMappingResult(
            node_queries=node_queries, edge_queries=edge_queries
        )
        # Once the graph exists, its live schema is authoritative — read it
        # so the planner grounds on the real labels/edge types/properties
        # rather than the predicted node/edge SQL. Best-effort: a failed
        # read falls back to the SQL model below.
        graph_schema = None
        graph_id = pc.graph_id if pc else None
        if graph_id and pc and pc.graph_available:
            try:
                graph_schema = fetch_graph_schema(graph_id)
            except Exception as exc:  # noqa: BLE001 - degrade to SQL model
                logger.warning(
                    "Live graph schema fetch failed for %s: %s", graph_id, exc
                )
        plan = sup._query_planner.plan(
            mapping, request, graph_schema=graph_schema
        )
        # Only the graph_queries change; leaving the other fields None means
        # the client applies just the openCypher without touching the form's
        # catalog/database/SQL.
        ctx.proposal = FieldProposal(graph_queries=plan.graph_queries or None)
        # When the page can run queries (the Details page), offer each
        # proposed query as an inline "Run Query" button so the user can
        # execute it straight from the chat.
        if pc and pc.can_run_queries:
            for q in plan.graph_queries:
                label = q.description or q.cypher
                if len(label) > 60:
                    label = label[:57] + "…"
                ctx.actions.append(
                    ChatAction(
                        kind="run-query",
                        page=pc.page,
                        label=f"Run: {label}",
                        query=q.cypher,
                    )
                )
        # Relay the planner's intent — overall summary plus each query's
        # purpose — so the user hears what the queries accomplish, not just
        # how many there are.
        summary = f"Proposed {len(plan.graph_queries)} openCypher query(ies)."
        if plan.description:
            summary += f" {plan.description}"
        query_bullets = _query_bullets(plan.graph_queries)
        if query_bullets:
            summary += f"\n{query_bullets}"
        return summary

    return [generate_import, propose_queries]
