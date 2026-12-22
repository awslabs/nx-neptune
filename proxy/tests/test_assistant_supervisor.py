# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Supervisor orchestration: the agents-as-tools
layer, generate_import chaining + discovery cache, and reply assembly. The
Strands supervisor LLM is faked; the specialist agents are mocked."""

from unittest.mock import MagicMock, patch

import pytest

from nx_neptune_proxy.assistant.schemas import (
    CypherQuery,
    GraphSchema,
    PageContext,
    PageContextAction,
    PageContextGraphTarget,
    ImportDesignResult,
    QueryPlanResult,
    SqlQuery,
)
from nx_neptune_proxy.assistant.session import SessionStore
from nx_neptune_proxy.assistant.supervisor import Supervisor, TurnContext

SUPERVISOR = "nx_neptune_proxy.assistant.supervisor"
TOOLS = "nx_neptune_proxy.assistant.tools"
ATHENA = "nx_neptune_proxy.assistant.aws.athena"


def _supervisor_with_mock_specialists():
    sup = Supervisor(bedrock_model=None, session_store=SessionStore())
    sup._import_designer = MagicMock()
    sup._query_planner = MagicMock()

    sup._import_designer.design.return_value = ImportDesignResult(
        node_queries=[SqlQuery(sql='SELECT 1 AS "~id"')], edge_queries=[]
    )
    sup._query_planner.plan.return_value = QueryPlanResult(graph_queries=[])
    return sup


_SCHEMA = {
    "catalog": "cat",
    "database": "db",
    "truncated": False,
    "tables": [{"name": "t", "columns": [{"name": "id", "type": "string"}]}],
}


@pytest.fixture(autouse=True)
def mock_get_schema():
    """Discovery reads Athena metadata directly; fake it for every test."""
    with patch(f"{ATHENA}.get_schema", return_value=_SCHEMA) as m:
        yield m


def _tools(sup, ctx):
    return {f.__name__: f for f in sup._make_tools(ctx)}


# --- individual tools -----------------------------------------------------


def test_navigate_uses_current_project_by_default():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(page="graphs", project_id="p1"),
    )
    tools = _tools(sup, ctx)

    tools["navigate"]("open-projections")

    assert [(j.kind, j.project_id) for j in ctx.jumps] == [("open-projections", "p1")]


@patch(f"{TOOLS}.navigation.list_projects")
def test_navigate_resolves_project_by_name(mock_projects):
    mock_projects.return_value = [
        {"id": "p1", "name": "TPCH"},
        {"id": "p2", "name": "MITRE"},
    ]
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(page="graphs", project_id="p1"),
    )
    tools = _tools(sup, ctx)

    tools["navigate"]("open-projections", "mitre")  # case-insensitive

    assert [(j.kind, j.project_id) for j in ctx.jumps] == [("open-projections", "p2")]
    assert "MITRE" in ctx.jumps[0].label


@patch(f"{TOOLS}.navigation.list_projects")
def test_navigate_unknown_project_lists_known_ones(mock_projects):
    mock_projects.return_value = [{"id": "p1", "name": "TPCH"}]
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(session=sup._sessions.create())
    tools = _tools(sup, ctx)

    out = tools["navigate"]("open-projections", "nope")

    assert ctx.jumps == []
    assert "TPCH" in out


def test_navigate_rejects_unknown_kind_and_missing_project():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(session=sup._sessions.create())  # no project in context
    tools = _tools(sup, ctx)

    assert "Unknown kind" in tools["navigate"]("teleport")
    assert "Which project" in tools["navigate"]("open-projections")
    assert ctx.jumps == []

    tools["navigate"]("new-project")  # needs no project
    assert [j.kind for j in ctx.jumps] == ["new-project"]


def _import_ctx(sup):
    """A turn on the import page with a project in context (imports require one)."""
    return TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(page="import", project_id="p1"),
    )


def test_validate_sql_queries_refuses_when_no_staging_bucket():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="import",
            project_id="p1",
            node_queries=[SqlQuery(sql='SELECT 1 AS "~id"')],
            # no s3_staging_bucket set
        ),
    )
    tools = _tools(sup, ctx)

    with patch(f"{TOOLS}.validation._validate_sql_queries") as mock_validate:
        out = tools["validate_sql_queries"]()

    # Refuses without a bucket and never runs the real validation.
    assert "staging bucket" in out.lower()
    mock_validate.assert_not_called()


def test_validate_sql_queries_reports_no_queries_when_form_empty():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="import", project_id="p1", s3_staging_bucket="s3://staging"
        ),
    )
    tools = _tools(sup, ctx)

    with patch(f"{TOOLS}.validation._validate_sql_queries") as mock_validate:
        out = tools["validate_sql_queries"]()

    assert "no node or edge sql" in out.lower()
    mock_validate.assert_not_called()


def test_validate_sql_queries_runs_checks_when_bucket_and_queries_present():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="import",
            project_id="p1",
            catalog="AwsDataCatalog",
            database="tpch",
            s3_staging_bucket="s3://staging",
            node_queries=[SqlQuery(sql='SELECT 1 AS "~id"')],
            edge_queries=[SqlQuery(sql="SELECT 2")],
        ),
    )
    tools = _tools(sup, ctx)

    with patch(f"{TOOLS}.validation._validate_sql_queries") as mock_validate:
        mock_validate.return_value = [
            {"check": "node query 1", "passed": True, "message": "ok"},
            {"check": "edge query 1", "passed": False, "message": "missing ~from/~to"},
        ]
        out = tools["validate_sql_queries"]()

    # Labeled node/edge queries forwarded with catalog/database/bucket.
    labeled, catalog, database, bucket = mock_validate.call_args[0]
    assert [(lbl, qt) for lbl, _sql, qt in labeled] == [
        ("node query 1", "node"),
        ("edge query 1", "edge"),
    ]
    assert (catalog, database, bucket) == ("AwsDataCatalog", "tpch", "s3://staging")
    # Failed query is surfaced.
    assert "failed validation" in out.lower()
    assert "edge query 1" in out


def test_update_sql_queries_replaces_target_and_preserves_others():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="import",
            project_id="p1",
            node_queries=[
                SqlQuery(sql='SELECT 1 AS ~id"', description="customers"),
                SqlQuery(sql='SELECT 2 AS "~id"', description="orders"),
            ],
            edge_queries=[SqlQuery(sql="SELECT 3")],
        ),
    )
    tools = _tools(sup, ctx)

    out = tools["update_sql_queries"]("node", 1, 'SELECT 1 AS "~id"')

    assert "updated node query 1" in out.lower()
    # Full node list is sent, target fixed, description preserved, others intact.
    assert [q.sql for q in ctx.proposal.node_queries] == [
        'SELECT 1 AS "~id"',
        'SELECT 2 AS "~id"',
    ]
    assert ctx.proposal.node_queries[0].description == "customers"
    # Edge queries preserved untouched.
    assert [q.sql for q in ctx.proposal.edge_queries] == ["SELECT 3"]
    # Page context is updated in-place so same-turn validation sees the fix.
    assert ctx.page_context.node_queries[0].sql == 'SELECT 1 AS "~id"'


def test_update_sql_queries_then_validate_checks_corrected_sql():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="import",
            project_id="p1",
            catalog="AwsDataCatalog",
            database="tpch",
            s3_staging_bucket="s3://staging",
            node_queries=[SqlQuery(sql='SELECT 1 AS ~id"')],  # broken
        ),
    )
    tools = _tools(sup, ctx)

    tools["update_sql_queries"]("node", 1, 'SELECT 1 AS "~id"')

    # A same-turn re-validate must check the CORRECTED sql, not the stale text.
    with patch(f"{TOOLS}.validation._validate_sql_queries") as mock_validate:
        mock_validate.return_value = [
            {"check": "node query 1", "passed": True, "message": "ok"}
        ]
        out = tools["validate_sql_queries"]()

    labeled = mock_validate.call_args[0][0]
    assert labeled[0][1] == 'SELECT 1 AS "~id"'  # corrected sql validated
    assert "valid" in out.lower()


def test_update_sql_queries_rejects_out_of_range_index():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="import",
            project_id="p1",
            node_queries=[SqlQuery(sql='SELECT 1 AS "~id"')],
        ),
    )
    tools = _tools(sup, ctx)

    out = tools["update_sql_queries"]("node", 5, "SELECT 9")

    assert "no node query 5" in out.lower()
    assert ctx.proposal is None  # nothing applied


def test_update_sql_queries_rejects_bad_type():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(page="import", project_id="p1"),
    )
    tools = _tools(sup, ctx)

    out = tools["update_sql_queries"]("relationship", 1, "SELECT 9")

    assert "node" in out.lower() and "edge" in out.lower()
    assert ctx.proposal is None


def test_generate_import_designs_in_one_call_and_builds_proposal(mock_get_schema):
    sup = _supervisor_with_mock_specialists()
    ctx = _import_ctx(sup)
    tools = _tools(sup, ctx)

    tools["generate_import"]("import it", "AwsDataCatalog", "tpch", graph_name="g")

    assert ctx.proposal.catalog == "AwsDataCatalog"
    assert ctx.proposal.database == "tpch"
    assert ctx.proposal.graph_name == "g"
    assert len(ctx.proposal.node_queries) == 1
    assert ctx.proposal.edge_queries is None  # empty list collapses to None
    mock_get_schema.assert_called_once()
    sup._import_designer.design.assert_called_once()
    # One designer call covers SQL and openCypher; the planner is for live graphs.
    sup._query_planner.plan.assert_not_called()


def test_propose_queries_uses_existing_graph_model_without_import(mock_get_schema):
    sup = _supervisor_with_mock_specialists()
    sup._query_planner.plan.return_value = QueryPlanResult(
        graph_queries=[CypherQuery(cypher="MATCH (n) RETURN n LIMIT 10")]
    )
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="import",
            projection_id="proj-1",
            graph_status="complete",
            node_queries=[SqlQuery(sql='SELECT 1 AS "~id"')],
            edge_queries=[SqlQuery(sql='SELECT 1 AS "~from"')],
        ),
    )
    tools = _tools(sup, ctx)

    tools["propose_queries"]("show me the top nodes")

    # Only graph queries are proposed; import fields stay untouched.
    assert ctx.proposal.graph_queries[0].cypher == "MATCH (n) RETURN n LIMIT 10"
    assert ctx.proposal.catalog is None
    assert ctx.proposal.node_queries is None
    # Planner is grounded on the page's node/edge model, and no import runs.
    mapping = sup._query_planner.plan.call_args.args[0]
    assert len(mapping.node_queries) == 1 and len(mapping.edge_queries) == 1
    mock_get_schema.assert_not_called()
    sup._import_designer.design.assert_not_called()


def test_propose_queries_offers_all_queries_without_validation_when_live():
    """propose_queries no longer EXPLAIN-validates/withholds (reverted): all
    planner queries are offered as-is. validate_opencypher must not be called."""
    sup = _supervisor_with_mock_specialists()
    sup._query_planner.plan.return_value = QueryPlanResult(
        description="Explore the graph.",
        graph_queries=[
            CypherQuery(cypher="MATCH (n) RETURN n LIMIT 10", description="read one"),
            CypherQuery(cypher="CREATE (n:Foo)", description="mutation one"),
        ],
    )
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="details",
            projection_id="proj-1",
            graph_id="g-1",
            graph_status="complete",
            can_run_queries=True,
        ),
    )
    tools = _tools(sup, ctx)

    with patch(
        "nx_neptune_proxy.assistant.tools.validation.validate_opencypher",
    ) as mock_validate:
        out = tools["propose_queries"]("explore")

    mock_validate.assert_not_called()
    # Both queries offered (proposal + run buttons); nothing withheld.
    assert [q.cypher for q in ctx.proposal.graph_queries] == [
        "MATCH (n) RETURN n LIMIT 10",
        "CREATE (n:Foo)",
    ]
    run_actions = [a for a in ctx.actions if a.kind == "run-query"]
    assert len(run_actions) == 2
    assert "withheld" not in out.lower()


def test_propose_queries_skips_validation_without_live_graph():
    sup = _supervisor_with_mock_specialists()
    sup._query_planner.plan.return_value = QueryPlanResult(
        graph_queries=[CypherQuery(cypher="MATCH (n RETURN n")]  # would be invalid
    )
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="import",
            projection_id="proj-1",
            # No graph_id -> no EXPLAIN target -> validation skipped.
            node_queries=[SqlQuery(sql='SELECT 1 AS "~id"')],
        ),
    )
    tools = _tools(sup, ctx)

    with patch(
        "nx_neptune_proxy.assistant.tools.validation.validate_opencypher"
    ) as mock_validate:
        tools["propose_queries"]("explore")

    # No live graph -> no validation call -> query offered as-is (unchanged path).
    mock_validate.assert_not_called()
    assert ctx.proposal.graph_queries[0].cypher == "MATCH (n RETURN n"


def test_generate_import_relays_agent_descriptions():
    sup = _supervisor_with_mock_specialists()
    sup._import_designer.design.return_value = ImportDesignResult(
        description="Customers become nodes, orders become edges.",
        node_queries=[
            SqlQuery(sql='SELECT 1 AS "~id"', description="One node per customer.")
        ],
        edge_queries=[
            SqlQuery(
                sql='SELECT 1 AS "~from"', description="Links orders to customers."
            )
        ],
        graph_description="Finds your most connected customers.",
        graph_queries=[
            CypherQuery(cypher="MATCH (n) RETURN n", description="Top customers.")
        ],
    )
    ctx = _import_ctx(sup)
    tools = _tools(sup, ctx)

    reply = tools["generate_import"]("import it", "AwsDataCatalog", "tpch")

    # The tool return (what the supervisor LLM relays) carries the overall
    # intents plus each query's own purpose.
    assert "Customers become nodes, orders become edges." in reply
    assert "Finds your most connected customers." in reply
    assert "One node per customer." in reply
    assert "Links orders to customers." in reply
    assert "Top customers." in reply


def test_propose_queries_relays_planner_description():
    sup = _supervisor_with_mock_specialists()
    sup._query_planner.plan.return_value = QueryPlanResult(
        description="Samples people so you can eyeball the data.",
        graph_queries=[
            CypherQuery(
                cypher="MATCH (n:Person) RETURN n LIMIT 25",
                description="Shows 25 sample people.",
            )
        ],
    )
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(page="import", projection_id="p-1"),
    )
    tools = _tools(sup, ctx)

    reply = tools["propose_queries"]("show me people")
    assert "Samples people so you can eyeball the data." in reply
    assert "Shows 25 sample people." in reply


def test_propose_queries_grounds_on_live_schema_when_graph_exists():
    sup = _supervisor_with_mock_specialists()
    sup._query_planner.plan.return_value = QueryPlanResult(
        graph_queries=[CypherQuery(cypher="MATCH (n:Person) RETURN n LIMIT 25")]
    )
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="import",
            projection_id="proj-1",
            graph_status="complete",
            graph_id="g-123",
            node_queries=[SqlQuery(sql='SELECT 1 AS "~id"')],
        ),
    )
    tools = _tools(sup, ctx)

    live = GraphSchema(node_labels=["Person"], edge_labels=["KNOWS"])
    with (
        patch(
            "nx_neptune_proxy.assistant.tools.import_setup.fetch_graph_schema",
            return_value=live,
        ) as mock_fetch,
        patch(
            "nx_neptune_proxy.assistant.tools.validation.validate_opencypher",
            return_value=(True, None),
        ),
    ):
        tools["propose_queries"]("show me the top people")

    # The live schema was read for the graph and handed to the planner as the
    # authoritative model (not the SQL mapping).
    mock_fetch.assert_called_once_with("g-123")
    assert sup._query_planner.plan.call_args.kwargs["graph_schema"] is live
    assert ctx.proposal.graph_queries[0].cypher == "MATCH (n:Person) RETURN n LIMIT 25"


def test_propose_queries_falls_back_to_sql_when_schema_fetch_fails():
    sup = _supervisor_with_mock_specialists()
    sup._query_planner.plan.return_value = QueryPlanResult(
        graph_queries=[CypherQuery(cypher="MATCH (n) RETURN n LIMIT 25")]
    )
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="import", graph_status="complete", graph_id="g-123"
        ),
    )
    tools = _tools(sup, ctx)

    with (
        patch(
            "nx_neptune_proxy.assistant.tools.import_setup.fetch_graph_schema",
            side_effect=RuntimeError("boom"),
        ),
        patch(
            "nx_neptune_proxy.assistant.tools.validation.validate_opencypher",
            return_value=(True, None),
        ),
    ):
        tools["propose_queries"]("explore")

    # A failed live-schema read degrades to the predicted model — no schema is
    # passed, and the plan still runs.
    assert sup._query_planner.plan.call_args.kwargs["graph_schema"] is None
    sup._query_planner.plan.assert_called_once()


def test_propose_queries_without_graph_model_still_proposes():
    sup = _supervisor_with_mock_specialists()
    sup._query_planner.plan.return_value = QueryPlanResult(
        graph_queries=[CypherQuery(cypher="MATCH (n) RETURN n LIMIT 10")]
    )
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(page="import"),
    )
    tools = _tools(sup, ctx)

    tools["propose_queries"]("give me a query")

    assert ctx.proposal.graph_queries[0].cypher == "MATCH (n) RETURN n LIMIT 10"
    sup._query_planner.plan.assert_called_once()


def test_validate_graph_queries_requires_live_graph():
    sup = _supervisor_with_mock_specialists()
    # Draft projection: no graph_id, not available — validation is impossible.
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="import", projection_id="p-1", graph_status="draft"
        ),
    )
    tools = _tools(sup, ctx)

    with patch(
        "nx_neptune_proxy.assistant.tools.validation.validate_opencypher"
    ) as mock_validate:
        reply = tools["validate_graph_queries"](["MATCH (n) RETURN n"])

    mock_validate.assert_not_called()
    assert "no live graph" in reply.lower() or "needs an imported" in reply.lower()


def test_validate_graph_queries_reports_per_query_verdicts():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="details",
            graph_id="g-1",
            graph_status="complete",
            can_run_queries=True,
        ),
    )
    tools = _tools(sup, ctx)

    # First query valid, second rejected by the engine; blanks are skipped.
    def fake_validate(graph_id, cypher):
        assert graph_id == "g-1"
        return (True, None) if "RETURN n" in cypher else (False, "bad cypher")

    with patch(
        "nx_neptune_proxy.assistant.tools.validation.validate_opencypher",
        side_effect=fake_validate,
    ) as mock_validate:
        reply = tools["validate_graph_queries"](["MATCH (n) RETURN n", "  ", "BROKEN"])

    assert mock_validate.call_count == 2  # blank skipped
    assert "failed validation" in reply.lower()
    assert "✓ valid" in reply and "✗ invalid" in reply
    assert "bad cypher" in reply


def test_validate_graph_queries_no_args_reads_page_context():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="details",
            graph_id="g-1",
            graph_status="complete",
            can_run_queries=True,
            graph_queries=[
                CypherQuery(cypher="MATCH (n) RETURN n"),
                CypherQuery(cypher="MATCH (a)-[r]->(b) RETURN r"),
            ],
        ),
    )
    tools = _tools(sup, ctx)

    with patch(
        "nx_neptune_proxy.assistant.tools.validation.validate_opencypher",
        return_value=(True, None),
    ) as mock_validate:
        reply = tools["validate_graph_queries"]()  # no args -> use page context

    # Both on-page queries validated, none passed in by the model.
    assert mock_validate.call_count == 2
    assert "valid" in reply.lower()


def test_update_graph_queries_replaces_target_and_preserves_others():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="details",
            projection_id="p1",
            graph_id="g-1",
            graph_status="complete",
            graph_queries=[
                CypherQuery(cypher="MATCH (n RETURN n", description="all nodes"),
                CypherQuery(cypher="MATCH (a)-[r]->(b) RETURN r"),
            ],
        ),
    )
    tools = _tools(sup, ctx)

    out = tools["update_graph_queries"](1, "MATCH (n) RETURN n")

    assert "updated graph query 1" in out.lower()
    assert [q.cypher for q in ctx.proposal.graph_queries] == [
        "MATCH (n) RETURN n",
        "MATCH (a)-[r]->(b) RETURN r",
    ]
    assert ctx.proposal.graph_queries[0].description == "all nodes"
    # Page context updated in place so same-turn validation sees the fix.
    assert ctx.page_context.graph_queries[0].cypher == "MATCH (n) RETURN n"


def test_update_graph_queries_rejects_out_of_range_index():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="details",
            graph_id="g-1",
            graph_status="complete",
            graph_queries=[CypherQuery(cypher="MATCH (n) RETURN n")],
        ),
    )
    tools = _tools(sup, ctx)

    out = tools["update_graph_queries"](5, "MATCH (x) RETURN x")

    assert "no graph query 5" in out.lower()
    assert ctx.proposal is None


def test_update_graph_queries_then_validate_checks_corrected_cypher():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(
            page="details",
            graph_id="g-1",
            graph_status="complete",
            graph_queries=[CypherQuery(cypher="MATCH (n RETURN n")],  # broken
        ),
    )
    tools = _tools(sup, ctx)

    tools["update_graph_queries"](1, "MATCH (n) RETURN n")

    seen = []

    def fake_validate(graph_id, cypher):
        seen.append(cypher)
        return (True, None)

    with patch(
        "nx_neptune_proxy.assistant.tools.validation.validate_opencypher",
        side_effect=fake_validate,
    ):
        out = tools["validate_graph_queries"]()  # no args -> re-check the fix

    assert seen == ["MATCH (n) RETURN n"]  # corrected cypher validated
    assert "valid" in out.lower()


def test_update_import_fields_sets_only_bucket_and_skips_specialists(mock_get_schema):
    sup = _supervisor_with_mock_specialists()
    ctx = _import_ctx(sup)
    tools = _tools(sup, ctx)

    tools["update_import_fields"](bucket="nx-neptune-staging")

    assert ctx.proposal.bucket == "nx-neptune-staging"
    assert ctx.proposal.database is None
    assert ctx.proposal.node_queries is None
    mock_get_schema.assert_not_called()
    sup._import_designer.design.assert_not_called()
    sup._query_planner.plan.assert_not_called()


def test_update_import_fields_merges_without_clobbering_queries():
    sup = _supervisor_with_mock_specialists()
    ctx = _import_ctx(sup)
    tools = _tools(sup, ctx)

    tools["generate_import"]("import it", "cat", "db", graph_name="g")
    assert len(ctx.proposal.node_queries) == 1

    tools["update_import_fields"](bucket="nx-neptune-staging")

    assert ctx.proposal.bucket == "nx-neptune-staging"
    assert len(ctx.proposal.node_queries) == 1  # preserved
    assert ctx.proposal.catalog == "cat"
    assert ctx.proposal.graph_name == "g"


def test_generate_import_reuses_discovery_cache_within_session(mock_get_schema):
    sup = _supervisor_with_mock_specialists()
    ctx = _import_ctx(sup)
    tools = _tools(sup, ctx)

    tools["generate_import"]("first", "cat", "db")
    tools["generate_import"]("second", "cat", "db")  # same DB → cache hit

    assert mock_get_schema.call_count == 1
    assert sup._import_designer.design.call_count == 2  # design still re-runs


def test_generate_import_reruns_discovery_when_database_changes(mock_get_schema):
    sup = _supervisor_with_mock_specialists()
    ctx = _import_ctx(sup)
    tools = _tools(sup, ctx)

    tools["generate_import"]("a", "cat", "db1")
    tools["generate_import"]("b", "cat", "db2")

    assert mock_get_schema.call_count == 2


def test_generate_import_asks_when_catalog_or_database_missing(mock_get_schema):
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(session=sup._sessions.create())
    tools = _tools(sup, ctx)

    tools["generate_import"]("import something", "", "")

    assert ctx.question is not None
    assert ctx.proposal is None
    mock_get_schema.assert_not_called()


def test_generate_import_asks_for_project_when_missing(mock_get_schema):
    sup = _supervisor_with_mock_specialists()
    # Catalog is known but there is no project in the page context.
    ctx = TurnContext(
        session=sup._sessions.create(),
        page_context=PageContext(page="import"),
    )
    tools = _tools(sup, ctx)

    tools["generate_import"]("import it", "AwsDataCatalog", "tpch")

    assert ctx.question is not None
    assert ctx.proposal is None
    assert [j.kind for j in ctx.jumps] == ["new-project"]
    mock_get_schema.assert_not_called()


def _graphs_page() -> PageContext:
    return PageContext(
        page="graphs",
        actions=[PageContextAction(key="refresh", label="Refresh")],
        graph_targets=[
            PageContextGraphTarget(
                id="g-1", name="malware", actions=["stop", "delete"]
            ),
            PageContextGraphTarget(id="g-2", name="tpch", actions=["start"]),
        ],
    )


def test_suggest_page_actions_requires_context():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(session=sup._sessions.create(), page_context=None)
    tools = _tools(sup, ctx)

    out = tools["suggest_page_actions"](["refresh"])

    assert ctx.actions == []
    assert "No page context" in out


def test_suggest_page_actions_only_surfaces_what_the_page_registered():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(session=sup._sessions.create(), page_context=_graphs_page())
    tools = _tools(sup, ctx)

    tools["suggest_page_actions"](["refresh", "not-registered"])

    assert [(a.kind, a.action_key, a.label) for a in ctx.actions] == [
        ("page-action", "refresh", "Refresh")
    ]


def test_suggest_page_actions_graph_action_targets_eligible_graphs_only():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(session=sup._sessions.create(), page_context=_graphs_page())
    tools = _tools(sup, ctx)

    tools["suggest_page_actions"](graph_action="stop")  # only g-1 supports stop

    assert [
        (a.graph_id, a.graph_action, a.label, a.destructive) for a in ctx.actions
    ] == [("g-1", "stop", "Stop malware", True)]


def test_suggest_page_actions_graph_ids_limit_and_unknown_action():
    sup = _supervisor_with_mock_specialists()
    ctx = TurnContext(session=sup._sessions.create(), page_context=_graphs_page())
    tools = _tools(sup, ctx)

    assert "Nothing" in tools["suggest_page_actions"](graph_action="restart")
    assert "Nothing" in tools["suggest_page_actions"](
        graph_action="stop", graph_ids=["g-2"]
    )
    assert ctx.actions == []


def test_generate_import_requires_a_database(mock_get_schema):
    sup = _supervisor_with_mock_specialists()
    ctx = _import_ctx(sup)
    tools = _tools(sup, ctx)

    out = tools["generate_import"]("import it", "AwsDataCatalog", "")

    assert "list_databases" in out
    assert ctx.proposal is None
    mock_get_schema.assert_not_called()


def test_generate_import_stops_when_database_has_no_tables(mock_get_schema):
    mock_get_schema.return_value = {**_SCHEMA, "tables": []}
    sup = _supervisor_with_mock_specialists()
    ctx = _import_ctx(sup)
    tools = _tools(sup, ctx)

    out = tools["generate_import"]("import it", "cat", "empty_db")

    assert "no tables" in out
    assert ctx.proposal is None
    sup._import_designer.design.assert_not_called()
    # Not cached: a later turn re-reads the metadata.
    assert ctx.session.get_discovery("cat", "empty_db") is None


def test_generate_import_passes_discovered_tables_to_designer():
    sup = _supervisor_with_mock_specialists()
    ctx = _import_ctx(sup)
    tools = _tools(sup, ctx)

    tools["generate_import"]("import it", "cat", "db")

    discovery = sup._import_designer.design.call_args.args[0]
    assert [t.name for t in discovery.tables] == ["t"]
    assert discovery.tables[0].columns[0].type == "string"


# --- handle_message assembly ---------------------------------------------


def test_handle_message_assembles_reply_and_records_history():
    sup = _supervisor_with_mock_specialists()

    def fake_build(ctx):
        tools = _tools(sup, ctx)

        def run(prompt):
            tools["navigate"]("new-project")
            return "Here are your options."

        return run

    with patch.object(sup, "_build_supervisor", side_effect=fake_build):
        reply = sup.handle_message(
            "take me to a new import", "s1", PageContext(page="import")
        )

    assert reply.text == "Here are your options."
    assert len(reply.jumps) == 1
    assert reply.proposal is None
    session = sup._sessions.get("s1")
    assert [t["role"] for t in session.history] == ["user", "assistant"]


# --- session store --------------------------------------------------------


def test_session_store_create_and_get_or_create():
    store = SessionStore()
    s = store.create()
    assert store.get(s.session_id) is s
    assert store.get_or_create(s.session_id) is s
    # unknown id becomes a new session keyed by that id
    made = store.get_or_create("brand-new")
    assert made.session_id == "brand-new"
    assert store.get("brand-new") is made
