# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Assistant specialist agents: prompt/parse contracts and
the page-action snapshot filter. Strands is never constructed here — each
agent's ``_execute_agent`` is patched to return a canned model reply."""

from unittest.mock import MagicMock, patch

from nx_neptune_proxy.assistant.agents import (
    ImportDesignerAgent,
    QueryPlannerAgent,
)
from nx_neptune_proxy.assistant.agents.base_specialist import SpecialistAgent
from nx_neptune_proxy.assistant.schemas import (
    DiscoveryResult,
    GraphSchema,
    SqlMappingResult,
)


def _canned(agent, reply: str):
    """Patch an agent's underlying execution to return a fixed model reply."""
    return patch.object(agent, "_execute_agent", return_value=reply)


# --- Import Designer ------------------------------------------------------


def test_import_designer_parses_sql_and_graph_queries():
    agent = ImportDesignerAgent(bedrock_model=None)
    discovery = DiscoveryResult.model_validate(
        {"tables": [{"name": "t", "columns": [{"name": "id", "type": "string"}]}]}
    )
    reply = (
        '{"description": "Rows of t become nodes keyed by id.", '
        '"node_queries": [{"description": "One node per row of t.", '
        '"sql": "SELECT id AS \\"~id\\" FROM t"}], '
        '"edge_queries": [], '
        '"graph_description": "Lists the loaded nodes.", '
        '"graph_queries": [{"description": "Returns every node.", '
        '"cypher": "MATCH (n) RETURN n"}]}'
    )
    with _canned(agent, reply) as ex:
        result = agent.design(discovery, "make nodes")
    assert result.description == "Rows of t become nodes keyed by id."
    assert result.node_queries[0].sql == 'SELECT id AS "~id" FROM t'
    assert result.node_queries[0].description == "One node per row of t."
    assert result.edge_queries == []
    assert result.graph_description == "Lists the loaded nodes."
    assert result.graph_queries[0].cypher == "MATCH (n) RETURN n"
    # The relational schema is what the designer is shown.
    assert '"name":"t"' in ex.call_args.kwargs["schema"]


def test_import_designer_tolerates_missing_graph_queries():
    agent = ImportDesignerAgent(bedrock_model=None)
    with _canned(agent, '{"node_queries": [], "edge_queries": []}'):
        result = agent.design(DiscoveryResult(tables=[]), "unclear request")
    assert result.graph_queries == [] and result.graph_description is None


# --- Query Planner --------------------------------------------------------


def test_query_planner_parses_queries_and_empty():
    agent = QueryPlannerAgent(bedrock_model=None)
    mapping = SqlMappingResult()

    with _canned(
        agent,
        '{"description": "Lists all nodes so you can see what loaded.", '
        '"graph_queries": [{"description": "Returns every node.", '
        '"cypher": "MATCH (n) RETURN n"}]}',
    ):
        result = agent.plan(mapping, "show everything")
    assert result.description == "Lists all nodes so you can see what loaded."
    assert result.graph_queries[0].cypher == "MATCH (n) RETURN n"
    assert result.graph_queries[0].description == "Returns every node."

    with _canned(agent, '{"graph_queries": []}'):
        assert agent.plan(mapping, "just import").graph_queries == []

    # Proposing against the page's node/edge model.
    with _canned(agent, '{"graph_queries": [{"cypher": "MATCH (n) RETURN n"}]}'):
        assert agent.plan(mapping, "explore the graph").graph_queries[0].cypher == (
            "MATCH (n) RETURN n"
        )


def test_query_planner_grounds_on_live_schema_when_present():
    agent = QueryPlannerAgent(bedrock_model=None)
    schema = GraphSchema(
        node_labels=["Person"], edge_labels=["KNOWS"], node_properties=["name"]
    )
    # A non-empty live schema is authoritative: it is passed into the prompt and
    # the (empty) SQL mapping is not what grounds the plan.
    with patch.object(
        agent, "_execute_agent", return_value='{"graph_queries": []}'
    ) as ex:
        agent.plan(SqlMappingResult(), "explore", graph_schema=schema)
    model = ex.call_args.kwargs["model"]
    assert "LIVE GRAPH SCHEMA" in model and "Person" in model and "KNOWS" in model

    # An empty live schema falls back to the predicted (SQL) model path.
    with patch.object(
        agent, "_execute_agent", return_value='{"graph_queries": []}'
    ) as ex:
        agent.plan(SqlMappingResult(), "explore", graph_schema=GraphSchema())
    assert "PREDICTED MODEL" in ex.call_args.kwargs["model"]


# --- SpecialistAgent lazy build ------------------------------------------


def test_specialist_builds_agent_once_and_caches():
    class _Dummy(SpecialistAgent):
        NAME = "dummy"
        SYSTEM_PROMPT = "sp"

        def _format_prompt(self, **kwargs):
            return "prompt"

    agent = _Dummy(bedrock_model="model")
    built = MagicMock(return_value="result")
    with patch(
        "nx_neptune_proxy.assistant.agents.base_specialist.build_agent",
        return_value=built,
    ) as mock_build:
        assert agent.execute_task() == "result"
        assert agent.execute_task() == "result"
    mock_build.assert_called_once_with("dummy", "sp", "model", [])
    assert built.call_count == 2  # agent reused, invoked per turn
