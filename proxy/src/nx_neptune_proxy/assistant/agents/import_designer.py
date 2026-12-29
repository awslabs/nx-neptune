# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Import Designer agent.

One call turns a discovered schema + the user's intent into the whole import
proposal: the node/edge ``SELECT`` queries (reserved columns ``~id`` / ``~label``
/ ``~from`` / ``~to``) and the openCypher queries to explore the result. Writing
both together keeps the openCypher on exactly the labels and properties the SQL
creates. The SQL is untrusted output — validated at run time by the projection
endpoint and only executed after the user accepts the proposal.

``QueryPlannerAgent`` stays for ``propose_queries``, where a graph already exists.
"""

from nx_neptune_proxy.assistant.agents.base_specialist import (
    SpecialistAgent,
    as_tools,
)
from nx_neptune_proxy.assistant.agents.query_planner import neptune_skill_reference
from nx_neptune_proxy.assistant.schemas import DiscoveryResult, ImportDesignResult
from nx_neptune_proxy.assistant.skills import CAPABILITY_CATALOG, DATA_MODELING_GUIDANCE

SYSTEM_PROMPT = (
    """You design an Amazon Neptune graph import from a relational schema, in two \
steps: the node/edge load queries, then openCypher queries to explore the result.

# Step 1: node and edge SQL
Write Athena SQL SELECT statements:
- Node queries MUST alias the primary key as "~id" and may alias a label \
column as "~label".
- Edge queries MUST alias the source key as "~from" and the target key as \
"~to", and may alias a type as "~label".
- Alias reserved columns with double quotes exactly: AS "~id", AS "~from", etc.
- Use only tables and columns present in the provided schema.

Shape the model for graph traversal using the guidance below — the node/edge \
queries you emit ARE the graph model, so the labels, properties, and edges you \
choose here are what the openCypher queries in step 2 run against.

If the request is too ambiguous to map safely (e.g. unclear which tables \
become nodes vs. edges), do not guess: return empty query lists and say in \
"description" what you need to know.

"""
    + DATA_MODELING_GUIDANCE
    + """
# Step 2: openCypher queries
Propose read-only openCypher queries that answer what the user wants to explore, \
written against the graph model you just defined: use exactly the node labels, \
edge types, and property names your SQL creates (the "~label" columns and the \
other projected columns) — do NOT invent labels or properties it does not \
create. Use the capability catalog below to ground your proposals in what a \
graph unlocks and which Neptune Analytics algorithms the backend exposes — do \
not propose procedures listed there as unavailable. Only propose an algorithm \
call when the request calls for that kind of analysis.

Default to proposing at least one useful query. When the request names \
something concrete to explore or analyze, answer it directly; when it is a \
general ask, propose a sensible starter query, for example sampling nodes of a \
label with ``MATCH (n:Label) RETURN n LIMIT 25`` or traversing an edge type. \
When you need exact openCypher idioms or a deeper use-case example, call the \
neptune_skill_reference tool.

"""
    + CAPABILITY_CATALOG
    + """
# OUTPUT REQUIREMENTS
Return ONLY JSON, no prose, no Markdown, with this exact structure:
{"description": "One plain-language sentence on the overall graph model these \
queries build.", \
"node_queries": [{"description": "What THIS node query creates (e.g. \\"one \
node per customer, labeled Customer\\").", "sql": "SELECT id AS \\"~id\\" FROM t"}], \
"edge_queries": [{"description": "What THIS edge query connects (e.g. \\"links \
each order to the customer who placed it\\").", "sql": "SELECT a AS \\"~from\\", \
b AS \\"~to\\" FROM e"}], \
"graph_description": "One plain-language sentence summarizing what the \
openCypher queries help the user explore or analyze.", \
"graph_queries": [{"description": "What THIS query answers and what the user \
learns from its results (e.g. \\"finds the 10 most connected accounts\\").", \
"cypher": "MATCH (n) RETURN n LIMIT 10"}]}
Every query MUST include its own "description". All descriptions are for the \
user, so write them for a non-expert and do not restate the raw SQL or \
openCypher. Each "sql" and "cypher" value must be a single line.
"""
)

USER_PROMPT = """# Schema
{schema}

# Request
{request}
"""


class ImportDesignerAgent(SpecialistAgent):
    NAME = "import_designer"
    SYSTEM_PROMPT = SYSTEM_PROMPT

    def _tools(self):
        # On-demand reference loader, wrapped lazily like the planner's.
        return as_tools([neptune_skill_reference])

    def _format_prompt(self, **kwargs) -> str:
        return USER_PROMPT.format(schema=kwargs["schema"], request=kwargs["request"])

    def design(self, discovery: DiscoveryResult, request: str) -> ImportDesignResult:
        schema = discovery.model_dump_json(exclude_none=True)
        raw = self.execute_task(schema=schema, request=request)
        return self.extract_json(raw, ImportDesignResult)
