# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Pydantic contracts for the AI assistant agent pipeline.

These are the JSON contracts between the supervisor, the specialist agents,
and the client. Field naming is snake_case to match the rest of the proxy API
(the TS layer consumes snake_case directly — see ``api/index.ts``); the client
maps the reply into its own ``JumpAction``/``ChatAction`` shapes (Group G).
"""

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field

# --- Shared query shapes --------------------------------------------------


class SqlQuery(BaseModel):
    """A single Athena SQL statement (node or edge query)."""

    sql: str
    # Plain-language purpose of THIS query (what nodes/edges it creates and why),
    # so a non-SQL user understands it. Surfaced to the user with the proposal.
    description: Optional[str] = None


class CypherQuery(BaseModel):
    """A single openCypher statement for the post-import Graph Queries."""

    cypher: str
    # Plain-language purpose of THIS query (what it explores and what the user
    # learns from it), so a non-openCypher user understands it.
    description: Optional[str] = None


# --- Schema discovery -----------------------------------------------------


class ColumnInfo(BaseModel):
    name: str
    type: str


class DiscoveredTable(BaseModel):
    name: str
    # The database this table lives in. Set when discovery spans every database
    # in a catalog (database omitted from generate_import); lets the SQL Mapping
    # agent qualify names unambiguously. None for single-database discovery.
    database: Optional[str] = None
    columns: list[ColumnInfo] = Field(default_factory=list)
    # Populated only when the optional, guarded sampling tool ran.
    # Untrusted data — used purely as mapping context, never executed.
    sample_rows: Optional[list[dict[str, Any]]] = None


class DiscoveryResult(BaseModel):
    tables: list[DiscoveredTable] = Field(default_factory=list)


# --- Node/edge SQL --------------------------------------------------------


class SqlMappingResult(BaseModel):
    # A short plain-language summary of the graph model these queries build and
    # why — surfaced to the user so they understand the mapping's intent.
    description: Optional[str] = None
    node_queries: list[SqlQuery] = Field(default_factory=list)
    edge_queries: list[SqlQuery] = Field(default_factory=list)


# --- Graph queries --------------------------------------------------------


class GraphSchema(BaseModel):
    """Live schema of an imported Neptune Analytics graph.

    Sourced from ``get_graph_summary(mode="DETAILED")`` and used as the
    *authoritative* data model for query planning once a graph exists — it
    reflects what actually loaded (labels, edge types, and the property
    vocabulary), so the planner can reference exact names rather than the
    predicted node/edge SQL model."""

    node_labels: list[str] = Field(default_factory=list)
    edge_labels: list[str] = Field(default_factory=list)
    node_properties: list[str] = Field(default_factory=list)
    edge_properties: list[str] = Field(default_factory=list)

    @property
    def is_empty(self) -> bool:
        return not (self.node_labels or self.edge_labels)


class QueryPlanResult(BaseModel):
    # A short plain-language summary of what these openCypher queries help the
    # user explore or analyze — surfaced to the user alongside the queries.
    description: Optional[str] = None
    graph_queries: list[CypherQuery] = Field(default_factory=list)


class ImportDesignResult(SqlMappingResult):
    """The Import Designer's single output: node/edge SQL (inherited, with the
    model ``description``) plus the openCypher queries to explore the result."""

    # Plain-language summary of what the graph queries help the user explore.
    graph_description: Optional[str] = None
    graph_queries: list[CypherQuery] = Field(default_factory=list)


# --- Import proposal (merged generate_import output) ----------------------


class FieldProposal(BaseModel):
    """Fields the assistant proposes for the Import form.

    Only the fields an agent actually produced are set, so a follow-up turn can
    update just the graph queries without clobbering the SQL.
    """

    catalog: Optional[str] = None
    database: Optional[str] = None
    bucket: Optional[str] = None
    graph_name: Optional[str] = None
    node_queries: Optional[list[SqlQuery]] = None
    edge_queries: Optional[list[SqlQuery]] = None
    graph_queries: Optional[list[CypherQuery]] = None


# --- Navigation (jump buttons) --------------------------------------------


JumpKind = Literal["new-import", "new-project", "open-projections"]


class JumpAction(BaseModel):
    """A cross-page navigation the client executes via ``runJump``.

    ``project_id`` is used by ``new-import`` (optional) and ``open-projections``;
    ``new-project`` ignores it.
    """

    kind: JumpKind
    label: str
    project_id: Optional[str] = None


# --- Page actions (action buttons) ----------------------------------------


class ChatAction(BaseModel):
    """A page/graph action the client executes via ``runChatAction``.

     ``action_key``/``enabled`` apply to ``page-action``; ``graph_id``/
     ``graph_action`` apply to ``graph-action``; ``query`` applies to
     ``run-query`` (an openCypher statement the client runs against the page's
     graph). Constrained to keys/targets present in the request's page context
    .
    """

    kind: Literal["page-action", "graph-action", "run-query"]
    page: str
    label: str
    action_key: Optional[str] = None
    enabled: Optional[bool] = None
    destructive: Optional[bool] = None
    graph_id: Optional[str] = None
    graph_action: Optional[str] = None
    query: Optional[str] = None


# --- Page context (agent input) -------------------------------------------


class PageContextAction(BaseModel):
    key: str
    label: str
    enabled: bool = True


class PageContextGraphTarget(BaseModel):
    id: str
    name: str
    actions: list[str] = Field(default_factory=list)


class PageContext(BaseModel):
    """Snapshot of the active PageBridge sent with each turn.

    The navigate and suggest_page_actions tools may reference only the keys/targets
    present here — the assistant never invents an action a page didn't register.
    """

    page: str
    project_id: Optional[str] = None
    # The Import page's currently-selected Athena catalog/database, so the
    # supervisor can call generate_import without asking the user to re-state
    # what the form already shows. None on pages that have no such selection.
    catalog: Optional[str] = None
    database: Optional[str] = None
    # The Import form's current S3 staging bucket. Needed to validate node/edge
    # SQL (Athena writes LIMIT 0 results here); when empty, SQL validation is
    # refused rather than run against an unknown location.
    s3_staging_bucket: Optional[str] = None
    # Import-page state so the supervisor knows a projection/graph already
    # exists and need not be regenerated: the loaded projection id, its import
    # status (draft / executing / complete / failed), the created graph id, and
    # the node/edge queries that define the current graph model. All None/empty
    # on a fresh form or a page that carries no projection.
    projection_id: Optional[str] = None
    graph_status: Optional[str] = None
    graph_id: Optional[str] = None
    node_queries: list[SqlQuery] = Field(default_factory=list)
    edge_queries: list[SqlQuery] = Field(default_factory=list)
    # The openCypher Graph Queries currently on the page (Details page), and
    # whether the page can run them. When ``can_run_queries`` is True the
    # supervisor may attach run-query ChatActions so the user can execute a
    # proposed query inline from the chat.
    graph_queries: list[CypherQuery] = Field(default_factory=list)
    can_run_queries: bool = False
    actions: list[PageContextAction] = Field(default_factory=list)
    graph_targets: list[PageContextGraphTarget] = Field(default_factory=list)

    @property
    def graph_available(self) -> bool:
        """True when an imported graph is ready to query — the import finished
        or a graph id has been recorded."""
        return self.graph_status == "complete" or bool(self.graph_id)


# --- Assembled reply ------------------------------------------------------


class AssistantReply(BaseModel):
    """What ``POST /assistant/message`` returns; maps 1:1 onto the client's
    ``ChatMessage``."""

    text: str
    proposal: Optional[FieldProposal] = None
    jumps: list[JumpAction] = Field(default_factory=list)
    actions: list[ChatAction] = Field(default_factory=list)
    # Set instead of a proposal when an agent needs to ask before proceeding.
    question: Optional[str] = None
