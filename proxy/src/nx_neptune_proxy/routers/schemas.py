# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field

# --- graph_name validation ---

# Neptune Analytics graph names in this tool are formed as `{prefix}{graph_name}`.
# Constrain the user-supplied portion so it cannot be empty/short and collide with
# the managed prefix (which previously allowed adopting/resetting an unrelated
# graph). First character must be alphanumeric; remaining may include
# hyphen/underscore. Upper- and lower-case are both allowed.
GRAPH_NAME_MIN_LENGTH = 3
GRAPH_NAME_MAX_LENGTH = 63
GRAPH_NAME_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_-]{2,62}$"

# Neptune Analytics VectorSearchConfiguration.dimension range.
VECTOR_DIMENSION_MIN = 1
VECTOR_DIMENSION_MAX = 65536


# --- Metadata responses ---


class DatabasesResponse(BaseModel):
    databases: list[str]


class TablesResponse(BaseModel):
    tables: list[str]


class Column(BaseModel):
    name: str
    type: str


class ColumnsResponse(BaseModel):
    columns: list[Column]


class BucketsResponse(BaseModel):
    buckets: list[str]


class Catalog(BaseModel):
    name: str
    status: str


class CatalogsResponse(BaseModel):
    catalogs: list[Catalog]


class NeptuneAnalyticsGraph(BaseModel):
    id: str
    name: str
    status: str
    graph_type: str


class NeptuneAnalyticsGraphsResponse(BaseModel):
    graphs: list[NeptuneAnalyticsGraph]


# --- Projection ---


class ProjectionCreate(BaseModel):
    catalog: str = "AwsDataCatalog"
    database: Optional[str] = None
    property_graph: Optional[str] = None
    graph_name: Optional[str] = Field(
        default=None,
        min_length=GRAPH_NAME_MIN_LENGTH,
        max_length=GRAPH_NAME_MAX_LENGTH,
        pattern=GRAPH_NAME_PATTERN,
    )
    graph_memory_gb: int = 16
    vector_dimension: Optional[int] = Field(
        default=None,
        ge=VECTOR_DIMENSION_MIN,
        le=VECTOR_DIMENSION_MAX,
        description="Embedding dimension for vector search. Omit or null for a graph without vector search.",
    )
    s3_staging_bucket: Optional[str] = None
    project_id: str


class ProjectionUpdate(BaseModel):
    catalog: Optional[str] = None
    database: Optional[str] = None
    property_graph: Optional[str] = None
    graph_name: Optional[str] = Field(
        default=None,
        min_length=GRAPH_NAME_MIN_LENGTH,
        max_length=GRAPH_NAME_MAX_LENGTH,
        pattern=GRAPH_NAME_PATTERN,
    )
    graph_memory_gb: Optional[int] = None
    vector_dimension: Optional[int] = Field(
        default=None,
        ge=VECTOR_DIMENSION_MIN,
        le=VECTOR_DIMENSION_MAX,
        description="Embedding dimension for vector search. Omit or null for a graph without vector search.",
    )
    s3_staging_bucket: Optional[str] = None


class CheckResult(BaseModel):
    check: str
    passed: bool
    message: Optional[str] = None


class ValidateResponse(BaseModel):
    valid: bool
    checks: list[CheckResult]


class TranslateRequest(BaseModel):
    """Optional DDL to translate. If omitted, the projection's saved
    property_graph is used."""

    property_graph: Optional[str] = None


class TranslateResponse(BaseModel):
    node_queries: list[str] = []
    edge_queries: list[str] = []
    error: Optional[str] = None


class PreviewQueryResult(BaseModel):
    columns: list[str]
    rows: list[list[str]]


class PreviewResponse(BaseModel):
    error: Optional[str] = None
    results: list[PreviewQueryResult]


class RunQueryPayload(BaseModel):
    """openCypher queries to run against the projection's graph, in sequence."""

    queries: list[str]


class RunQueryResponse(BaseModel):
    error: Optional[str] = None
    # One entry per query executed (the Neptune Analytics `results` array).
    results: list = Field(default_factory=list)


class ExplainQueryResult(BaseModel):
    """Syntax-validation outcome for a single openCypher query."""

    valid: bool
    error: Optional[str] = None


class ExplainQueryResponse(BaseModel):
    # One entry per non-blank query, in order. Every query is checked
    # independently (validation does not stop at the first invalid query).
    results: list[ExplainQueryResult] = Field(default_factory=list)


class ProjectionStatus(BaseModel):
    id: str
    status: str
    step: Optional[str] = None
    step_label: Optional[str] = None
    progress: float = 0
    error: Optional[str] = None
    graph_endpoint: Optional[str] = None


class ProjectionResponse(BaseModel):
    id: str
    status: str
    catalog: str
    database: Optional[str] = None
    property_graph: Optional[str] = None
    graph_name: Optional[str] = None
    graph_id: Optional[str] = None
    graph_endpoint: Optional[str] = None
    graph_memory_gb: int
    vector_dimension: Optional[int] = None
    s3_staging_bucket: Optional[str] = None
    project_id: Optional[str] = None
    step: Optional[str] = None
    step_label: Optional[str] = None
    progress: float = 0
    error: Optional[str] = None
    created_at: datetime


# --- Project import/export ---


class ProjectionExport(BaseModel):
    """Projection config fields only — no runtime state."""

    catalog: str = Field("AwsDataCatalog", description="Athena catalog name")
    database: Optional[str] = Field(None, description="Athena database name")
    node_query: Optional[str] = Field(
        None,
        description="SQL query that produces nodes (must include ~id and ~label columns)",
    )
    edge_query: Optional[str] = Field(
        None,
        description="SQL query that produces edges (must include ~from, ~to, and ~label columns)",
    )
    graph_name: Optional[str] = Field(
        None,
        min_length=GRAPH_NAME_MIN_LENGTH,
        max_length=GRAPH_NAME_MAX_LENGTH,
        pattern=GRAPH_NAME_PATTERN,
        description="Neptune Analytics graph name suffix (prefix is added automatically)",
    )
    graph_memory_gb: int = Field(16, description="Graph memory allocation in GB")
    vector_dimension: Optional[int] = Field(
        default=None,
        ge=VECTOR_DIMENSION_MIN,
        le=VECTOR_DIMENSION_MAX,
        description="Embedding dimension for vector search. Omit or null for a graph without vector search.",
    )
    s3_staging_bucket: Optional[str] = Field(
        None,
        description="S3 bucket path for staging Athena results (e.g. s3://bucket/prefix)",
    )
    node_queries: list[str] = Field(
        default_factory=list, description="Node SQL queries"
    )
    edge_queries: list[str] = Field(
        default_factory=list, description="Edge SQL queries"
    )
    graph_queries: list[str] = Field(
        default_factory=list, description="Post-import openCypher graph queries"
    )

    model_config = {"extra": "forbid"}

    @classmethod
    def from_projection(
        cls,
        pr,
        node_queries: Optional[list[str]] = None,
        edge_queries: Optional[list[str]] = None,
        graph_queries: Optional[list[str]] = None,
    ) -> "ProjectionExport":
        """Create from a Projection dataclass instance.

        Stored values are exported as is, without validation, so projections
        saved before the current graph_name rules still export.
        """
        return cls.model_construct(
            catalog=pr.catalog,
            database=pr.database,
            graph_name=pr.graph_name,
            graph_memory_gb=pr.graph_memory_gb,
            vector_dimension=pr.vector_dimension,
            s3_staging_bucket=pr.s3_staging_bucket,
            node_queries=node_queries or [],
            edge_queries=edge_queries or [],
            graph_queries=graph_queries or [],
        )


class ProjectExportPayload(BaseModel):
    """Top-level export format for a single project."""

    version: str = "1.0"
    project: dict
    projections: list[ProjectionExport] = []

    model_config = {"extra": "forbid"}

    @classmethod
    def from_project(
        cls, project, projections: list, queries_by_projection: Optional[dict] = None
    ) -> "ProjectExportPayload":
        """Build export payload from a project and its projections.

        Args:
            queries_by_projection: dict mapping projection_id to
                (node_queries, edge_queries, graph_queries) tuple of query strings.
        """
        qmap = queries_by_projection or {}
        return cls(
            project={"name": project.name},
            projections=[
                ProjectionExport.from_projection(
                    pr,
                    node_queries=qmap.get(pr.id, ([], [], []))[0],
                    edge_queries=qmap.get(pr.id, ([], [], []))[1],
                    graph_queries=qmap.get(pr.id, ([], [], []))[2],
                )
                for pr in projections
            ],
        )


# --- Multi-Query ---


class NodeQueryInput(BaseModel):
    id: Optional[str] = None
    sql: str = ""


class EdgeQueryInput(BaseModel):
    id: Optional[str] = None
    sql: str = ""


class GraphQueryInput(BaseModel):
    id: Optional[str] = None
    cypher: str = ""


class NodeQueryResponse(BaseModel):
    id: str
    sql: str
    position: int


class EdgeQueryResponse(BaseModel):
    id: str
    sql: str
    position: int


class GraphQueryResponse(BaseModel):
    id: str
    cypher: str
    position: int


class QueriesPayload(BaseModel):
    node_queries: list[NodeQueryInput] = []
    edge_queries: list[EdgeQueryInput] = []
    # Post-import openCypher graph queries (text only; results are not persisted).
    # None means "leave the stored graph queries unchanged" so a node/edge-only
    # save doesn't wipe them; [] explicitly clears them.
    graph_queries: Optional[list[GraphQueryInput]] = None


class QueriesResponse(BaseModel):
    node_queries: list[NodeQueryResponse]
    edge_queries: list[EdgeQueryResponse]
    graph_queries: list[GraphQueryResponse]


class GraphQueriesPayload(BaseModel):
    """Graph-query-only save (Details page), leaving node/edge queries intact."""

    graph_queries: list[GraphQueryInput] = []


class GraphQueriesResponse(BaseModel):
    graph_queries: list[GraphQueryResponse]
