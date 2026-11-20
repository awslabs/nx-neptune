# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import logging
import os

from botocore.exceptions import ClientError
from fastapi import APIRouter, HTTPException, Query
from nx_neptune.clients.client_factory import ClientFactory
from nx_neptune.instance_management import (
    _MEMORY_SIZES,
    _SESSION_MEMORY_SIZES,
    graph_type_from_details,
)
from nx_neptune.utils.ttl_cache import TTLCache

from nx_neptune_proxy.config import get_settings
from nx_neptune_proxy.routers.schemas import (
    BucketsResponse,
    CatalogsResponse,
    ColumnsResponse,
    DatabasesResponse,
    NeptuneAnalyticsGraphsResponse,
    TablesResponse,
)
from nx_neptune_proxy.utils import paginate_aws
from nx_neptune_proxy.utils.aws_responses import (
    bucket_names,
    catalog_summaries,
    database_names,
    graph_summary,
    table_columns,
    table_names,
)
from nx_neptune_proxy.utils.aws_helper import (
    assert_managed_graph,
    get_graph_or_exception,
)

router = APIRouter(prefix="/api/v0/metadata", tags=["metadata"])

logger = logging.getLogger(__name__)

_ACCESS_DENIED_CODES = {
    "AccessDeniedException",
    "AccessDenied",
    "UnauthorizedOperation",
}


#
# Cache control
#
# Best-effort TTL cache for dropdown lists: absorbs rapid repeat calls without
# intruding on the flow. Kept short (20s) so a DB/table/bucket created outside
# the app appears quickly without needing a manual refresh. Override via
# ATHENA_LIST_TTL (0 disables).
_LIST_TTL = float(os.environ.get("ATHENA_LIST_TTL", "20"))

# Each dropdown endpoint keeps its own cache with its own key shape.
_databases_cache: "TTLCache[str, list]" = TTLCache(_LIST_TTL)  # key: catalog
_tables_cache: "TTLCache[tuple[str, str], list]" = TTLCache(
    _LIST_TTL
)  # key: (catalog, database)
_buckets_cache: "TTLCache[str, list]" = TTLCache(_LIST_TTL)  # key: region


@router.get("/config", summary="Get server configuration")
def get_config():
    """Get server-side configuration"""
    settings = get_settings()
    return {
        "region": settings.region or "",
        "graph_prefix": settings.graph_prefix,
        "session_memory_sizes": sorted(_SESSION_MEMORY_SIZES),
        "memory_sizes": sorted(_MEMORY_SIZES),
        "bedrock_model": settings.bedrock_model,
        "bedrock_region": settings.bedrock_region or "",
    }


@router.get(
    "/athena/catalogs",
    summary="List Athena data catalogs",
    response_model=CatalogsResponse,
)
def list_athena_catalogs():
    """List Athena data catalogs plus Glue federated catalogs.

    Data sources created from the current Athena console (e.g. MySQL)
    are registered as Glue federated catalogs and are not returned by
    ``athena.list_data_catalogs``.
    """
    factory = ClientFactory()
    items = paginate_aws(factory.athena().list_data_catalogs, "DataCatalogsSummary")
    catalogs = [
        {"name": c["name"], "status": c["status"]} for c in catalog_summaries(items)
    ]
    seen = {c["name"] for c in catalogs}
    try:
        glue_items = paginate_aws(factory.glue().get_catalogs, "CatalogList")
        for c in glue_items:
            name = c.get("Name")
            if c.get("FederatedCatalog") and name and name not in seen:
                seen.add(name)
                catalogs.append({"name": name, "status": "CREATE_COMPLETE"})
    except ClientError as e:
        # Missing glue:GetCatalogs permission must not break the dropdown.
        if e.response.get("Error", {}).get("Code") not in _ACCESS_DENIED_CODES:
            raise
        logger.warning("Not authorized to list Glue federated catalogs: %s", e)
    return {"catalogs": catalogs}


@router.get(
    "/athena/databases",
    summary="List Athena databases",
    response_model=DatabasesResponse,
)
def list_athena_databases(
    catalog: str = Query("AwsDataCatalog", description="Athena catalog name"),
):
    """List all databases in the specified Athena catalog"""
    cached = _databases_cache.get(catalog)
    if cached is not None:
        return {"databases": cached}
    logger.info("Fetching Athena databases for catalog=%s", catalog)
    client = ClientFactory().athena()
    items = paginate_aws(client.list_databases, "DatabaseList", CatalogName=catalog)
    databases = database_names(items)
    _databases_cache.set(catalog, databases)
    return {"databases": databases}


@router.get(
    "/athena/tables", summary="List Athena tables", response_model=TablesResponse
)
def list_athena_tables(
    database: str = Query(..., description="Database name"),
    catalog: str = Query("AwsDataCatalog", description="Athena catalog name"),
):
    """List all tables in the specified Athena database"""
    key = (catalog, database)
    cached = _tables_cache.get(key)
    if cached is not None:
        return {"tables": cached}
    logger.info(
        "Fetching Athena tables for catalog=%s database=%s",
        catalog,
        database,
    )
    client = ClientFactory().athena()
    items = paginate_aws(
        client.list_table_metadata,
        "TableMetadataList",
        CatalogName=catalog,
        DatabaseName=database,
    )
    tables = table_names(items)
    _tables_cache.set(key, tables)
    return {"tables": tables}


@router.get(
    "/athena/columns",
    summary="List Athena table columns",
    response_model=ColumnsResponse,
)
def list_athena_columns(
    database: str = Query(..., description="Database name"),
    table: str = Query(..., description="Table name"),
    catalog: str = Query("AwsDataCatalog", description="Athena catalog name"),
):
    """List columns and their types for the specified Athena table"""
    client = ClientFactory().athena()
    resp = client.get_table_metadata(
        CatalogName=catalog, DatabaseName=database, TableName=table
    )
    return {"columns": table_columns(resp)}


@router.get("/s3/buckets", summary="List S3 buckets", response_model=BucketsResponse)
def list_s3_buckets():
    """List S3 buckets in the configured region"""
    filter_region = get_settings().region
    if not filter_region:
        raise HTTPException(
            status_code=400,
            detail="AWS region is not configured, so S3 buckets cannot be "
            "listed. Set AWS_REGION (or AWS_DEFAULT_REGION) and restart the "
            "proxy.",
        )
    cached = _buckets_cache.get(filter_region)
    if cached is not None:
        return {"buckets": cached}
    logger.info("Fetching S3 buckets for region=%s", filter_region)
    client = ClientFactory().s3()
    buckets = bucket_names(client.list_buckets(BucketRegion=filter_region))
    _buckets_cache.set(filter_region, buckets)
    return {"buckets": buckets}


@router.get(
    "/neptune/graph-analytics",
    summary="List Neptune Analytics graphs",
    response_model=NeptuneAnalyticsGraphsResponse,
)
def list_neptune_graphs():
    """List Neptune Analytics graphs managed by nx-neptune"""
    client = ClientFactory().neptune()
    items = paginate_aws(client.list_graphs, "graphs")
    prefix = get_settings().graph_prefix
    filtered = [g for g in items if g.get("name", "").startswith(prefix)]
    return {
        "graphs": [
            {
                "id": g["id"],
                "name": g["name"],
                "status": g["status"],
                "graph_type": graph_type_from_details(g).value,
            }
            for g in filtered
        ]
    }


@router.delete(
    "/neptune/graph-analytics/{graph_id}",
    summary="Delete a Neptune Analytics graph",
    status_code=202,
)
def delete_neptune_graph(graph_id: str):
    """Delete a Neptune Analytics graph"""
    client = ClientFactory().neptune()
    # Verify graph exists and belongs to this tool (prefix guard)
    resp = get_graph_or_exception(client, graph_id)
    assert_managed_graph(resp.get("name"))
    client.delete_graph(graphIdentifier=graph_id, skipSnapshot=True)
    return {"id": graph_id, "status": "DELETING"}


@router.get(
    "/neptune/graph-analytics/{graph_id}/summary", summary="Get graph node/edge counts"
)
def get_graph_summary(graph_id: str):
    """Get node and edge counts for a Neptune Analytics graph"""
    client = ClientFactory().neptune()
    resp = client.get_graph_summary(graphIdentifier=graph_id, mode="BASIC")
    s = graph_summary(resp)
    return {
        "numNodes": s.get("numNodes", 0),
        "numEdges": s.get("numEdges", 0),
        "nodeLabels": s.get("nodeLabels", []),
        "edgeLabels": s.get("edgeLabels", []),
    }
