# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError
from httpx import ASGITransport, AsyncClient

from nx_neptune_proxy.app import app
from nx_neptune_proxy.auth import get_token
from nx_neptune_proxy.routers import metadata as metadata_router


@pytest.fixture(autouse=True)
def _clear_metadata_list_caches():
    """Reset per-endpoint dropdown caches so cached results don't leak between tests."""
    for cache in (
        metadata_router._databases_cache,
        metadata_router._tables_cache,
        metadata_router._buckets_cache,
    ):
        cache.clear()
    yield
    for cache in (
        metadata_router._databases_cache,
        metadata_router._tables_cache,
        metadata_router._buckets_cache,
    ):
        cache.clear()


@pytest.fixture
def client():
    transport = ASGITransport(app=app)
    return AsyncClient(
        transport=transport,
        base_url="http://localhost",
        headers={
            "X-Requested-With": "nx-neptune",
            "Authorization": f"Bearer {get_token()}",
        },
    )


# --- Athena databases ---
@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_catalogs(mock_cf, client):
    mock_athena = MagicMock()
    mock_athena.list_data_catalogs.return_value = {
        "DataCatalogsSummary": [
            {"CatalogName": "AwsDataCatalog", "Status": "CREATE_COMPLETE"},
            {"CatalogName": "MyCatalog", "Status": "CREATE_COMPLETE"},
        ]
    }
    mock_cf.return_value.athena.return_value = mock_athena

    resp = await client.get("/api/v0/metadata/athena/catalogs")
    assert resp.status_code == 200
    assert resp.json() == {
        "catalogs": [
            {"name": "AwsDataCatalog", "status": "CREATE_COMPLETE"},
            {"name": "MyCatalog", "status": "CREATE_COMPLETE"},
        ]
    }


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_catalogs_includes_glue_federated(mock_cf, client):
    mock_athena = MagicMock()
    mock_athena.list_data_catalogs.return_value = {
        "DataCatalogsSummary": [
            {"CatalogName": "AwsDataCatalog", "Status": "CREATE_COMPLETE"},
            {"CatalogName": "dup", "Status": "CREATE_COMPLETE"},
        ]
    }
    mock_glue = MagicMock()
    mock_glue.get_catalogs.return_value = {
        "CatalogList": [
            {"Name": "starrocks", "FederatedCatalog": {"ConnectionType": "MYSQL"}},
            {"Name": "dup", "FederatedCatalog": {"ConnectionType": "MYSQL"}},
            {"Name": "plain"},
        ]
    }
    mock_cf.return_value.athena.return_value = mock_athena
    mock_cf.return_value.glue.return_value = mock_glue

    resp = await client.get("/api/v0/metadata/athena/catalogs")
    assert resp.status_code == 200
    names = [c["name"] for c in resp.json()["catalogs"]]
    assert names == ["AwsDataCatalog", "dup", "starrocks"]


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_catalogs_glue_failure_falls_back(mock_cf, client):
    mock_athena = MagicMock()
    mock_athena.list_data_catalogs.return_value = {
        "DataCatalogsSummary": [{"CatalogName": "AwsDataCatalog"}]
    }
    mock_cf.return_value.athena.return_value = mock_athena
    mock_cf.return_value.glue.return_value.get_catalogs.side_effect = ClientError(
        {"Error": {"Code": "AccessDeniedException", "Message": "denied"}},
        "GetCatalogs",
    )

    resp = await client.get("/api/v0/metadata/athena/catalogs")
    assert resp.status_code == 200
    assert [c["name"] for c in resp.json()["catalogs"]] == ["AwsDataCatalog"]


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_catalogs_glue_other_error_raises(mock_cf, client):
    mock_athena = MagicMock()
    mock_athena.list_data_catalogs.return_value = {
        "DataCatalogsSummary": [{"CatalogName": "AwsDataCatalog"}]
    }
    mock_cf.return_value.athena.return_value = mock_athena
    mock_cf.return_value.glue.return_value.get_catalogs.side_effect = ClientError(
        {"Error": {"Code": "ThrottlingException", "Message": "slow down"}},
        "GetCatalogs",
    )

    resp = await client.get("/api/v0/metadata/athena/catalogs")
    assert resp.status_code != 200


@pytest.mark.asyncio
async def test_config_memory_sizes(client):
    resp = await client.get("/api/v0/metadata/config")
    assert resp.status_code == 200
    body = resp.json()
    sizes = body["memory_sizes"]
    # Smallest-first full list; session sizes are a subset.
    assert sizes == sorted(sizes)
    assert sizes == [4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096]
    assert set(body["session_memory_sizes"]).issubset(set(sizes))
    assert set(body["session_memory_sizes"]) == {4, 8}


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_databases(mock_cf, client):
    mock_athena = MagicMock()
    mock_athena.list_databases.return_value = {
        "DatabaseList": [{"Name": "db1"}, {"Name": "db2"}]
    }
    mock_cf.return_value.athena.return_value = mock_athena

    resp = await client.get("/api/v0/metadata/athena/databases")
    assert resp.status_code == 200
    assert resp.json() == {"databases": ["db1", "db2"]}


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_databases_pagination(mock_cf, client):
    mock_athena = MagicMock()
    mock_athena.list_databases.side_effect = [
        {"DatabaseList": [{"Name": "db1"}], "NextToken": "tok1"},
        {"DatabaseList": [{"Name": "db2"}]},
    ]
    mock_cf.return_value.athena.return_value = mock_athena

    resp = await client.get("/api/v0/metadata/athena/databases")
    assert resp.status_code == 200
    assert resp.json() == {"databases": ["db1", "db2"]}


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_databases_custom_catalog(mock_cf, client):
    mock_athena = MagicMock()
    mock_athena.list_databases.return_value = {"DatabaseList": [{"Name": "x"}]}
    mock_cf.return_value.athena.return_value = mock_athena

    resp = await client.get("/api/v0/metadata/athena/databases?catalog=MyCatalog")
    assert resp.status_code == 200
    mock_athena.list_databases.assert_called_with(CatalogName="MyCatalog")


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_databases_access_denied(mock_cf, client):
    mock_athena = MagicMock()
    mock_athena.list_databases.side_effect = ClientError(
        {"Error": {"Code": "AccessDeniedException", "Message": "No access"}},
        "ListDatabases",
    )
    mock_cf.return_value.athena.return_value = mock_athena

    resp = await client.get("/api/v0/metadata/athena/databases")
    assert resp.status_code == 403
    assert resp.json()["error"] == "AccessDeniedException"


# --- Athena tables ---


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_tables(mock_cf, client):
    mock_athena = MagicMock()
    mock_athena.list_table_metadata.return_value = {
        "TableMetadataList": [{"Name": "t1"}, {"Name": "t2"}]
    }
    mock_cf.return_value.athena.return_value = mock_athena

    resp = await client.get("/api/v0/metadata/athena/tables?database=mydb")
    assert resp.status_code == 200
    assert resp.json() == {"tables": ["t1", "t2"]}


@pytest.mark.asyncio
async def test_list_tables_missing_database(client):
    resp = await client.get("/api/v0/metadata/athena/tables")
    assert resp.status_code == 422


# --- Athena columns ---


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_columns(mock_cf, client):
    mock_athena = MagicMock()
    mock_athena.get_table_metadata.return_value = {
        "TableMetadata": {
            "Columns": [
                {"Name": "id", "Type": "int"},
                {"Name": "name", "Type": "string"},
            ]
        }
    }
    mock_cf.return_value.athena.return_value = mock_athena

    resp = await client.get(
        "/api/v0/metadata/athena/columns?database=mydb&table=mytable"
    )
    assert resp.status_code == 200
    assert resp.json() == {
        "columns": [{"name": "id", "type": "int"}, {"name": "name", "type": "string"}]
    }


@pytest.mark.asyncio
async def test_list_columns_missing_params(client):
    resp = await client.get("/api/v0/metadata/athena/columns?database=mydb")
    assert resp.status_code == 422


# --- S3 buckets ---


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.get_settings")
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_s3_buckets(mock_cf, mock_get_settings, client):
    mock_s3 = MagicMock()
    mock_s3.list_buckets.return_value = {
        "Buckets": [{"Name": "bucket1"}, {"Name": "bucket2"}]
    }
    mock_cf.return_value.s3.return_value = mock_s3
    mock_get_settings.return_value.region = "us-west-2"

    resp = await client.get("/api/v0/metadata/s3/buckets")
    assert resp.status_code == 200
    assert resp.json() == {"buckets": ["bucket1", "bucket2"]}
    mock_s3.list_buckets.assert_called_with(BucketRegion="us-west-2")


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.get_settings")
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_s3_buckets_no_region(mock_cf, mock_get_settings, client):
    mock_get_settings.return_value.region = ""

    resp = await client.get("/api/v0/metadata/s3/buckets")
    assert resp.status_code == 400
    assert "region is not configured" in resp.json()["message"]


# --- Neptune graphs ---


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_neptune_graphs(mock_cf, client):
    mock_neptune = MagicMock()
    mock_neptune.list_graphs.return_value = {
        "graphs": [
            {"id": "g-123", "name": "nxp-my-graph", "status": "AVAILABLE"},
            {
                "id": "g-789",
                "name": "nxp-tiny-graph",
                "status": "AVAILABLE",
                "computeConfiguration": {"graphSession": {"minMemory": 8}},
            },
            {
                "id": "g-321",
                "name": "nxp-big-graph",
                "status": "AVAILABLE",
                "computeConfiguration": {"provisionedGraph": {"memory": 16}},
            },
            {"id": "g-456", "name": "other", "status": "CREATING"},
        ]
    }
    mock_cf.return_value.neptune.return_value = mock_neptune

    resp = await client.get("/api/v0/metadata/neptune/graph-analytics")
    assert resp.status_code == 200
    # graph_type comes from the list response itself, so no per-graph call is made
    assert resp.json() == {
        "graphs": [
            {
                "id": "g-123",
                "name": "nxp-my-graph",
                "status": "AVAILABLE",
                "graph_type": "unknown",
            },
            {
                "id": "g-789",
                "name": "nxp-tiny-graph",
                "status": "AVAILABLE",
                "graph_type": "session",
            },
            {
                "id": "g-321",
                "name": "nxp-big-graph",
                "status": "AVAILABLE",
                "graph_type": "provisioned",
            },
        ]
    }
    mock_neptune.get_graph.assert_not_called()
    mock_neptune.get_graph_summary.assert_not_called()


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_list_neptune_graphs_empty(mock_cf, client):
    mock_neptune = MagicMock()
    mock_neptune.list_graphs.return_value = {"graphs": []}
    mock_cf.return_value.neptune.return_value = mock_neptune

    resp = await client.get("/api/v0/metadata/neptune/graph-analytics")
    assert resp.status_code == 200
    assert resp.json() == {"graphs": []}


# --- Error handler tests ---


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_unknown_aws_error_returns_502(mock_cf, client):
    mock_neptune = MagicMock()
    mock_neptune.list_graphs.side_effect = ClientError(
        {"Error": {"Code": "InternalServerError", "Message": "Something broke"}},
        "ListGraphs",
    )
    mock_cf.return_value.neptune.return_value = mock_neptune

    resp = await client.get("/api/v0/metadata/neptune/graph-analytics")
    assert resp.status_code == 502
    assert resp.json()["error"] == "InternalServerError"


# --- Delete Neptune graph ---


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_delete_neptune_graph_success(mock_cf, client):
    mock_neptune = MagicMock()
    mock_neptune.get_graph.return_value = {"name": "nxp-my-graph"}
    mock_cf.return_value.neptune.return_value = mock_neptune

    resp = await client.request(
        "DELETE", "/api/v0/metadata/neptune/graph-analytics/g-123"
    )
    assert resp.status_code == 202
    assert resp.json() == {"id": "g-123", "status": "DELETING"}
    mock_neptune.delete_graph.assert_called_once_with(
        graphIdentifier="g-123", skipSnapshot=True
    )


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_delete_neptune_graph_rejects_unmanaged(mock_cf, client):
    mock_neptune = MagicMock()
    mock_neptune.get_graph.return_value = {"name": "foreign-graph"}
    mock_cf.return_value.neptune.return_value = mock_neptune

    resp = await client.request(
        "DELETE", "/api/v0/metadata/neptune/graph-analytics/g-456"
    )
    assert resp.status_code == 403
    assert "not managed" in resp.json()["message"]
    mock_neptune.delete_graph.assert_not_called()


@pytest.mark.asyncio
@patch("nx_neptune_proxy.routers.metadata.ClientFactory")
async def test_delete_neptune_graph_not_found(mock_cf, client):
    mock_neptune = MagicMock()
    mock_neptune.get_graph.side_effect = ClientError(
        {"Error": {"Code": "ResourceNotFoundException", "Message": "Graph not found"}},
        "GetGraph",
    )
    mock_cf.return_value.neptune.return_value = mock_neptune

    resp = await client.request(
        "DELETE", "/api/v0/metadata/neptune/graph-analytics/g-999"
    )
    assert resp.status_code == 404
    assert "not found" in resp.json()["message"].lower()
