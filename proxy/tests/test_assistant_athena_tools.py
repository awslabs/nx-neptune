# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Assistant Athena reads: metadata reads, bucket and SQL
checks, and the shared query-execution helper."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from nx_neptune_proxy.assistant.aws.athena import (
    list_buckets,
    list_catalogs,
    validate_bucket,
    validate_sql_queries,
)
from nx_neptune_proxy.services.athena_query import AthenaQueryError, execute_query_rows

TOOLS = "nx_neptune_proxy.assistant.aws.athena"
QUERY = "nx_neptune_proxy.services.athena_query"


# --- metadata tools (no query cost) --------------------------------------


@patch(f"{TOOLS}.agent_s3_client")
@patch(f"{TOOLS}.get_settings")
def test_list_buckets_region_filtered(mock_settings, mock_s3):
    mock_settings.return_value = SimpleNamespace(region="us-west-1")
    client = MagicMock()
    client.list_buckets.return_value = {"Buckets": [{"Name": "b1"}, {"Name": "b2"}]}
    mock_s3.return_value = client

    assert list_buckets() == ["b1", "b2"]
    client.list_buckets.assert_called_once_with(BucketRegion="us-west-1")


@patch(f"{TOOLS}.agent_s3_client")
@patch(f"{TOOLS}.get_settings")
def test_list_buckets_empty_without_region(mock_settings, mock_s3):
    mock_settings.return_value = SimpleNamespace(region="")
    assert list_buckets() == []
    mock_s3.assert_not_called()  # no client built, no S3 call when no region


@patch("nx_neptune.validators.check_bucket_versioning")
@patch("nx_neptune.validators.check_bucket_region")
@patch("nx_neptune.validators.check_bucket_exists")
@patch(f"{TOOLS}.get_settings")
def test_validate_bucket_runs_both_checks_with_region(
    mock_settings, mock_exists, mock_region, mock_versioning
):
    mock_settings.return_value = SimpleNamespace(region="us-west-1")
    mock_exists.return_value = SimpleNamespace(
        to_dict=lambda: {"check": "exists", "passed": True, "message": "ok"}
    )
    mock_region.return_value = SimpleNamespace(
        to_dict=lambda: {"check": "region", "passed": True, "message": "in region"}
    )
    mock_versioning.return_value = SimpleNamespace(
        to_dict=lambda: {"check": "versioning", "passed": True, "message": "enabled"}
    )

    result = validate_bucket("my-bucket")

    # Mirrors the projection /validate button: exists, region, versioning.
    assert [c["check"] for c in result] == ["exists", "region", "versioning"]
    assert all(c["passed"] for c in result)
    mock_exists.assert_called_once_with("my-bucket")
    mock_region.assert_called_once_with("my-bucket", "us-west-1")
    mock_versioning.assert_called_once_with("my-bucket")


@patch("nx_neptune.validators.check_bucket_versioning")
@patch("nx_neptune.validators.check_bucket_region")
@patch("nx_neptune.validators.check_bucket_exists")
@patch(f"{TOOLS}.get_settings")
def test_validate_bucket_skips_region_check_when_no_region(
    mock_settings, mock_exists, mock_region, mock_versioning
):
    mock_settings.return_value = SimpleNamespace(region="")
    mock_exists.return_value = SimpleNamespace(
        to_dict=lambda: {"check": "exists", "passed": True, "message": "ok"}
    )
    mock_versioning.return_value = SimpleNamespace(
        to_dict=lambda: {"check": "versioning", "passed": True, "message": "enabled"}
    )

    result = validate_bucket("my-bucket")

    # Region check is skipped without a region, but versioning still runs
    # (matching the button, which always checks staging-bucket versioning).
    assert [c["check"] for c in result] == ["exists", "versioning"]
    mock_region.assert_not_called()
    mock_versioning.assert_called_once_with("my-bucket")


@patch("nx_neptune.validators.check_athena_query")
def test_validate_sql_queries_checks_each_query_with_its_type(mock_check):
    mock_check.side_effect = [
        SimpleNamespace(passed=True, message="node ok"),
        SimpleNamespace(passed=False, message="missing ~from/~to"),
    ]
    labeled = [
        ("node query 1", "SELECT 1", "node"),
        ("edge query 1", "SELECT 2", "edge"),
    ]

    result = validate_sql_queries(
        labeled, "AwsDataCatalog", "tpch", "s3://staging"
    )

    assert result == [
        {"check": "node query 1", "passed": True, "message": "node ok"},
        {"check": "edge query 1", "passed": False, "message": "missing ~from/~to"},
    ]
    # Each query is checked against the given bucket/catalog/db with its type.
    assert mock_check.call_count == 2
    mock_check.assert_any_call(
        sql_query="SELECT 1",
        database="tpch",
        output_location="s3://staging",
        catalog="AwsDataCatalog",
        query_type="node",
    )
    mock_check.assert_any_call(
        sql_query="SELECT 2",
        database="tpch",
        output_location="s3://staging",
        catalog="AwsDataCatalog",
        query_type="edge",
    )


def test_validate_sql_queries_empty_list_runs_no_checks():
    with patch("nx_neptune.validators.check_athena_query") as mock_check:
        assert validate_sql_queries([], "AwsDataCatalog", "tpch", "s3://staging") == []
        mock_check.assert_not_called()


@patch(f"{TOOLS}.agent_athena_client")
def test_list_catalogs_paginates_and_maps(mock_client):
    athena = MagicMock()
    athena.list_data_catalogs.side_effect = [
        {
            "DataCatalogsSummary": [{"CatalogName": "AwsDataCatalog", "Type": "GLUE"}],
            "NextToken": "t",
        },
        {"DataCatalogsSummary": [{"CatalogName": "fed", "Type": "FEDERATED"}]},
    ]
    mock_client.return_value = athena

    assert list_catalogs() == [
        {"name": "AwsDataCatalog", "type": "GLUE"},
        {"name": "fed", "type": "FEDERATED"},
    ]
    athena.list_data_catalogs.assert_called_with(NextToken="t")


@patch(f"{TOOLS}.agent_athena_client")
def test_list_catalogs_type_optional(mock_client):
    athena = MagicMock()
    athena.list_data_catalogs.return_value = {
        "DataCatalogsSummary": [{"CatalogName": "only-name"}]
    }
    mock_client.return_value = athena

    assert list_catalogs() == [{"name": "only-name", "type": None}]


# --- shared execute_query_rows helper ------------------------------------


@pytest.mark.asyncio
@patch(f"{QUERY}.get_athena_query_results", return_value=[["c1"], ["v1"]])
@patch(f"{QUERY}.get_query_state", return_value="SUCCEEDED")
@patch(f"{QUERY}.wait_until_all_complete", new_callable=AsyncMock)
@patch(f"{QUERY}._execute_athena_query", return_value="exec-1")
async def test_execute_query_rows_success_wraps_limit(
    mock_exec, mock_wait, mock_state, mock_results
):
    client = MagicMock()
    out = await execute_query_rows(
        client, "SELECT * FROM t", "s3://b", catalog="c", database="d", limit=10
    )
    assert out == {"columns": ["c1"], "rows": [["v1"]]}
    # LIMIT applied to the statement handed to Athena
    assert mock_exec.call_args.args[1] == "SELECT * FROM t LIMIT 10"


@pytest.mark.asyncio
@patch(f"{QUERY}.get_query_failure_reason", return_value="boom")
@patch(f"{QUERY}.get_query_state", return_value="FAILED")
@patch(f"{QUERY}.wait_until_all_complete", new_callable=AsyncMock)
@patch(f"{QUERY}._execute_athena_query", return_value="exec-1")
async def test_execute_query_rows_raises_on_failed_state(
    mock_exec, mock_wait, mock_state, mock_reason
):
    with pytest.raises(AthenaQueryError, match="boom"):
        await execute_query_rows(
            MagicMock(), "SELECT 1", "s3://b", catalog="c", database="d"
        )


@pytest.mark.asyncio
@patch(f"{QUERY}.get_athena_query_results", return_value=[["c1"]])
@patch(f"{QUERY}.get_query_state", return_value="SUCCEEDED")
@patch(f"{QUERY}.wait_until_all_complete", new_callable=AsyncMock)
@patch(f"{QUERY}._execute_athena_query", return_value="exec-1")
async def test_execute_query_rows_no_limit_runs_verbatim(
    mock_exec, mock_wait, mock_state, mock_results
):
    await execute_query_rows(
        MagicMock(), "SELECT 1", "s3://b", catalog="c", database="d"
    )
    assert mock_exec.call_args.args[1] == "SELECT 1"  # unmodified, no LIMIT
