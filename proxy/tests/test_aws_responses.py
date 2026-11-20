# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Pure boto3-response transforms shared by the routers and the assistant."""

from nx_neptune_proxy.utils.aws_responses import (
    bucket_names,
    catalog_summaries,
    database_names,
    distinct_structure_properties,
    graph_summary,
    metadata_columns,
    table_columns,
    table_names,
)


def test_catalog_summaries_defaults_missing_type_and_status():
    items = [
        {"CatalogName": "AwsDataCatalog", "Type": "GLUE", "Status": "CREATE_COMPLETE"},
        {"CatalogName": "fed"},
    ]
    assert catalog_summaries(items) == [
        {"name": "AwsDataCatalog", "type": "GLUE", "status": "CREATE_COMPLETE"},
        {"name": "fed", "type": None, "status": ""},
    ]


def test_database_and_table_names():
    assert database_names([{"Name": "tpch"}, {"Name": "mitre"}]) == ["tpch", "mitre"]
    assert table_names([{"Name": "orders", "Columns": []}]) == ["orders"]
    assert database_names([]) == [] and table_names([]) == []


def test_metadata_columns_maps_types_and_applies_limit():
    meta = {
        "Columns": [
            {"Name": "id", "Type": "string"},
            {"Name": "n"},  # Athena may omit Type
            {"Name": "extra", "Type": "int"},
        ],
        "PartitionKeys": [{"Name": "dt", "Type": "string"}],
    }
    assert metadata_columns(meta) == [
        {"name": "id", "type": "string"},
        {"name": "n", "type": ""},
        {"name": "extra", "type": "int"},
    ]
    assert [c["name"] for c in metadata_columns(meta, limit=2)] == ["id", "n"]
    assert metadata_columns({}) == [] and metadata_columns({"Columns": None}) == []


def test_table_columns_reads_get_table_metadata_response():
    resp = {"TableMetadata": {"Columns": [{"Name": "id", "Type": "string"}]}}
    assert table_columns(resp) == [{"name": "id", "type": "string"}]
    assert table_columns({}) == []


def test_bucket_names():
    assert bucket_names({"Buckets": [{"Name": "a"}, {"Name": "b"}]}) == ["a", "b"]
    assert bucket_names({}) == []


def test_graph_summary_tolerates_missing_or_null():
    assert graph_summary({"graphSummary": {"numNodes": 3}}) == {"numNodes": 3}
    assert graph_summary({}) == {} and graph_summary({"graphSummary": None}) == {}


def test_distinct_structure_properties_unions_in_order():
    structures = [
        {"nodeProperties": ["name", {"name": "age"}]},
        {"nodeProperties": ["age", "city", None]},
        {},
    ]
    assert distinct_structure_properties(structures, "nodeProperties") == [
        "name",
        "age",
        "city",
    ]
    assert distinct_structure_properties(None, "nodeProperties") == []
