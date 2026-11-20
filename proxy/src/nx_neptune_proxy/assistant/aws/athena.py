# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Athena and S3 reads for the assistant.

Metadata reads (catalogs, databases, a database's schema, buckets) through
Athena's metadata API — no query, no scan cost — plus the bucket and SQL checks
the Import page's Validate buttons run.

These take **only data args** and resolve their Athena client
internally via ``agent_athena_client()`` — no credential parameters, so there is
no path to inject or leak credentials through the agent layer. That client is
scoped to the assumed read-only role when ``BEDROCK_AGENT_ROLE_ARN`` is set, and
falls back to the proxy's process role otherwise. They are kept free of any
Strands import so the package stays importable without ``strands-agents``;
Group D wraps them as ``@tool`` when building the agent.
"""

from nx_neptune_proxy.assistant.aws.credentials import agent_athena_client, agent_s3_client
from nx_neptune_proxy.assistant.schemas import DiscoveryResult
from nx_neptune_proxy.config import get_settings
from nx_neptune_proxy.utils import paginate_aws
from nx_neptune_proxy.utils.aws_responses import (
    bucket_names,
    catalog_summaries,
    database_names,
    metadata_columns,
)

# Caps on how much schema metadata we pull into the model context. Names + types
# only (no row data), but still bounded for token budget and latency. Ported
# from the strands-demo agent tools.
MAX_TABLES = 50
MAX_COLUMNS_PER_TABLE = 200
MAX_DATABASES = 200


def list_buckets() -> list[str]:
    """Return the S3 bucket names in the configured region.

    Mirrors the import page's ``GET /metadata/s3/buckets`` endpoint: filters to
    ``settings.region`` and returns an empty list when no region is configured.
    Lets the assistant propose a real export/staging bucket for an import (the
    ``bucket`` field of a proposal) instead of asking the user to type one.
    Read-only, under the scoped agent role.
    """
    region = get_settings().region
    if not region:
        return []
    client = agent_s3_client()
    return bucket_names(client.list_buckets(BucketRegion=region))


def validate_bucket(bucket: str) -> list[dict]:
    """Validate a single S3 bucket the same way the UI's Validate button does.

    Reuses the shared ``nx_neptune.validators`` checks (no duplicated logic),
    matching the staging-bucket checks the projection ``/validate`` endpoint
    runs: ``check_bucket_exists`` (bucket exists and is accessible),
    ``check_bucket_region`` when a region is configured (bucket is in the
    expected region), and ``check_bucket_versioning`` (versioning enabled).
    Scoped to one bucket — the value the user picked — mirroring pressing
    Validate on that choice, not the whole projection.

    Returns a list of check results ``[{"check", "passed", "message"}]`` (the
    same shape the projection ``/validate`` endpoint returns), so the caller can
    report pass/fail per check.
    """
    from nx_neptune.validators import (
        check_bucket_exists,
        check_bucket_region,
        check_bucket_versioning,
    )

    results = [check_bucket_exists(bucket)]
    region = get_settings().region
    if region:
        results.append(check_bucket_region(bucket, region))
    results.append(check_bucket_versioning(bucket))
    return [r.to_dict() for r in results]


def validate_sql_queries(
    labeled_queries: list[tuple[str, str, str]],
    catalog: str,
    database: str,
    output_location: str,
) -> list[dict]:
    """Validate Athena node/edge SQL the same way the UI's Validate Query button.

    Reuses ``nx_neptune.validators.check_athena_query`` (no duplicated logic),
    which runs each query with ``LIMIT 0`` against ``output_location`` (the
    staging bucket) and checks the required output columns per query type
    (``~id`` for nodes; ``~from``/``~to`` for edges) — exactly what the
    projection ``/validate-query`` endpoint does per query.

    ``labeled_queries`` is a list of ``(label, sql, query_type)`` where
    ``query_type`` is ``"node"`` or ``"edge"``. Returns one check result per
    query ``[{"check", "passed", "message"}]`` (label as ``check``), matching
    ``validate_bucket``'s shape so the caller can report pass/fail per query.

    The caller must supply ``output_location`` — validation cannot run without a
    staging bucket, so an empty one should be refused before calling this.
    """
    from nx_neptune.validators import check_athena_query

    results = []
    for label, sql, query_type in labeled_queries:
        r = check_athena_query(
            sql_query=sql,
            database=database,
            output_location=output_location,
            catalog=catalog,
            query_type=query_type,
        )
        results.append(
            {"check": label, "passed": r.passed, "message": r.message}
        )
    return results


def list_catalogs() -> list[dict]:
    """Return the Athena data catalogs as ``[{"name", "type"}]``.

    Uses the ``ListDataCatalogs`` metadata API — no query, no scan cost. The
    ``type`` (e.g. ``GLUE``, ``FEDERATED``, ``LAMBDA``) helps the discovery
    agent pick the right catalog before it enumerates databases within one.
    """
    client = agent_athena_client()
    items = paginate_aws(
        client.list_data_catalogs,
        "DataCatalogsSummary",
    )
    return [{"name": c["name"], "type": c["type"]} for c in catalog_summaries(items)]


def list_databases(catalog: str) -> list[str]:
    """Return the database names in ``catalog`` (metadata API, no query cost)."""
    client = agent_athena_client()
    items = paginate_aws(
        client.list_databases,
        "DatabaseList",
        CatalogName=catalog,
    )
    return database_names(items)


def get_schema(database: str, catalog: str = "AwsDataCatalog") -> dict:
    """Return the schema (tables and their columns) for an Athena database.

    Ported from the strands-demo agent tools. Use this before proposing any SQL
    so the queries reference real tables and columns. Returns metadata only —
    table names, column names, and column types — never row data.

    ``list_table_metadata`` already includes ``Columns``, so this avoids a
    per-table ``get_table_metadata`` round-trip. Results are capped
    (``MAX_TABLES`` / ``MAX_COLUMNS_PER_TABLE``) to bound token budget/latency;
    ``truncated`` is ``True`` when more tables exist than shown.

    Returns::

        {
          "catalog": "...",
          "database": "...",
          "truncated": bool,
          "tables": [
            {"name": "t1", "columns": [{"name": "c", "type": "string"}, ...]},
            ...
          ]
        }
    """
    client = agent_athena_client()
    table_meta = paginate_aws(
        client.list_table_metadata,
        "TableMetadataList",
        CatalogName=catalog,
        DatabaseName=database,
    )
    truncated = len(table_meta) > MAX_TABLES
    tables: list[dict] = []
    for t in table_meta[:MAX_TABLES]:
        tables.append(
            {
                "name": t["Name"],
                "columns": metadata_columns(t, limit=MAX_COLUMNS_PER_TABLE),
            }
        )
    return {
        "catalog": catalog,
        "database": database,
        "truncated": truncated,
        "tables": tables,
    }


def discover_schema(catalog: str, database: str) -> DiscoveryResult:
    """Read a database's tables and columns from Athena metadata (no query cost,
    no LLM) as the :class:`DiscoveryResult` the import designer consumes."""
    schema = get_schema(database, catalog)
    return DiscoveryResult.model_validate({"tables": schema["tables"]})
