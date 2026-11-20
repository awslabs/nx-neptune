# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Exploration tools (supervisor job 1): what catalogs, databases and tables exist.

Metadata only, no query cost."""

from nx_neptune_proxy.assistant.aws import athena as _athena
from nx_neptune_proxy.assistant.aws.athena import get_schema as _get_schema
from nx_neptune_proxy.assistant.aws.athena import list_catalogs as _list_catalogs
from nx_neptune_proxy.assistant.aws.athena import list_databases as _list_databases


def make_explore_tools() -> list:
    """Tools for listing catalogs and databases and reading a schema."""

    def list_catalogs() -> str:
        """List the Athena data catalogs available to import from.

        Use this when the user asks what catalogs/data sources exist, or has
        no catalog in mind yet — so you can name real options instead of
        asking them to look it up elsewhere. Metadata only, no query cost."""
        catalogs = _list_catalogs()
        if not catalogs:
            return "No Athena catalogs are available."
        named = ", ".join(
            f'{c["name"]} ({c["type"]})' if c.get("type") else c["name"]
            for c in catalogs
        )
        return f"Available Athena catalogs: {named}."

    def list_databases(catalog: str = "AwsDataCatalog") -> str:
        """List the databases in an Athena catalog (ported from strands-demo).

        Use this first when the user has not told you which database to use,
        so you can show the options and pick the best fit for their question.
        Catalog defaults to the AWS Glue catalog; the user should not have to
        choose it. Metadata only — names, no tables or rows, no query cost."""
        names = _list_databases(catalog)
        if not names:
            return f"No databases are available in catalog {catalog}."
        shown = names[: _athena.MAX_DATABASES]
        suffix = " (truncated)" if len(names) > _athena.MAX_DATABASES else ""
        return f"Databases in {catalog}: {', '.join(shown)}{suffix}."

    def get_schema(database: str, catalog: str = "AwsDataCatalog") -> str:
        """Return the tables and columns of an Athena database (strands-demo).

        Use this before proposing any node/edge SQL so the queries reference
        real tables and columns — NEVER invent names. Metadata only (table
        names, column names, and types), never row data. Catalog defaults to
        the AWS Glue catalog."""
        schema = _get_schema(database, catalog)
        tables = schema["tables"]
        if not tables:
            return f"Database {database} has no tables."
        lines = [
            f'{t["name"]}({", ".join(c["name"] for c in t["columns"])})'
            for t in tables
        ]
        suffix = " (more tables not shown)" if schema["truncated"] else ""
        return f"Schema of {database}: " + "; ".join(lines) + suffix + "."

    return [list_catalogs, list_databases, get_schema]
