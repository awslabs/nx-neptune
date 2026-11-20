# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Shape raw boto3 responses into the plain data the proxy works with.

Pure transforms: each function takes a response (or the item list collected by
``paginate_aws``) that the caller already fetched, and returns lists/dicts. They
make no AWS calls and hold no credentials, so the HTTP routers (process role)
and the assistant (its scoped role) share them while each makes its own call.
"""

from typing import Any


# --- Athena -----------------------------------------------------------------


def catalog_summaries(items: list[dict]) -> list[dict]:
    """``ListDataCatalogs`` items → ``[{"name", "type", "status"}]``.

    ``type`` (``GLUE``, ``FEDERATED``, ``LAMBDA``...) may be missing; ``status``
    defaults to ``""``."""
    return [
        {
            "name": c["CatalogName"],
            "type": c.get("Type"),
            "status": c.get("Status", ""),
        }
        for c in items
    ]


def database_names(items: list[dict]) -> list[str]:
    """``ListDatabases`` items → database names."""
    return [d["Name"] for d in items]


def table_names(items: list[dict]) -> list[str]:
    """``ListTableMetadata`` items → table names."""
    return [t["Name"] for t in items]


def metadata_columns(table_metadata: dict, limit: int | None = None) -> list[dict]:
    """One ``TableMetadata`` dict → ``[{"name", "type"}]`` for its columns.

    Partition keys are not included. ``type`` defaults to ``""`` when Athena
    omits it. ``limit`` keeps only the first ``limit`` columns."""
    columns = table_metadata.get("Columns") or []
    if limit is not None:
        columns = columns[:limit]
    return [{"name": c["Name"], "type": c.get("Type", "")} for c in columns]


def table_columns(resp: dict) -> list[dict]:
    """``GetTableMetadata`` response → ``[{"name", "type"}]``."""
    return metadata_columns(resp.get("TableMetadata") or {})


# --- S3 ---------------------------------------------------------------------


def bucket_names(resp: dict) -> list[str]:
    """``ListBuckets`` response → bucket names."""
    return [b["Name"] for b in resp.get("Buckets", [])]


# --- Neptune Analytics ------------------------------------------------------


def graph_summary(resp: dict) -> dict:
    """``GetGraphSummary`` response → its ``graphSummary`` dict (``{}`` if absent)."""
    return resp.get("graphSummary") or {}


def distinct_structure_properties(structures: list[Any], key: str) -> list[str]:
    """Union the property names across a DETAILED summary's node/edge structures.

    ``get_graph_summary(mode="DETAILED")`` groups nodes/edges into *structures*
    (one per distinct shape), each with its own property list under ``key``
    (``"nodeProperties"`` / ``"edgeProperties"``). Returns one distinct,
    order-preserving list. A property entry may be a bare name or a
    ``{"name": ...}`` dict."""
    seen: dict[str, None] = {}
    for struct in structures or []:
        for prop in struct.get(key, []) or []:
            name = prop.get("name") if isinstance(prop, dict) else prop
            if name and name not in seen:
                seen[name] = None
    return list(seen)
