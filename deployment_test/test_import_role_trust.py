# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""!!! WARNING: THIS TEST WRITES TO A LIVE GRAPH !!!

It imports into the graph named by NETWORKX_GRAPH_ID, and the library **RESETS that
graph** first (``skipSnapshot=True``, so the data is gone). The maintainer chooses the
graph; point it at a disposable one. It also exports to a sibling prefix in the source
bucket, which it empties afterwards.

What it proves: the ``ImportRole`` a deployed stack publishes as ``ImportRoleArn`` can
complete both an S3 import and an S3 export, driven through the library's own entry
points (``import_csv_from_s3`` / ``export_csv_to_s3``) exactly as the notebook does. It
creates no IAM roles: the role under test is the shipped one, so a template that grants
too little fails here. Export is the half that was missing ``s3:DeleteObject``.

Which import-role trust forms Neptune Analytics accepts is a separate question, measured
and written up in #763; this module no longer re-runs that measurement.

Requirements:
  - NETWORKX_S3_IAM_ROLE_ARN       - the stack's ``ImportRoleArn`` output
  - NETWORKX_GRAPH_ID              - live Neptune Analytics graph, reset by the import
  - NETWORKX_S3_EXPORT_BUCKET_PATH - S3 prefix holding CSV data to import. The export
                                     writes to a SIBLING prefix
                                     (``<prefix>-trust-export-<id>/``) so it never feeds
                                     its own output back into a later import, and empties
                                     it afterwards on a best-effort basis
  - NX_TRUST_TEST_ALLOW_RESET      - must equal NETWORKX_GRAPH_ID. The gate on the reset:
                                     it names the graph whose data you accept losing
  - iam:PassRole for the role named by NETWORKX_S3_IAM_ROLE_ARN
"""

import os
import uuid

import boto3
import networkx as nx
import pytest
from botocore.exceptions import ClientError

from nx_neptune import NETWORKX_GRAPH_ID, NETWORKX_S3_IAM_ROLE_ARN, NeptuneGraph
from nx_neptune.clients.iam_client import split_s3_arn_to_bucket_and_path
from nx_neptune.instance_management import export_csv_to_s3, import_csv_from_s3

S3_BUCKET = os.environ.get("NETWORKX_S3_EXPORT_BUCKET_PATH")

# The gate on the reset. It cannot be set by the Makefile on the operator's behalf: it
# has to name the graph they are willing to lose, and it must match.
ALLOW_RESET = os.environ.get("NX_TRUST_TEST_ALLOW_RESET")
RESET_ALLOWED = bool(NETWORKX_GRAPH_ID) and ALLOW_RESET == NETWORKX_GRAPH_ID

pytestmark = pytest.mark.skipif(
    not (
        S3_BUCKET and NETWORKX_GRAPH_ID and NETWORKX_S3_IAM_ROLE_ARN and RESET_ALLOWED
    ),
    reason=(
        "Set NETWORKX_S3_IAM_ROLE_ARN to the deployed stack's ImportRoleArn, "
        "NETWORKX_S3_EXPORT_BUCKET_PATH, NETWORKX_GRAPH_ID, and "
        "NX_TRUST_TEST_ALLOW_RESET to the same graph id to run the deployed-role "
        "check. It imports into that graph, which RESETS it with skipSnapshot=True "
        "(its data is destroyed, with no snapshot), and exports from it."
    ),
)


def _export_destination(s3_path: str, run_id: str) -> str:
    """A prefix for the export that is a sibling of the import source, in the same bucket.

    It must not be *under* the import source prefix, or a re-run imports the previous
    run's exported CSVs; and it must stay inside the source bucket, which is what the
    role's grant is scoped to. So split first, then build:
      s3://bkt/export/  ->  s3://bkt/export-trust-export-<id>/
      s3://bkt/         ->  s3://bkt/trust-export-<id>/
    """
    bucket, prefix = split_s3_arn_to_bucket_and_path(s3_path)
    prefix = prefix.rstrip("/")
    leaf = f"{prefix}-trust-export-{run_id}" if prefix else f"trust-export-{run_id}"
    return f"s3://{bucket}/{leaf}/"


@pytest.fixture(scope="module")
def run_id():
    return uuid.uuid4().hex[:8]


@pytest.fixture(scope="module")
def na_graph():
    """A graph wired as the notebook wires it: the role comes from the environment."""
    graph = NeptuneGraph.from_config(graph=nx.Graph())
    assert graph.iam_client.role_arn == NETWORKX_S3_IAM_ROLE_ARN, (
        "The graph must carry the deployed ImportRole, not the caller's identity. "
        f"Got {graph.iam_client.role_arn!r}"
    )
    return graph


@pytest.fixture(scope="module")
def na_client():
    return boto3.client("neptune-graph")


@pytest.fixture(scope="module")
def exported_prefixes():
    """S3 prefixes this module exported to; emptied when the module finishes.

    Best effort: a caller without s3:DeleteObject gets a warning, not a failure.
    """
    prefixes = []
    yield prefixes
    s3 = boto3.client("s3")
    for s3_uri in prefixes:
        bucket, prefix = split_s3_arn_to_bucket_and_path(s3_uri)
        try:
            pages = s3.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix=prefix
            )
            keys = [
                {"Key": o["Key"]} for page in pages for o in page.get("Contents", [])
            ]
            for i in range(0, len(keys), 1000):
                s3.delete_objects(Bucket=bucket, Delete={"Objects": keys[i : i + 1000]})
        except ClientError as e:
            print(f"WARNING: could not clean up exported objects at {s3_uri}: {e}")


@pytest.mark.asyncio
async def test_import_through_the_deployed_role(na_graph, na_client, record_property):
    """The shipped ImportRole must complete an import into the graph."""
    task_id = await import_csv_from_s3(na_graph, S3_BUCKET)
    final = na_client.get_import_task(taskIdentifier=task_id)
    record_property("import_task", task_id)
    record_property("import_status", str(final.get("status")))

    assert final.get("status") == "SUCCEEDED", (
        "The deployed ImportRole must complete an import. Got "
        f"{final.get('status')}: {final.get('statusReason')}"
    )


@pytest.mark.asyncio
async def test_export_through_the_deployed_role(
    na_graph, na_client, exported_prefixes, run_id, record_property
):
    """And an export: a missing s3:DeleteObject shows up here, not in the import."""
    destination = _export_destination(S3_BUCKET, run_id)
    exported_prefixes.append(destination)

    task_id = await export_csv_to_s3(na_graph, destination)
    final = na_client.get_export_task(taskIdentifier=task_id)
    record_property("export_task", task_id)
    record_property("export_status", str(final.get("status")))

    assert final.get("status") == "SUCCEEDED", (
        "The deployed ImportRole must complete an export. Got "
        f"{final.get('status')}: {final.get('statusReason')}. A missing "
        "s3:DeleteObject shows up here."
    )
