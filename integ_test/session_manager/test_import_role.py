# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The configured import role, not the caller identity, is what reaches AWS.

Every other integration test runs as the caller identity, so the role this PR
resolves is otherwise untested against real AWS. These tests assert that the
``roleArn`` recorded on the real import task is ``NETWORKX_S3_IAM_ROLE_ARN``,
for both ``import_from_csv`` (existing graph) and ``create_from_csv`` (new graph).

The role must be a *separate* minimal import role: S3 and KMS on the bucket, no
Neptune permissions. Pointing it at the caller identity makes these tests pass
while proving nothing, so they skip when the two match.

Requirements:
  - NETWORKX_S3_IAM_ROLE_ARN       - a minimal import role, trusted by
                                     neptune-graph.amazonaws.com, with S3/KMS on
                                     the bucket below and nothing else. The
                                     caller needs iam:PassRole for it, and
                                     neptune-graph:CreateGraph for create_from_csv.
  - NETWORKX_GRAPH_ID              - existing graph, imported into (not reset)
  - NETWORKX_S3_EXPORT_BUCKET_PATH - the test writes its CSVs under
                                     `<path>/integ-role-<id>/` and empties it
                                     afterwards on a best-effort basis

``create_from_csv`` creates a graph and this module deletes it again; a failed
run can leave one behind, so check for `integ-role-*` graphs if it fails.
"""

import asyncio
import logging
import os
import uuid

import boto3
import pytest

from nx_neptune import NETWORKX_GRAPH_ID, CleanupTask, SessionManager, empty_s3_bucket
from nx_neptune.clients.na_client import NeptuneAnalyticsClient
from nx_neptune.clients.client_factory import ClientFactory
from nx_neptune.clients.iam_client import split_s3_arn_to_bucket_and_path

S3_BUCKET = os.environ.get("NETWORKX_S3_EXPORT_BUCKET_PATH")
IMPORT_ROLE = os.environ.get("NETWORKX_S3_IAM_ROLE_ARN")

log = logging.getLogger(__name__)

pytestmark = pytest.mark.skipif(
    not (S3_BUCKET and IMPORT_ROLE),
    reason=(
        "Set NETWORKX_S3_IAM_ROLE_ARN to a separate minimal import role (S3/KMS "
        "only) and NETWORKX_S3_EXPORT_BUCKET_PATH to run the import-role checks"
    ),
)


@pytest.fixture(scope="module", autouse=True)
def role_is_not_the_caller():
    """These tests are vacuous if the configured role is the caller identity."""
    caller = boto3.client("sts").get_caller_identity()["Arn"]
    if IMPORT_ROLE == caller:
        pytest.skip(
            "NETWORKX_S3_IAM_ROLE_ARN is the caller identity; point it at a "
            "separate minimal import role or these tests prove nothing"
        )


@pytest.fixture(scope="module")
def na_client():
    return ClientFactory().neptune()


@pytest.fixture(scope="module")
def role_session():
    """A SessionManager that resolves its role from the environment."""
    return SessionManager(
        session_name=f"integ-role-{uuid.uuid4().hex[:8]}",
        cleanup_task=CleanupTask.NONE,
    )


VERTICES = "~id,~label,name:String\nr1,Person,Alice\nr2,Person,Bob\n"
EDGES = "~id,~from,~to,~label\nre1,r1,r2,KNOWS\n"


@pytest.fixture(scope="module")
def csv_source():
    """A small CSV dataset of this module's own, written straight to S3.

    Staged rather than exported from the shared graph: these tests assert which
    role the import ran as, so they should not also depend on a graph that can
    be queried from the caller's network.
    """
    bucket, prefix = split_s3_arn_to_bucket_and_path(S3_BUCKET)
    folder = f"{prefix.rstrip('/')}/integ-role-{uuid.uuid4().hex[:12]}".lstrip("/")
    s3 = boto3.client("s3")
    for name, body in (("vertices.csv", VERTICES), ("edges.csv", EDGES)):
        s3.put_object(Bucket=bucket, Key=f"{folder}/{name}", Body=body.encode())
    path = f"s3://{bucket}/{folder}/"
    yield path
    try:
        empty_s3_bucket(path)
    except Exception as exc:  # best effort: a leftover folder is harmless
        log.warning("Could not empty the test S3 folder (%s)", type(exc).__name__)


def _role_on_task(na_client, task_id):
    return na_client.get_import_task(taskIdentifier=task_id)["roleArn"]


def test_import_from_csv_runs_as_the_import_role(role_session, csv_source, na_client):
    """The import task Neptune records carries the configured role."""
    # Built directly: SessionManager.get_graph only sees this session's own graphs,
    # and NETWORKX_GRAPH_ID is an existing graph from outside the session.
    graph = NeptuneAnalyticsClient(NETWORKX_GRAPH_ID, na_client)

    task_id = asyncio.run(role_session.import_from_csv(graph, csv_source))

    assert _role_on_task(na_client, task_id) == IMPORT_ROLE


def test_create_from_csv_runs_as_the_import_role(role_session, csv_source, na_client):
    """So does the create-and-import task, which resolves the role separately.

    This path resolves it inside ``create_na_instance_with_s3_import`` rather
    than in ``SessionManager``, and a minimal import role has no Neptune
    permissions, so it also proves CreateGraph is checked on the caller.
    """
    graph = None
    try:
        # deletionProtection off so this test can delete what it created; the
        # library's default is on.
        graph = asyncio.run(
            role_session.create_from_csv(
                csv_source, config={"deletionProtection": False}
            )
        )
        tasks = na_client.list_import_tasks()["tasks"]
        mine = [t for t in tasks if t.get("graphId") == graph.graph_id]

        assert mine, f"No import task recorded for {graph.graph_id}"
        assert _role_on_task(na_client, mine[0]["taskId"]) == IMPORT_ROLE
    finally:
        if graph is not None:
            na_client.delete_graph(graphIdentifier=graph.graph_id, skipSnapshot=True)
