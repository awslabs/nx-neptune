# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Root conftest for integration tests.

Provides a session-scoped ResourceTracker that records every AWS resource
created during the run so the final teardown can verify nothing leaked.
"""

import logging

import boto3
import pytest
from botocore.exceptions import ClientError

from nx_neptune import NETWORKX_GRAPH_ID

logger = logging.getLogger(__name__)


# Parallel runs (pytest-xdist, `make integ-test`).
#
# Every test that reads or writes the one shared graph (NETWORKX_GRAPH_ID) joins the
# "shared-graph" group. With `--dist loadgroup` the whole group runs on one worker, one test
# after the other, because those tests clear and reload that graph. Tests outside the group
# create their own graphs (unique names) and can run on any worker.
#
# A test joins the group when it lives under graph_operations/ (all of those use the shared
# graph) or uses one of the fixtures below. Any other test that touches the shared graph needs
# `pytestmark = pytest.mark.xdist_group("shared-graph")`.
SHARED_GRAPH_GROUP = "shared-graph"
_SHARED_GRAPH_DIR = "graph_operations"
_SHARED_GRAPH_FIXTURES = frozenset({"neptune_graph", "seeded_graph", "air_route_graph"})


# tryfirst: xdist reads the xdist_group marks in its own early hook, so ours must run before it.
@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(items):
    for item in items:
        if item.get_closest_marker("xdist_group"):
            continue
        if (
            _SHARED_GRAPH_DIR in item.path.parts
            or _SHARED_GRAPH_FIXTURES.intersection(item.fixturenames)
        ):
            item.add_marker(pytest.mark.xdist_group(SHARED_GRAPH_GROUP))


@pytest.fixture(scope="module", autouse=True)
def _require_graph_id():
    if not NETWORKX_GRAPH_ID:
        pytest.skip("NETWORKX_GRAPH_ID not set")


class ResourceTracker:
    """Tracks AWS resources created during integration tests."""

    def __init__(self):
        self.graphs = []  # graph IDs
        self.snapshots = []  # snapshot IDs
        self.s3_buckets = []  # bucket names
        self.athena_tables = []  # (database, table) tuples

    def register_graph(self, graph_id: str):
        self.graphs.append(graph_id)

    def register_snapshot(self, snapshot_id: str):
        self.snapshots.append(snapshot_id)

    def register_bucket(self, bucket_name: str):
        self.s3_buckets.append(bucket_name)

    def register_table(self, database: str, table: str):
        self.athena_tables.append((database, table))


@pytest.fixture(scope="session")
def resource_tracker():
    """Session-scoped resource tracker available to all tiers."""
    tracker = ResourceTracker()
    yield tracker
    _cleanup_leaked_resources(tracker)


def _cleanup_leaked_resources(tracker: ResourceTracker):
    """Best-effort cleanup of any resources that tests failed to delete."""
    if tracker.graphs:
        na_client = boto3.client("neptune-graph")
        for graph_id in tracker.graphs:
            try:
                resp = na_client.get_graph(graphIdentifier=graph_id)
                status = resp.get("status", "")
                if status not in ("DELETING", "FAILED"):
                    logger.warning(f"Leaked graph {graph_id} (status={status}), deleting")
                    na_client.delete_graph(graphIdentifier=graph_id, skipSnapshot=True)
            except ClientError:
                pass  # already gone

    if tracker.snapshots:
        na_client = boto3.client("neptune-graph")
        for snapshot_id in tracker.snapshots:
            try:
                na_client.delete_graph_snapshot(snapshotIdentifier=snapshot_id)
                logger.warning(f"Leaked snapshot {snapshot_id}, deleted")
            except ClientError:
                pass

    if tracker.s3_buckets:
        s3 = boto3.resource("s3")
        for bucket_name in tracker.s3_buckets:
            try:
                bucket = s3.Bucket(bucket_name)
                bucket.objects.all().delete()
                bucket.delete()
                logger.warning(f"Leaked S3 bucket {bucket_name}, deleted")
            except ClientError:
                pass
