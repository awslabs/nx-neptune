# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Project deletion: every failed-deletion class keeps the reference.

J1: the failure classifier must treat a cancelled graph deletion exactly like a
timed-out one. ``asyncio.gather(return_exceptions=True)`` hands a child's
``CancelledError`` back as a result value, and it is a ``BaseException``.

J2: documenting pin of the unforced take-over of a child already ``deleting``.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from botocore.exceptions import ClientError
from httpx import ASGITransport, AsyncClient

from nx_neptune_proxy.app import app
from nx_neptune_proxy.auth import get_token
from nx_neptune_proxy.services import project_deletion
from nx_neptune_proxy.services.db import connection
from nx_neptune_proxy.services.project_deletion import delete_project
from nx_neptune_proxy.services.project_store import store as project_store
from nx_neptune_proxy.services.projection_store import store

BASE = "/api/v0/project"


@pytest.fixture
def client():
    return AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://localhost",
        headers={
            "X-Requested-With": "nx-neptune",
            "Authorization": f"Bearer {get_token()}",
        },
    )


@pytest.fixture(autouse=True)
def clean_tables():
    with connection() as conn:
        conn.execute("DELETE FROM projections")
        conn.execute("DELETE FROM projects")
    yield
    with connection() as conn:
        conn.execute("DELETE FROM projections")
        conn.execute("DELETE FROM projects")


def _child(project_id, **overrides):
    p = store.create(
        database="mydb",
        node_query="SELECT 1",
        edge_query="SELECT 1",
        graph_name="test-graph",
        s3_staging_bucket="s3://bucket/staging/",
        project_id=project_id,
    )
    return store.update(p.id, **overrides) if overrides else p


def _not_found():
    return ClientError(
        {"Error": {"Code": "ResourceNotFoundException", "Message": "gone"}},
        "GetGraph",
    )


def _neptune(delete_error=None):
    neptune = MagicMock()
    neptune.get_graph.side_effect = _not_found()
    if delete_error is not None:
        neptune.delete_graph.side_effect = delete_error
    return neptune


def _patch_job_deps(neptune):
    factory = MagicMock()
    factory.return_value.neptune.return_value = neptune
    return (
        patch(f"{project_deletion.__name__}.ClientFactory", factory),
        patch.object(project_deletion, "POLL_INTERVAL", 0),
    )


# --- J1: failure classes of a child graph deletion ---


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(TimeoutError("graph deletion timed out"), id="timeout"),
        pytest.param(asyncio.CancelledError(), id="cancelled"),
    ],
)
async def test_failed_graph_deletion_keeps_child_reference_and_project(failure):
    project = project_store.create(name="P")
    project_store.update(project.id, status="deleting")
    child = _child(project.id, graph_id="g-abc123")

    with patch.object(
        project_deletion, "_delete_graph", AsyncMock(side_effect=failure)
    ):
        await delete_project(project.id)

    kept = store.get(child.id)
    assert kept is not None
    assert (kept.status, kept.graph_id) == ("deleting", "g-abc123")
    assert project_store.get(project.id).status == "deleting"


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(TimeoutError("graph deletion timed out"), id="timeout"),
        pytest.param(asyncio.CancelledError(), id="cancelled"),
    ],
)
async def test_failed_graph_deletion_does_not_stop_sibling_cleanup(failure):
    project = project_store.create(name="P")
    project_store.update(project.id, status="deleting")
    failing = _child(project.id, graph_id="g-fail")
    healthy = _child(project.id, graph_id="g-ok")

    async def delete_graph(graph_id):
        if graph_id == "g-fail":
            raise failure

    with patch.object(project_deletion, "_delete_graph", delete_graph):
        await delete_project(project.id)

    assert store.get(failing.id).graph_id == "g-fail"
    assert store.get(healthy.id) is None
    assert project_store.get(project.id).status == "deleting"


# --- J2: unforced delete takes over a child that is already `deleting` ---
#
# `delete_project` claims with refuse = frozenset() if force else _RUNNING, so
# `deleting` is not refused on an unforced call. Refusing it would break the
# startup-resume retry (design D14), which re-runs this job for rows left
# `deleting`. A second delete_graph is therefore issued on the same graph.
#
# This test used to pin the consequence as a wedge: the Conflict answer parked
# the child and the endpoint refused `force` with 409 "Already deleting", so
# nothing over HTTP could restart the job. Both halves are fixed in this
# change, and the pin is revisited here on purpose, as it asked to be. The
# mocked-job sibling (test_delete_project_tolerates_deleting_child) cannot see
# any of this.


@pytest.mark.asyncio
async def test_unforced_delete_takes_over_deleting_child_and_completes(client):
    """A Conflict from the second delete_graph means it is already going away."""
    project = project_store.create(name="P")
    child = _child(project.id, status="deleting", graph_id="g-dbl")
    busy = ClientError(
        {"Error": {"Code": "ConflictException", "Message": "already deleting"}},
        "DeleteGraph",
    )
    neptune = _neptune(delete_error=busy)

    p1, p2 = _patch_job_deps(neptune)
    with p1, p2:
        resp = await client.delete(f"{BASE}/{project.id}")

    assert resp.status_code == 202
    neptune.delete_graph.assert_called_once_with(
        graphIdentifier="g-dbl", skipSnapshot=True
    )
    # Polled out rather than counted as a failure, so the child is purged and
    # the project finishes instead of parking in `deleting`.
    assert store.get(child.id) is None
    assert project_store.get(project.id) is None


@pytest.mark.asyncio
async def test_force_reaches_a_project_already_deleting(client):
    """The 409 used to precede the force check, leaving no HTTP route back."""
    project = project_store.create(name="P")
    project_store.update(project.id, status="deleting")
    _child(project.id, status="deleting", graph_id="g-parked")

    refused = await client.delete(f"{BASE}/{project.id}")
    assert refused.status_code == 409
    assert "force" in refused.json()["detail"]

    p1, p2 = _patch_job_deps(_neptune())
    with p1, p2:
        retry = await client.delete(f"{BASE}/{project.id}?force=true")

    assert retry.status_code == 202


@pytest.mark.asyncio
async def test_a_graph_recorded_after_the_claim_is_still_deleted():
    """A forced delete can claim a child that has no graph yet.

    That child's import then records a graph_id while this job awaits a
    sibling's delete. Purge refuses the row on its graph_id condition, the
    project falls back to `active`, and the graph bills with nobody watching.
    """
    project = project_store.create(name="P")
    project_store.update(project.id, status="deleting")
    child = _child(project.id)  # claimed with no graph recorded
    other = _child(project.id, graph_id="g-sibling")

    real_delete = project_deletion._delete_graph
    deleted = []

    async def delete(graph_id):
        deleted.append(graph_id)
        # While the sibling's delete is in flight, the child's import lands.
        if graph_id == "g-sibling":
            store.update(child.id, graph_id="g-late")
        return await real_delete(graph_id) if False else None

    with patch.object(project_deletion, "_delete_graph", AsyncMock(side_effect=delete)):
        await delete_project(project.id, force=True)

    assert "g-late" in deleted, "the late-recorded graph was left billing"
    assert store.get(child.id) is None
    assert store.get(other.id) is None
    assert project_store.get(project.id) is None


@pytest.mark.asyncio
async def test_a_failed_late_delete_keeps_the_child_and_project():
    project = project_store.create(name="P")
    project_store.update(project.id, status="deleting")
    child = _child(project.id)
    _child(project.id, graph_id="g-sibling")

    async def delete(graph_id):
        if graph_id == "g-sibling":
            store.update(child.id, graph_id="g-late")
            return None
        raise ClientError(
            {"Error": {"Code": "AccessDeniedException", "Message": "no"}}, "DeleteGraph"
        )

    with patch.object(project_deletion, "_delete_graph", AsyncMock(side_effect=delete)):
        await delete_project(project.id, force=True)

    kept = store.get(child.id)
    assert kept is not None and kept.graph_id == "g-late"
    assert project_store.get(project.id).status == "deleting"
