# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A run whose owning task died must not wedge the row, or orphan its graph.

An ``importing``/``executing`` row is owned by a background task in this
process. Two ways that ownership can be lost mid-run:

- the process exits, so nothing is left to advance the row. Execute refuses an
  in-flight row and the UI sends no ``force``, so the projection could never be
  run again.
- the row is purged or re-claimed under the running task. Its later
  unconditional writes then landed on nothing, leaving a created graph live,
  untracked and billing with no reference anywhere to delete it by.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from nx_neptune_proxy.app import fail_orphaned_projection_runs
from nx_neptune_proxy.services.db import connection
from nx_neptune_proxy.services.project_store import store as project_store
from nx_neptune_proxy.services.projection_store import (
    STATUS_DELETING,
    STATUS_EXECUTING,
    STATUS_IMPORTING,
    store,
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


def _projection(status=None, **overrides):
    """A projection row, optionally claimed into ``status``.

    ``create`` takes only the user-supplied columns, so anything the pipeline
    would have written (``graph_id``) goes on afterwards.
    """
    p = store.create(
        database="mydb",
        node_query="SELECT 1",
        graph_name="my-graph",
        s3_staging_bucket="s3://bucket/staging/",
        project_id=project_store.create(name="P").id,
    )
    if overrides:
        store.update(p.id, **overrides)
    if status:
        store.try_transition(p.id, status, refuse_when=frozenset())
    return store.get(p.id)


# --- Startup: release rows left mid-run by a restart ---


class TestFailOrphanedRuns:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [STATUS_IMPORTING, STATUS_EXECUTING])
    async def test_an_orphaned_run_is_released_as_failed(self, status):
        p = _projection(status=status)

        await fail_orphaned_projection_runs()

        row = store.get(p.id)
        assert row.status == "failed"
        assert "restart" in row.error

    @pytest.mark.asyncio
    async def test_the_graph_reference_is_kept(self):
        """The graph is still live and billing; the reference is how it gets deleted."""
        p = _projection(status=STATUS_IMPORTING, graph_id="g-live")

        await fail_orphaned_projection_runs()

        assert store.get(p.id).graph_id == "g-live"

    @pytest.mark.asyncio
    async def test_a_deleting_row_is_left_alone(self):
        """A forced delete-graph can already take that one over."""
        p = _projection(status=STATUS_DELETING, graph_id="g-x")

        await fail_orphaned_projection_runs()

        assert store.get(p.id).status == STATUS_DELETING

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", ["draft", "complete", "failed", "archived"])
    async def test_rows_not_mid_run_are_left_alone(self, status):
        p = _projection(status=status)

        await fail_orphaned_projection_runs()

        assert store.get(p.id).status == status

    @pytest.mark.asyncio
    async def test_a_released_row_can_be_executed_again(self, client):
        """The point of the fix: the projection is runnable, not wedged."""
        p = _projection(status=STATUS_IMPORTING)

        await fail_orphaned_projection_runs()

        with patch("nx_neptune_proxy.routers.projection.run_pipeline", AsyncMock()):
            resp = await client.post(f"/api/v0/projection/{p.id}/execute")

        assert resp.status_code == 202


# --- Mid-run loss of the row ---


def _sm_creating(graph_id):
    """A SessionManager double that reports a new graph through on_created."""
    sm = MagicMock()
    graph = MagicMock(graph_id=graph_id)
    graph.name = "nxp-my-graph"

    async def create(config=None, on_created=None):
        on_created(graph_id)
        return graph

    sm.create_graph = AsyncMock(side_effect=create)
    sm.reset_graph = AsyncMock()
    sm.import_from_table = AsyncMock(return_value="task-1")
    return sm
