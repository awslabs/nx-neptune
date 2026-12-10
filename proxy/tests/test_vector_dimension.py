# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The projection's optional vector dimension: stored, validated, exported, and
passed to graph creation as a vector search configuration."""

import sqlite3
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from nx_neptune_proxy.config import get_settings
from nx_neptune_proxy.services.db import _migrate_projections
from nx_neptune_proxy.services.pipeline import run_pipeline
from nx_neptune_proxy.services.project_store import store as project_store
from nx_neptune_proxy.services.projection_store import store

# --- API ---


class TestProjectionApi:
    @pytest.mark.asyncio
    async def test_defaults_to_none(self, client, test_project_id):
        resp = await client.post(
            "/api/v0/projection", json={"project_id": test_project_id}
        )
        assert resp.status_code == 201
        assert resp.json()["vector_dimension"] is None

    @pytest.mark.asyncio
    async def test_create_update_and_clear(self, client, test_project_id):
        resp = await client.post(
            "/api/v0/projection",
            json={"project_id": test_project_id, "vector_dimension": 384},
        )
        assert resp.status_code == 201
        pid = resp.json()["id"]
        assert resp.json()["vector_dimension"] == 384

        resp = await client.put(
            f"/api/v0/projection/{pid}", json={"vector_dimension": 1024}
        )
        assert resp.json()["vector_dimension"] == 1024

        # An update that leaves the field out keeps it.
        resp = await client.put(f"/api/v0/projection/{pid}", json={"database": "db"})
        assert resp.json()["vector_dimension"] == 1024

        # null clears it.
        resp = await client.put(
            f"/api/v0/projection/{pid}", json={"vector_dimension": None}
        )
        assert resp.json()["vector_dimension"] is None
        assert store.get(pid).vector_dimension is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bad", [0, -1, 65537, "abc", 1.5])
    async def test_rejects_out_of_range(self, client, test_project_id, bad):
        resp = await client.post(
            "/api/v0/projection",
            json={"project_id": test_project_id, "vector_dimension": bad},
        )
        assert resp.status_code == 422

    @pytest.mark.asyncio
    @pytest.mark.parametrize("ok", [1, 65536])
    async def test_accepts_range_limits(self, client, test_project_id, ok):
        resp = await client.post(
            "/api/v0/projection",
            json={"project_id": test_project_id, "vector_dimension": ok},
        )
        assert resp.status_code == 201


class TestExportImport:
    @pytest.mark.anyio
    async def test_round_trip_keeps_dimension(self, client):
        p = project_store.create(name="Vectors")
        store.create(database="db", vector_dimension=384, project_id=p.id)

        exported = await client.get(f"/api/v0/project/{p.id}/export")
        assert exported.json()["projections"][0]["vector_dimension"] == 384

        imported = await client.post("/api/v0/project/import", content=exported.content)
        assert imported.status_code == 201
        new = [
            pr
            for pr in store.list()
            if pr.project_id == imported.json()["imported"]["id"]
        ]
        assert [pr.vector_dimension for pr in new] == [384]


def test_migration_adds_column_to_an_old_database():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(
        "CREATE TABLE projections (id TEXT PRIMARY KEY, graph_memory_gb INTEGER)"
    )
    _migrate_projections(conn)
    _migrate_projections(conn)  # idempotent
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(projections)")}
    assert "vector_dimension" in cols


# --- Pipeline ---


def _projection(**overrides):
    fields = dict(
        database="mydb",
        node_query="SELECT * FROM t",
        graph_name="my-graph",
        s3_staging_bucket="s3://bucket/staging/",
        project_id=project_store.create(name="P").id,
    )
    fields.update(overrides)
    return store.create(**fields)


def _managed_name():
    """A graph name this tool manages, under whatever prefix is configured."""
    return f"{get_settings().graph_prefix}my-graph"


def _session(mock_sm_cls):
    sm = mock_sm_cls.return_value
    graph = MagicMock(graph_id="g-new")
    graph.name = _managed_name()

    async def create(config=None, on_created=None):
        on_created("g-new")
        return graph

    sm.create_graph = AsyncMock(side_effect=create)
    sm.reset_graph = AsyncMock()
    sm.import_from_table = AsyncMock(return_value="task-1")
    return sm


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "dimension, expected",
    [
        (
            384,
            {"provisionedMemory": 16, "vectorSearchConfiguration": {"dimension": 384}},
        ),
        (None, {"provisionedMemory": 16}),
    ],
)
@patch("nx_neptune.clients.client_factory.ClientFactory")
@patch("nx_neptune.session_manager.SessionManager")
async def test_new_graph_gets_vector_search_only_when_set(
    mock_sm_cls, mock_cf, dimension, expected
):
    sm = _session(mock_sm_cls)
    await run_pipeline(_projection(vector_dimension=dimension))
    assert sm.create_graph.await_args.kwargs["config"] == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "wanted, graph_vector",
    [(384, None), (384, {"dimension": 256}), (None, {"dimension": 384})],
    ids=["graph_has_none", "different", "projection_has_none"],
)
@patch("nx_neptune.clients.client_factory.ClientFactory")
@patch("nx_neptune.session_manager.SessionManager")
async def test_retry_refuses_a_graph_with_another_dimension(
    mock_sm_cls, mock_cf, wanted, graph_vector
):
    """A reset cannot change the dimension, so the run fails before resetting."""
    projection = _projection(vector_dimension=wanted)
    store.update(projection.id, graph_id="g-mine")
    graph = {"status": "AVAILABLE", "name": _managed_name()}
    if graph_vector:
        graph["vectorSearchConfiguration"] = graph_vector
    mock_cf.return_value.neptune.return_value.get_graph.return_value = graph
    sm = _session(mock_sm_cls)

    await run_pipeline(store.get(projection.id))

    sm.reset_graph.assert_not_called()
    sm.create_graph.assert_not_called()
    result = store.get(projection.id)
    assert result.status == "failed"
    assert "delete the graph" in result.error
    assert result.graph_id == "g-mine"


@pytest.mark.asyncio
@patch("nx_neptune.clients.client_factory.ClientFactory")
@patch("nx_neptune.session_manager.SessionManager")
async def test_retry_reuses_a_graph_with_the_same_dimension(mock_sm_cls, mock_cf):
    projection = _projection(vector_dimension=384)
    store.update(projection.id, graph_id="g-mine")
    mock_cf.return_value.neptune.return_value.get_graph.return_value = {
        "status": "AVAILABLE",
        "name": _managed_name(),
        "vectorSearchConfiguration": {"dimension": 384},
    }
    sm = _session(mock_sm_cls)
    recorded = MagicMock(graph_id="g-mine")
    recorded.name = _managed_name()
    sm.get_graph.return_value = recorded

    await run_pipeline(store.get(projection.id))

    sm.reset_graph.assert_awaited_once_with(_managed_name())
    sm.create_graph.assert_not_called()
