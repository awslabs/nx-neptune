# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Concurrency guards on the projection endpoints.

One file per Andrew's review: execute, delete-graph and purge all answer the
same 409 matrix, and three files meant three copies of the same fixtures and
three places to look when the matrix changes.

Sections:
  1. execute and delete-graph in-flight refusals
  2. in-flight exits: force variants and the vanished-graph reconcile
  3. purge pins at the service and store level, below the router
"""

import asyncio
import threading
from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient

from nx_neptune_proxy.app import app
from nx_neptune_proxy.auth import get_token
from nx_neptune_proxy.services import projection_service as service_module
from nx_neptune_proxy.services.db import connection
from nx_neptune_proxy.services.project_store import store as project_store
from nx_neptune_proxy.services.projection_service import projection_service
from nx_neptune_proxy.services.projection_store import STATUS_IMPORTING, store

ROUTER = "nx_neptune_proxy.routers.projection"
BASE = "/api/v0/projection"
GRAPH_MESSAGE = "Delete the graph before purging this projection"


@pytest.fixture(autouse=True)
def clean_tables():
    with connection() as conn:
        conn.execute("DELETE FROM projections")
        conn.execute("DELETE FROM projects")
    yield
    with connection() as conn:
        conn.execute("DELETE FROM projections")
        conn.execute("DELETE FROM projects")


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


def _make_projection(**overrides):
    """An idle projection with every field execute requires."""
    project = project_store.create(name="Guard Project")
    p = store.create(
        database="mydb",
        node_query="SELECT 1",
        edge_query="SELECT 1",
        graph_name="test-graph",
        s3_staging_bucket="s3://bucket/staging/",
        project_id=project.id,
    )
    if overrides:
        p = store.update(p.id, **overrides)
    return p


async def _instant_sleep(_seconds):
    return None


def _not_found():
    return ClientError(
        {"Error": {"Code": "ResourceNotFoundException", "Message": "gone"}},
        "GetGraph",
    )


def _fake_neptune():
    """Neptune client whose graph is already gone, so delete polling ends at once."""
    neptune = MagicMock()
    neptune.get_graph.side_effect = _not_found()
    return neptune


def _live_neptune():
    """Neptune whose get_graph returns a graph, then reports it gone after delete."""
    neptune = MagicMock()
    neptune.get_graph.side_effect = [{"name": "x"}, _not_found(), _not_found()]
    return neptune


def _vanished_neptune():
    neptune = MagicMock()
    neptune.get_graph.side_effect = _not_found()
    return neptune


def _patch_graph_deps(neptune, managed=True, stub_lookup=False):
    """Patch the AWS touchpoints of delete-graph; returns a context-manager stack.

    ``stub_lookup`` replaces ``get_graph_or_exception`` with a canned answer.
    The reconcile tests need the real one, so it defaults to off; the pure
    guard tests do not care what the lookup returns and stub it.
    """
    factory = MagicMock()
    factory.return_value.neptune.return_value = neptune
    assert_kwargs = (
        {}
        if managed
        else {"side_effect": HTTPException(status_code=403, detail="not managed")}
    )
    stack = [
        patch(f"{ROUTER}.ClientFactory", factory),
        patch(f"{ROUTER}.assert_managed_graph", **assert_kwargs),
        patch(f"{ROUTER}.asyncio.sleep", new=_instant_sleep),
    ]
    if stub_lookup:
        stack.insert(
            1, patch(f"{ROUTER}.get_graph_or_exception", return_value={"name": "x"})
        )
    return tuple(stack)


# --- Execute: in-flight refusals ---


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["importing", "deleting"])
async def test_execute_refused_with_409_for_in_flight_status(client, status):
    p = _make_projection(status=status)

    with patch(f"{ROUTER}.run_pipeline") as pipeline:
        resp = await client.post(f"{BASE}/{p.id}/execute")

    assert resp.status_code == 409
    pipeline.assert_not_called()


@pytest.mark.asyncio
async def test_execute_during_deleting_leaves_projection_unchanged(client):
    p = _make_projection(
        status="deleting", graph_id="g-abc123", step="graph_delete", progress=0.5
    )

    with patch(f"{ROUTER}.run_pipeline"):
        await client.post(f"{BASE}/{p.id}/execute")

    after = store.get(p.id)
    assert after == p


@pytest.mark.asyncio
async def test_execute_claims_importing_before_pipeline_runs(client):
    """Claim happens in the API, so the guard is closed before the task starts."""
    p = _make_projection()

    with patch(f"{ROUTER}.run_pipeline") as pipeline:
        resp = await client.post(f"{BASE}/{p.id}/execute")

    assert resp.status_code == 202
    # run_pipeline is mocked, so only the router could have written this status.
    assert store.get(p.id).status == "importing"
    pipeline.assert_called_once()


@pytest.mark.asyncio
async def test_second_execute_after_first_accepted_is_refused(client):
    p = _make_projection()

    with patch(f"{ROUTER}.run_pipeline") as pipeline:
        first = await client.post(f"{BASE}/{p.id}/execute")
        second = await client.post(f"{BASE}/{p.id}/execute")

    assert (first.status_code, second.status_code) == (202, 409)
    assert pipeline.call_count == 1


@pytest.mark.asyncio
async def test_concurrent_executes_exactly_one_wins(client):
    p = _make_projection()

    with patch(f"{ROUTER}.run_pipeline") as pipeline:
        resps = await asyncio.gather(
            *[client.post(f"{BASE}/{p.id}/execute") for _ in range(8)]
        )

    codes = sorted(r.status_code for r in resps)
    assert codes == [202] + [409] * 7
    assert pipeline.call_count == 1


@pytest.mark.asyncio
async def test_execute_missing_field_does_not_claim_projection(client):
    """D5: validation runs before the claim, so a 400 leaves status untouched."""
    p = _make_projection()
    store.update(p.id, s3_staging_bucket=None)

    resp = await client.post(f"{BASE}/{p.id}/execute")

    assert resp.status_code == 400
    assert store.get(p.id).status == "draft"


# --- Delete-graph ---


@pytest.mark.asyncio
async def test_delete_graph_refused_with_409_while_importing(client):
    p = _make_projection(status="importing", graph_id="g-abc123")
    neptune = _fake_neptune()

    p1, p2, p3, p4 = _patch_graph_deps(stub_lookup=True, neptune=neptune)
    with p1, p2, p3, p4:
        resp = await client.post(f"{BASE}/{p.id}/delete-graph")

    assert resp.status_code == 409
    neptune.delete_graph.assert_not_called()
    after = store.get(p.id)
    assert (after.status, after.graph_id) == ("importing", "g-abc123")


@pytest.mark.asyncio
async def test_concurrent_delete_graph_exactly_one_wins(client):
    p = _make_projection(status="complete", graph_id="g-abc123")
    neptune = _fake_neptune()

    p1, p2, p3, p4 = _patch_graph_deps(stub_lookup=True, neptune=neptune)
    with p1, p2, p3, p4:
        resps = await asyncio.gather(
            *[client.post(f"{BASE}/{p.id}/delete-graph") for _ in range(8)]
        )

    codes = sorted(r.status_code for r in resps)
    assert codes == [202] + [409] * 7
    assert neptune.delete_graph.call_count == 1


# --- Purge ---


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["complete", "failed", "archived"])
async def test_purge_refused_while_graph_id_is_set(client, status):
    p = _make_projection(status=status, graph_id="g-abc123")

    resp = await client.delete(f"{BASE}/{p.id}")

    assert resp.status_code == 409
    assert store.get(p.id) is not None


@pytest.mark.asyncio
async def test_purge_refused_while_deleting(client):
    p = _make_projection(status="deleting")

    resp = await client.delete(f"{BASE}/{p.id}")

    assert resp.status_code == 409
    assert store.get(p.id) is not None


@pytest.mark.asyncio
async def test_purge_succeeds_for_archived_projection_without_graph(client):
    p = _make_projection(status="archived")

    resp = await client.delete(f"{BASE}/{p.id}")

    assert resp.status_code == 200
    assert store.get(p.id) is None


# --- F1: purge of an in-flight record that has no graph yet ---


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["importing", "deleting"])
async def test_purge_refused_while_in_flight_even_without_graph_id(client, status):
    p = _make_projection(status=status)

    resp = await client.delete(f"{BASE}/{p.id}")

    assert resp.status_code == 409
    assert store.get(p.id) is not None


@pytest.mark.asyncio
async def test_purge_immediately_after_execute_is_refused(client):
    p = _make_projection()
    with patch(f"{ROUTER}.run_pipeline"):
        first = await client.post(f"{BASE}/{p.id}/execute")
        purge = await client.delete(f"{BASE}/{p.id}")

    assert (first.status_code, purge.status_code) == (202, 409)
    assert store.get(p.id).status == "importing"


# --- F2: force exits ---


@pytest.mark.asyncio
async def test_force_delete_graph_schedules_deletion_of_stuck_import(client):
    p = _make_projection(status="importing", graph_id="g-abc123")
    neptune = _live_neptune()

    p1, p2, p3 = _patch_graph_deps(neptune)
    with p1, p2, p3:
        resp = await client.post(f"{BASE}/{p.id}/delete-graph?force=true")

    assert resp.status_code == 202
    neptune.delete_graph.assert_called_once()
    assert store.get(p.id).graph_id is None
    assert store.get(p.id).status == "archived"


@pytest.mark.asyncio
async def test_delete_graph_force_defaults_to_false(client):
    p = _make_projection(status="importing", graph_id="g-abc123")
    neptune = _live_neptune()

    p1, p2, p3 = _patch_graph_deps(neptune)
    with p1, p2, p3:
        resp = await client.post(f"{BASE}/{p.id}/delete-graph")

    assert resp.status_code == 409
    neptune.delete_graph.assert_not_called()


@pytest.mark.asyncio
async def test_force_delete_graph_still_refuses_archived(client):
    p = _make_projection(status="archived", graph_id="g-abc123")
    neptune = _live_neptune()

    p1, p2, p3 = _patch_graph_deps(neptune)
    with p1, p2, p3:
        resp = await client.post(f"{BASE}/{p.id}/delete-graph?force=true")

    assert resp.status_code == 409
    neptune.delete_graph.assert_not_called()


@pytest.mark.asyncio
async def test_force_delete_graph_still_enforces_managed_prefix(client):
    p = _make_projection(status="importing", graph_id="g-abc123")
    neptune = _live_neptune()

    p1, p2, p3 = _patch_graph_deps(neptune, managed=False)
    with p1, p2, p3:
        resp = await client.post(f"{BASE}/{p.id}/delete-graph?force=true")

    assert resp.status_code == 403
    neptune.delete_graph.assert_not_called()
    assert store.get(p.id).status == "importing"


@pytest.mark.asyncio
async def test_force_delete_graph_without_graph_id_is_refused(client):
    p = _make_projection(status="importing")
    neptune = _live_neptune()

    p1, p2, p3 = _patch_graph_deps(neptune)
    with p1, p2, p3:
        resp = await client.post(f"{BASE}/{p.id}/delete-graph?force=true")

    assert resp.status_code == 409
    neptune.delete_graph.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["importing", "deleting"])
async def test_force_purge_removes_in_flight_record_without_graph(client, status):
    p = _make_projection(status=status)

    resp = await client.delete(f"{BASE}/{p.id}?force=true")

    assert resp.status_code == 200
    assert store.get(p.id) is None


@pytest.mark.asyncio
async def test_purge_force_defaults_to_false(client):
    p = _make_projection(status="importing")

    resp = await client.delete(f"{BASE}/{p.id}")

    assert resp.status_code == 409
    assert store.get(p.id) is not None


@pytest.mark.asyncio
async def test_force_purge_never_discards_recorded_graph(client):
    p = _make_projection(status="importing", graph_id="g-abc123")

    resp = await client.delete(f"{BASE}/{p.id}?force=true")

    assert resp.status_code == 409
    assert store.get(p.id) is not None


@pytest.mark.asyncio
async def test_unforced_requests_all_refused_for_deleting_with_graph(client):
    p = _make_projection(status="deleting", graph_id="g-abc123")
    neptune = _live_neptune()

    p1, p2, p3 = _patch_graph_deps(neptune)
    with p1, p2, p3, patch(f"{ROUTER}.run_pipeline") as pipeline:
        execute = await client.post(f"{BASE}/{p.id}/execute")
        delete_graph = await client.post(f"{BASE}/{p.id}/delete-graph")
        purge = await client.delete(f"{BASE}/{p.id}")

    assert (execute.status_code, delete_graph.status_code, purge.status_code) == (
        409,
        409,
        409,
    )
    pipeline.assert_not_called()


# --- F3: vanished-graph reconcile ---


@pytest.mark.asyncio
async def test_delete_graph_for_vanished_graph_reconciles_and_returns_404(client):
    p = _make_projection(
        status="failed", graph_id="g-gone", graph_endpoint="g-gone.example.com"
    )
    neptune = _vanished_neptune()

    p1, p2, p3 = _patch_graph_deps(neptune)
    with p1, p2, p3:
        resp = await client.post(f"{BASE}/{p.id}/delete-graph")

    assert resp.status_code == 404
    after = store.get(p.id)
    assert (after.graph_id, after.graph_endpoint, after.status) == (
        None,
        None,
        "archived",
    )
    neptune.delete_graph.assert_not_called()


@pytest.mark.asyncio
async def test_purge_succeeds_after_vanished_graph_reconcile(client):
    p = _make_projection(status="failed", graph_id="g-gone")
    neptune = _vanished_neptune()

    p1, p2, p3 = _patch_graph_deps(neptune)
    with p1, p2, p3:
        first = await client.post(f"{BASE}/{p.id}/delete-graph")
    purge = await client.delete(f"{BASE}/{p.id}")

    assert (first.status_code, purge.status_code) == (404, 200)
    assert store.get(p.id) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["importing", "deleting"])
async def test_vanished_graph_in_flight_without_force_is_left_unchanged(client, status):
    p = _make_projection(
        status=status, graph_id="g-gone", graph_endpoint="g-gone.example.com"
    )
    neptune = _vanished_neptune()

    p1, p2, p3 = _patch_graph_deps(neptune)
    with p1, p2, p3:
        resp = await client.post(f"{BASE}/{p.id}/delete-graph")

    assert resp.status_code == 404
    assert store.get(p.id) == p


# --- purge_on's own graph_id condition (router bypassed) ---


@pytest.mark.parametrize("force", [False, True])
@pytest.mark.parametrize("status", ["draft", "complete", "failed", "archived"])
def test_service_purge_refuses_a_row_with_a_graph_id(status, force):
    p = _make_projection(status=status, graph_id="g-abc123")

    assert projection_service.purge(p.id, force=force) is False
    assert store.get(p.id).graph_id == "g-abc123"


@pytest.mark.parametrize("force", [False, True])
def test_service_purge_refuses_in_flight_row_with_graph_id(force):
    p = _make_projection(status="importing", graph_id="g-abc123")

    assert projection_service.purge(p.id, force=force) is False
    assert store.get(p.id) is not None


def test_store_purge_on_refuses_a_row_with_a_graph_id_even_when_forced():
    p = _make_projection(graph_id="g-abc123")

    with connection() as conn:
        assert store.purge_on(conn, p.id, force=True) is False
    assert store.get(p.id) is not None


def test_service_purge_removes_idle_row_without_graph():
    p = _make_projection()

    assert projection_service.purge(p.id) is True
    assert store.get(p.id) is None


def test_service_purge_force_removes_in_flight_row_without_graph():
    p = _make_projection(status="importing")

    assert projection_service.purge(p.id) is False
    assert projection_service.purge(p.id, force=True) is True
    assert store.get(p.id) is None


# --- The router's graph_id pre-check, told apart by its message ---


@pytest.mark.asyncio
@pytest.mark.parametrize("query", ["", "?force=true"])
@pytest.mark.parametrize("status", ["draft", "importing", "failed"])
async def test_router_names_the_graph_when_one_is_attached(client, status, query):
    p = _make_projection(status=status, graph_id="g-abc123")

    resp = await client.delete(f"{BASE}/{p.id}{query}")

    assert resp.status_code == 409
    assert GRAPH_MESSAGE in resp.json()["detail"]


@pytest.mark.asyncio
async def test_router_uses_the_busy_message_for_in_flight_without_graph(client):
    p = _make_projection(status="importing")

    resp = await client.delete(f"{BASE}/{p.id}")

    assert resp.status_code == 409
    assert GRAPH_MESSAGE not in resp.json()["detail"]
    assert "busy" in resp.json()["detail"]


# --- Purge 404 fallback ---


@pytest.mark.asyncio
async def test_purge_returns_404_when_row_vanishes_between_read_and_purge(client):
    p = _make_projection()
    real_purge = projection_service.purge

    def vanish_then_purge(projection_id, force=False):
        with connection() as conn:
            conn.execute("DELETE FROM projections WHERE id = ?", (projection_id,))
        return real_purge(projection_id, force=force)

    with patch.object(projection_service, "purge", side_effect=vanish_then_purge):
        resp = await client.delete(f"{BASE}/{p.id}")

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_purge_of_unknown_projection_is_404(client):
    resp = await client.delete(f"{BASE}/does-not-exist")

    assert resp.status_code == 404


# --- Single-statement atomicity of purge_on ---


def _projection_statements(statements):
    # SQLite echoes the parent statement once per ON DELETE CASCADE trigger
    # program, so collapse consecutive repeats into one issued statement.
    issued = [s for s in statements if "projections" in s.lower()]
    return [s for i, s in enumerate(issued) if i == 0 or s != issued[i - 1]]


def test_purge_on_issues_exactly_one_delete_and_never_reads_the_row():
    p = _make_projection()
    statements: list[str] = []

    with connection() as conn:
        conn.set_trace_callback(statements.append)
        assert store.purge_on(conn, p.id) is True
        conn.set_trace_callback(None)

    touching = _projection_statements(statements)
    assert len(touching) == 1, touching
    assert touching[0].lstrip().upper().startswith("DELETE")


def test_purge_on_refusal_is_decided_by_the_same_single_statement():
    p = _make_projection(graph_id="g-abc123")
    statements: list[str] = []

    with connection() as conn:
        conn.set_trace_callback(statements.append)
        assert store.purge_on(conn, p.id) is False
        conn.set_trace_callback(None)

    touching = _projection_statements(statements)
    assert len(touching) == 1, touching
    assert touching[0].lstrip().upper().startswith("DELETE")


def test_service_purge_reads_no_projection_row_before_deleting():
    p = _make_projection()
    statements: list[str] = []
    real = service_module.connection

    @contextmanager
    def traced():
        with real() as conn:
            conn.set_trace_callback(statements.append)
            try:
                yield conn
            finally:
                conn.set_trace_callback(None)

    with patch.object(service_module, "connection", traced):
        assert projection_service.purge(p.id) is True

    selects = [
        s
        for s in _projection_statements(statements)
        if s.lstrip().upper().startswith("SELECT")
    ]
    assert selects == []


def test_purge_versus_claim_race_never_runs_a_pipeline_on_a_deleted_row():
    """Repeated in-process rather than parametrised: the rounds are one
    assertion about a race, not thirty separate cases, and 30 pytest entries
    made the suite report look like thirty behaviours."""
    for round_ in range(30):
        _one_purge_versus_claim_round()


def _one_purge_versus_claim_round():
    p = _make_projection()
    barrier = threading.Barrier(2)
    result: dict = {}

    def purge():
        barrier.wait()
        result["purge"] = projection_service.purge(p.id)

    def claim():
        barrier.wait()
        result["claim"] = projection_service.try_transition(p.id, STATUS_IMPORTING)

    threads = [threading.Thread(target=purge), threading.Thread(target=claim)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Exactly one side wins, and the row's fate agrees with the winner.
    assert result["purge"] != result["claim"], result
    row = store.get(p.id)
    assert (row is None) == result["purge"]
    if result["claim"]:
        assert row.status == STATUS_IMPORTING
