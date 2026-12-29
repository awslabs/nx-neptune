# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from httpx import ASGITransport, AsyncClient

from nx_neptune.clients.client_factory import ClientFactory
from nx_neptune_proxy.app import app
from nx_neptune_proxy.auth import get_token
from nx_neptune_proxy.services.db import connection
from nx_neptune_proxy.services.project_store import store as project_store
from nx_neptune_proxy.services.db import get_connection


@pytest.fixture(autouse=True)
def _graph_prefix(monkeypatch):
    """Pin the graph prefix, so tests do not depend on the user's shell."""
    monkeypatch.setenv("GRAPH_PREFIX", "nxp-")
    monkeypatch.setattr("nx_neptune_proxy.config._settings", None)


@pytest.fixture
def client():
    transport = ASGITransport(app=app)
    return AsyncClient(
        transport=transport,
        base_url="http://localhost",
        headers={
            "X-Requested-With": "nx-neptune",
            "Authorization": f"Bearer {get_token()}",
        },
    )


@pytest.fixture
def bare_client():
    """Client without X-Requested-With header — for CSRF rejection tests."""
    transport = ASGITransport(app=app)
    return AsyncClient(transport=transport, base_url="http://localhost")


@pytest.fixture(autouse=True)
def reset_client_factory():
    """Drop the shared ClientFactory singleton after each test.

    ClientFactory() caches boto3 clients on one shared instance. A test that
    builds a real client would otherwise leak it into later tests that patch
    ``boto3.client`` and expect a fresh one.
    """
    yield
    ClientFactory._default = None


@pytest.fixture(autouse=True)
def clear_store():
    with connection() as conn:
        conn.execute("DELETE FROM projections")
        conn.execute("DELETE FROM projects")
    yield
    with connection() as conn:
        conn.execute("DELETE FROM projections")
        conn.execute("DELETE FROM projects")


@pytest.fixture
def test_project_id():
    """Create a test project and return its ID."""
    p = project_store.create(name="Test Project")
    return p.id
