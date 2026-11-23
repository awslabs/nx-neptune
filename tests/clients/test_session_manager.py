# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"). You
# may not use this file except in compliance with the License. A copy of
# the License is located at
#
#     http://aws.amazon.com/apache2.0/
#
# or in the "license" file accompanying this file. This file is
# distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF
# ANY KIND, either express or implied. See the License for the specific
# language governing permissions and limitations under the License.
import asyncio
import inspect
import logging
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import networkx as nx
import pytest
from botocore.exceptions import ClientError

from nx_neptune.session_manager import (
    CleanupTask,
    NeptuneAnalyticsClient,
    SessionManager,
)

UUID_1 = "1b4e28ba-2fa1-41d2-883f-0016d3cca427"
UUID_2 = "6fa459ea-ee8a-4ca4-894e-db77e160355e"


def graph_name(session_name, key="1"):
    """A graph name in the shape the library really generates.

    ``instance_management._create_random_graph_name`` returns
    ``f"{prefix}-{uuid.uuid4()}"``, and
    ``instance_management._is_session_graph`` matches that whole shape rather
    than just the prefix - so a readable stub like ``"test-1"`` is not a
    session graph and cleanup correctly ignores it. The uuid is derived from
    ``key`` so it is stable across a run and a test can name the same graph
    twice.
    """
    return f"{session_name}-{uuid.uuid5(uuid.NAMESPACE_DNS, f'{session_name}/{key}')}"


class TestNeptuneAnalyticsClient:
    """Tests for NeptuneAnalyticsClient class."""

    def test_session_graph_init(self):
        """Test NeptuneAnalyticsClient initialization."""
        mock_client = MagicMock()
        graph = NeptuneAnalyticsClient(
            graph_id="g-123",
            client=mock_client,
            name="test-graph",
            status="AVAILABLE",
            details={"provisionedMemory": 128},
        )
        assert graph.graph_id == "g-123"
        assert graph.graph_id == "g-123"
        assert graph.name == "test-graph"
        assert graph.status == "AVAILABLE"

    def test_session_graph_from_response(self):
        """Test NeptuneAnalyticsClient.from_response class method."""
        mock_client = MagicMock()
        response = {
            "id": "g-123",
            "name": "test-graph",
            "status": "AVAILABLE",
            "endpoint": "test-endpoint",
        }
        graph = NeptuneAnalyticsClient.from_response(response, mock_client)
        assert graph.name == "test-graph"
        assert graph.graph_id == "g-123"
        assert graph.graph_id == "g-123"
        assert graph.status == "AVAILABLE"
        assert graph.details == response


class TestSessionManager:
    """Tests for SessionManager class."""

    @patch("boto3.client")
    def test_session_manager_init(self, mock_boto3_client):
        """Test SessionManager initialization."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}

        sm = SessionManager(session_name="test-session")
        assert sm.session_name == "test-session"

    @patch("boto3.client")
    def test_session_classmethod(self, mock_boto3_client):
        """Test SessionManager.session() class method."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}

        sm = SessionManager.session("test-session")
        assert isinstance(sm, SessionManager)
        assert sm.session_name == "test-session"

    @patch("boto3.client")
    def test_list_graphs_no_filter(self, mock_boto3_client):
        """Test listing graphs without session name filter."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {"name": "graph-1", "id": "g-1", "status": "AVAILABLE"},
                {"name": "graph-2", "id": "g-2", "status": "CREATING"},
            ]
        }

        sm = SessionManager()
        graphs = sm.list_graphs()
        assert len(graphs) == 2

    @patch("boto3.client")
    def test_list_graphs_with_filter(self, mock_boto3_client):
        """Test listing graphs with session name filter."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {"name": f"test-graph-{UUID_1}", "id": "g-1", "status": "AVAILABLE"},
                {"name": "other-graph", "id": "g-2", "status": "AVAILABLE"},
                {"name": f"test-graph-{UUID_2}", "id": "g-3", "status": "CREATING"},
                {"name": f"test-graph2-{UUID_1}", "id": "g-4", "status": "AVAILABLE"},
                {"name": f"test-graph-b-{UUID_1}", "id": "g-5", "status": "AVAILABLE"},
                {"name": "test-graph-backup", "id": "g-6", "status": "AVAILABLE"},
                {"name": "test-graph", "id": "g-7", "status": "AVAILABLE"},
            ]
        }

        sm = SessionManager(session_name="test-graph")
        graphs = sm.list_graphs()
        # g-7 is named exactly the session - e.g. the CloudFormation graph -
        # which _is_session_graph counts as the session's own.
        assert [g.graph_id for g in graphs] == ["g-1", "g-3", "g-7"]

    @patch("boto3.client")
    def test_get_existing_graph_no_filter(self, mock_boto3_client):
        """Test getting existing graph without status filter."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {"name": "graph-1", "id": "g-1", "status": "AVAILABLE"},
                {"name": "graph-2", "id": "g-2", "status": "CREATING"},
            ]
        }

        sm = SessionManager()
        graph = sm._get_existing_graph()
        assert graph is not None
        assert graph.graph_id == "g-1"

    @patch("boto3.client")
    def test_get_existing_graph_with_status_filter(self, mock_boto3_client):
        """Test getting existing graph with status filter."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {"name": "graph-1", "id": "g-1", "status": "CREATING"},
                {"name": "graph-2", "id": "g-2", "status": "AVAILABLE"},
            ]
        }

        sm = SessionManager()
        graph = sm._get_existing_graph(filter_status=["AVAILABLE"])
        assert graph is not None
        assert graph.graph_id == "g-2"
        assert graph.status == "AVAILABLE"

    @patch("boto3.client")
    def test_get_existing_graph_case_insensitive(self, mock_boto3_client):
        """Test status filter is case-insensitive."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {"name": "graph-1", "id": "g-1", "status": "AVAILABLE"},
            ]
        }

        sm = SessionManager()
        graph = sm._get_existing_graph(filter_status=["available"])
        assert graph is not None
        assert graph.status == "AVAILABLE"

    @patch("boto3.client")
    def test_get_existing_graph_no_match(self, mock_boto3_client):
        """Test getting existing graph when no status matches."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {"name": "graph-1", "id": "g-1", "status": "CREATING"},
            ]
        }

        sm = SessionManager()
        graph = sm._get_existing_graph(filter_status=["AVAILABLE"])
        assert graph is None

    @patch("boto3.client")
    def test_get_existing_graph_empty_list(self, mock_boto3_client):
        """Test getting existing graph when no graphs exist."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {"graphs": []}

        sm = SessionManager()
        graph = sm._get_existing_graph()
        assert graph is None

    @patch("boto3.client")
    def test_validate_permissions(self, mock_boto3_client):
        """Test validate_permissions method."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}

        with patch(
            "nx_neptune.session_manager.instance_management.validate_permissions"
        ) as mock_validate:
            mock_validate.return_value = True
            sm = SessionManager()
            result = sm.validate_permissions()
            assert result is True
            mock_validate.assert_called_once()

    @pytest.mark.asyncio
    @patch("boto3.client")
    @patch("nx_neptune.session_manager.instance_management.create_na_instance")
    async def test_get_or_create_graph_creates_new(
        self, mock_create, mock_boto3_client
    ):
        """Test get_or_create_graph when no graphs exist."""

        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}

        # First call returns empty list, second call returns the created graph
        mock_client.list_graphs.side_effect = [
            {"graphs": []},  # First call - no graphs exist
            {
                "graphs": [
                    {
                        "name": graph_name("test-session"),
                        "id": "test-session-graph-id",
                        "status": "AVAILABLE",
                    }
                ]
            },  # Second call - graph exists
        ]

        # Mock the async function to return a string
        mock_create.return_value = "test-session-graph-id"

        sm = SessionManager(session_name="test-session")
        result = await sm.get_or_create_graph()

        # Should call create_na_instance
        mock_create.assert_called_once()
        # Should return NeptuneAnalyticsClient object
        assert isinstance(result, NeptuneAnalyticsClient)
        assert result.graph_id == "test-session-graph-id"

    @patch("boto3.client")
    def test_list_graphs_with_details(self, mock_boto3_client):
        """Test listing graphs with full details."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {
                    "name": "graph-1",
                    "id": "g-1",
                    "status": "AVAILABLE",
                    "endpoint": "test-endpoint",
                    "provisionedMemory": 16,
                }
            ]
        }

        sm = SessionManager()
        graphs = sm.list_graphs()
        assert len(graphs) == 1
        assert isinstance(graphs[0], NeptuneAnalyticsClient)
        assert graphs[0].details is not None
        assert "endpoint" in graphs[0].details
        assert "provisionedMemory" in graphs[0].details

    @patch("boto3.client")
    def test_get_graph_success(self, mock_boto3_client):
        """Test getting a graph by ID successfully."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {
                    "name": "g-1",
                    "id": "graph-1",
                    "status": "AVAILABLE",
                    "endpoint": "test-endpoint",
                    "provisionedMemory": 16,
                },
            ]
        }

        sm = SessionManager()
        graph = sm.get_graph("graph-1")

        assert isinstance(graph, NeptuneAnalyticsClient)
        assert graph.graph_id == "graph-1"

    @patch("boto3.client")
    def test_get_graph_failed(self, mock_boto3_client):
        """Test listing graphs with full details."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {
                    "name": "graph-1",
                    "id": "g-1",
                    "status": "AVAILABLE",
                    "endpoint": "test-endpoint",
                    "provisionedMemory": 16,
                },
            ]
        }

        sm = SessionManager()
        with pytest.raises(Exception):
            sm.get_graph("g-2")

    @patch("boto3.client")
    def test_get_existing_graph_multiple_status_filters(self, mock_boto3_client):
        """Test getting existing graph with multiple status filters."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {"name": "graph-1", "id": "g-1", "status": "CREATING"},
                {"name": "graph-2", "id": "g-2", "status": "AVAILABLE"},
                {"name": "graph-3", "id": "g-3", "status": "STOPPED"},
            ]
        }

        sm = SessionManager()
        graph = sm._get_existing_graph(filter_status=["AVAILABLE", "STOPPED"])
        assert graph is not None
        assert graph.graph_id == "g-2"  # Should return first match

    @pytest.mark.asyncio
    @patch("boto3.client")
    @patch("nx_neptune.session_manager.instance_management.create_na_instance")
    async def test_create_graph_ignores_existing(self, mock_create, mock_boto3_client):
        """create_graph always creates, even when a prefix-matching graph exists."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {"name": f"test-{UUID_1}", "id": "g-old", "status": "AVAILABLE"},
                {"name": f"test-{UUID_2}", "id": "g-new", "status": "AVAILABLE"},
            ]
        }
        mock_create.return_value = "g-new"

        sm = SessionManager(session_name="test")
        result = await sm.create_graph(config={"provisionedMemory": 32})

        mock_create.assert_called_once()
        assert mock_create.call_args.kwargs["config"] == {"provisionedMemory": 32}
        assert mock_create.call_args.kwargs["graph_name_prefix"] == "test"
        assert mock_create.call_args.kwargs["on_created"] is None
        assert result.graph_id == "g-new"

    @pytest.mark.asyncio
    @patch("boto3.client")
    @patch("nx_neptune.session_manager.instance_management.create_na_instance")
    async def test_create_graph_passes_on_created(self, mock_create, mock_boto3_client):
        """create_graph forwards on_created to create_na_instance."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [{"name": f"test-{UUID_2}", "id": "g-new", "status": "AVAILABLE"}]
        }
        mock_create.return_value = "g-new"
        on_created = MagicMock()

        sm = SessionManager(session_name="test")
        await sm.create_graph(on_created=on_created)

        assert mock_create.call_args.kwargs["on_created"] is on_created

    @pytest.mark.asyncio
    @patch("boto3.client")
    @patch("nx_neptune.session_manager.instance_management.create_na_instance")
    async def test_create_graph_failure_does_not_reuse_existing(
        self, mock_create, mock_boto3_client
    ):
        """create_graph raises on failure instead of falling back to a matching graph."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [{"name": f"test-{UUID_1}", "id": "g-old", "status": "AVAILABLE"}]
        }
        mock_create.side_effect = Exception("create failed")

        sm = SessionManager(session_name="test")
        with pytest.raises(Exception, match="create failed"):
            await sm.create_graph()

    @pytest.mark.asyncio
    @patch("boto3.client")
    async def test_get_or_create_graph_returns_existing(self, mock_boto3_client):
        """Test get_or_create_graph when graph already exists."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        existing = graph_name("test")
        mock_client.list_graphs.return_value = {
            "graphs": [{"name": existing, "id": "g-123", "status": "AVAILABLE"}]
        }

        sm = SessionManager(session_name="test")
        result = await sm.get_or_create_graph()

        # Should return existing graph without creating new one
        assert isinstance(result, NeptuneAnalyticsClient)
        assert result.graph_id == "g-123"
        assert result.status == "AVAILABLE"
        assert result.name == existing

    @pytest.mark.asyncio
    @patch("boto3.client")
    @patch("nx_neptune.session_manager.instance_management.create_na_instance")
    async def test_get_or_create_graph_uses_graph_named_as_session(
        self, mock_create, mock_boto3_client
    ):
        """A graph named exactly as the session, such as the CloudFormation graph, is reused."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                {"name": "nx-neptune-graph", "id": "g-cfn", "status": "AVAILABLE"}
            ]
        }

        sm = SessionManager(session_name="nx-neptune-graph")
        result = await sm.get_or_create_graph()

        assert result.graph_id == "g-cfn"
        mock_create.assert_not_called()


CLEANUP_TASKS = [
    pytest.param(CleanupTask.STOP, "stop_na_instance", "stop-graph", id="stop"),
    pytest.param(CleanupTask.RESET, "reset_graph", "reset-graph", id="reset"),
    pytest.param(
        CleanupTask.DESTROY, "delete_na_instance", "delete-graph", id="destroy"
    ),
]

OPERATION = "nx_neptune.session_manager.instance_management.{}"

# Exit-time cleanup has to hold in both contexts: plain sync code, and sync code
# running inside a live event loop (a notebook cell, an async def). The second is
# the common case, since every create method is async.
IN_LOOP = [pytest.param(False, id="sync"), pytest.param(True, id="in_loop")]


def _in_context(in_loop, fn):
    """Call ``fn`` from sync code, or from inside a running event loop."""
    if not in_loop:
        return fn()

    async def runner():
        return fn()

    return asyncio.run(runner())


def _client(graph_ids=("g-1",), status="AVAILABLE", name="test"):
    """A boto3 client double whose list_graphs returns session-owned graphs."""
    client = MagicMock()
    client.get_caller_identity.return_value = {"Arn": "test-arn"}
    client.list_graphs.return_value = {
        "graphs": [
            {"name": graph_name(name, gid), "id": gid, "status": status}
            for gid in graph_ids
        ]
    }
    return client


def _recording_operation(fail_ids=()):
    """An async stand-in for an instance_management operation.

    Records which graphs were attempted and which ran to completion. A failing graph raises immediately, while the others
    need a few loop turns, so they only finish if the caller does not abort. Failure messages never mention the graph id,
    so a warning that names the id has to have got it from the cleanup itself.
    """
    attempted, completed = [], []

    async def operation(graph_id, *args, **kwargs):
        attempted.append(graph_id)
        if graph_id in fail_ids:
            raise RuntimeError("simulated AWS error")
        for _ in range(10):
            await asyncio.sleep(0)
        completed.append(graph_id)
        return graph_id

    return operation, attempted, completed


class TestSessionManagerExitCleanup:
    """__exit__ honours the configured CleanupTask, not just DESTROY."""

    @pytest.mark.parametrize("in_loop", IN_LOOP)
    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_exit_awaits_the_operation(self, task, operation_name, verb, in_loop):
        """Leaving the with-block runs the task to completion, in either context."""
        operation, attempted, completed = _recording_operation()

        with patch("boto3.client", return_value=_client()):
            with patch(OPERATION.format(operation_name), side_effect=operation):

                def body():
                    with SessionManager(session_name="test", cleanup_task=task):
                        pass

                _in_context(in_loop, body)

        assert completed == ["g-1"]

    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_exit_skips_graphs_that_are_not_available(self, task, operation_name, verb):
        """Every task is AVAILABLE-only, so a STOPPED graph is left alone."""
        with patch(
            "boto3.client", return_value=_client(graph_ids=("g-1", "g-2"))
        ) as mock_boto3:
            mock_boto3.return_value.list_graphs.return_value = {
                "graphs": [
                    {
                        "name": graph_name("test", "g-1"),
                        "id": "g-1",
                        "status": "AVAILABLE",
                    },
                    {
                        "name": graph_name("test", "g-2"),
                        "id": "g-2",
                        "status": "STOPPED",
                    },
                ]
            }
            with patch(OPERATION.format(operation_name), new_callable=AsyncMock) as op:
                with SessionManager(session_name="test", cleanup_task=task):
                    pass

        op.assert_awaited_once_with("g-1")

    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_exit_runs_even_when_the_body_raises(self, task, operation_name, verb):
        """Cleanup still runs when the body raises, and that error propagates."""
        with patch("boto3.client", return_value=_client()):
            with patch(OPERATION.format(operation_name), new_callable=AsyncMock) as op:
                with pytest.raises(ValueError, match="boom"):
                    with SessionManager(session_name="test", cleanup_task=task):
                        raise ValueError("boom")

        op.assert_awaited_once_with("g-1")

    @patch("boto3.client")
    def test_exit_with_no_cleanup_task_touches_nothing(self, mock_boto3_client):
        """The default session performs no cleanup on exit."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [{"name": graph_name("test"), "id": "g-1", "status": "AVAILABLE"}]
        }

        with patch(
            "nx_neptune.session_manager.instance_management.stop_na_instance",
            new_callable=AsyncMock,
        ) as mock_stop:
            with SessionManager(session_name="test"):
                pass

        mock_stop.assert_not_awaited()
        mock_client.stop_graph.assert_not_called()


class TestSessionMembership:
    """Which graphs a session owns, and so which ones cleanup may touch.

    ``__exit__`` -> ``_graph_bulk_operation`` -> ``list_graphs`` all narrow down
    to ``instance_management._is_session_graph``, so a bug here either leaks a
    graph or stops one belonging to a different session. The rule itself is
    covered by ``test_instance_management.test_is_session_graph``; what matters
    here is that this is the rule the session cleanup path actually applies.
    """

    @staticmethod
    def _graph_entry(name, graph_id):
        return {"name": name, "id": graph_id, "status": "AVAILABLE"}

    @patch("boto3.client")
    def test_list_graphs_applies_the_shared_membership_rule(self, mock_boto3_client):
        """A session sees its own graphs and no one else's.

        The hyphenated-sibling row is the one a prefix test gets wrong: session
        names here are routinely hyphenated, so ``test`` and ``test-sibling``
        coexist in one account, and under ``startswith('test-')`` session
        ``test`` would claim every ``test-sibling-<uuid>`` graph. This PR is
        what makes RESET actually run on exit, which wipes data with
        ``skip_snapshot=True``, while DESTROY deletes without a snapshot.
        """
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_client.list_graphs.return_value = {
            "graphs": [
                # this session's own: the generated '{prefix}-{uuid4}' shape
                self._graph_entry(graph_name("test"), "g-own"),
                # and a graph named exactly the session, e.g. one created by
                # the CloudFormation template
                self._graph_entry("test", "g-cfn"),
                self._graph_entry(graph_name("testing"), "g-other-session"),
                self._graph_entry(graph_name("test-sibling"), "g-sibling"),
                self._graph_entry("testgraph", "g-no-separator"),
                self._graph_entry("test-abc123", "g-not-generated"),
                self._graph_entry(graph_name("other-test"), "g-unanchored"),
                # a uuid is lowercase hex, so the shape alone is not enough
                self._graph_entry(
                    "test-ABCDEF01-1234-5678-9ABC-DEF012345678", "g-uppercase"
                ),
                # list_graphs can return an entry with no name at all
                self._graph_entry(None, "g-nameless"),
            ]
        }

        graphs = SessionManager(session_name="test").list_graphs()

        assert [g.graph_id for g in graphs] == ["g-own", "g-cfn"]

    @staticmethod
    def _client(name):
        client = MagicMock()
        client.get_caller_identity.return_value = {"Arn": "test-arn"}
        client.list_graphs.return_value = {
            "graphs": [{"name": name, "id": "g-1", "status": "AVAILABLE"}]
        }
        return client

    @pytest.mark.parametrize(
        "name",
        [
            "testgraph",
            "testing-1",
            graph_name("testing"),
            graph_name("test-sibling"),
            "test-abc123",
        ],
    )
    def test_exit_skips_a_non_session_graph(self, name):
        """Cleanup may not claim a graph that is not this session's own."""
        client = self._client(name)

        with patch("boto3.client", return_value=client):
            with patch(
                "nx_neptune.session_manager.instance_management.stop_na_instance",
                new_callable=AsyncMock,
            ) as mock_stop:
                with SessionManager(session_name="test", cleanup_task=CleanupTask.STOP):
                    pass

        mock_stop.assert_not_awaited()

    def test_exit_stops_a_session_graph(self):
        """Cleanup acts on a graph named '{session_name}-{uuid4}'."""
        client = self._client(graph_name("test"))

        with patch("boto3.client", return_value=client):
            with patch(
                "nx_neptune.session_manager.instance_management.stop_na_instance",
                new_callable=AsyncMock,
            ) as mock_stop:
                with SessionManager(session_name="test", cleanup_task=CleanupTask.STOP):
                    pass

        mock_stop.assert_awaited_once_with("g-1")


class TestCreateMultipleInstances:
    """create_multiple_instances must honour its list[str] return annotation."""

    @pytest.mark.asyncio
    @patch("boto3.client")
    @patch(
        "nx_neptune.session_manager.instance_management.create_na_instance",
        new_callable=AsyncMock,
    )
    async def test_returns_the_created_graph_ids(self, mock_create, mock_boto3_client):
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        mock_create.side_effect = ["g-1", "g-2"]

        result = await SessionManager(session_name="test").create_multiple_instances(2)

        assert result == ["g-1", "g-2"]

    @pytest.mark.asyncio
    @patch("boto3.client")
    async def test_returns_an_empty_list_for_zero(self, mock_boto3_client):
        """count=0 asks for nothing, which is an empty list - not None."""
        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}

        result = await SessionManager(session_name="test").create_multiple_instances(0)

        assert result == []


# (cleanup task, instance_management function it must run, aws CLI verb)
def _mixed_client(statuses):
    """A boto3 client double with one session graph per ``{graph_id: status}``."""
    client = MagicMock()
    client.get_caller_identity.return_value = {"Arn": "test-arn"}
    client.list_graphs.return_value = {
        "graphs": [
            {"name": graph_name("test", gid), "id": gid, "status": status}
            for gid, status in statuses.items()
        ]
    }
    return client


class TestExitCleanupDestroyStatusPolicy:
    """DESTROY deletes AVAILABLE graphs only; every other status is skipped."""

    def _exit(
        self, statuses, task=CleanupTask.DESTROY, operation_name="delete_na_instance"
    ):
        operation, attempted, completed = _recording_operation()
        with patch("boto3.client", return_value=_mixed_client(statuses)):
            with patch(OPERATION.format(operation_name), side_effect=operation):
                with SessionManager(session_name="test", cleanup_task=task):
                    pass
        return attempted, completed

    def test_destroy_leaves_a_stopped_graph_alone(self):
        """A STOPPED graph may be someone else's data under a matching prefix.

        Session membership is a name-prefix match, not a record of what this
        session created, and delete_na_instance clears deletion protection and
        skips the snapshot - so a graph stopped to preserve its data must not be
        deleted on the way out.
        """
        attempted, completed = self._exit({"g-1": "STOPPED"})

        assert attempted == []

    def test_destroy_skips_a_transitional_graph_and_warns(self, caplog):
        """A CREATING graph is not deletable here: no call, and the skip is logged."""
        with caplog.at_level(logging.WARNING):
            attempted, completed = self._exit({"g-1": "CREATING"})

        assert attempted == []
        assert any(
            "g-1" in r.getMessage() and "CREATING" in r.getMessage()
            for r in caplog.records
        )

    @pytest.mark.parametrize("status", ["DELETING", "UPDATING"])
    def test_destroy_skips_other_transitional_states(self, status):
        attempted, completed = self._exit({"g-1": status})

        assert attempted == []

    def test_destroy_handles_a_mixed_session(self):
        """Only AVAILABLE is deleted; STOPPED and CREATING are left alone."""
        attempted, completed = self._exit(
            {"g-1": "AVAILABLE", "g-2": "STOPPED", "g-3": "CREATING"}
        )

        assert attempted == ["g-1"]
        assert completed == ["g-1"]

    @pytest.mark.parametrize(
        "task,operation_name",
        [
            pytest.param(CleanupTask.STOP, "stop_na_instance", id="stop"),
            pytest.param(CleanupTask.RESET, "reset_graph", id="reset"),
            pytest.param(CleanupTask.DESTROY, "delete_na_instance", id="destroy"),
        ],
    )
    def test_no_task_widens_to_stopped(self, task, operation_name):
        """Regression guard: every cleanup task stays AVAILABLE-only."""
        attempted, completed = self._exit({"g-1": "STOPPED"}, task, operation_name)

        assert attempted == []

    @pytest.mark.asyncio
    async def test_public_destroy_all_graphs_leaves_a_stopped_graph_alone(self):
        """The public API follows the same policy as the exit path."""
        operation, attempted, completed = _recording_operation()

        with patch("boto3.client", return_value=_mixed_client({"g-1": "STOPPED"})):
            with patch(OPERATION.format("delete_na_instance"), side_effect=operation):
                await SessionManager(session_name="test").destroy_all_graphs()

        assert attempted == []

    @pytest.mark.asyncio
    async def test_public_destroy_graph_leaves_a_stopped_graph_alone(self):
        """Named-graph destroy follows it too, not just the bulk sweep."""
        operation, attempted, completed = _recording_operation()

        with patch("boto3.client", return_value=_mixed_client({"g-1": "STOPPED"})):
            with patch(OPERATION.format("delete_na_instance"), side_effect=operation):
                await SessionManager(session_name="test").destroy_graph(
                    graph_name("test", "g-1")
                )

        assert attempted == []


class TestExitCleanupAttemptsEveryGraph:
    """AC3: one failing graph must not abandon the others."""

    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_every_graph_is_attempted_when_the_middle_one_fails(
        self, task, operation_name, verb
    ):
        """AC3: g-1 and g-3 run to completion although g-2 fails."""
        operation, attempted, completed = _recording_operation(fail_ids={"g-2"})

        with patch("boto3.client", return_value=_client(("g-1", "g-2", "g-3"))):
            with patch(OPERATION.format(operation_name), side_effect=operation):
                with pytest.raises(ValueError, match="body"):
                    with SessionManager(session_name="test", cleanup_task=task):
                        raise ValueError("body")

        assert sorted(attempted) == ["g-1", "g-2", "g-3"]
        assert sorted(completed) == ["g-1", "g-3"]

    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_the_failure_is_still_reported_after_attempting_all(
        self, task, operation_name, verb
    ):
        """AC3: finishing the others does not hide the failure from a clean body."""
        operation, attempted, completed = _recording_operation(fail_ids={"g-2"})

        with patch("boto3.client", return_value=_client(("g-1", "g-2", "g-3"))):
            with patch(OPERATION.format(operation_name), side_effect=operation):
                with pytest.raises(RuntimeError, match="simulated AWS error"):
                    with SessionManager(session_name="test", cleanup_task=task):
                        pass

        assert sorted(completed) == ["g-1", "g-3"]


class TestExitCleanupFailureReporting:
    """AC4: the STOP failure contract holds for every cleanup task."""

    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_failure_does_not_mask_the_body_exception(self, task, operation_name, verb):
        """AC4: the caller sees their own error, not the cleanup's."""
        with patch("boto3.client", return_value=_client()):
            with patch(
                OPERATION.format(operation_name),
                new_callable=AsyncMock,
                side_effect=RuntimeError("cleanup failed"),
            ):
                with pytest.raises(ValueError, match="THE REAL ERROR"):
                    with SessionManager(session_name="test", cleanup_task=task):
                        raise ValueError("THE REAL ERROR")

    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_failure_raises_when_the_body_succeeded(self, task, operation_name, verb):
        """AC4: with no body error to preserve, a failed cleanup must not pass silently."""
        with patch("boto3.client", return_value=_client()):
            with patch(
                OPERATION.format(operation_name),
                new_callable=AsyncMock,
                side_effect=RuntimeError("cleanup failed"),
            ):
                with pytest.raises(RuntimeError, match="cleanup failed"):
                    with SessionManager(session_name="test", cleanup_task=task):
                        pass

    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_warning_names_the_failing_graph(self, task, operation_name, verb, caplog):
        """AC4: the WARNING identifies the graph that failed, and only that one."""
        operation, attempted, completed = _recording_operation(fail_ids={"g-2"})

        with caplog.at_level(logging.WARNING, logger="nx_neptune.session_manager"):
            with patch("boto3.client", return_value=_client(("g-1", "g-2"))):
                with patch(OPERATION.format(operation_name), side_effect=operation):
                    with pytest.raises(ValueError, match="body"):
                        with SessionManager(session_name="test", cleanup_task=task):
                            raise ValueError("body")

        warnings = [
            r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
        ]
        assert any("g-2" in message for message in warnings)
        assert not any("g-1" in message for message in warnings)

    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_warning_carries_the_remediation_command(
        self, task, operation_name, verb, caplog
    ):
        """AC4: the WARNING gives the task-appropriate manual aws command."""
        with caplog.at_level(logging.WARNING, logger="nx_neptune.session_manager"):
            with patch("boto3.client", return_value=_client()):
                with patch(
                    OPERATION.format(operation_name),
                    new_callable=AsyncMock,
                    side_effect=RuntimeError("cleanup failed"),
                ):
                    with pytest.raises(ValueError, match="body"):
                        with SessionManager(session_name="test", cleanup_task=task):
                            raise ValueError("body")

        warnings = [
            r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
        ]
        expected = f"aws neptune-graph {verb} --graph-identifier"
        assert any(expected in message for message in warnings)

    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_one_warning_names_every_failing_graph(
        self, task, operation_name, verb, caplog
    ):
        """AC4: several failures are reported once, together, not once per graph.

        Only the first failure is re-raised, so a per-graph log beside the
        summary repeated the same remediation text per failure while the
        summary itself named no graph at all.
        """
        operation, attempted, completed = _recording_operation(fail_ids={"g-1", "g-3"})

        with caplog.at_level(logging.WARNING, logger="nx_neptune.session_manager"):
            with patch("boto3.client", return_value=_client(("g-1", "g-2", "g-3"))):
                with patch(OPERATION.format(operation_name), side_effect=operation):
                    with pytest.raises(ValueError, match="body"):
                        with SessionManager(session_name="test", cleanup_task=task):
                            raise ValueError("body")

        warnings = [
            r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
        ]
        assert len(warnings) == 1
        assert "g-1" in warnings[0]
        assert "g-3" in warnings[0]
        assert "g-2" not in warnings[0]
        assert completed == ["g-2"]


def _cancelled_operation():
    """A cleanup operation whose graph is cancelled mid-cleanup.

    The coroutine raising CancelledError is what makes asyncio.gather(...,
    return_exceptions=True) hand it back as a *returned value* (a BaseException
    that is not an Exception) rather than raising it from the gather.
    """
    attempted = []

    async def operation(graph_id, *args, **kwargs):
        attempted.append(graph_id)
        await asyncio.sleep(0)
        raise asyncio.CancelledError()

    return operation, attempted


class TestExitCleanupBaseExceptionFailure:
    """AC4: a non-Exception BaseException (CancelledError) from cleanup is a failure too."""

    @pytest.mark.parametrize("in_loop", IN_LOOP)
    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_cancelled_cleanup_does_not_mask_the_body_exception(
        self, task, operation_name, verb, in_loop, caplog
    ):
        """The body's ValueError wins and the failure is still reported."""
        operation, attempted = _cancelled_operation()

        with caplog.at_level(logging.WARNING, logger="nx_neptune.session_manager"):
            with patch("boto3.client", return_value=_client()):
                with patch(OPERATION.format(operation_name), side_effect=operation):

                    def body():
                        with pytest.raises(ValueError, match="THE REAL ERROR"):
                            with SessionManager(session_name="test", cleanup_task=task):
                                raise ValueError("THE REAL ERROR")

                    _in_context(in_loop, body)

        assert attempted == ["g-1"]
        warnings = [
            r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
        ]
        expected = f"aws neptune-graph {verb} --graph-identifier"
        assert any(expected in message for message in warnings)

    @pytest.mark.parametrize("in_loop", IN_LOOP)
    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_cancelled_cleanup_raises_when_the_body_succeeded(
        self, task, operation_name, verb, in_loop
    ):
        """A cancelled cleanup with a clean body is not silent."""
        operation, attempted = _cancelled_operation()

        with patch("boto3.client", return_value=_client()):
            with patch(OPERATION.format(operation_name), side_effect=operation):

                def body():
                    # A *child* operation was cancelled, not this caller, so the
                    # failure surfaces as an ordinary exception. Re-raising
                    # CancelledError here would let a TaskGroup, asyncio.timeout
                    # or an outer `except CancelledError` read it as the caller's
                    # own cancel and swallow a real cleanup failure.
                    with pytest.raises(RuntimeError, match="was cancelled") as exc:
                        with SessionManager(session_name="test", cleanup_task=task):
                            pass
                    assert isinstance(exc.value.__cause__, asyncio.CancelledError)

                _in_context(in_loop, body)

        assert attempted == ["g-1"]


class TestExitCleanupFailuresDoNotCarryBetweenExits:
    """AC4: a session may be entered more than once; each exit reports its own failures."""

    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    def test_a_second_exit_does_not_report_the_first_exits_failure(
        self, task, operation_name, verb, caplog
    ):
        """The recorded failures were only cleared on a path that completed.

        When a later exit failed *before* that point - list_graphs raising, or a
        cancel interrupting the gather - the stale list survived and the warning
        named the previous exit's graph instead of the real error.
        """
        operation, _, _ = _recording_operation(fail_ids={"g-2"})
        client = _client(("g-1", "g-2"))

        with patch("boto3.client", return_value=client):
            session = SessionManager(session_name="test", cleanup_task=task)
            with patch(OPERATION.format(operation_name), side_effect=operation):
                with pytest.raises(ValueError, match="first body"):
                    with session:
                        raise ValueError("first body")

                # Only the second exit's report is under test here.
                caplog.clear()

                # The second exit fails before any graph is attempted.
                client.list_graphs.side_effect = RuntimeError("list_graphs exploded")
                with caplog.at_level(
                    logging.WARNING, logger="nx_neptune.session_manager"
                ):
                    with pytest.raises(ValueError, match="second body"):
                        with session:
                            raise ValueError("second body")

        warnings = [
            r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
        ]
        assert len(warnings) == 1
        assert "list_graphs exploded" in warnings[0]
        assert "g-2" not in warnings[0], "stale failure from the first exit"


class TestBulkCleanupTaskRequiresSessionName:
    """AC5: STOP, RESET and DESTROY all refuse to be built without a session_name."""

    @pytest.mark.parametrize(
        "task",
        [CleanupTask.STOP, CleanupTask.RESET, CleanupTask.DESTROY],
        ids=["stop", "reset", "destroy"],
    )
    def test_construction_without_a_session_name_raises(self, task):
        """AC5: an empty selection would match every graph in the account/region."""
        with patch("boto3.client", return_value=_client()):
            with pytest.raises(ValueError, match="session_name"):
                SessionManager(cleanup_task=task)

    def test_cleanup_task_none_does_not_require_a_session_name(self):
        """AC5 boundary: NONE targets nothing, so it needs no scope."""
        with patch("boto3.client", return_value=_client()):
            sm = SessionManager(cleanup_task=CleanupTask.NONE)

        assert sm.cleanup_task == CleanupTask.NONE


class TestPublicBulkMethodsStillRaise:
    """AC6: awaiting a public bulk method directly surfaces failures as exceptions."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "method,operation_name,status",
        [
            pytest.param("stop_all_graphs", "stop_na_instance", "AVAILABLE", id="stop"),
            pytest.param(
                "start_all_graphs", "start_na_instance", "STOPPED", id="start"
            ),
            pytest.param("reset_all_graphs", "reset_graph", "AVAILABLE", id="reset"),
            pytest.param(
                "destroy_all_graphs", "delete_na_instance", "AVAILABLE", id="destroy"
            ),
        ],
    )
    async def test_a_failing_graph_raises_instead_of_being_returned(
        self, method, operation_name, status
    ):
        """AC6: the failure is raised, not tucked into the returned list."""
        operation, attempted, completed = _recording_operation(fail_ids={"g-2"})

        with patch("boto3.client", return_value=_client(("g-1", "g-2", "g-3"), status)):
            with patch(OPERATION.format(operation_name), side_effect=operation):
                sm = SessionManager(session_name="test")
                with pytest.raises(RuntimeError, match="simulated AWS error"):
                    await getattr(sm, method)()

    @pytest.mark.asyncio
    async def test_success_returns_one_result_per_graph(self):
        """AC6: the success contract (a result per graph) is unchanged."""
        operation, attempted, completed = _recording_operation()

        with patch("boto3.client", return_value=_client(("g-1", "g-2"))):
            with patch(OPERATION.format("stop_na_instance"), side_effect=operation):
                result = await SessionManager(session_name="test").stop_all_graphs()

        assert sorted(result) == ["g-1", "g-2"]


class TestExitCleanupInterruptsAlwaysPropagate:
    """KeyboardInterrupt / SystemExit are control flow, never "cleanup failures".

    Cleanup polls for minutes, so Ctrl-C during exit is an ordinary event. Even
    when the ``with`` body already raised, the interrupt must propagate; every
    other BaseException (e.g. CancelledError) still lets the body's error win.
    """

    INTERRUPTS = [
        pytest.param(KeyboardInterrupt, id="keyboard-interrupt"),
        pytest.param(lambda: SystemExit(3), id="system-exit"),
    ]

    @staticmethod
    def _session_interrupted_during_cleanup(factory):
        with patch("boto3.client", return_value=_client()):
            sm = SessionManager(session_name="test", cleanup_task=CleanupTask.STOP)
        return sm, type(factory())

    @pytest.mark.parametrize("in_loop", IN_LOOP)
    @pytest.mark.parametrize("factory", INTERRUPTS)
    def test_interrupt_in_cleanup_beats_the_body_exception(
        self, factory, in_loop, caplog
    ):
        """Cleanup interrupted while the body raised ValueError: interrupt wins."""
        sm, interrupt_type = self._session_interrupted_during_cleanup(factory)

        with caplog.at_level(logging.WARNING, logger="nx_neptune.session_manager"):
            with patch.object(sm, "list_graphs", side_effect=factory()):

                def body():
                    with pytest.raises(interrupt_type):
                        with sm:
                            raise ValueError("body error")

                _in_context(in_loop, body)

        warnings = [
            r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
        ]
        expected = "aws neptune-graph stop-graph --graph-identifier"
        assert any(expected in message for message in warnings)

    @pytest.mark.parametrize("in_loop", IN_LOOP)
    @pytest.mark.parametrize("factory", INTERRUPTS)
    def test_interrupt_in_cleanup_propagates_when_the_body_succeeded(
        self, factory, in_loop
    ):
        """Regression guard: clean body, interrupt still raised."""
        sm, interrupt_type = self._session_interrupted_during_cleanup(factory)

        with patch.object(sm, "list_graphs", side_effect=factory()):

            def body():
                with pytest.raises(interrupt_type):
                    with sm:
                        pass

            _in_context(in_loop, body)

    def test_cancelled_error_in_cleanup_still_lets_the_body_exception_win(self):
        """Contract guard: only KeyboardInterrupt/SystemExit escape."""
        with patch("boto3.client", return_value=_client()):
            sm = SessionManager(session_name="test", cleanup_task=CleanupTask.STOP)
        with patch.object(sm, "list_graphs", side_effect=asyncio.CancelledError()):
            with pytest.raises(ValueError, match="body error"):
                with sm:
                    raise ValueError("body error")


class TestSelectGraphIdsStatusIsNotSubstringMatched:
    """A bare ``str`` status must be compared by equality, not substring.

    ``_select_graph_ids`` wraps a ``str`` into a tuple so ``graph.status in
    status_to_check`` is a membership test; without the wrap, ``in`` on a str is
    substring matching. This is regression protection, not a reachable defect:
    no real Neptune Analytics status is a proper substring of AVAILABLE or
    STOPPED.
    """

    @staticmethod
    def _select(status, wanted):
        with patch("boto3.client", return_value=_client(status=status)):
            sm = SessionManager(session_name="test", cleanup_task=CleanupTask.NONE)
            return sm._select_graph_ids(wanted, [])

    @pytest.mark.parametrize(
        "wanted,status",
        [("AVAILABLE", s) for s in ("A", "ABLE", "LAB", "")]
        + [("STOPPED", s) for s in ("S", "PPED", "STOP", "")],
    )
    def test_proper_substring_is_not_selected(self, wanted, status):
        assert self._select(status, wanted) == []

    def test_exact_status_is_still_selected(self):
        assert self._select("AVAILABLE", "AVAILABLE") == ["g-1"]

    @pytest.mark.parametrize("status", ["A", "ABLE", ""])
    def test_substring_status_graph_is_not_stopped_on_exit(self, status):
        with patch("boto3.client", return_value=_client(status=status)):
            with patch(
                OPERATION.format("stop_na_instance"), new_callable=AsyncMock
            ) as op:
                with SessionManager(session_name="test", cleanup_task=CleanupTask.STOP):
                    pass

        op.assert_not_awaited()


async def _ticker(counter):
    """Append to ``counter`` on every loop turn, to show the loop is still live."""
    while True:
        counter.append(None)
        await asyncio.sleep(0)


def _slow_operation():
    """An instance_management stand-in that yields to the loop while it works."""
    completed = []

    async def operation(graph_id, *args, **kwargs):
        for _ in range(5):
            await asyncio.sleep(0.01)
        completed.append(graph_id)
        return graph_id

    return operation, completed


class TestAsyncContextManagerCleanup:
    """``async with`` is the supported path in async code: it awaits cleanup."""

    @pytest.mark.asyncio
    async def test_aenter_returns_the_session(self):
        with patch("boto3.client", return_value=_client()):
            sm = SessionManager(session_name="test", cleanup_task=CleanupTask.NONE)
            async with sm as entered:
                assert entered is sm

    @pytest.mark.asyncio
    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    async def test_aexit_awaits_the_operation(self, task, operation_name, verb):
        """Every task runs to completion on the way out of an ``async with``."""
        operation, completed = _slow_operation()

        with patch("boto3.client", return_value=_client()):
            with patch(OPERATION.format(operation_name), side_effect=operation):
                async with SessionManager(session_name="test", cleanup_task=task):
                    pass

        assert completed == ["g-1"]

    @pytest.mark.asyncio
    async def test_aexit_with_no_cleanup_task_touches_nothing(self):
        with patch("boto3.client", return_value=_client()):
            with patch(
                OPERATION.format("stop_na_instance"), new_callable=AsyncMock
            ) as op:
                async with SessionManager(session_name="test"):
                    pass

        op.assert_not_awaited()


class TestAsyncExitDoesNotBlockTheCallersLoop:
    """The regression the sync hook causes in async code, and the async fix.

    ``__exit__`` is synchronous, so inside a running loop it has to bridge to a
    worker thread and block that loop until cleanup finishes - which is also why
    Ctrl-C is held for the duration. ``__aexit__`` awaits on the caller's loop
    instead, so other tasks keep running. Asserting on a concurrent task is what
    distinguishes the two; mocking the cleanup to raise cannot see it.
    """

    @pytest.mark.asyncio
    async def test_async_exit_leaves_the_loop_running(self):
        operation, completed = _slow_operation()
        ticks = []
        ticker = asyncio.create_task(_ticker(ticks))

        with patch("boto3.client", return_value=_client()):
            with patch(OPERATION.format("stop_na_instance"), side_effect=operation):
                async with SessionManager(
                    session_name="test", cleanup_task=CleanupTask.STOP
                ):
                    pass

        ticker.cancel()
        assert completed == ["g-1"]
        assert ticks, "the caller's loop made no progress during `async with` cleanup"

    @pytest.mark.asyncio
    async def test_sync_exit_inside_a_loop_blocks_it(self):
        """Documents why ``async with`` exists: the thread bridge stalls the loop."""
        operation, completed = _slow_operation()
        ticks = []
        ticker = asyncio.create_task(_ticker(ticks))
        await asyncio.sleep(0)
        ticks.clear()

        with patch("boto3.client", return_value=_client()):
            with patch(OPERATION.format("stop_na_instance"), side_effect=operation):
                with SessionManager(session_name="test", cleanup_task=CleanupTask.STOP):
                    pass

        ticker.cancel()
        assert completed == ["g-1"]
        assert ticks == [], "expected the sync exit to block the caller's loop"

    @pytest.mark.asyncio
    async def test_sync_exit_inside_a_loop_warns_and_points_at_async_with(self, caplog):
        with caplog.at_level(logging.WARNING):
            with patch("boto3.client", return_value=_client()):
                with patch(
                    OPERATION.format("stop_na_instance"), new_callable=AsyncMock
                ):
                    with SessionManager(
                        session_name="test", cleanup_task=CleanupTask.STOP
                    ):
                        pass

        assert any("async with" in r.getMessage() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_async_exit_does_not_warn(self):
        """The supported path must stay quiet, or the warning becomes noise."""
        with patch("boto3.client", return_value=_client()):
            with patch(OPERATION.format("stop_na_instance"), new_callable=AsyncMock):
                with patch("nx_neptune.session_manager.logger") as mock_logger:
                    async with SessionManager(
                        session_name="test", cleanup_task=CleanupTask.STOP
                    ):
                        pass

        mock_logger.warning.assert_not_called()

    def test_sync_exit_outside_a_loop_does_not_warn(self):
        """Synchronous callers are a supported path too, so no warning there."""
        with patch("boto3.client", return_value=_client()):
            with patch(OPERATION.format("stop_na_instance"), new_callable=AsyncMock):
                with patch("nx_neptune.session_manager.logger") as mock_logger:
                    with SessionManager(
                        session_name="test", cleanup_task=CleanupTask.STOP
                    ):
                        pass

        mock_logger.warning.assert_not_called()


class TestAsyncExitFailureHandling:
    """``__aexit__`` must share ``__exit__``'s failure contract, not re-derive it."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    async def test_failure_does_not_mask_the_body_exception(
        self, task, operation_name, verb
    ):
        with patch("boto3.client", return_value=_client()):
            with patch(
                OPERATION.format(operation_name),
                new_callable=AsyncMock,
                side_effect=RuntimeError("cleanup failed"),
            ):
                with pytest.raises(ValueError, match="THE REAL ERROR"):
                    async with SessionManager(session_name="test", cleanup_task=task):
                        raise ValueError("THE REAL ERROR")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    async def test_failure_raises_when_the_body_succeeded(
        self, task, operation_name, verb
    ):
        with patch("boto3.client", return_value=_client()):
            with patch(
                OPERATION.format(operation_name),
                new_callable=AsyncMock,
                side_effect=RuntimeError("cleanup failed"),
            ):
                with pytest.raises(RuntimeError, match="cleanup failed"):
                    async with SessionManager(session_name="test", cleanup_task=task):
                        pass

    @pytest.mark.asyncio
    @pytest.mark.parametrize("task,operation_name,verb", CLEANUP_TASKS)
    async def test_failure_warning_carries_the_remediation_command(
        self, task, operation_name, verb, caplog
    ):
        with caplog.at_level(logging.WARNING):
            with patch("boto3.client", return_value=_client()):
                with patch(
                    OPERATION.format(operation_name),
                    new_callable=AsyncMock,
                    side_effect=RuntimeError("cleanup failed"),
                ):
                    with pytest.raises(RuntimeError):
                        async with SessionManager(
                            session_name="test", cleanup_task=task
                        ):
                            pass

        assert any(
            f"aws neptune-graph {verb}" in r.getMessage() for r in caplog.records
        )

    @pytest.mark.asyncio
    async def test_interrupt_in_cleanup_beats_the_body_exception(self):
        """Ctrl-C is control flow, not a cleanup failure: it must still win."""
        with patch("boto3.client", return_value=_client()):
            sm = SessionManager(session_name="test", cleanup_task=CleanupTask.STOP)
        with patch.object(sm, "list_graphs", side_effect=KeyboardInterrupt()):
            with pytest.raises(KeyboardInterrupt):
                async with sm:
                    raise ValueError("body error")

    @pytest.mark.asyncio
    async def test_cancelled_cleanup_still_lets_the_body_exception_win(self):
        with patch("boto3.client", return_value=_client()):
            sm = SessionManager(session_name="test", cleanup_task=CleanupTask.STOP)
        with patch.object(sm, "list_graphs", side_effect=asyncio.CancelledError()):
            with pytest.raises(ValueError, match="body error"):
                async with sm:
                    raise ValueError("body error")


class TestAsyncExitCancellationReachesTheCaller:
    """A cancellation *of the caller* must not be reported as a cleanup failure.

    ``asyncio.timeout`` and ``TaskGroup`` are built on cancelling the task and
    observing the ``CancelledError`` come back out. If ``__aexit__`` logs it and
    lets a pending body exception win instead, ``timeout`` never converts it to
    ``TimeoutError`` and a ``TaskGroup`` cannot finish unwinding. That is
    distinct from the ``CancelledError`` that ``gather(return_exceptions=True)``
    hands back for a cancelled child operation, which really is a failure.
    """

    @staticmethod
    def _slow_stop(seconds=5):
        async def stop(graph_id, *args, **kwargs):
            await asyncio.sleep(seconds)

        return stop

    @pytest.mark.asyncio
    async def test_timeout_during_cleanup_beats_the_body_exception(self):
        """The reviewer's case: TimeoutError must surface, not the body's error."""
        with patch("boto3.client", return_value=_client()):
            with patch(
                OPERATION.format("stop_na_instance"), side_effect=self._slow_stop()
            ):
                with pytest.raises(TimeoutError):
                    async with asyncio.timeout(0.05):
                        async with SessionManager(
                            session_name="test", cleanup_task=CleanupTask.STOP
                        ):
                            raise ValueError("body error")

    @pytest.mark.asyncio
    async def test_timeout_during_cleanup_when_the_body_succeeded(self):
        with patch("boto3.client", return_value=_client()):
            with patch(
                OPERATION.format("stop_na_instance"), side_effect=self._slow_stop()
            ):
                with pytest.raises(TimeoutError):
                    async with asyncio.timeout(0.05):
                        async with SessionManager(
                            session_name="test", cleanup_task=CleanupTask.STOP
                        ):
                            pass

    @pytest.mark.asyncio
    async def test_an_explicit_task_cancel_during_cleanup_propagates(self):
        """A plain task.cancel() is a cancellation too, not a cleanup failure."""

        async def body():
            with patch("boto3.client", return_value=_client()):
                with patch(
                    OPERATION.format("stop_na_instance"), side_effect=self._slow_stop()
                ):
                    async with SessionManager(
                        session_name="test", cleanup_task=CleanupTask.STOP
                    ):
                        raise ValueError("body error")

        task = asyncio.create_task(body())
        await asyncio.sleep(0.05)
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

    @pytest.mark.asyncio
    async def test_a_child_cancellation_is_still_a_cleanup_failure(self):
        """The other CancelledError: gather returns it as a value for one graph.

        Nothing cancelled the caller here, so this stays a cleanup failure and
        must not displace the body's exception.
        """

        async def cancelled_stop(graph_id, *args, **kwargs):
            raise asyncio.CancelledError()

        with patch("boto3.client", return_value=_client()):
            with patch(
                OPERATION.format("stop_na_instance"), side_effect=cancelled_stop
            ):
                with pytest.raises(ValueError, match="body error"):
                    async with SessionManager(
                        session_name="test", cleanup_task=CleanupTask.STOP
                    ):
                        raise ValueError("body error")

    @pytest.mark.asyncio
    async def test_failure_warning_names_the_exception_type(self, caplog):
        """repr, not str: str(CancelledError()) is empty and named no cause."""

        async def cancelled_stop(graph_id, *args, **kwargs):
            raise asyncio.CancelledError()

        with caplog.at_level(logging.WARNING):
            with patch("boto3.client", return_value=_client()):
                with patch(
                    OPERATION.format("stop_na_instance"), side_effect=cancelled_stop
                ):
                    # The child's cancel surfaces as an ordinary exception; the
                    # warning still renders the CancelledError itself.
                    with pytest.raises(RuntimeError, match="was cancelled"):
                        async with SessionManager(
                            session_name="test", cleanup_task=CleanupTask.STOP
                        ):
                            pass

        assert any("CancelledError" in r.getMessage() for r in caplog.records)

    @pytest.mark.asyncio
    @patch("nx_neptune.session_manager.instance_management")
    @patch("boto3.client")
    async def test_import_from_csv_session_graph_does_not_scale(
        self, mock_boto3_client, mock_im
    ):
        """A session graph re-raises InsufficientMemory instead of scaling."""
        from botocore.exceptions import ClientError

        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}

        err = ClientError(
            {"Error": {"Code": "InsufficientMemory", "Message": "too small"}},
            "ImportTask",
        )

        async def _raise(*_a, **_k):
            raise err

        mock_im.import_csv_from_s3.side_effect = _raise

        sm = SessionManager(session_name="test")
        graph = NeptuneAnalyticsClient(
            graph_id="g-session", client=mock_client, name="test", status="AVAILABLE"
        )
        # Session graph: computeConfiguration.graphSession present, and
        # provisionedMemory omitted (as a real session graph may report).
        sm.get_graph = MagicMock(
            return_value=NeptuneAnalyticsClient(
                graph_id="g-session",
                client=mock_client,
                name="test",
                status="AVAILABLE",
                details={
                    "computeConfiguration": {"graphSession": {"minMemory": 8}},
                },
            )
        )

        with pytest.raises(ClientError):
            await sm.import_from_csv(graph, "s3://bucket/prefix/", max_size=256)

        mock_im.update_na_instance_size.assert_not_called()

    @pytest.mark.asyncio
    @patch("nx_neptune.session_manager.instance_management")
    @patch("boto3.client")
    async def test_import_from_csv_provisioned_graph_scales(
        self, mock_boto3_client, mock_im
    ):
        """A provisioned graph scales up once on InsufficientMemory, then succeeds."""
        from botocore.exceptions import ClientError

        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}

        err = ClientError(
            {"Error": {"Code": "InsufficientMemory", "Message": "too small"}},
            "ImportTask",
        )
        calls = {"n": 0}

        async def _first_fail_then_ok(*_a, **_k):
            calls["n"] += 1
            if calls["n"] == 1:
                raise err
            return "task-ok"

        mock_im.import_csv_from_s3.side_effect = _first_fail_then_ok

        async def _resize(*_a, **_k):
            return None

        mock_im.update_na_instance_size.side_effect = _resize

        sm = SessionManager(session_name="test")
        graph = NeptuneAnalyticsClient(
            graph_id="g-prov", client=mock_client, name="test", status="AVAILABLE"
        )
        # Provisioned graph: no graphSession.
        sm.get_graph = MagicMock(
            return_value=NeptuneAnalyticsClient(
                graph_id="g-prov",
                client=mock_client,
                name="test",
                status="AVAILABLE",
                details={"provisionedMemory": 16},
            )
        )

        result = await sm.import_from_csv(graph, "s3://bucket/prefix/", max_size=256)

        assert result == "task-ok"
        mock_im.update_na_instance_size.assert_called_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "details, scales",
        [
            ({"provisionedMemory": 16}, True),
            ({"computeConfiguration": {"provisionedGraph": {"memory": 16}}}, True),
            # No size reported: re-raise the original error, not a KeyError.
            ({"computeConfiguration": {"provisionedGraph": {}}}, False),
            # Unknown graph type: never scaled.
            ({}, False),
        ],
    )
    @patch("nx_neptune.session_manager.instance_management")
    @patch("boto3.client")
    async def test_import_from_csv_resize_reads_memory_from_either_place(
        self, mock_boto3_client, mock_im, details, scales
    ):
        from botocore.exceptions import ClientError

        mock_client = MagicMock()
        mock_boto3_client.return_value = mock_client
        mock_client.get_caller_identity.return_value = {"Arn": "test-arn"}
        err = ClientError(
            {"Error": {"Code": "InsufficientMemory", "Message": "too small"}},
            "ImportTask",
        )
        calls = {"n": 0}

        async def _first_fail_then_ok(*_a, **_k):
            calls["n"] += 1
            if calls["n"] == 1:
                raise err
            return "task-ok"

        async def _resize(*_a, **_k):
            return None

        mock_im.import_csv_from_s3.side_effect = _first_fail_then_ok
        mock_im.update_na_instance_size.side_effect = _resize

        sm = SessionManager(session_name="test")
        graph = NeptuneAnalyticsClient(
            graph_id="g-1", client=mock_client, name="test", status="AVAILABLE"
        )
        sm.get_graph = MagicMock(
            return_value=NeptuneAnalyticsClient(
                graph_id="g-1",
                client=mock_client,
                name="test",
                status="AVAILABLE",
                details=details,
            )
        )

        if scales:
            result = await sm.import_from_csv(graph, "s3://b/p/", max_size=256)
            assert result == "task-ok"
            mock_im.update_na_instance_size.assert_called_once()
        else:
            with pytest.raises(ClientError) as exc:
                await sm.import_from_csv(graph, "s3://b/p/", max_size=256)
            assert exc.value is err
            mock_im.update_na_instance_size.assert_not_called()


CALLER_ARN = "arn:aws:iam::123456789012:user/caller"
IMPORT_ROLE_ARN = "arn:aws:iam::123456789012:role/ImportRole"
ENV_ROLE_ARN = "arn:aws:iam::123456789012:role/EnvRole"
S3_LOCATION = "s3://test-bucket/data/"


def _boto3_clients():
    """Build per-service mock boto3 clients; STS identifies a caller distinct from the import role."""
    sts, iam, other = MagicMock(), MagicMock(), MagicMock()
    sts.get_caller_identity.return_value = {"Arn": CALLER_ARN}
    by_service = {"sts": sts, "iam": iam}

    def factory(*args, **kwargs):
        return by_service.get(
            kwargs.get("service_name", args[0] if args else None), other
        )

    return factory, sts, iam


@pytest.fixture
def role_env(monkeypatch):
    """Isolate role resolution from the ambient environment and NetworkX backend config."""
    import nx_neptune.na_graph as na_graph

    monkeypatch.setattr(na_graph, "NETWORKX_S3_IAM_ROLE_ARN", None)
    monkeypatch.setattr(nx.config.backends.neptune, "s3_iam_role", None)

    def set_env(value):
        monkeypatch.setattr(na_graph, "NETWORKX_S3_IAM_ROLE_ARN", value)

    return set_env


def _role_of(sm):
    return sm._s3_iam_role


class TestSessionManagerImportRole:
    """Import role resolution and use (session-import-role spec)."""

    def test_import_role_arn_is_last_parameter_of_init_and_session(self):
        """Adding import_role_arn must not shift positional callers."""
        for fn in (SessionManager.__init__, SessionManager.session):
            params = [p for p in inspect.signature(fn).parameters if p != "self"]
            assert params[-1] == "import_role_arn"
            assert params[:2] == ["session_name", "cleanup_task"]

    @patch("boto3.client")
    def test_explicit_argument_beats_caller_identity(self, mock_boto3, role_env):
        factory, sts, _ = _boto3_clients()
        mock_boto3.side_effect = factory

        sm = SessionManager(session_name="s", import_role_arn=IMPORT_ROLE_ARN)

        assert _role_of(sm) == IMPORT_ROLE_ARN
        assert _role_of(sm) != CALLER_ARN

    @patch("boto3.client")
    def test_session_classmethod_passes_import_role_arn(self, mock_boto3, role_env):
        factory, _, _ = _boto3_clients()
        mock_boto3.side_effect = factory

        sm = SessionManager.session("s", import_role_arn=IMPORT_ROLE_ARN)

        assert _role_of(sm) == IMPORT_ROLE_ARN

    @patch("boto3.client")
    def test_environment_variable_used_when_no_argument(self, mock_boto3, role_env):
        factory, _, _ = _boto3_clients()
        mock_boto3.side_effect = factory
        role_env(ENV_ROLE_ARN)

        sm = SessionManager(session_name="s")

        assert _role_of(sm) == ENV_ROLE_ARN

    @patch("boto3.client")
    def test_argument_beats_environment_variable(self, mock_boto3, role_env):
        factory, _, _ = _boto3_clients()
        mock_boto3.side_effect = factory
        role_env(ENV_ROLE_ARN)

        sm = SessionManager(session_name="s", import_role_arn=IMPORT_ROLE_ARN)

        assert _role_of(sm) == IMPORT_ROLE_ARN

    @patch("boto3.client")
    def test_configured_s3_iam_role_used_when_no_argument(
        self, mock_boto3, role_env, monkeypatch
    ):
        factory, _, _ = _boto3_clients()
        mock_boto3.side_effect = factory
        monkeypatch.setattr(nx.config.backends.neptune, "s3_iam_role", ENV_ROLE_ARN)

        sm = SessionManager(session_name="s")

        assert _role_of(sm) == ENV_ROLE_ARN

    @patch("boto3.client")
    def test_falls_back_to_caller_identity(self, mock_boto3, role_env):
        factory, sts, _ = _boto3_clients()
        mock_boto3.side_effect = factory

        sm = SessionManager(session_name="s")

        assert _role_of(sm) == CALLER_ARN
        sts.get_caller_identity.assert_called_once()

    @patch("boto3.client")
    def test_sts_not_called_when_argument_resolves_role(self, mock_boto3, role_env):
        factory, sts, _ = _boto3_clients()
        mock_boto3.side_effect = factory

        SessionManager(session_name="s", import_role_arn=IMPORT_ROLE_ARN)

        sts.get_caller_identity.assert_not_called()

    @patch("boto3.client")
    def test_sts_not_called_when_environment_resolves_role(self, mock_boto3, role_env):
        factory, sts, _ = _boto3_clients()
        mock_boto3.side_effect = factory
        role_env(ENV_ROLE_ARN)

        SessionManager(session_name="s")

        sts.get_caller_identity.assert_not_called()

    @pytest.mark.asyncio
    @patch("boto3.client")
    async def test_import_request_carries_import_role(self, mock_boto3, role_env):
        factory, _, _ = _boto3_clients()
        mock_boto3.side_effect = factory
        graph = MagicMock(graph_id="g-1")
        sm = SessionManager(session_name="s", import_role_arn=IMPORT_ROLE_ARN)

        with (
            patch(
                "nx_neptune.instance_management._get_bucket_encryption_key_arn",
                return_value=None,
            ),
            patch("nx_neptune.clients.IamClientWrapper.has_import_from_s3_permissions"),
            patch(
                "nx_neptune.instance_management._start_import_task",
                return_value="t-1",
            ) as start,
            patch("nx_neptune.instance_management.TaskFuture") as future,
        ):
            future.return_value.wait_until_complete = AsyncMock()
            await sm.import_from_csv(graph, S3_LOCATION)

        assert start.call_args.args[3] == IMPORT_ROLE_ARN

    @pytest.mark.asyncio
    @patch("boto3.client")
    async def test_export_request_carries_import_role(self, mock_boto3, role_env):
        factory, _, _ = _boto3_clients()
        mock_boto3.side_effect = factory
        graph = MagicMock(graph_id="g-1")
        sm = SessionManager(session_name="s", import_role_arn=IMPORT_ROLE_ARN)

        with (
            patch(
                "nx_neptune.instance_management._get_bucket_encryption_key_arn",
                return_value=None,
            ),
            patch("nx_neptune.clients.IamClientWrapper.has_export_to_s3_permissions"),
            patch(
                "nx_neptune.instance_management._start_export_task",
                return_value="t-1",
            ) as start,
            patch("nx_neptune.instance_management.TaskFuture") as future,
        ):
            future.return_value.wait_until_complete = AsyncMock()
            await sm.export_to_csv(graph, S3_LOCATION)

        assert start.call_args.args[3] == IMPORT_ROLE_ARN

    @staticmethod
    def _allow_policy_for_neptune(iam):
        iam.get_role.return_value = {
            "Role": {
                "AssumeRolePolicyDocument": {
                    "Statement": [
                        {
                            "Effect": "Allow",
                            "Action": "sts:AssumeRole",
                            "Principal": {"Service": "neptune-graph.amazonaws.com"},
                        }
                    ]
                }
            }
        }

    @pytest.mark.asyncio
    @patch("boto3.client")
    async def test_preflight_evaluates_import_role_not_caller(
        self, mock_boto3, role_env
    ):
        factory, _, iam = _boto3_clients()
        mock_boto3.side_effect = factory
        self._allow_policy_for_neptune(iam)
        iam.simulate_principal_policy.return_value = {
            "EvaluationResults": [
                {"EvalActionName": "s3:GetObject", "EvalDecision": "allowed"}
            ]
        }
        graph = MagicMock(graph_id="g-1")
        sm = SessionManager(session_name="s", import_role_arn=IMPORT_ROLE_ARN)

        with (
            patch(
                "nx_neptune.instance_management._get_bucket_encryption_key_arn",
                return_value=None,
            ),
            patch(
                "nx_neptune.instance_management._start_import_task",
                return_value="t-1",
            ),
            patch("nx_neptune.instance_management.TaskFuture") as future,
        ):
            future.return_value.wait_until_complete = AsyncMock()
            await sm.import_from_csv(graph, S3_LOCATION)

        iam.get_role.assert_called_with(RoleName="ImportRole")
        evaluated = {
            c.kwargs["PolicySourceArn"]
            for c in iam.simulate_principal_policy.call_args_list
        }
        assert evaluated == {IMPORT_ROLE_ARN}

    @pytest.mark.asyncio
    @patch("boto3.client")
    async def test_preflight_rejects_role_missing_permission_before_import(
        self, mock_boto3, role_env
    ):
        factory, _, iam = _boto3_clients()
        mock_boto3.side_effect = factory
        self._allow_policy_for_neptune(iam)
        iam.simulate_principal_policy.return_value = {
            "EvaluationResults": [
                {"EvalActionName": "s3:GetObject", "EvalDecision": "implicitDeny"}
            ]
        }
        graph = MagicMock(graph_id="g-1")
        sm = SessionManager(session_name="s", import_role_arn=IMPORT_ROLE_ARN)

        with (
            patch(
                "nx_neptune.instance_management._get_bucket_encryption_key_arn",
                return_value=None,
            ),
            patch("nx_neptune.instance_management._start_import_task") as start,
        ):
            with pytest.raises(ValueError, match="s3:GetObject"):
                await sm.import_from_csv(graph, S3_LOCATION)

        start.assert_not_called()
        assert (
            iam.simulate_principal_policy.call_args.kwargs["PolicySourceArn"]
            == IMPORT_ROLE_ARN
        )

    @pytest.mark.asyncio
    @patch("boto3.client")
    async def test_create_from_csv_imports_with_the_import_role(
        self, mock_boto3, role_env
    ):
        """CreateGraphUsingImportTask is passed the wrapper's role, so it must be
        the resolved import role and not the caller identity.

        This path builds its wrapper inside instance_management rather than in
        session_manager, which is why it was missed: it does not match the
        `IamClientWrapper(self._s3_iam_role, ...)` shape the other four sites use.
        """
        factory, _, _ = _boto3_clients()
        mock_boto3.side_effect = factory
        sm = SessionManager(session_name="s", import_role_arn=IMPORT_ROLE_ARN)

        with (
            patch(
                "nx_neptune.instance_management.create_na_instance_with_s3_import",
                new=AsyncMock(return_value=("g-new", "t-1")),
            ) as create,
            patch.object(sm, "get_graph", return_value=MagicMock(graph_id="g-new")),
        ):
            await sm.create_from_csv(S3_LOCATION)

        wrapper = create.await_args.kwargs["iam_client_wrapper"]
        assert wrapper.role_arn == IMPORT_ROLE_ARN
        assert wrapper.role_arn != CALLER_ARN

    @pytest.mark.asyncio
    @patch("boto3.client")
    async def test_create_from_csv_falls_back_to_caller_identity(
        self, mock_boto3, role_env
    ):
        """With no role configured, this path keeps its previous behaviour."""
        factory, _, _ = _boto3_clients()
        mock_boto3.side_effect = factory
        sm = SessionManager(session_name="s")

        with (
            patch(
                "nx_neptune.instance_management.create_na_instance_with_s3_import",
                new=AsyncMock(return_value=("g-new", "t-1")),
            ) as create,
            patch.object(sm, "get_graph", return_value=MagicMock(graph_id="g-new")),
        ):
            await sm.create_from_csv(S3_LOCATION)

        assert create.await_args.kwargs["iam_client_wrapper"].role_arn == CALLER_ARN

    @pytest.mark.asyncio
    @patch("boto3.client")
    async def test_table_import_wraps_import_role_not_caller(
        self, mock_boto3, role_env
    ):
        factory, _, _ = _boto3_clients()
        mock_boto3.side_effect = factory
        graph = MagicMock(graph_id="g-1")
        sm = SessionManager(session_name="s", import_role_arn=IMPORT_ROLE_ARN)

        with (
            patch(
                "nx_neptune.instance_management.export_athena_table_to_s3",
                new=AsyncMock(return_value=["q-1"]),
            ),
            patch(
                "nx_neptune.instance_management.import_csv_from_s3",
                new=AsyncMock(return_value="t-1"),
            ),
            patch("nx_neptune.session_manager.IamClientWrapper") as wrapper,
        ):
            await sm.import_from_table(
                graph, S3_LOCATION, ["SELECT 1"], remove_buckets=False
            )

        roles = [c.args[0] for c in wrapper.call_args_list]
        assert IMPORT_ROLE_ARN in roles
        assert CALLER_ARN not in roles

    @pytest.mark.asyncio
    @patch("boto3.client")
    async def test_table_export_wraps_import_role_not_caller(
        self, mock_boto3, role_env
    ):
        factory, _, _ = _boto3_clients()
        mock_boto3.side_effect = factory
        graph = MagicMock(graph_id="g-1")
        sm = SessionManager(session_name="s", import_role_arn=IMPORT_ROLE_ARN)

        with (
            patch(
                "nx_neptune.instance_management.export_csv_to_s3",
                new=AsyncMock(side_effect=RuntimeError("stop after export")),
            ),
            patch("nx_neptune.session_manager.IamClientWrapper") as wrapper,
        ):
            with pytest.raises(RuntimeError, match="stop after export"):
                await sm.export_to_table(
                    graph, S3_LOCATION, "csv_t", "cat", "db", "v_t", "e_t", "cat", "db"
                )

        roles = [c.args[0] for c in wrapper.call_args_list]
        assert roles == [IMPORT_ROLE_ARN]
        assert CALLER_ARN not in roles
