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
import logging
import os
import re
import uuid
from enum import Enum
from typing import Any, Callable, Optional, Tuple

import boto3
import jmespath
from botocore.client import BaseClient
from botocore.config import Config
from botocore.exceptions import ClientError
from sqlglot import exp, parse_one

from .clients import IamClientWrapper
from .clients.client_factory import ClientFactory
from .clients.iam_client import split_s3_arn_to_bucket_and_path
from .clients.na_client import NeptuneAnalyticsClient
from .na_graph import NeptuneGraph, get_config

__all__ = [
    "validate_permissions",
    "create_na_instance",
    "create_na_instance_with_s3_import",
    "create_na_instance_from_snapshot",
    "delete_na_instance",
    "update_na_instance_size",
    "start_na_instance",
    "stop_na_instance",
    "create_graph_snapshot",
    "delete_graph_snapshot",
    "import_csv_from_s3",
    "export_csv_to_s3",
    "empty_s3_bucket",
    "validate_athena_query",
    "export_athena_table_to_s3",
    "create_csv_table_from_s3",
    "create_iceberg_table_from_table",
    "drop_athena_table",
]

from .utils.task_future import (
    TaskFuture,
    TaskType,
    wait_until_all_complete,
)
from .utils.utils import (
    _validate_column_type,
    _validate_s3_location,
    _validate_sql_identifier,
)

logger = logging.getLogger(__name__)

_PROJECT_IDENTIFIER = "nx-neptune"

_SESSION_MEMORY_SIZES = frozenset({4, 8})

_MEMORY_SIZES = (4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096)

# neptune.load inputs are interpolated into the query text, because the service
# rejects query parameters inside CALL ("Parameterization inside CALL procedure is
# not supported"). They are therefore validated before use.
_LOAD_REGION_PATTERN = re.compile(r"[a-z]{2}(-[a-z]+)+-[0-9]+")
_LOAD_FORMATS = frozenset({"csv"})

# A neptune.load call runs as one request and is not safe to send twice, so it uses
# its own client: a read timeout and query timeout long enough for a large load, and
# no automatic retries.
_LOAD_TIMEOUT_SECONDS = 3600


async def create_na_instance(
    config: Optional[dict] = None,
    na_client: Optional[BaseClient] = None,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    graph_name_prefix: Optional[str] = None,
    polling_interval=None,
    max_attempts=None,
    on_created: Optional[Callable[[str], None]] = None,
) -> str:
    """
    Creates a new graph instance for Neptune Analytics.

    Args:
        config (Optional[dict]): Optional dictionary of custom configuration parameters
            to use when creating the Neptune Analytics instance. If not provided,
            default settings will be applied.
            All options listed under boto3 documentations are supported.

            Reference:
            https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/neptune-graph/client/create_graph.html
        na_client (Optional[BaseClient]): Optional boto3 client for neptune-graph service
        sts_client (Optional[BaseClient]): Optional boto3 client for sts service
        iam_client (Optional[BaseClient]): Optional boto3 client for iam service
        graph_name_prefix (Optional[str]): Optional prefix for the generated graph name
        polling_interval (int): Time interval in seconds for job status query
        max_attempts: Maximum attempts for status checks
        on_created (Optional[Callable[[str], None]]): Called with the graph ID as soon as
            creation is accepted, before waiting for the graph to become available.

    Returns:
        str: The graph ID of the created Neptune Analytics instance

    Raises:
        Exception: If the Neptune Analytics instance creation fails
    """
    _create_iam_wrapper(sts_client, iam_client).has_create_na_permissions()
    na_client = na_client or ClientFactory().neptune()

    response = _create_na_instance_task(na_client, config, graph_name_prefix)
    prospective_graph_id = _get_graph_id(response)
    status_code = _get_status_code(response)

    if status_code == 201:
        if on_created:
            on_created(prospective_graph_id)
        await _get_status_check_future(
            na_client,
            TaskType.CREATE,
            prospective_graph_id,
            polling_interval,
            max_attempts,
        )
        return prospective_graph_id
    else:
        raise Exception(
            f"Neptune instance creation failure with graph name {prospective_graph_id}"
        )


async def create_na_instance_with_s3_import(
    s3_arn: str,
    config: Optional[dict] = None,
    graph_name_prefix: Optional[str] = None,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    na_client: Optional[BaseClient] = None,
    polling_interval=None,
    max_attempts=None,
) -> tuple[str, str]:
    """Creates a new Neptune Analytics graph instance and imports data from S3.

    This function creates a new Neptune Analytics graph instance and immediately starts
    importing data from the specified S3 location. It handles the complete workflow:
    1. Validates required permissions
    2. Creates a new graph instance and trigger the import task
    3. Waits for both import and instance creation to complete

    Args:
        s3_arn (str): The S3 location containing CSV data (e.g., 's3://bucket-name/prefix/')
        config (Optional[dict]): Optional dictionary of custom configuration parameters
            to use when creating the Neptune Analytics instance. If not provided,
            default settings will be applied.
            All options listed under boto3 documentations are supported.

            Reference:
            https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/neptune-graph/client/create_graph_using_import_task.html
        graph_name_prefix (Optional[str]): Optional prefix for the generated graph name
        sts_client (Optional[IamClientWrapper]): Optional StsClient instance. If not provided,
            a new one will be created using the current user's credentials.
        iam_client (Optional[IamClientWrapper]): Optional IamClientWrapper instance. If not provided,
            a new one will be created using the current user's credentials.
        na_client (Optional[BaseClient]): Optional Neptune Analytics boto3 client. If not provided,
            a new one will be created.
        polling_interval (int): Time interval in seconds for job status query
        max_attempts: Maximum attempts for status checks

    Returns:
        (str, str): A tuple with the graph and task ids. The graph ID is the new instance graph identifier.
        The task ID is the execution task when the import completes and instance is available for computation work.

    Raises:
        Exception: If the Neptune Analytics instance creation or import task fails
        ValueError: If the role lacks required permissions
    """

    # Two different principals are involved, and conflating them breaks one of
    # the two checks below:
    #
    #   caller identity - makes the CreateGraphUsingImportTask call, so it is
    #     the principal that needs neptune-graph:CreateGraph.
    #   import role     - assumed by Neptune Analytics to read S3, so it is the
    #     principal that needs the S3 and KMS grants, and the ARN that goes in
    #     the request.
    #
    # A minimal import role has no Neptune permissions at all (see the
    # prerequisites docs), so simulating CreateGraph against it fails for a role
    # that is configured exactly as documented.
    caller_wrapper = _create_iam_wrapper(sts_client, iam_client)
    import_wrapper = _create_import_role_wrapper(caller_wrapper)

    na_client = na_client or ClientFactory().neptune()
    # Retrieve key_arn for the bucket and permission check if present
    key_arn = _get_bucket_encryption_key_arn(s3_arn)
    # Permission checks, each against the principal that performs the action
    caller_wrapper.has_create_na_permissions()
    import_wrapper.has_import_from_s3_permissions(s3_arn, key_arn)

    graph_name = _create_random_graph_name(graph_name_prefix)
    kwargs = _get_create_instance_with_import_config(
        graph_name, s3_arn, import_wrapper.role_arn, config
    )
    response = na_client.create_graph_using_import_task(**kwargs)
    graph_id = response.get("graphId")
    task_id = response.get("taskId")

    if _get_status_code(response) == 201:
        # Import task status check
        await _get_status_check_future(
            na_client, TaskType.IMPORT, task_id, polling_interval, max_attempts
        )

        # Wait for instance creation
        await _get_status_check_future(
            na_client, TaskType.CREATE, graph_id, polling_interval, max_attempts
        )

        return graph_id, task_id
    else:
        raise Exception(
            f"Neptune instance creation failure with import task ID: {task_id}"
        )


async def create_na_instance_from_snapshot(
    snapshot_id: str,
    config: Optional[dict] = None,
    graph_name_prefix: Optional[str] = None,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    na_client: Optional[BaseClient] = None,
    polling_interval=None,
    max_attempts=None,
) -> str:
    """
    Creates a new Neptune Analytics graph instance from an existing snapshot.

    Args:
        snapshot_id (str): The ID of the snapshot to restore from

        config (Optional[dict]): Optional dictionary of custom configuration parameters
            to use when creating the Neptune Analytics instance. If not provided,
            default settings will be applied.
            All options listed under boto3 documentations are supported.

            Reference:
            https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/neptune-graph/client/restore_graph_from_snapshot.html
        graph_name_prefix (Optional[str]): Optional prefix for the generated graph name
        sts_client (Optional[BaseClient]): Optional STS boto3 client. If not provided,
            a new one will be created.
        iam_client (Optional[BaseClient]): Optional IAM boto3 client. If not provided,
            a new one will be created using the current user's credentials.
        na_client (Optional[BaseClient]): Optional Neptune Analytics boto3 client. If not provided,
            a new one will be created.
        polling_interval (int): Time interval in seconds for job status query
        max_attempts: Maximum attempts for status checks

    Returns:
        str: The graph ID when the graph creation completes

    Raises:
        Exception: If the Neptune Analytics instance creation fails
        ValueError: If the role lacks required permissions
    """
    iam_client_wrapper = _create_iam_wrapper(sts_client, iam_client)
    na_client = na_client or ClientFactory().neptune()

    # Permissions check
    iam_client_wrapper.has_create_na_from_snapshot_permissions()

    response = _create_na_instance_from_snapshot_task(
        na_client, snapshot_id, config, graph_name_prefix
    )
    prospective_graph_id = _get_graph_id(response)

    if _get_status_code(response) == 201:
        await _get_status_check_future(
            na_client,
            TaskType.CREATE,
            prospective_graph_id,
            polling_interval,
            max_attempts,
        )
        return prospective_graph_id

    raise Exception(
        f"Neptune instance creation failure with graph identifier {prospective_graph_id}"
    )


async def delete_graph_snapshot(
    snapshot_id: str,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    na_client: Optional[BaseClient] = None,
    polling_interval=None,
    max_attempts=None,
) -> str:
    """
    Delete a Neptune Analytics graph snapshot.

    Args:
        snapshot_id (str): The ID of the snapshot to delete
        sts_client (Optional[BaseClient]): Optional STS boto3 client. If not provided,
            a new one will be created.
        iam_client (Optional[BaseClient]): Optional IAM boto3 client. If not provided,
            a new one will be created using the current user's credentials.
        na_client (Optional[BaseClient]): Optional Neptune Analytics boto3 client. If not provided,
            a new one will be created.
        polling_interval (int): Time interval in seconds for job status query
        max_attempts: Maximum attempts for status checks

    Returns:
        str: The snapshot ID when the deletion completes

    Raises:
        Exception: If the snapshot deletion fails
        ValueError: If the role lacks required permissions
    """
    iam_client_wrapper = _create_iam_wrapper(sts_client, iam_client)
    na_client = na_client or ClientFactory().neptune()

    # Permissions check
    iam_client_wrapper.has_delete_snapshot_permissions()
    response = na_client.delete_graph_snapshot(snapshotIdentifier=snapshot_id)

    status_code = _get_status_code(response)
    if status_code == 200:
        await _get_status_check_future(
            na_client,
            TaskType.DELETE_SNAPSHOT,
            snapshot_id,
            polling_interval,
            max_attempts,
        )
        return snapshot_id

    raise Exception(
        f"Invalid response status code: {status_code} with full response:\n {response}"
    )


async def start_na_instance(
    graph_id: str,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    na_client: Optional[BaseClient] = None,
    polling_interval=None,
    max_attempts=None,
) -> str:
    """
    Start a stopped Neptune Analytics graph instance.

    Args:
        graph_id (str): The ID of the Neptune Analytics graph to start
        sts_client (Optional[BaseClient]): Optional STS boto3 client. If not provided,
            a new one will be created.
        iam_client (Optional[BaseClient]): Optional IAM boto3 client. If not provided,
            a new one will be created using the current user's credentials.
        na_client (Optional[BaseClient]): Optional Neptune Analytics boto3 client. If not provided,
            a new one will be created.
        polling_interval (int): Time interval in seconds for job status query
        max_attempts: Maximum attempts for status checks

    Returns:
        str: The graph ID of the started instance

    Raises:
        Exception: If the start operation fails with an invalid status code
        ValueError: If the role lacks required permissions or if graph is not in STOPPED state
    """
    iam_client_wrapper = _create_iam_wrapper(sts_client, iam_client)
    na_client = na_client or ClientFactory().neptune()
    iam_client_wrapper.has_start_na_permissions()

    if status_exception := _graph_status_check(na_client, graph_id, "STOPPED"):
        await status_exception  # This will raise the exception

    response = na_client.start_graph(graphIdentifier=graph_id)
    status_code = _get_status_code(response)
    if status_code == 200:
        fut = TaskFuture(graph_id, TaskType.START, polling_interval, max_attempts)
        await fut.wait_until_complete(na_client)
        return graph_id
    else:
        raise Exception(
            f"Invalid response status code: {status_code} with full response:\n {response}"
        )


async def stop_na_instance(
    graph_id: str,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    na_client: Optional[BaseClient] = None,
    polling_interval=None,
    max_attempts=None,
) -> str:
    """Stop a running Neptune Analytics graph instance.

    Args:
        graph_id (str): The ID of the Neptune Analytics graph to stop
        sts_client (Optional[BaseClient]): Optional STS boto3 client. If not provided,
            a new one will be created.
        iam_client (Optional[BaseClient]): Optional IAM boto3 client. If not provided,
            a new one will be created using the current user's credentials.
        na_client (Optional[BaseClient]): Optional Neptune Analytics boto3 client. If not provided,
            a new one will be created.
        polling_interval (int): Time interval in seconds for job status query
        max_attempts: Maximum attempts for status checks

    Returns:
        str: The graph ID of the stopped instance

    Raises:
        Exception: If the stop operation fails with an invalid status code
        ValueError: If the role lacks required permissions or if graph is not in AVAILABLE state
    """
    iam_client_wrapper = _create_iam_wrapper(sts_client, iam_client)
    na_client = na_client or ClientFactory().neptune()
    iam_client_wrapper.has_stop_na_permissions()

    if status_exception := _graph_status_check(na_client, graph_id, "AVAILABLE"):
        await status_exception  # This will raise the exception

    response = na_client.stop_graph(graphIdentifier=graph_id)
    status_code = _get_status_code(response)
    if status_code == 200:
        fut = TaskFuture(graph_id, TaskType.STOP, polling_interval, max_attempts)
        await fut.wait_until_complete(na_client)
        return graph_id
    else:
        raise Exception(
            f"Invalid response status code: {status_code} with full response:\n {response}"
        )


async def delete_na_instance(
    graph_id: str,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    na_client: Optional[BaseClient] = None,
    polling_interval=None,
    max_attempts=None,
) -> str:
    """
    Delete a Neptune Analytics graph instance.

    Args:
        graph_id (str): The ID of the Neptune Analytics graph to delete
        sts_client (Optional[BaseClient]): Optional STS boto3 client. If not provided,
            a new one will be created.
        iam_client (Optional[BaseClient]): Optional IAM boto3 client. If not provided,
            a new one will be created using the current user's credentials.
        na_client (Optional[BaseClient]): Optional Neptune Analytics boto3 client. If not provided,
            a new one will be created.
        polling_interval (int): Time interval in seconds for job status query
        max_attempts: Maximum attempts for status checks

    Returns:
        str: The graph ID of the deleted instance

    Raises:
        Exception: If the deletion fails with an invalid status code
        ValueError: If the role lacks required permissions
    """
    # Permission check
    _create_iam_wrapper(sts_client, iam_client).has_delete_na_permissions()

    na_client = na_client or ClientFactory().neptune()

    response = _delete_na_instance_task(na_client, graph_id)
    status_code = _get_status_code(response)
    if status_code == 200:
        fut = TaskFuture(graph_id, TaskType.DELETE, polling_interval, max_attempts)
        await fut.wait_until_complete(na_client)
        return graph_id
    else:
        raise Exception(
            f"Invalid response status code: {status_code} with full response:\n {response}"
        )


async def create_graph_snapshot(
    graph_id: str,
    snapshot_name: str,
    tag: Optional[dict] = None,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    na_client: Optional[BaseClient] = None,
    polling_interval=None,
    max_attempts=None,
) -> str:
    """Create a snapshot of a Neptune Analytics graph.

    Args:
        graph_id (str): The ID of the Neptune Analytics graph to snapshot
        snapshot_name (str): Name to assign to the snapshot
        tag (Optional[dict]): Optional tags to apply to the snapshot
        sts_client (Optional[BaseClient]): Optional STS boto3 client. If not provided,
            a new one will be created.
        iam_client (Optional[BaseClient]): Optional IAM boto3 client. If not provided,
            a new one will be created using the current user's credentials.
        na_client (Optional[BaseClient]): Optional Neptune Analytics boto3 client. If not provided,
            a new one will be created.
        polling_interval (int): Time interval in seconds for job status query
        max_attempts: Maximum attempts for status checks

    Returns:
        str: The snapshot ID of the completed snapshot

    Raises:
        Exception: If the snapshot creation fails with an invalid status code
        ValueError: If the role lacks required permissions
    """
    # Permission check
    _create_iam_wrapper(sts_client, iam_client).has_create_na_snapshot_permissions()
    na_client = na_client or ClientFactory().neptune()

    kwargs: dict[str, Any] = {
        "graphIdentifier": graph_id,
        "snapshotName": snapshot_name,
    }
    if tag:
        kwargs["tags"] = tag

    response = na_client.create_graph_snapshot(**kwargs)
    snapshot_id = response["id"]
    status_code = _get_status_code(response)
    if status_code == 201:
        await _get_status_check_future(
            na_client,
            TaskType.EXPORT_SNAPSHOT,
            graph_id,
            polling_interval,
            max_attempts,
        )
        return snapshot_id
    raise Exception(
        f"Invalid response status code: {status_code} with full response:\n {response}"
    )


class GraphType(Enum):
    """Backing type of a Neptune Analytics graph."""

    SESSION = "session"
    PROVISIONED = "provisioned"
    UNKNOWN = "unknown"


def graph_type_from_details(details: dict) -> "GraphType":
    """Classify a graph from a ``GetGraph`` / ``ListGraphs`` item, without any call.

    Works on data the caller already has (for example a graph list) and never
    touches the graph itself. ``computeConfiguration`` is only present when the
    service model in use defines it, so a missing field is not evidence of
    anything: a graph is ``PROVISIONED`` only on positive evidence, and
    ``UNKNOWN`` otherwise. Callers that can wake a graph (for example by asking for
    its summary) should act only on ``PROVISIONED``.

    Args:
        details (dict): A ``GetGraph`` response or a ``ListGraphs`` item.

    Returns:
        GraphType: ``SESSION`` when ``computeConfiguration`` has a ``graphSession``
        member; ``PROVISIONED`` when it has a ``provisionedGraph`` member or the
        item carries a top-level ``provisionedMemory``; otherwise ``UNKNOWN``.
    """
    compute = details.get("computeConfiguration") or {}
    if "graphSession" in compute:
        return GraphType.SESSION
    if "provisionedGraph" in compute or "provisionedMemory" in details:
        return GraphType.PROVISIONED
    return GraphType.UNKNOWN


def provisioned_memory_from_details(details: dict) -> Optional[int]:
    """Read a provisioned graph's memory (m-NCU) from a ``GetGraph`` / ``ListGraphs`` item.

    The size is a top-level ``provisionedMemory``, or
    ``computeConfiguration.provisionedGraph.memory`` on a model that reports it
    there. Session graphs have neither.

    Args:
        details (dict): A ``GetGraph`` response or a ``ListGraphs`` item.

    Returns:
        Optional[int]: The memory size, or None if the item does not carry one.
    """
    memory = details.get("provisionedMemory")
    if memory is None:
        compute = details.get("computeConfiguration") or {}
        memory = (compute.get("provisionedGraph") or {}).get("memory")
    return memory


def _get_graph_type(graph_id: str, na_client: BaseClient) -> "GraphType":
    """Determine a graph's backing from its compute configuration.

    Args:
        graph_id (str): The graph identifier.
        na_client (BaseClient): Neptune Analytics boto3 client.

    Returns:
        GraphType: ``SESSION`` for a smaller (graph-session) instance,
        ``PROVISIONED`` for a provisioned one, ``UNKNOWN`` when the response does
        not say. Only ``SESSION`` selects the ``neptune.load`` import path.
    """
    response = na_client.get_graph(graphIdentifier=graph_id)
    graph_type = graph_type_from_details(response)
    logger.debug("Resolved graph [%s] type as [%s]", graph_id, graph_type.value)
    return graph_type


def _load_client(na_client) -> NeptuneAnalyticsClient:
    """Build a client for one ``neptune.load`` call: long timeouts, no retries.

    The shared client has botocore's default 60 second read timeout and retries
    timeouts, so a long load would be re-sent while it was still running. This
    client reads for up to ``_LOAD_TIMEOUT_SECONDS``, sends the same value as the
    query timeout and makes a single attempt. It uses the default credential chain,
    like the shared client.

    Args:
        na_client (NeptuneAnalyticsClient): The graph client to load into.

    Returns:
        NeptuneAnalyticsClient: A client for the same graph, in the same region.
    """
    boto_client = ClientFactory(
        region=na_client.client.meta.region_name,
        timeout_seconds=_LOAD_TIMEOUT_SECONDS,
        max_attempts=1,
    ).neptune()
    return NeptuneAnalyticsClient(
        na_client.graph_id,
        client=boto_client,
        timeout_seconds=_LOAD_TIMEOUT_SECONDS,
    )


def _import_via_neptune_load(na_client, s3_arn: str, data_format: str = "csv") -> str:
    """Synchronously load S3 data into a graph via the ``neptune.load`` procedure.

    Unlike the import task, this runs inline as an openCypher mutation query and
    returns once the load completes. It uses the caller's own credentials to read
    from S3, so no role is passed.

    Args:
        na_client (NeptuneAnalyticsClient): The Neptune Analytics graph client.
        s3_arn (str): The S3 source URI prefix (e.g. ``s3://bucket/prefix/``).
        data_format (str): The source data format. Defaults to ``csv``.

    Returns:
        str: The loadId of the completed load, aligning with the task_id returned
            by the import-task path.

    Raises:
        ValueError: If the source, region or format is not a plain, expected
            value (they are placed in the query text).
        Exception: If the response is not the expected shape, or if the load
            reported insert errors (insertErrors > 0).
    """
    region = na_client.client.meta.region_name
    # _validate_s3_location rejects quotes and newlines. A backslash would escape the
    # closing quote of the string literal, so it is rejected here as well.
    _validate_s3_location(s3_arn)
    if "\\" in s3_arn:
        raise ValueError(f"Invalid S3 location: {s3_arn!r}.")
    if not isinstance(region, str) or not _LOAD_REGION_PATTERN.fullmatch(region):
        raise ValueError(f"Invalid region for neptune.load: {region!r}")
    if data_format not in _LOAD_FORMATS:
        raise ValueError(
            f"Unsupported format for neptune.load: {data_format!r}. "
            f"Supported: {sorted(_LOAD_FORMATS)}"
        )
    query = (
        "CALL neptune.load("
        f'{{source: "{s3_arn}", region: "{region}", format: "{data_format}"}}'
        ")"
    )
    logger.debug(
        "Running neptune.load on graph [%s] from source [%s] (format=%s, region=%s)",
        na_client.graph_id,
        s3_arn,
        data_format,
        region,
    )
    response = na_client.execute_query(query)

    # execute_query returns the unwrapped results list:
    # [{"totalRecords": ..., "insertErrors": ..., "loadId": ..., ...}]
    if not isinstance(response, list) or not response:
        raise Exception(
            f"Unexpected neptune.load response shape for graph "
            f"[{na_client.graph_id}]: {response}"
        )
    stats = response[0]

    logger.debug(
        "neptune.load complete on graph [%s]: records=%s",
        na_client.graph_id,
        stats.get("totalRecords"),
    )

    insert_errors = stats.get("insertErrors", 0)
    if insert_errors > 0:
        raise Exception(
            f"neptune.load reported {insert_errors} insert error(s) on graph "
            f"[{na_client.graph_id}] (loadId={stats.get('loadId')}). "
            f"See CloudWatch import-task-logs for details."
        )

    load_id = stats.get("loadId")
    if not load_id:
        raise Exception(
            f"neptune.load returned no loadId for graph "
            f"[{na_client.graph_id}]: {stats}"
        )
    return load_id


async def import_csv_from_s3(
    na_graph: NeptuneGraph,
    s3_arn,
    reset_graph_ahead=True,
    skip_snapshot=True,
    polling_interval=None,
    max_attempts=None,
) -> str:
    """Import CSV data from S3 into a Neptune Analytics graph.

    This function handles the complete workflow for importing graph data:
    1. Checks required permissions
    2. Optionally resets the graph
    3. Starts the import task
    4. Waits for completion

    Args:
        na_graph (NeptuneGraph): The Neptune Analytics graph instance
        s3_arn (str): The S3 location containing CSV data (e.g., 's3://bucket-name/prefix/')
        reset_graph_ahead (bool, optional): Whether to reset the graph before import. Defaults to True.
        skip_snapshot (bool, optional): Whether to skip creating a snapshot when resetting. Defaults to True.
        polling_interval (int): Time interval in seconds for job status query
        max_attempts: Maximum attempts for status checks

    Returns:
        str: The task ID of the completed import

    Raises:
        ValueError: If the role lacks required permissions
    """
    graph_id = na_graph.na_client.graph_id
    na_client = na_graph.na_client.client

    if _get_graph_type(graph_id, na_client) == GraphType.SESSION:
        key_arn = _get_bucket_encryption_key_arn(s3_arn)
        # neptune.load reads S3 with the caller's own credentials, so check the
        # caller's identity. na_graph.iam_client may carry s3_iam_role, a role for
        # Neptune to assume, which is not who reads here.
        _create_iam_wrapper().has_read_s3_permissions(s3_arn, key_arn)
        if reset_graph_ahead:
            await reset_graph(graph_id, na_client, skip_snapshot)
        # The load blocks for as long as it runs, so run it in a worker thread to keep
        # the event loop (for example the proxy's) free.
        return await asyncio.to_thread(
            _import_via_neptune_load, _load_client(na_graph.na_client), s3_arn
        )

    iam_client = na_graph.iam_client
    role_arn = iam_client.role_arn

    # Retrieve key_arn for the bucket and permission checks if present
    key_arn = _get_bucket_encryption_key_arn(s3_arn)

    # Run permission check
    iam_client.has_import_from_s3_permissions(s3_arn, key_arn)

    # Run reset
    if reset_graph_ahead:
        await reset_graph(graph_id, na_client, skip_snapshot)

    # Run Import
    task_id = _start_import_task(na_client, graph_id, s3_arn, role_arn)

    # Wait for completion
    future = TaskFuture(task_id, TaskType.IMPORT, polling_interval, max_attempts)
    await future.wait_until_complete(na_client)
    future.result()
    return task_id


async def export_csv_to_s3(
    na_graph: NeptuneGraph,
    s3_arn: str,
    export_filter=None,
    polling_interval=None,
    max_attempts=None,
) -> str:
    """Export graph data from Neptune Analytics to S3 in CSV format.

    This function handles the complete workflow for exporting graph data:
    1. Checks required permissions
    2. Starts the export task
    3. Waits for completion

    Args:
        na_graph (NeptuneGraph): The Neptune Analytics graph instance
        s3_arn (str): The S3 destination location (e.g., 's3://bucket-name/prefix/')
        export_filter (dict, optional): Filter criteria for the export. Defaults to None.
        polling_interval (int): Time interval in seconds to perform job status query
        max_attempts: Maximum attempts for status checks

    Returns:
        str: The task ID of the completed export

    Raises:
        ValueError: If the role lacks required permissions
    """
    graph_id = na_graph.na_client.graph_id
    na_client = na_graph.na_client.client
    iam_client = na_graph.iam_client
    role_arn = iam_client.role_arn

    # Retrieve key_arn for the bucket and permission check if present
    key_arn = _get_bucket_encryption_key_arn(s3_arn)

    # Run permission check
    iam_client.has_export_to_s3_permissions(s3_arn, key_arn)

    # Run Export
    task_id = _start_export_task(
        na_client, graph_id, s3_arn, role_arn, key_arn, export_filter=export_filter
    )

    # Wait for completion
    future = TaskFuture(task_id, TaskType.EXPORT, polling_interval, max_attempts)
    await future.wait_until_complete(na_client)
    return task_id


async def reset_graph(
    graph_id: str,
    na_client: BaseClient = None,
    skip_snapshot: bool = True,
    polling_interval=None,
    max_attempts=None,
) -> str:
    """Reset the Neptune Analytics graph by clearing all data while preserving the graph configuration.

    Args:
        na_client (BaseClient): The Neptune Analytics boto3 client. If None, a new client will be created.
        graph_id (str): The ID of the Neptune Analytics graph to reset
        skip_snapshot (bool, optional): Whether to skip creating a snapshot before resetting. Defaults to True.
        polling_interval (int): Time interval in seconds for job status query
        max_attempts: Maximum attempts for status checks

    Returns:
        str: The graph ID of the reset instance

    Raises:
        ClientError: If there's an issue with the AWS API call
        Exception: If an invalid status code is returned
    """
    na_client = na_client or ClientFactory().neptune()

    logger.info(
        f"Perform reset_graph action on graph: [{graph_id}] with skip_snapshot: [{skip_snapshot}]"
    )
    try:
        response = na_client.reset_graph(graphIdentifier=graph_id, skipSnapshot=skip_snapshot)  # type: ignore[attr-defined]
    except ClientError as e:
        logger.warning(
            "ResetGraph failed on graph [%s] (skip_snapshot=%s): %s. "
            "The graph was not reset and keeps its data; aborting.",
            graph_id,
            skip_snapshot,
            e.response.get("Error", {}).get("Code", "Error"),
        )
        raise
    status_code = _get_status_code(response)
    if status_code == 200:
        fut = TaskFuture(graph_id, TaskType.RESET_GRAPH, polling_interval, max_attempts)
        await fut.wait_until_complete(na_client)
        return graph_id
    else:
        raise Exception(
            f"Invalid response status code: {status_code} with full response:\n {response}"
        )


async def update_na_instance_size(
    graph_id: str,
    prospect_size: int,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    na_client: Optional[BaseClient] = None,
    polling_interval=None,
    max_attempts=None,
):
    """Update the provisioned memory size of a Neptune Analytics graph instance.

    This function handles updating the memory size of an existing Neptune Analytics graph instance.
    The new size must be a valid memory size supported by Neptune Analytics.

    Args:
        graph_id (str): The ID of the Neptune Analytics graph to resize
        prospect_size (int): The desired new memory size in m-NCU
        sts_client (Optional[BaseClient]): Optional STS boto3 client. If not provided, a new one will be created.
        iam_client (Optional[BaseClient]): Optional IAM boto3 client. If not provided, a new one will be created.
        na_client (Optional[BaseClient]): Optional Neptune Analytics boto3 client. If not provided, a new one will be created.
        polling_interval (Optional[int]): Time interval in seconds for job status query
        max_attempts (Optional[int]): Maximum attempts for status checks

    Returns:
        str: The graph ID when the resize operation completes

    Raises:
        Exception: If the resize operation fails
        ValueError: If the role lacks required permissions
    """
    na_client = na_client or ClientFactory().neptune()

    # Permission check
    _create_iam_wrapper(sts_client, iam_client).has_update_na_permissions()

    logger.info(f"Resizing graph: {graph_id} with size: {prospect_size}")
    response = na_client.update_graph(
        graphIdentifier=graph_id, provisionedMemory=prospect_size
    )
    status_code = _get_status_code(response)
    if status_code == 200:
        fut = TaskFuture(graph_id, TaskType.UPDATE, polling_interval, max_attempts)
        await fut.wait_until_complete(na_client)
        return graph_id
    else:
        raise Exception(
            f"Invalid response status code: {status_code} with full response:\n {response}"
        )


def _log_connectivity_hint(config):
    """Log a hint when a graph will be created without public connectivity.

    A private graph is only reachable from within its VPC, so a caller that
    creates one and then tries to connect from outside the VPC will hang until
    the connection times out with no obvious cause. Surfacing the resolved
    setting makes that failure diagnosable and points at the opt-in env var.
    """
    if not config.get("publicConnectivity"):
        logger.info(
            "Creating graph with publicConnectivity=false (private, VPC-only). "
            "To connect from outside the VPC, set NETWORKX_PUBLIC_CONNECTIVITY=true "
            "or pass publicConnectivity=True in config."
        )


def _get_create_instance_config(graph_name, config=None):
    """
    Build and sanitize the configuration dictionary for creating a graph instance.

    This function filters the provided `config` to include only permitted keys,
    fills in default values for required parameters if they are missing, and
    ensures the presence of the 'agent' tag and the graph name.

    The requested ``provisionedMemory`` selects the graph size: 4 or 8 NCU build
    a graph session (``computeConfiguration`` is set automatically), 16 NCU and
    above build a provisioned graph, and other values raise ``ValueError``.
    Defaults to 16 NCU.

    Args:
        graph_name (str): The name of the graph to create. This is always included in the result.
        config (dict, optional): An optional dictionary of user-provided configuration values.

    Returns:
        dict: A sanitized and completed configuration dictionary with required keys and values.
    """

    config = config or {}
    # Ensure mandatory config present.
    # Secure by default: private graph + deletion protection. Public connectivity
    # is opt-in ("true"); deletion protection is opt-out ("false"). Any other
    # value keeps the secure state. An explicit `config` value wins over both.
    config.setdefault(
        "publicConnectivity",
        os.getenv("NETWORKX_PUBLIC_CONNECTIVITY", "false").strip().lower() == "true",
    )
    config.setdefault("replicaCount", 0)
    config.setdefault(
        "deletionProtection",
        os.getenv("NETWORKX_DELETION_PROTECTION", "true").strip().lower() != "false",
    )

    if "provisionedMemory" in config and "computeConfiguration" in config:
        raise ValueError(
            "Cannot set both provisionedMemory and computeConfiguration; "
            "pass only one."
        )

    if "computeConfiguration" not in config:
        config.setdefault("provisionedMemory", 16)

    memory = config.get("provisionedMemory")
    if memory is not None and memory < 16:
        if memory not in _SESSION_MEMORY_SIZES:
            raise ValueError(
                f"Unsupported memory size {memory} NCU. Only "
                f"{sorted(_SESSION_MEMORY_SIZES)} (graph session) or 16 "
                f"and above are supported."
            )
        config.pop("provisionedMemory")
        config["computeConfiguration"] = {"graphSession": {"minMemory": memory}}

    # Make sure agent tag shows regardless
    config["graphName"] = graph_name
    config.setdefault("tags", {}).setdefault("agent", _PROJECT_IDENTIFIER)

    _log_connectivity_hint(config)
    return config


def _get_create_instance_with_import_config(
    graph_name, s3_location, role_arn, config=None
):
    """
    Build and sanitize the configuration dictionary for creating a graph instance with import.

    This function filters the provided `config` to include only permitted keys,
    fills in default values for required parameters if they are missing, and
    ensures the presence of required parameters for graph creation with import.

    Args:
        graph_name (str): The name of the graph to create
        s3_location (str): The S3 location containing data to import
        role_arn (str): The IAM role ARN with permissions to read from S3
        config (dict, optional): An optional dictionary of user-provided configuration values.
            Supported keys include:
            - publicConnectivity (bool): Whether the graph has public connectivity
            - replicaCount (int): Number of read replicas
            - deletionProtection (bool): Whether deletion protection is enabled
            - minProvisionedMemory (int): Minimum provisioned memory in m-NCU
            - maxProvisionedMemory (int): Maximum provisioned memory in m-NCU
            - format (str): Import data format (e.g. "CSV")
            - tags (dict): Resource tags

    Returns:
        dict: A sanitized and completed configuration dictionary with required keys and values
            for creating a graph with import
    """

    config = config or {}

    if (
        config.get("provisionedMemory") in _SESSION_MEMORY_SIZES
        or config.get("minProvisionedMemory") in _SESSION_MEMORY_SIZES
    ):
        raise ValueError(
            "Create-with-import does not support 4 or 8 s-NCU memory; use 16 m-NCU or above."
        )

    # Ensure mandatory config present.
    # Secure by default: private graph + deletion protection. Public connectivity
    # is opt-in ("true"); deletion protection is opt-out ("false"). Any other
    # value keeps the secure state. An explicit `config` value wins over both.
    config.setdefault(
        "publicConnectivity",
        os.getenv("NETWORKX_PUBLIC_CONNECTIVITY", "false").strip().lower() == "true",
    )
    config.setdefault("replicaCount", 0)
    config.setdefault(
        "deletionProtection",
        os.getenv("NETWORKX_DELETION_PROTECTION", "true").strip().lower() != "false",
    )
    config.setdefault("minProvisionedMemory", 16)
    config.setdefault("maxProvisionedMemory", 32)
    config.setdefault("format", "CSV")

    # Make sure agent tag shows regardless
    config["graphName"] = graph_name
    config["source"] = s3_location
    config["roleArn"] = role_arn
    config.setdefault("tags", {}).setdefault("agent", _PROJECT_IDENTIFIER)

    _log_connectivity_hint(config)
    return config


def _create_na_instance_task(
    client, config: Optional[dict] = None, graph_name_prefix: Optional[str] = None
):
    """Create a new Neptune Analytics graph instance with default settings.

    This function generates a unique name for the graph using a UUID suffix and
    creates a new Neptune Analytics graph instance with public connectivity.

    Args:
        client (boto3.client): The Neptune Analytics boto3 client
        config (Optional[dict]): Optional configuration parameters
        graph_name_prefix (Optional[str]): Optional prefix for the generated graph name

    Returns:
        dict: The API response containing information about the created graph

    Raises:
        ClientError: If there's an issue with the AWS API call
    """

    graph_name = _create_random_graph_name(graph_name_prefix)
    kwargs = _get_create_instance_config(graph_name, config)
    response = client.create_graph(**kwargs)
    return response


def _create_na_instance_from_snapshot_task(
    client,
    snapshot_identifier: str,
    config: Optional[dict] = None,
    graph_name_prefix: Optional[str] = None,
):
    """Create a new Neptune Analytics graph instance with default settings.

    This function generates a unique name for the graph using a UUID suffix and
    creates a new Neptune Analytics graph instance with public connectivity.

    Args:
        client (boto3.client): The Neptune Analytics boto3 client
        config (Optional[dict]): Optional configuration parameters
        graph_name_prefix (Optional[str]): Optional prefix for the generated graph name

    Returns:
        dict: The API response containing information about the created graph

    Raises:
        ClientError: If there's an issue with the AWS API call
    """
    # Permission check
    graph_name = _create_random_graph_name(graph_name_prefix)
    kwargs = _get_create_instance_config(graph_name, config)
    kwargs["snapshotIdentifier"] = snapshot_identifier
    response = client.restore_graph_from_snapshot(**kwargs)
    return response


def _delete_na_instance_task(client, graph_id: str):
    """Issue a Boto request to delete Neptune Analytics graph instance with graph_id.

    Args:
        client (boto3.client): The Neptune Analytics boto3 client
        graph_id (str): The graph ID to Identify the remote Neptune Analytics instance

    Returns:
        dict: The API response containing information about the deleted graph

    Raises:
        ClientError: If there's an issue with the AWS API call
    """
    # Graphs are created with deletion protection enabled by default (secure
    # default). delete_graph fails with ConflictException on a protected graph,
    # so clear protection first. This is best-effort: if the graph is already
    # unprotected the update is a harmless no-op, and any failure here is logged
    # rather than masking the delete the caller asked for.
    try:
        client.update_graph(graphIdentifier=graph_id, deletionProtection=False)
    except ClientError as e:
        logger.warning(
            "Could not clear deletion protection for graph %s before delete: %s",
            graph_id,
            e,
        )
    response = client.delete_graph(graphIdentifier=graph_id, skipSnapshot=True)
    return response


def _start_import_task(
    client: BaseClient,
    graph_id: str,
    s3_location: str,
    role_arn: Optional[str],
    format_type: str = "CSV",
) -> str:
    """Start an import task for the Neptune Analytics graph.

    Args:
        client: The Neptune Analytics boto3 client
        graph_id (str): The ID of the Neptune Analytics graph
        s3_location (str): The S3 source location (e.g., 's3://bucket-name/prefix/')
        role_arn (str): The IAM role ARN with permissions to read from the S3 bucket
        format_type (str, optional): The format of the data to import ('CSV' or 'OPENCYPHER'). Defaults to "CSV".

    Returns:
        str: The import task ID if successful

    Raises:
        ClientError: If there's an issue with the AWS API call
    """
    logger.debug(f"Import S3 graph data [{s3_location}] into Graph [{graph_id}]")
    try:
        response = client.start_import_task(  # type: ignore[attr-defined]
            graphIdentifier=graph_id,
            source=s3_location,
            format=format_type,
            roleArn=role_arn,
        )
        task_id = response.get("taskId")
        return task_id
    except ClientError as e:
        raise e


def _start_export_task(
    client: BaseClient,
    graph_id: str,
    s3_destination: str,
    role_arn: str,
    kms_key_identifier: str,
    filetype: str = "CSV",
    export_filter: dict | None = None,
) -> str:
    """Export graph data to an S3 bucket in CSV format.

    Args:
        client: The Neptune Analytics boto3 client
        graph_id (str): The ID of the Neptune Analytics graph
        s3_destination (str): The S3 destination location (e.g., 's3://bucket-name/prefix/')
        role_arn (str): The IAM role ARN with permissions to write to the S3 bucket
        kms_key_identifier (str): KMS key ARN for encrypting the exported data
        filetype (str, optional): The format of the export data. Defaults to "CSV".
        export_filter (dict, optional): Filter criteria for the export. Defaults to None.
            Example filter to export only vertices with label "Person" and edges with label "FOLLOWS":
            {
                "vertexFilter": {"Person": {}},
                "edgeFilter": {"FOLLOWS": {}},
            }
            Example filter to export vertices with property "age":
            {
                "vertexFilter": {"Person": {"age": {"sourcePropertyName": "age"}}},
            }
            For more details on export filter syntax, see:
            https://docs.aws.amazon.com/neptune-analytics/latest/userguide/export-filter.html


    Returns:
        str: The export task ID if successful

    Raises:
        ClientError: If there's an issue with the AWS API call
    """
    logger.debug(f"Export S3 Graph [{graph_id}] data to S3 [{s3_destination}]")
    if not kms_key_identifier:
        raise ValueError(
            "S3 bucket does not have KMS encryption enabled. "
            "Configure SSE-KMS encryption on the bucket before exporting."
        )
    try:
        kwargs_export: dict[str, Any] = {
            "graphIdentifier": graph_id,
            "roleArn": role_arn,
            "format": filetype,
            "destination": s3_destination,
            "kmsKeyIdentifier": kms_key_identifier,
        }
        # Optional filter
        if export_filter:
            kwargs_export["exportFilter"] = export_filter

        response = client.start_export_task(  # type: ignore[attr-defined]
            **kwargs_export
        )
        task_id = response.get("taskId")
        return task_id

    except ClientError as e:
        raise e


def _get_bucket_encryption_key_arn(s3_arn):
    """
    Retrieve the KMS key ARN used for S3 bucket encryption.

    Args:
        s3_arn (str): S3 path in the format 's3://bucket-name/path/to/folder'

    Returns:
        str or None: KMS key ARN if the bucket uses KMS encryption, None otherwise
    """
    try:
        # Create an S3 client
        s3_client = ClientFactory().s3()

        # Get the bucket encryption configuration
        # get_bucket_encryption needs the bare bucket name. _clean_s3_path keeps
        # the key prefix (bucket/folder/...), which boto rejects, so extract the
        # bucket explicitly.
        bucket_name, _ = split_s3_arn_to_bucket_and_path(s3_arn)
        response = s3_client.get_bucket_encryption(Bucket=bucket_name)
        # Use jmespath to extract the KMS key ARN
        key_arn = jmespath.search(
            "ServerSideEncryptionConfiguration.Rules"
            "[?ApplyServerSideEncryptionByDefault.SSEAlgorithm=='aws:kms']"
            ".ApplyServerSideEncryptionByDefault.KMSMasterKeyID | [0]",
            response,
        )
        if key_arn is not None:
            logger.debug(f"Bucket: {bucket_name} with key_arn: {key_arn}")
            return key_arn
        else:
            logger.debug(
                f"Bucket: {bucket_name} has no client encryption key configured"
            )
            return None
    except Exception as e:
        logger.error(f"Error retrieving bucket encryption: {e}")
        return None


def _clean_s3_path(s3_path):
    """
    Extract the bucket name from an S3 path.

    Args:
        s3_path (str): S3 path in the format 's3://bucket-name/path/to/folder'

    Returns:
        str: The bucket name extracted from the path
    """
    # Remove 's3://' prefix
    if s3_path.startswith("s3://"):
        s3_path = s3_path[5:]
    s3_path = s3_path.rstrip("/")
    parts = s3_path.split("/")
    # If there's at least one '/', remove the last part (folder at suffix)
    if len(parts) > 1:
        return "/".join(parts[:-1])

    # If there's no '/', return the bucket name
    return parts[0]


def _get_status_code(response: dict):
    """
    Extract the HTTP status code from an AWS API response.

    Args:
        response (dict): The AWS API response dictionary

    Returns:
        int or None: The HTTP status code if available, None otherwise
    """
    return (response.get("ResponseMetadata") or {}).get("HTTPStatusCode")


def _get_graph_id(response: dict):
    """
    Extract the graph ID from a Neptune Analytics API response.

    Args:
        response (dict): The Neptune Analytics API response dictionary

    Returns:
        str or None: The graph ID if available, None otherwise
    """
    return response.get("id")


def _create_random_graph_name(graph_name_prefix: Optional[str] = None) -> str:
    """Generate a unique name for a Neptune Analytics graph instance.

    This function creates a random graph name by combining the project identifier
    with a UUID to ensure uniqueness across all graph instances.

    Args:
        graph_name_prefix (Optional[str]): Optional prefix for the graph name.
            If not provided, uses _PROJECT_IDENTIFIER.

    Returns:
        str: A unique graph name in the format '{prefix}-{uuid}'
    """
    prefix = graph_name_prefix if graph_name_prefix is not None else _PROJECT_IDENTIFIER
    uuid_suffix = str(uuid.uuid4())
    return f"{prefix}-{uuid_suffix}"


_UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def _is_session_graph(graph_name: str, session_name: str) -> bool:
    """Check whether a graph name belongs to the given session.

    Matches the '{session_name}-{uuid}' format produced by
    _create_random_graph_name, or a graph named exactly session_name (for
    example, a graph created by the CloudFormation template). A session never
    matches graphs of another session whose name merely starts with the same
    text.

    Args:
        graph_name (str): The Neptune Analytics graph name.
        session_name (str): The session name used as the graph name prefix.

    Returns:
        bool: True if graph_name is session_name or '{session_name}-{uuid}'.
    """
    if graph_name == session_name:
        return True
    prefix = f"{session_name}-"
    return (
        graph_name.startswith(prefix)
        and _UUID_RE.fullmatch(graph_name[len(prefix) :]) is not None
    )


# TODO: provide an alternative to sql_queries - instead take a JSON import to map types
async def export_athena_table_to_s3(
    sql_queries: list,
    sql_parameters: list[list],
    s3_bucket: str,
    catalog: Optional[str] = None,
    database: Optional[str] = None,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    athena_client: Optional[BaseClient] = None,
    s3_client: Optional[BaseClient] = None,
    polling_interval=None,
    max_attempts=None,
) -> list[str]:
    """Export Athena table data to S3 by executing SQL queries.

    Args:
        :param sql_queries: List of SQL query strings to execute
        :param sql_parameters: (list[list]) List of parameter lists, one for each SQL query
        :param s3_bucket: S3 bucket path for query results
        :param catalog: (str, optional) Catalog namespace to run the sql_query
        :param database: (str, optional) The database to run the sql_query
        :param sts_client: (optional) Pre-configured STS client
        :param iam_client: (optional) Pre-configured IAM client
        :param athena_client: (optional) Pre-configured Athena client
        :param s3_client: (optional) Pre-configured S3 client
        :param polling_interval: Polling interval for status checks
        :param max_attempts: Maximum attempts for status checks

    Returns:
        list: List of successfully processed query execute ids.
    """
    iam_client_wrapper = _create_iam_wrapper(sts_client, iam_client)
    athena_client = athena_client or ClientFactory().athena()

    # Get KMS key if bucket is encrypted
    key_arn = _get_bucket_encryption_key_arn(s3_bucket)

    # Check Athena and S3/KMS permissions
    iam_client_wrapper.has_athena_permissions(s3_bucket, key_arn)

    # TODO: In json mode, the annotated embedding field should be handled via
    #  array_join(transform("test_arr", x -> cast(x as varchar)), ';')

    query_execution_ids = []
    for i, query in enumerate(sql_queries):
        params = sql_parameters[i] if i < len(sql_parameters) else None
        query_execution_id = _execute_athena_query(
            athena_client, query, s3_bucket, params, catalog=catalog, database=database
        )
        query_execution_ids.append(query_execution_id)

    # Wait on all query execution IDs
    s3_client = s3_client or ClientFactory().s3()
    bucket_name, bucket_prefix = split_s3_arn_to_bucket_and_path(s3_bucket)

    await wait_until_all_complete(
        query_execution_ids,
        TaskType.EXPORT_ATHENA_TABLE,
        athena_client,
        polling_interval,
        max_attempts,
    )

    # sanity check for files - and delete the metadata files
    for query_execution_id in query_execution_ids:
        # Sanity check that the CSV file exists
        csv_key = f"{bucket_prefix}{query_execution_id}.csv"
        s3_client.head_object(Bucket=bucket_name, Key=csv_key)
        logger.info(f"Confirmed CSV file exists: {csv_key}")

        # Remove metadata file
        metadata_key = f"{bucket_prefix}{query_execution_id}.csv.metadata"
        s3_client.delete_object(Bucket=bucket_name, Key=metadata_key)
        logger.info(f"Deleted metadata file: {metadata_key}")

    logger.info(
        f"Successfully completed execution of {len(query_execution_ids)} queries"
    )
    return query_execution_ids


async def create_csv_table_from_s3(
    s3_bucket: str,
    s3_output_bucket: str,
    table_name: str,
    catalog: Optional[str] = None,
    database: Optional[str] = None,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    athena_client: Optional[BaseClient] = None,
    s3_client: Optional[BaseClient] = None,
    polling_interval=None,
    max_attempts=None,
) -> list[str]:
    """Create an external CSV table from S3 data using Athena queries.

    Args:
        :param s3_bucket: S3 bucket path containing csv data
        :param s3_output_bucket: S3 path to print results
        :param table_name: the table name to create iceberg-formatted data
        :param catalog: (str, optional) catalog namespace to run the sql_query
        :param database: (str, optional) the database to run the sql_query
        :param sts_client: (optional) Pre-configured STS client
        :param iam_client: (optional) Pre-configured IAM client
        :param athena_client: (optional) Pre-configured Athena client
        :param s3_client: (optional) Pre-configured S3 client
        :param polling_interval: Polling interval for status checks
        :param max_attempts: Maximum attempts for status checks

    Returns:
        list[str]: List of query execution IDs if all queries succeeded

    Raises:
        Exception: If any query fails
    """
    # Permission checks
    iam_client_wrapper = _create_iam_wrapper(sts_client, iam_client)
    athena_client = athena_client or ClientFactory().athena()

    # Get KMS keys if buckets are encrypted
    s3_key_arn = _get_bucket_encryption_key_arn(s3_bucket)
    output_key_arn = _get_bucket_encryption_key_arn(s3_output_bucket)

    # Check Athena and S3/KMS permissions for both buckets
    iam_client_wrapper.has_athena_permissions(s3_bucket, s3_key_arn)
    iam_client_wrapper.has_athena_permissions(s3_output_bucket, output_key_arn)

    # Wait on all query execution IDs
    s3_client = s3_client or ClientFactory().s3()
    bucket_name, bucket_prefix = split_s3_arn_to_bucket_and_path(s3_bucket)

    logger.debug(f"Inspecting files from {s3_bucket}")

    response = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=bucket_prefix)
    file_paths = response.get("Contents", [])

    logger.info(f"Moving 'Edge_*.csv' files to folder {s3_bucket}/Edge")
    edge_sql_statement = _build_sql_statement(
        s3_client,
        bucket_name,
        bucket_prefix,
        "Edge",
        file_paths,
        {
            "~id": "string",
            "~from": "string",
            "~to": "string",
            "~label": "string",
        },
        f"{table_name}_edges",
    )

    logger.info(f"Moving 'Vertex_*.csv' files to folder {s3_bucket}/Vertex")
    vertex_sql_statement = _build_sql_statement(
        s3_client,
        bucket_name,
        bucket_prefix,
        "Vertex",
        file_paths,
        {
            "~id": "string",
            "~label": "string",
        },
        f"{table_name}_vertices",
    )

    query_execution_ids = []
    for sql_statement in [edge_sql_statement, vertex_sql_statement]:
        logger.info(f"SQL_CREATE_TABLE:\n{sql_statement}")
        query_execution_id = _execute_athena_query(
            athena_client,
            sql_statement,
            s3_output_bucket,
            catalog=catalog,
            database=database,
        )
        query_execution_ids.append(query_execution_id)

    await wait_until_all_complete(
        query_execution_ids,
        TaskType.EXPORT_ATHENA_TABLE,
        athena_client,
        polling_interval,
        max_attempts,
    )

    logger.info(
        f"Successfully completed execution of {len(query_execution_ids)} queries"
    )
    return query_execution_ids


def _build_sql_statement(
    s3_client,
    bucket_name: str,
    bucket_folder: str,
    prefix: str,
    file_paths: list[dict],
    table_columns: dict[str, str],
    table_name: str,
) -> str:

    # Move all the files with _prefix_ into a subfolder called _prefix_
    subfolder_file_paths = []
    for obj in file_paths:
        orig_key = obj["Key"]
        folder_path = orig_key.split("/")
        filename = folder_path.pop()
        if not filename.endswith(".csv") or not filename.startswith(prefix):
            continue

        # if we have already run this, the files are already moved to subfolder
        if folder_path[-1] == prefix:
            subfolder_file_paths.append(f"{'/'.join(folder_path)}/{filename}")

        else:
            # move files to new bucket subfolder
            dest_key = f"{'/'.join(folder_path)}/{prefix}/{filename}"
            s3_client.copy_object(
                Bucket=bucket_name,
                CopySource={"Bucket": bucket_name, "Key": orig_key},
                Key=dest_key,
            )
            s3_client.delete_object(Bucket=bucket_name, Key=orig_key)

            subfolder_file_paths.append(dest_key)

    # reader the header line of each file in _subfolder_file_paths_ and determine the table schema
    for fp in subfolder_file_paths:
        response = s3_client.get_object(Bucket=bucket_name, Key=fp)
        first_line = response["Body"].readline().decode("utf-8").strip()
        header_fields = first_line.split(",")
        for field in header_fields:
            field = (
                field[1:-1] if field.startswith('"') and field.endswith('"') else field
            )
            if field in ["~id", "~from", "~to", "~label"]:
                continue
            if ":" not in field:
                table_columns[field] = "string"
                continue
            field, datatype = field.split(":")
            if datatype == "Vector":
                # skip vectors:
                continue
            if datatype == "Long":
                table_columns[field] = "bigint"
                continue
            table_columns[field] = datatype.lower()

    # Column names and datatypes are parsed from the CSV header in the staging
    # bucket, i.e. from data outside this function's control. Validate each one
    # before interpolating it into the DDL: names must be safe SQL identifiers
    # and datatypes must be in the allowlist.
    for k, v in table_columns.items():
        _validate_sql_identifier(k)
        _validate_column_type(v)
    table_schema = ",\n    ".join(f"`{k}` {v}" for k, v in table_columns.items())
    _validate_sql_identifier(table_name)
    if bucket_folder:
        s3_location = f"s3://{bucket_name}/{bucket_folder}/{prefix}"
    else:
        s3_location = f"s3://{bucket_name}/{prefix}"
    _validate_s3_location(s3_location)

    return f"""CREATE EXTERNAL TABLE IF NOT EXISTS {table_name} (
    {table_schema}
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',')
STORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'
OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
LOCATION '{s3_location}'
TBLPROPERTIES ('classification' = 'csv', 'skip.header.line.count'='1');
"""


async def create_iceberg_table_from_table(
    s3_output_bucket: str,
    table_name: str,
    csv_table_name: str,
    catalog: str = None,  # type: ignore[assignment]
    database: str = None,  # type: ignore[assignment]
    table_columns: Optional[list[str]] = None,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    athena_client: Optional[BaseClient] = None,
    polling_interval=None,
    max_attempts=None,
) -> str:
    """Create an Iceberg table from an existing CSV table using Athena.

    Args:
        :param s3_output_bucket: S3 path for query results
        :param table_name: Name for the new Iceberg table
        :param csv_table_name: Name of the source CSV table
        :param catalog: (str, optional) catalog namespace to run the sql_query
        :param database: (str, optional) the database to run the sql_query
        :param table_columns: (list, optional) table columns to include
        :param sts_client: (optional) Pre-configured STS client
        :param iam_client: (optional) Pre-configured IAM client
        :param athena_client: (optional) Pre-configured Athena client
        :param polling_interval: Polling interval for status checks
        :param max_attempts: Maximum attempts for status checks

    Returns:
        str: Returns the query_execution_id if successful
    """
    # Permission checks
    iam_client_wrapper = _create_iam_wrapper(sts_client, iam_client)
    athena_client = athena_client or ClientFactory().athena()

    # Get KMS key if output bucket is encrypted
    output_key_arn = _get_bucket_encryption_key_arn(s3_output_bucket)

    # Check Athena and S3/KMS permissions
    iam_client_wrapper.has_athena_permissions(s3_output_bucket, output_key_arn)

    select_columns = "*"
    if table_columns:
        for c in table_columns:
            _validate_sql_identifier(c)
        select_columns = ",".join(
            '"' + c.replace('"', '""') + '"' for c in table_columns
        )

    _validate_sql_identifier(table_name)
    _validate_sql_identifier(csv_table_name)
    sql_statement = f"""
CREATE TABLE {table_name}
  WITH (
      table_type = 'ICEBERG',
      is_external = false
      )
AS SELECT {select_columns} FROM {csv_table_name};
"""

    logger.info(f"SQL_CREATE_TABLE:\n{sql_statement}")

    query_execution_id = _execute_athena_query(
        athena_client,
        sql_statement,
        s3_output_bucket,
        catalog=catalog,
        database=database,
    )

    # Wait for query to complete using TaskFuture
    future = TaskFuture(
        query_execution_id, TaskType.EXPORT_ATHENA_TABLE, polling_interval, max_attempts
    )
    await future.wait_until_complete(athena_client)

    # Check the final status
    final_status = future.current_status

    if final_status != "SUCCEEDED":
        raise Exception(
            f"Query {query_execution_id} failed with status: {final_status}"
        )

    logger.info(f"Successfully completed execution of query [{query_execution_id}]")
    return query_execution_id


async def create_table_schema_from_s3(
    s3_bucket: str,
    table_schema: str,
    catalog: str = None,  # type: ignore[assignment]
    database: str = None,  # type: ignore[assignment]
    polling_interval=None,
    max_attempts=None,
    athena_client=None,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
) -> str:
    """Create external table in Athena from S3 data.

    Args:
        :param table_schema: SQL CREATE EXTRNAL TABLE statement
        :param s3_bucket: S3 bucket path for query results
        :param catalog: (str, optional) catalog namespace to run the sql_query
        :param database: (str, optional) the database to run the sql_query
        :param polling_interval: Polling interval for status checks
        :param max_attempts: Maximum attempts for status checks
        :param athena_client: (optional) Pre-configured Athena client
        :param sts_client: (optional) Pre-configured STS client
        :param iam_client: (optional) Pre-configured IAM client

    Returns:
        str: Returns the query_execution_id if successful
    """
    # Permission checks
    iam_client_wrapper = _create_iam_wrapper(sts_client, iam_client)
    athena_client = athena_client or ClientFactory().athena()

    # Get KMS key if bucket is encrypted
    key_arn = _get_bucket_encryption_key_arn(s3_bucket)

    # Check Athena and S3/KMS permissions
    iam_client_wrapper.has_athena_permissions(s3_bucket, key_arn)

    query_execution_id = _execute_athena_query(
        athena_client, table_schema, s3_bucket, catalog=catalog, database=database
    )

    # Wait for query to complete using TaskFuture
    future = TaskFuture(
        query_execution_id, TaskType.EXPORT_ATHENA_TABLE, polling_interval, max_attempts
    )
    await future.wait_until_complete(athena_client)

    # Check the final status
    final_status = future.current_status

    if final_status != "SUCCEEDED":
        raise Exception(
            f"Query {query_execution_id} failed with status: {final_status}"
        )

    logger.info(f"Successfully completed execution of query [{query_execution_id}]")
    return query_execution_id


async def drop_athena_table(
    table: str,
    s3_bucket: str,
    catalog: str = None,  # type: ignore[assignment]
    database: str = None,  # type: ignore[assignment]
    polling_interval=None,
    max_attempts=None,
    athena_client=None,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
) -> str:
    """Drop table in Athena.

    Args:
        :param table: table to drop
        :param s3_bucket: S3 bucket path output location
        :param catalog: (str, optional) catalog namespace to run the sql_query
        :param database: (str, optional) the database to run the sql_query
        :param polling_interval: Polling interval for status checks
        :param max_attempts: Maximum attempts for status checks
        :param athena_client: (optional) Pre-configured Athena client
        :param sts_client: (optional) Pre-configured STS client
        :param iam_client: (optional) Pre-configured IAM client

    Returns:
        str: Returns the query_execution_id if successful
    """
    # Permission checks
    iam_client_wrapper = _create_iam_wrapper(sts_client, iam_client)
    athena_client = athena_client or ClientFactory().athena()

    # Get KMS key if bucket is encrypted
    key_arn = _get_bucket_encryption_key_arn(s3_bucket)

    # Check Athena and S3/KMS permissions
    iam_client_wrapper.has_athena_permissions(s3_bucket, key_arn)

    _validate_sql_identifier(table)
    drop_table_sql_statement = f"DROP TABLE {table}"
    query_execution_id = _execute_athena_query(
        athena_client,
        drop_table_sql_statement,
        s3_bucket,
        catalog=catalog,
        database=database,
    )

    # Wait for query to complete using TaskFuture
    future = TaskFuture(
        query_execution_id, TaskType.EXPORT_ATHENA_TABLE, polling_interval, max_attempts
    )
    await future.wait_until_complete(athena_client)

    # Check the final status
    final_status = future.current_status

    if final_status != "SUCCEEDED":
        raise Exception(
            f"Query {query_execution_id} failed with status: {final_status}"
        )

    logger.info(f"Successfully completed execution of query [{query_execution_id}]")
    return query_execution_id


def _execute_athena_query(
    client,
    sql_statement: str,
    output_location: str,
    sql_parameters: Optional[list] = None,
    catalog: Optional[str] = None,
    database: Optional[str] = None,
) -> str:
    """
    :param client: boto3 Athena client to run a query
    :param sql_statement: SQL query to execute
    :param output_location: S3 bucket path for query results
    :param sql_parameters: (list[list], optional) SQL query parameters list for each query
    :param catalog: (str, optional) catalog namespace to run the sql_query
    :param database: (str, optional) the database to run the sql_query
    :return: string with the execution id
    """

    query_execution_params = {
        "QueryString": sql_statement,
        "ResultConfiguration": {"OutputLocation": output_location},
    }
    work_group = os.getenv("NETWORKX_ATHENA_WORKGROUP", "").strip()
    if work_group:
        query_execution_params["WorkGroup"] = work_group
    if catalog or database:
        query_execution_context = {}
        if catalog:
            query_execution_context["Catalog"] = catalog
        if database:
            query_execution_context["Database"] = database
        query_execution_params["QueryExecutionContext"] = query_execution_context

    if sql_parameters is not None:
        query_execution_params["ExecutionParameters"] = sql_parameters

    logger.info(f"Executing Athena statement: {sql_statement}")

    try:
        response = client.start_query_execution(**query_execution_params)
        logger.info(f"Executing query: {response['QueryExecutionId']}")
        query_execution_id = response["QueryExecutionId"]
    except ClientError as e:
        logger.error(f"Error creating table: {e}")
        raise

    return query_execution_id


def empty_s3_bucket(
    s3_arn: str,
    s3_client: Optional[BaseClient] = None,
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
    file_extension=None,
):
    """Empty an S3 bucket at the specified location.

    Deletes contents of an S3 folder (if path ends with '/' or is empty) or
    a specific key (if path doesn't end with '/').

    Args:
        s3_arn (str): S3 ARN or path to the bucket location to empty.
        s3_client (Optional[BaseClient]): Optional S3 client. If not provided, creates a new one.
        sts_client (Optional[BaseClient]): Optional STS client for permission validation.
        iam_client (Optional[BaseClient]): Optional IAM client for permission validation.

    Raises:
        ValueError: If s3_arn is not a valid S3 location.
        Exception: If permission validation fails or S3 operations fail.
    """
    # Validate S3 ARN format
    if not s3_arn or not isinstance(s3_arn, str):
        raise ValueError("s3_arn must be a non-empty string")

    # Create S3 client if not provided
    s3_client = s3_client or ClientFactory().s3()

    iam_client_wrapper = _create_iam_wrapper(sts_client, iam_client)

    # raises an error validation fails
    iam_client_wrapper.has_delete_s3_permissions(s3_arn)

    bucket_name, bucket_path = split_s3_arn_to_bucket_and_path(s3_arn)

    # Delete object(s) in s3 bucket/path
    try:
        # Check if path ends with '/' or is empty (folder) vs specific key
        if bucket_path.endswith("/") or bucket_path == "":
            # Delete all objects with this prefix (folder deletion)
            paginator = s3_client.get_paginator("list_objects_v2")
            pages = paginator.paginate(Bucket=bucket_name, Prefix=bucket_path)

            for page in pages:
                if "Contents" in page:
                    objects = [
                        {"Key": obj["Key"]}
                        for obj in page["Contents"]
                        if (not file_extension or obj["Key"].endswith(file_extension))
                    ]

                    if objects:
                        s3_client.delete_objects(
                            Bucket=bucket_name,
                            Delete={"Objects": objects, "Quiet": False},
                        )
                        logger.debug(
                            f"Deleted {len(objects)} objects from folder: {bucket_name}/{bucket_path}"
                        )
        else:
            # Delete specific key
            s3_client.delete_objects(
                Bucket=bucket_name,
                Delete={
                    "Objects": [{"Key": bucket_path}],
                    "Quiet": False,
                },
            )
            logger.debug(f"Deleted specific key: {bucket_name}/{bucket_path}")

    except ClientError as e:
        raise Exception(f"Failed to empty S3 bucket {s3_arn}: {e}")


def validate_permissions():
    iam_client_wrapper = IamClientWrapper.default()

    s3_import = os.getenv("NETWORKX_S3_IMPORT_BUCKET_PATH")
    s3_export = os.getenv("NETWORKX_S3_EXPORT_BUCKET_PATH")

    kms_key_import = _get_bucket_encryption_key_arn(s3_import) if s3_import else None
    kms_key_export = _get_bucket_encryption_key_arn(s3_export) if s3_export else None

    return iam_client_wrapper.validate_permissions(
        s3_import, kms_key_import, s3_export, kms_key_export
    )


class ProjectionType(Enum):
    """Enum representing the type of graph projection for validating Athena SQL queries.

    Attributes:
        NODE: Projection type for node queries that require ~id field
        EDGE: Projection type for edge queries that require ~id, ~from, and ~to fields
    """

    NODE = "node"
    EDGE = "edge"


def validate_athena_query(query: str, projection_type: ProjectionType):
    """Validates that an Athena SQL SELECT query contains the required fields for node or edge projections.

    Args:
        query (str): The SQL SELECT query to validate
        projection_type (ProjectionType): The type of projection (NODE or EDGE) to validate against

    Returns:
        bool: True if query contains required fields for the projection type, False otherwise

    The function checks that:
    - Query is a SELECT query
    - For NODE projections: Query must return the "~id" field
    - For EDGE projections: Query must return the "~from" and "~to" fields
    - The "~label" return field is optional
    - Wildcard (*) selects are allowed but generate a warning
    - Invalid SQL syntax returns False
    """
    parsed_queries = parse_one(query).find(exp.Select)
    if parsed_queries is None:
        logger.error(f"SQL query not a SELECT query: {query}")
        return False
    try:
        column_names = {column.alias_or_name for column in parsed_queries}
    except Exception as e:
        logger.error(f"Invalid SQL query: {e}")
        return False

    if "*" in column_names:
        logger.warning(
            "Cannot validate required fields due to wildcard (*) in SELECT projection"
        )
        return True

    match projection_type:
        case ProjectionType.NODE:
            mandatory_fields_node = {"~id"}
            if not mandatory_fields_node.issubset(column_names):
                logger.warning(
                    f"Missing required fields for node projection. Required fields: {mandatory_fields_node}"
                )
                return False
            for column_name in column_names:
                if (
                    column_name.startswith("embedding:")
                    and column_name != "embedding:vector"
                ) or (
                    column_name.endswith(":vector")
                    and column_name != "embedding:vector"
                ):
                    logger.warning(
                        f"Invalid embedding column name: {column_name}. Embedding column must be named 'embedding:vector'"
                    )
                    return False
            return True
        case ProjectionType.EDGE:
            mandate_fields_edge = {"~from", "~to"}
            if not mandate_fields_edge.issubset(column_names):
                logger.warning(
                    f"Missing required fields for edge projection. Required fields: {mandate_fields_edge}"
                )
                return False
            return mandate_fields_edge.issubset(column_names)
        case _:
            logger.warning(f"Unknown projection type: {projection_type}")
            return False


def _graph_status_check(na_client, graph_id, expected_state):
    """Check if a Neptune Analytics graph is in the expected state.

    Args:
        na_client (boto3.client): The Neptune Analytics boto3 client
        graph_id (str): The ID of the graph to check
        expected_state (str): The expected state of the graph (e.g. 'AVAILABLE', 'STOPPED')

    Returns:
        asyncio.Future: A failed Future if the graph is not in the expected state,
                       None otherwise. The Future's exception will contain details
                       about the invalid state.
    """
    response_status = na_client.get_graph(graphIdentifier=graph_id)
    current_status = response_status.get("status")
    if current_status != expected_state:
        fut = TaskFuture("-1", TaskType.NOOP)
        fut.set_exception(
            Exception(f"Invalid graph ({graph_id}) instance state: {current_status}")
        )
        return asyncio.wrap_future(fut)
    return None


def _invalid_status_code(status_code, response):
    """Create a failed Future for an invalid API response status code.

    Args:
        status_code (int): The HTTP status code from the API response.
        response (dict): The full API response.

    Returns:
        asyncio.Future: A failed Future containing an exception with details about
                       the invalid status code and response
    """
    fut = TaskFuture("-1", TaskType.NOOP)
    fut.set_exception(
        Exception(
            f"Invalid response status code: {status_code} with full response:\n {response}"
        )
    )
    return asyncio.wrap_future(fut)


def _get_status_check_future(
    na_client, task_type: TaskType, object_id, polling_interval=None, max_attempts=None
):
    """Creates and returns a Future for monitoring Neptune Analytics task status.

    Args:
        na_client: The Neptune Analytics boto3 client
        task_type (TaskType): The type of task being monitored (e.g. CREATE, DELETE, etc)
        object_id (str): The identifier for the object being monitored (e.g. graph ID)
        polling_interval (int): Time interval in seconds for job status query
        max_attempts: Maximum attempts for status checks

    Returns:
        asyncio.Future: A Future that resolves when the task completes

    The returned Future will monitor the task status by polling at regular intervals
    for a maximum number of attmpts. The Future resolves when the task reaches
    its completion state as defined by the TaskType.
    """
    fut = TaskFuture(object_id, task_type, polling_interval, max_attempts)
    asyncio.create_task(fut.wait_until_complete(na_client), name=object_id)
    return asyncio.wrap_future(fut)


def _create_iam_wrapper(
    sts_client: Optional[BaseClient] = None,
    iam_client: Optional[BaseClient] = None,
) -> IamClientWrapper:
    """
    Resolve the caller identity and return an IamClientWrapper wrapper.

    Args:
        sts_client (Optional[BaseClient]): Optional STS boto3 client
        iam_client (Optional[BaseClient]): Optional IAM boto3 client

    Returns:
        IamClientWrapper: Wrapper with the caller's role ARN
    """
    return IamClientWrapper.default(sts_client=sts_client, iam_client=iam_client)


def _create_import_role_wrapper(caller_wrapper: IamClientWrapper) -> IamClientWrapper:
    """
    Return the wrapper for the role Neptune Analytics assumes to reach S3.

    The role is the configured ``s3_iam_role`` — set directly on
    ``nx.config.backends.neptune`` or through ``NETWORKX_S3_IAM_ROLE_ARN`` — and
    falls back to the caller identity when nothing is configured. This is the
    same resolution ``NeptuneGraph.from_config()`` and ``SessionManager`` apply,
    so every path reaches S3 as the same principal.

    Args:
        caller_wrapper (IamClientWrapper): Wrapper for the caller identity, used
            for its IAM client and as the fallback role.

    Returns:
        IamClientWrapper: Wrapper carrying the import role ARN
    """
    configured_role = get_config().s3_iam_role
    if not configured_role:
        return caller_wrapper
    return IamClientWrapper(configured_role, caller_wrapper.client)


def execute_athena_query(
    sql_statement: str,
    output_location: str,
    sql_parameters: Optional[list] = None,
    catalog: Optional[str] = None,
    database: Optional[str] = None,
    client: Optional[BaseClient] = None,
    polling_interval: Optional[int] = 5,
):
    """Execute an Athena SQL query and wait for completion.

    Executes the specified SQL statement using Amazon Athena and monitors
    the query execution status until completion. This function provides
    a synchronous interface for Athena query execution with automatic
    status polling.

    Args:
        sql_statement (str): The SQL query to execute
        output_location (str): S3 location for storing query results
        sql_parameters (Optional[list]): SQL query parameters list. Defaults to None.
        catalog (Optional[str]): Athena data catalog name. Defaults to None.
        database (Optional[str]): Athena database name. Defaults to None.
        client (Optional[BaseClient]): Pre-configured Athena client.
            If None, creates a new client instance.
        polling_interval (Optional[int]): Time interval in seconds between
            status checks. Defaults to 5.

    Returns:
        The result of the query execution monitoring process

    Raises:
        ClientError: If there's an issue with the AWS API call
        Exception: If the query execution fails or times out
    """
    client = client or ClientFactory().athena()
    execution_id = _execute_athena_query(
        client, sql_statement, output_location, sql_parameters, catalog, database
    )
    return wait_until_all_complete(
        [execution_id],
        TaskType.EXPORT_ATHENA_TABLE,
        client,
        polling_interval=polling_interval,
    )


def get_athena_query_results(
    query_execution_id: str,
    client: Optional[BaseClient] = None,
) -> list[list[Optional[str]]]:
    """Fetch results for a completed Athena query.

    Args:
        query_execution_id (str): The Athena query execution ID.
        client (Optional[BaseClient]): Pre-configured Athena client.
            If None, creates a new client instance.

    Returns:
        list[list[Optional[str]]]: Rows of string values. The first row
            contains column headers. All values are returned as strings
            (VarCharValue); NULL values are returned as None.

    Note:
        The caller is responsible for skipping the first row if headers
        are not needed.
    """
    client = client or ClientFactory().athena()

    rows = []
    try:
        status = client.get_query_execution(QueryExecutionId=query_execution_id)
        state = status["QueryExecution"]["Status"]["State"]
        if state != "SUCCEEDED":
            raise RuntimeError(
                f"Query {query_execution_id} is in state {state}, cannot fetch results"
            )

        paginator = client.get_paginator("get_query_results")
        for page in paginator.paginate(QueryExecutionId=query_execution_id):
            for row in page["ResultSet"]["Rows"]:
                rows.append([col.get("VarCharValue") for col in row["Data"]])
    except ClientError as e:
        logger.error(f"Error fetching query results: {e}")
        raise

    return rows
