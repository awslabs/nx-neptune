# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import time
from dataclasses import asdict
from typing import NoReturn

from botocore.exceptions import ClientError
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query
from nx_neptune.clients.client_factory import ClientFactory
from nx_neptune.clients.response_utils import get_query_failure_reason, get_query_state
from nx_neptune.instance_management import (
    _execute_athena_query,
    get_athena_query_results,
)
from nx_neptune.property_graph import PropertyGraphError
from nx_neptune.utils.task_future import TaskType, wait_until_all_complete
from nx_neptune.validators import (
    check_athena_query,
    validate_resources,
    wrap_with_limit,
)

from nx_neptune_proxy.routers.schemas import (
    PreviewResponse,
    ProjectionCreate,
    ProjectionResponse,
    ProjectionStatus,
    ProjectionUpdate,
    QueriesPayload,
    QueriesResponse,
    TranslateRequest,
    TranslateResponse,
    ValidateResponse,
)
from nx_neptune_proxy.services.pipeline import run_pipeline
from nx_neptune_proxy.services.projection_service import (
    ProjectionNotFound,
    projection_service,
)
from nx_neptune_proxy.services.projection_store import (
    IN_FLIGHT_STATUSES,
    STATUS_ARCHIVED,
    STATUS_DELETING,
    STATUS_FAILED,
    STATUS_IMPORTING,
)
from nx_neptune_proxy.utils import unpack_query_results
from nx_neptune_proxy.utils.aws_helper import (
    assert_managed_graph,
    get_graph_or_exception,
)
from nx_neptune_proxy.utils.sanitize import sanitize_error_message

router = APIRouter(prefix="/api/v0/projection", tags=["projection"])


def _raise_claim_refused(projection_id: str, busy_detail: str) -> NoReturn:
    """Explain a refused claim: 404 if the row vanished, else 409."""
    current = projection_service.get(projection_id)
    if current is None:
        raise HTTPException(status_code=404, detail="Projection not found")
    if current.status == STATUS_ARCHIVED:
        raise HTTPException(
            status_code=409,
            detail="Projection is archived; its graph is still recorded, "
            "so it cannot be deleted again",
        )
    raise HTTPException(status_code=409, detail=busy_detail)


def _get_projection_or_404(projection_id: str):
    try:
        return projection_service.get_or_raise(projection_id)
    except ProjectionNotFound:
        raise HTTPException(status_code=404, detail="Projection not found")


@router.post(
    "",
    summary="Create a new projection",
    response_model=ProjectionResponse,
    status_code=201,
)
def create_projection(body: ProjectionCreate):
    """Create a new projection in draft state."""
    projection = projection_service.create(**body.model_dump())
    return asdict(projection)


@router.get("", summary="List all projections", response_model=list[ProjectionResponse])
def list_projections():
    """List all projections."""
    return [asdict(p) for p in projection_service.list()]


@router.get(
    "/{projection_id}",
    summary="Get projection state",
    response_model=ProjectionResponse,
)
def get_projection(projection_id: str):
    """Get full projection state including progress."""
    return asdict(_get_projection_or_404(projection_id))


@router.put(
    "/{projection_id}",
    summary="Update projection",
    response_model=ProjectionResponse,
    dependencies=[Depends(_get_projection_or_404)],
)
def update_projection(projection_id: str, body: ProjectionUpdate):
    projection = projection_service.update(
        projection_id, **body.model_dump(exclude_unset=True)
    )
    return asdict(projection)  # type: ignore[arg-type]


@router.get(
    "/{projection_id}/status",
    summary="Get pipeline progress",
    response_model=ProjectionStatus,
)
def get_projection_status(projection_id: str):
    """Get pipeline progress (subset of full state)."""
    p = _get_projection_or_404(projection_id)
    return {
        "id": p.id,
        "status": p.status,
        "step": p.step,
        "step_label": p.step_label,
        "progress": p.progress,
        "error": p.error,
        "graph_endpoint": p.graph_endpoint,
    }


@router.post(
    "/{projection_id}/validate",
    summary="Validate all resources",
    response_model=ValidateResponse,
)
def validate_projection(projection_id: str):
    """Run all validators against the projection's configuration."""
    p = _get_projection_or_404(projection_id)
    checks = validate_resources(
        s3_staging_bucket=p.s3_staging_bucket,
        athena_catalog=p.catalog,
        athena_database=p.database,
    )
    if not p.graph_name:
        checks.append(
            {"check": "Graph name", "passed": False, "message": "No graph name set."}
        )
    return {"valid": all(c["passed"] for c in checks), "checks": checks}


VECTOR_COLUMN = "embedding:vector"


def _check_vector_column(dimension, node_columns: set[str]):
    """Check the vector dimension and the embedding column agree.

    Only checks the column is present or absent; the values' format and length
    are the user's to get right.
    """
    has_column = VECTOR_COLUMN in node_columns
    if dimension and not has_column:
        return {
            "check": "vector_column",
            "passed": False,
            "message": (
                f"Vector dimension is {dimension}, but no node query returns "
                f"an '{VECTOR_COLUMN}' column."
            ),
        }
    if not dimension and has_column:
        return {
            "check": "vector_column",
            "passed": False,
            "message": (
                f"A node query returns '{VECTOR_COLUMN}', but no vector dimension "
                "is set. Set one under Optional Configuration."
            ),
        }
    if dimension:
        return {
            "check": "vector_column",
            "passed": True,
            "message": f"'{VECTOR_COLUMN}' found for vector dimension {dimension}.",
        }
    return None


@router.post(
    "/{projection_id}/validate-query",
    summary="Validate query only",
    response_model=ValidateResponse,
)
def validate_query(projection_id: str):
    """Validate node and edge queries individually"""
    p = _get_projection_or_404(projection_id)
    checks = []

    queries_to_validate = projection_service.list_labeled_queries(projection_id)
    node_columns: set[str] = set()
    node_queries_ok = True

    for label, query, query_type in queries_to_validate:
        result = check_athena_query(
            sql_query=query,
            catalog=p.catalog,
            database=p.database,
            output_location=p.s3_staging_bucket,
            query_type=query_type,
        )
        checks.append(
            {"check": label, "passed": result.passed, "message": result.message}
        )
        if query_type == "node":
            node_queries_ok = node_queries_ok and result.passed
            node_columns.update(result.columns or [])

    # Only judge the embedding column once every node query ran, so a failed
    # query does not also report a missing column.
    has_nodes = any(t == "node" for _, _, t in queries_to_validate)
    if has_nodes and node_queries_ok:
        vector_check = _check_vector_column(p.vector_dimension, node_columns)
        if vector_check:
            checks.append(vector_check)
    valid = all(c["passed"] for c in checks) if checks else False
    return {"valid": valid, "checks": checks}


@router.post(
    "/{projection_id}/translate",
    summary="Translate a CREATE PROPERTY GRAPH statement into node/edge queries",
    response_model=TranslateResponse,
    dependencies=[Depends(_get_projection_or_404)],
)
def translate_pgq_statement(projection_id: str, body: TranslateRequest):
    """Translate PGQ DDL into node/edge projection SQL.

    Pure: the generated queries are returned, not persisted (the client saves
    them via the queries endpoint). Invalid DDL or schema mismatches are
    returned as a 200 with ``error`` set, so the UI can display the message.
    """

    try:
        node_queries, edge_queries = projection_service.translate(
            projection_id, body.property_graph
        )
    except PropertyGraphError as e:
        return TranslateResponse(error=str(e))
    except ValueError as e:
        return TranslateResponse(error=str(e))
    return TranslateResponse(node_queries=node_queries, edge_queries=edge_queries)


@router.post(
    "/{projection_id}/preview",
    summary="Preview first N rows",
    response_model=PreviewResponse,
)
async def preview_projection(projection_id: str, limit: int = Query(10, ge=1, le=1000)):
    """Run the query with a LIMIT and return preview rows."""
    p = _get_projection_or_404(projection_id)
    client = ClientFactory().athena()

    queries = projection_service.list_query_sql(projection_id)

    all_results: list = []

    for q in queries:
        limited = wrap_with_limit(q, limit)

        exec_id = _execute_athena_query(
            client, limited, p.s3_staging_bucket, catalog=p.catalog, database=p.database
        )

        await wait_until_all_complete(
            [exec_id], TaskType.EXPORT_ATHENA_TABLE, client, polling_interval=5
        )

        resp = client.get_query_execution(QueryExecutionId=exec_id)
        state = get_query_state(resp)
        if state != "SUCCEEDED":
            return {"error": get_query_failure_reason(resp), "results": all_results}

        rows = get_athena_query_results(query_execution_id=exec_id, client=client)
        all_results.append(unpack_query_results(rows))

    return {"error": None, "results": all_results}


@router.post(
    "/{projection_id}/execute", summary="Start import pipeline", status_code=202
)
def execute_projection(projection_id: str, background_tasks: BackgroundTasks):
    """Kick off the full import pipeline as a background task."""
    p = _get_projection_or_404(projection_id)
    required = {
        "graph name": p.graph_name,
        "S3 staging bucket": p.s3_staging_bucket,
        "Athena database": p.database,
    }
    missing = [name for name, value in required.items() if not value]
    if missing:
        raise HTTPException(
            status_code=400, detail=f"Missing required fields: {', '.join(missing)}."
        )
    # Atomic claim, after validation so a 400 never needs a rollback.
    if not projection_service.try_transition(projection_id, STATUS_IMPORTING):
        _raise_claim_refused(projection_id, "Pipeline already running")
    background_tasks.add_task(run_pipeline, p)
    return {"id": p.id, "status": "accepted"}


@router.delete("/{projection_id}", summary="Delete projection record", status_code=200)
def delete_projection(projection_id: str, force: bool = Query(False)):
    """Permanently remove the projection record from the database.

    ``force`` lets a stuck in-flight record without a graph be removed; it
    never bypasses the "graph still attached" check.
    """
    p = _get_projection_or_404(projection_id)
    # The conditional DELETE is the authority; the lookup below only picks the message.
    if not projection_service.purge(projection_id, force=force):
        if projection_service.get(projection_id) is None:
            raise HTTPException(status_code=404, detail="Projection not found")
        raise HTTPException(
            status_code=409,
            detail="Projection has a graph or is busy (importing or deleting)",
        )
    return {"id": p.id, "status": "deleted"}


def _is_not_found(e: object) -> bool:
    """True if the AWS error says the resource does not exist.

    Anything that is not a well-formed AWS error returns False.
    """
    try:
        return e.response["Error"]["Code"] == "ResourceNotFoundException"  # type: ignore[attr-defined]
    except (AttributeError, KeyError, TypeError):
        return False


def _mark_archived(projection_id: str) -> None:
    """Archive the projection and drop its graph reference."""
    projection_service.update(
        projection_id,
        status=STATUS_ARCHIVED,
        graph_id=None,
        graph_endpoint=None,
        step=None,
        step_label=None,
        progress=0,
        error=None,
    )


async def _delete_graph(projection_id: str, graph_id: str) -> None:
    """Delete the Neptune graph, wait until it is gone, then archive the projection."""
    client = ClientFactory().neptune()
    try:
        client.delete_graph(graphIdentifier=graph_id, skipSnapshot=True)
    except ClientError as e:
        if not _is_not_found(e):
            projection_service.update(
                projection_id,
                status=STATUS_FAILED,
                error=sanitize_error_message(str(e)),
            )
            return
    # Poll until gone
    for _ in range(60):
        await asyncio.sleep(10)
        try:
            client.get_graph(graphIdentifier=graph_id)
        except ClientError as e:
            if _is_not_found(e):
                break
            # Not "gone": keep graph_id so purge keeps refusing.
            projection_service.update(
                projection_id,
                status=STATUS_FAILED,
                error=sanitize_error_message(str(e)),
            )
            return
    else:
        projection_service.update(
            projection_id,
            status=STATUS_FAILED,
            error="Timeout waiting for graph deletion",
        )
        return
    _mark_archived(projection_id)


@router.post(
    "/{projection_id}/delete-graph",
    summary="Delete associated graph and archive projection",
    status_code=202,
)
def delete_projection_graph(
    projection_id: str, background_tasks: BackgroundTasks, force: bool = Query(False)
):
    """Delete the Neptune graph in background, then mark projection as archived.

    If the graph no longer exists, there is nothing to delete: archive right away.
    ``force`` lets a stuck in-flight projection be taken over; it never
    bypasses the archived, graph-recorded or managed-prefix checks.
    """
    p = _get_projection_or_404(projection_id)
    if not p.graph_id:
        raise HTTPException(
            status_code=409, detail="No graph associated with this projection"
        )

    client = ClientFactory().neptune()
    try:
        resp = get_graph_or_exception(client, p.graph_id)
    except HTTPException as e:
        if e.status_code != 404:
            raise
        # The graph is gone from Neptune: there is nothing to delete, so clear the
        # dangling reference and archive. An in-flight pipeline still owns the row.
        if not projection_service.try_transition(
            projection_id,
            STATUS_ARCHIVED,
            refuse_when=frozenset() if force else IN_FLIGHT_STATUSES,
            graph_id=None,
            graph_endpoint=None,
            step=None,
            step_label=None,
            progress=0,
            error=None,
        ):
            _raise_claim_refused(
                projection_id, "Projection is busy (importing or deleting)"
            )
        return {"id": p.id, "status": "archived"}
    except ClientError:
        # Other errors don't show whether the graph exists; leave the record as is.
        raise HTTPException(
            status_code=502,
            detail="Could not verify the graph in Neptune Analytics; try again later",
        )

    # Prefix guard: only delete graphs managed by this tool
    assert_managed_graph(resp.get("name"))

    refused = {STATUS_ARCHIVED} if force else IN_FLIGHT_STATUSES | {STATUS_ARCHIVED}
    if not projection_service.try_transition(
        projection_id,
        STATUS_DELETING,
        # Archived: graph deletion already finished; don't claim it again.
        refuse_when=frozenset(refused),
        step="graph_delete",
        step_label="Deleting graph",
    ):
        _raise_claim_refused(
            projection_id, "Projection is busy (importing or deleting)"
        )
    background_tasks.add_task(_delete_graph, projection_id, p.graph_id)
    return {"id": p.id, "status": "deleting"}


@router.get(
    "/{projection_id}/queries",
    summary="Get node and edge queries for a projection",
    response_model=QueriesResponse,
    dependencies=[Depends(_get_projection_or_404)],
)
def get_queries(projection_id: str):
    """Return all node and edge queries for a projection."""
    node_queries, edge_queries = projection_service.get_queries(projection_id)
    return QueriesResponse(
        node_queries=node_queries,  # type: ignore[arg-type]
        edge_queries=edge_queries,  # type: ignore[arg-type]
    )


@router.put(
    "/{projection_id}/queries",
    summary="Save node and edge queries for a projection",
    response_model=QueriesResponse,
    dependencies=[Depends(_get_projection_or_404)],
)
def save_queries(projection_id: str, body: QueriesPayload):
    """Replace all node and edge queries for a projection."""
    node_queries, edge_queries = projection_service.save_queries(
        projection_id, body.node_queries, body.edge_queries
    )
    return QueriesResponse(
        node_queries=node_queries,  # type: ignore[arg-type]
        edge_queries=edge_queries,  # type: ignore[arg-type]
    )
