# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import logging
from functools import partial
from typing import Optional

from botocore.exceptions import ClientError

from nx_neptune_proxy.config import get_settings
from nx_neptune_proxy.services.projection_service import projection_service
from nx_neptune_proxy.services.projection_store import Projection, store
from nx_neptune_proxy.utils.sanitize import sanitize_error_message
from nx_neptune_proxy.utils.step_timer import StepTimer

logger = logging.getLogger(__name__)


def _assert_managed(graph_name: str | None) -> None:
    """Raise if graph_name isn't managed by this tool (doesn't carry the prefix).

    Mirrors aws_helper.assert_managed_graph, but raises a plain exception rather
    than HTTPException because the pipeline runs as a background task where an
    HTTP response cannot be returned.
    """
    prefix = get_settings().graph_prefix
    if not graph_name or not graph_name.startswith(prefix):
        raise RuntimeError(
            f"Refusing to reset graph '{graph_name or ''}': not managed by this tool "
            f"(expected prefix '{prefix}')"
        )


def _graph_config(projection: Projection) -> dict:
    """Graph creation settings for a projection: memory, plus vector search when
    the projection sets an embedding dimension."""
    config: dict = {"provisionedMemory": projection.graph_memory_gb}
    if projection.vector_dimension:
        config["vectorSearchConfiguration"] = {"dimension": projection.vector_dimension}
    return config


def _assert_vector_dimension(graph: dict, wanted: Optional[int]) -> None:
    """Raise if a recorded graph's vector dimension differs from the projection's."""
    actual = (graph.get("vectorSearchConfiguration") or {}).get("dimension")
    if (actual or None) != (wanted or None):
        have = actual or "no vector search"
        want = wanted or "no vector search"
        raise RuntimeError(
            f"Graph {graph.get('name')} has vector dimension {have}, but the "
            f"projection asks for {want}. The dimension is set when a graph is "
            "created, so delete the graph and run the import again."
        )


async def run_pipeline(projection: Projection) -> None:
    """Execute the full pipeline: create graph → Athena → import."""
    from nx_neptune.clients.client_factory import ClientFactory
    from nx_neptune.session_manager import SessionManager

    graph_name = f"{get_settings().graph_prefix}{projection.graph_name}"
    s3_location = projection.s3_staging_bucket.rstrip("/") + f"/{projection.id}/"  # type: ignore[union-attr]  # noqa: E501

    timer = StepTimer()
    step = "graph_creation"

    try:
        projection_service.update(projection.id, status="importing")

        # Step 1: Create or reuse graph
        _update(
            projection.id,
            step="graph_creation",
            label="Creating Neptune Analytics graph",
            progress=5,
        )
        sm = SessionManager(session_name=graph_name)

        # Only reuse a graph we previously recorded for THIS projection, matched by
        # exact graph_id — never adopt an arbitrary graph by name prefix (a short or
        # empty graph_name would otherwise collide with, and reset, an unrelated graph).
        existing = None
        if projection.graph_id:
            neptune = ClientFactory().neptune()
            try:
                resp = neptune.get_graph(graphIdentifier=projection.graph_id)
            except ClientError as e:
                # Only a missing graph means a fresh run. Any other error (throttling,
                # access denied) is raised, so the recorded graph is not orphaned.
                if e.response["Error"]["Code"] != "ResourceNotFoundException":
                    raise
                logger.warning(
                    "Recorded graph_id %s not retrievable; creating a new graph",
                    projection.graph_id,
                )
                resp = None
            if resp is not None and resp.get("status") == "AVAILABLE":
                # Guard: confirm the recorded graph is one this tool manages before reset.
                _assert_managed(resp.get("name"))
                # A graph's vector search dimension is fixed at creation, so a reset
                # cannot change it. Stop before resetting rather than fail on import.
                _assert_vector_dimension(resp, projection.vector_dimension)
                existing = sm.get_graph(projection.graph_id)
            elif resp is not None and resp.get("status") != "DELETING":
                raise RuntimeError(
                    f"Graph {projection.graph_id} is {resp.get('status')}. "
                    "Retry when it is available, or delete it."
                )

        if existing:
            # Reuse existing graph (retry scenario) — reset data
            graph = existing
            _record_graph(projection.id, graph.graph_id)
            step = "graph_reset"
            _update(
                projection.id,
                step="graph_reset",
                label="Resetting graph data",
                progress=25,
            )
            await sm.reset_graph(graph.name)
        else:
            # Brand new graph — no reset needed
            graph = await sm.create_graph(
                config=_graph_config(projection),
                on_created=partial(_record_graph, projection.id),
            )
        timer.add_step(step)

        # Step 2: Athena query + CSV import
        step = "athena_import"
        _update(
            projection.id,
            step="athena_import",
            label="Running Athena query and importing data",
            progress=45,
        )
        sql_queries = projection_service.list_query_sql(projection.id)
        await sm.import_from_table(
            graph=graph,
            s3_location=s3_location,
            sql_queries=sql_queries,
            catalog=projection.catalog,
            database=projection.database,
            remove_buckets=True,
        )
        timer.add_step(step)
        _update(
            projection.id, step="athena_import", label="Import complete", progress=90
        )

        # Step 3: Done
        _update(projection.id, step="ready", label="Graph ready", progress=100)
        projection_service.update(projection.id, status="complete")
        logger.info("Projection %s pipeline complete:\n%s", projection.id, timer)

    except Exception as e:
        timer.add_step(f"{step} (failed)")
        logger.exception("Projection %s pipeline failed:\n%s", projection.id, timer)
        if hasattr(e, "response"):
            err = e.response.get("Error", {})
            error_msg = f"{err.get('Code', 'Error')}: {err.get('Message', str(e))}"
        else:
            error_msg = str(e)

        # Sanitize before persisting — strip ARNs, account IDs
        projection_service.update(
            projection.id, status="failed", error=sanitize_error_message(error_msg)
        )


def run_pipeline_in_thread(projection: Projection) -> None:
    """Run the pipeline on its own event loop in a worker thread.

    The pipeline makes blocking boto3 calls with unpredictable response times.
    On the server's event loop they would freeze every request, so Starlette
    runs this sync wrapper in its thread pool instead.
    """
    asyncio.run(run_pipeline(projection))


def _record_graph(projection_id: str, graph_id: str) -> None:
    """Save the graph id and endpoint on the projection."""
    projection_service.update(
        projection_id,
        graph_id=graph_id,
        graph_endpoint=f"https://{graph_id}.neptune-graph.amazonaws.com",
    )


def _update(projection_id: str, step: str, label: str, progress: float) -> None:
    projection_service.update(
        projection_id, step=step, step_label=label, progress=progress
    )
