# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Scoped credentials for the agent path.

The agents hold no credentials of their own. By default their AWS calls run
under the proxy's own process role. When ``BEDROCK_AGENT_ROLE_ARN`` is set, they
use a separate :class:`ClientFactory` whose clients assume that scoped
**read-only** role, so "the agent can only read/propose" is enforced at the AWS
layer, not only by the application-level guardrails. Writes still happen
only after human confirmation, executed by the proxy's own endpoints
under the proxy's own (broader) role.

The role factory is separate from the library's shared default factory, so it
never changes the credentials the rest of the proxy uses. Its credentials renew
themselves before they expire. No import of ``strands`` here, so the assistant
package stays importable without ``strands-agents``.
"""

import threading
from typing import Optional

import boto3
from nx_neptune.clients.client_factory import ClientFactory

from nx_neptune_proxy.config import get_settings

_SESSION_NAME = "nx-neptune-assistant"

_lock = threading.Lock()
_role_factory: Optional[ClientFactory] = None
_role_factory_arn: str = ""


def agent_role_arn() -> str:
    """The scoped read-only role ARN for the agent path, or '' when unset."""
    return get_settings().bedrock_agent_role_arn


def agent_client_factory() -> ClientFactory:
    """The client factory for the agent path: a role-scoped one when
    ``BEDROCK_AGENT_ROLE_ARN`` is set (built once, then reused), else the
    library's default factory."""
    global _role_factory, _role_factory_arn
    role_arn = agent_role_arn()
    if not role_arn:
        return ClientFactory()
    with _lock:
        if _role_factory is None or _role_factory_arn != role_arn:
            _role_factory = ClientFactory.from_role(
                role_arn,
                region=get_settings().region or None,
                session_name=_SESSION_NAME,
            )
            _role_factory_arn = role_arn
        return _role_factory


def agent_boto_session() -> Optional[boto3.Session]:
    """The boto3 session scoped to the agent role (needed by Bedrock), or
    ``None`` to use the proxy's own process role."""
    return agent_client_factory().session


def agent_athena_client():
    """Athena client for the agent path."""
    return agent_client_factory().athena()


def agent_s3_client():
    """S3 client for the agent path.

    Used by the assistant's bucket-listing tool so the agent can propose a real
    export/staging bucket — read-only, under the same scoped role as its other
    AWS calls."""
    return agent_client_factory().s3()


def agent_neptune_client():
    """Neptune Analytics client for the agent path.

    Used by the assistant to read an imported graph's live schema (via
    ``get_graph_summary``) so the Import Designer and Query Planner can ground on
    the real graph model. Read-only, under the same scoped role as its other AWS
    calls."""
    return agent_client_factory().neptune()


def reset_agent_credentials_cache() -> None:
    """Drop the role-scoped factory (tests / on configuration change)."""
    global _role_factory, _role_factory_arn
    with _lock:
        _role_factory = None
        _role_factory_arn = ""
