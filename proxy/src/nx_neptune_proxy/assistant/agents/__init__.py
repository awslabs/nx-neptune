# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Specialist agents behind the assistant supervisor.

Each is a single-prompt Bedrock agent returning a JSON contract. Strands is
imported lazily inside :mod:`base_specialist`, so importing these modules does
not require ``strands-agents``.
"""

from nx_neptune_proxy.assistant.agents.base_specialist import (
    SpecialistAgent,
    as_tools,
    build_agent,
)
from nx_neptune_proxy.assistant.agents.import_designer import ImportDesignerAgent
from nx_neptune_proxy.assistant.agents.query_planner import QueryPlannerAgent

__all__ = [
    "SpecialistAgent",
    "as_tools",
    "build_agent",
    "ImportDesignerAgent",
    "QueryPlannerAgent",
]
