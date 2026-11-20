# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Supervisor tool layer.

``make_tools`` builds the per-turn tool functions the supervisor LLM can call,
grouped by the jobs in the supervisor prompt (see ``prompts.py``). The tools have
no execution authority: they record descriptors (jumps, a field proposal,
page actions) into a per-turn :class:`TurnContext` and return a short text
summary. ``sup`` is the owning :class:`Supervisor`; the specialist agents are
read from it at call time.
"""

from nx_neptune_proxy.assistant.tools.context import TurnContext
from nx_neptune_proxy.assistant.tools.explore import make_explore_tools
from nx_neptune_proxy.assistant.tools.fields import make_field_tools
from nx_neptune_proxy.assistant.tools.import_setup import make_import_setup_tools
from nx_neptune_proxy.assistant.tools.navigation import make_navigation_tools
from nx_neptune_proxy.assistant.tools.validation import make_validation_tools

__all__ = ["TurnContext", "make_tools"]


def make_tools(ctx: TurnContext, sup) -> list:
    """Build the per-turn tool functions bound to ``ctx`` (plain funcs; wrapped
    as Strands tools by :meth:`Supervisor._build_supervisor`)."""
    return [
        *make_navigation_tools(ctx),
        *make_explore_tools(),
        *make_field_tools(ctx),
        *make_import_setup_tools(ctx, sup),
        *make_validation_tools(ctx),
    ]
