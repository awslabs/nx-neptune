# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Neptune capability skill: the vendored reference loader, the
always-on catalog constants, and their wiring into the specialist prompts.

Strands is never constructed here — these assert on the compiled prompt strings
and the plain ``load_neptune_skill`` function, so they run without
``strands-agents`` installed.
"""

import pytest

from nx_neptune_proxy.assistant.agents.query_planner import (
    QueryPlannerAgent,
    neptune_skill_reference,
)
from nx_neptune_proxy.assistant.agents.import_designer import ImportDesignerAgent
from nx_neptune_proxy.assistant.skills import (
    CAPABILITY_CATALOG,
    CAPABILITY_HINTS,
    DATA_MODELING_GUIDANCE,
    SkillTopic,
    load_neptune_skill,
)
from nx_neptune_proxy.assistant.prompts import SUPERVISOR_SYSTEM_PROMPT

TOPICS = ("querying", "use-cases", "data-modeling")


# --- load_neptune_skill ---------------------------------------------------


@pytest.mark.parametrize("topic", TOPICS)
def test_load_neptune_skill_returns_reference_text(topic):
    text = load_neptune_skill(topic)
    # Each vendored file is a non-trivial Markdown reference.
    assert text.lstrip().startswith("#")
    assert len(text) > 200


def test_load_neptune_skill_unknown_topic_fails_soft():
    result = load_neptune_skill("connectivity")  # real upstream file, not vendored
    assert "unavailable" in result
    # Lists the known topics rather than raising.
    for topic in TOPICS:
        assert topic in result


def test_skill_topic_literal_matches_vendored_set():
    from typing import get_args

    assert set(get_args(SkillTopic)) == set(TOPICS)


@pytest.mark.parametrize("topic", ("querying", "use-cases"))
def test_query_references_are_openCypher_only(topic):
    text = load_neptune_skill(topic)
    for other_language in ("Gremlin", "Groovy", "SPARQL", "g.V(", "dedup()"):
        assert other_language not in text
    assert "openCypher" in text


@pytest.mark.parametrize("topic", TOPICS)
def test_references_link_only_to_vendored_files(topic):
    import re

    text = load_neptune_skill(topic)
    for target in re.findall(r"\]\(([\w-]+)\.md\)", text):
        assert target in TOPICS, f"{topic}.md links to non-vendored {target}.md"
    for gone in ("graphrag.md", "agentic-memory", "decision-guide", "Harness Handoff"):
        assert gone not in text


def test_graphrag_reference_is_no_longer_vendored():
    assert "unavailable" in load_neptune_skill("graphrag")


def test_neptune_skill_reference_tool_delegates_to_loader():
    assert neptune_skill_reference("querying") == load_neptune_skill("querying")


# --- catalog reconciled against the backend ------------------------------


def test_catalog_cites_runnable_neptune_analytics_procedures():
    # Per #491, the catalog treats every Neptune Analytics procedure as runnable
    # (not just the ones nx-neptune wraps as Python functions), so all of these
    # must be named in the catalog.
    for proc in (
        "pageRank",
        "degree",
        "closenessCentrality",
        "louvain",
        "labelPropagation",
        "bfs",
        "bellmanFord",
        "deltaStepping",
        "wcc",
        "scc",
    ):
        assert proc in CAPABILITY_CATALOG
    # The old "NOT available" gating list was removed with that change.
    assert "NOT available" not in CAPABILITY_CATALOG


# --- prompt wiring --------------------------------------------------------


def test_capability_catalog_in_query_planner_prompt():
    assert CAPABILITY_CATALOG in QueryPlannerAgent.SYSTEM_PROMPT
    # The output contract still trails the catalog.
    assert "OUTPUT REQUIREMENTS" in QueryPlannerAgent.SYSTEM_PROMPT
    assert QueryPlannerAgent.SYSTEM_PROMPT.rstrip().endswith("single line.")


def test_capability_hints_in_supervisor_prompt():
    assert CAPABILITY_HINTS in SUPERVISOR_SYSTEM_PROMPT


def test_guidance_and_catalog_in_import_designer_prompt():
    prompt = ImportDesignerAgent.SYSTEM_PROMPT
    assert DATA_MODELING_GUIDANCE in prompt
    assert CAPABILITY_CATALOG in prompt
    # The reserved-column aliasing contract is preserved alongside the guidance.
    assert '"~id"' in prompt and '"~from"' in prompt
    # One contract carries both the SQL and the graph queries.
    assert "OUTPUT REQUIREMENTS" in prompt
    assert '"graph_queries"' in prompt and '"node_queries"' in prompt
