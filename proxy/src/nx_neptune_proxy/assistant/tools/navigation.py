# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Navigation tools (supervisor job 5): jump buttons and page/graph action buttons.

The tools only propose; the client performs the navigation or action."""

from typing import Optional, cast

from nx_neptune_proxy.assistant.schemas import ChatAction, JumpAction, JumpKind
from nx_neptune_proxy.assistant.tools.context import TurnContext
from nx_neptune_proxy.services.project_store import ProjectStore

_JUMP_KINDS = ("new-import", "new-project", "open-projections")
# Graph actions that change or remove a running graph; the client asks the user
# to confirm these.
_DESTRUCTIVE_GRAPH_ACTIONS = frozenset({"stop", "delete"})


def list_projects() -> list[dict]:
    """Return existing projects as ``[{"id", "name"}]`` (to resolve a name)."""
    return [{"id": p.id, "name": p.name} for p in ProjectStore().list()]


def _resolve_project(ref: str, projects: list[dict]) -> Optional[dict]:
    """Match ``ref`` to a project by id, exact name, or a unique name fragment
    (case-insensitive). Returns None when nothing, or more than one, matches."""
    needle = ref.strip().lower()
    for p in projects:
        if p["id"] == ref.strip() or p["name"].lower() == needle:
            return p
    hits = [p for p in projects if needle in p["name"].lower()]
    return hits[0] if len(hits) == 1 else None


def make_navigation_tools(ctx: TurnContext) -> list:
    """Tools for proposing jumps and surfacing page actions."""

    def navigate(kind: str, project: str = "") -> str:
        """Propose ONE cross-page jump the user can click.

        - kind: "new-import" (start an import), "new-project" (create a
          project), or "open-projections" (open a project's graphs list).
        - project: optional project NAME or id, when the user names one (e.g.
          "TPCH"). Leave empty to use the project on the current page.

        Call once per jump; for two destinations, call it twice."""
        if kind not in _JUMP_KINDS:
            return f"Unknown kind {kind!r}; use one of: {', '.join(_JUMP_KINDS)}."
        project_id = ctx.page_context.project_id if ctx.page_context else None
        project_name = None
        if project:
            projects = list_projects()
            match = _resolve_project(project, projects)
            if match is None:
                known = ", ".join(p["name"] for p in projects) or "none"
                return f"No project matches {project!r}. Known projects: {known}."
            project_id, project_name = match["id"], match["name"]

        if kind == "new-project":
            jump = JumpAction(kind=cast(JumpKind, kind), label="Create a new project")
        elif kind == "new-import":
            label = "Start a new import" + (
                f" in {project_name}" if project_name else ""
            )
            jump = JumpAction(
                kind=cast(JumpKind, kind), label=label, project_id=project_id
            )
        else:
            if not project_id:
                return "Which project? Name one, or open a project first."
            label = f"Open {project_name or 'this project'}'s graphs"
            jump = JumpAction(
                kind=cast(JumpKind, kind), label=label, project_id=project_id
            )
        ctx.jumps.append(jump)
        return f"Proposed navigation: {jump.label}."

    def suggest_page_actions(
        page_actions: Optional[list[str]] = None,
        graph_action: str = "",
        graph_ids: Optional[list[str]] = None,
    ) -> str:
        """Surface clickable buttons for actions the CURRENT PAGE offers.

        - page_actions: keys from the page context's ``actions`` list (e.g.
          "execute", "validateQuery"). Unknown keys are ignored.
        - graph_action: a graph action such as "stop" or "delete", offered for
          the page's graphs that support it (see ``graph_targets`` in the page
          context).
        - graph_ids: limit graph_action to these graph ids; empty means every
          eligible graph on the page.

        Only actions the page registered can be surfaced."""
        pc = ctx.page_context
        if pc is None:
            return "No page context is available for this turn."
        surfaced: list[ChatAction] = []
        registered = {a.key: a for a in pc.actions}
        for key in page_actions or []:
            action = registered.get(key)
            if action is not None:
                surfaced.append(
                    ChatAction(
                        kind="page-action",
                        page=pc.page,
                        label=action.label,
                        action_key=key,
                        enabled=action.enabled,
                    )
                )
        if graph_action:
            only = set(graph_ids or [])
            for target in pc.graph_targets:
                if graph_action not in target.actions:
                    continue
                if only and target.id not in only:
                    continue
                surfaced.append(
                    ChatAction(
                        kind="graph-action",
                        page=pc.page,
                        label=f"{graph_action.capitalize()} {target.name}",
                        graph_id=target.id,
                        graph_action=graph_action,
                        destructive=graph_action in _DESTRUCTIVE_GRAPH_ACTIONS,
                    )
                )
        if not surfaced:
            return "Nothing on this page matches; no actions surfaced."
        ctx.actions.extend(surfaced)
        return f"Surfaced {len(surfaced)} page action(s)."

    return [navigate, suggest_page_actions]
