# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Per-turn state shared by the supervisor tools."""

from dataclasses import dataclass, field
from typing import Optional

from nx_neptune_proxy.assistant.schemas import (
    ChatAction,
    FieldProposal,
    JumpAction,
    PageContext,
)
from nx_neptune_proxy.assistant.session import Session


@dataclass
class TurnContext:
    """Collects the structured descriptors produced during one turn."""

    session: Session
    page_context: Optional[PageContext] = None
    jumps: list[JumpAction] = field(default_factory=list)
    actions: list[ChatAction] = field(default_factory=list)
    proposal: Optional[FieldProposal] = None
    question: Optional[str] = None

    def merge_proposal(self, **fields) -> None:
        """Merge ``fields`` onto the proposal built so far this turn, so setting
        one field never clobbers what an earlier tool proposed."""
        base = self.proposal.model_dump() if self.proposal else {}
        base.update(fields)
        self.proposal = FieldProposal(**base)
