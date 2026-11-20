# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""AI assistant agent backend.

Framework layer (Group B): the ``BaseAgent`` wrapper, the Bedrock model
factory, JSON-contract schemas, and the ``extract_json`` recovery helper.
Specialist agents, the supervisor, and the endpoints are added in later groups.
"""

from nx_neptune_proxy.assistant.llm.base import BaseAgent
from nx_neptune_proxy.assistant.llm.json_utils import extract_json
from nx_neptune_proxy.assistant.session import Session, SessionStore
from nx_neptune_proxy.assistant.supervisor import Supervisor

__all__ = [
    "BaseAgent",
    "extract_json",
    "Supervisor",
    "Session",
    "SessionStore",
]
