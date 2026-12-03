# M3-05 TaskSpec - task spec dataclass, separating task definition from runtime state.

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

logger = logging.getLogger(__name__)


class TaskPriority(Enum):
    LOW = 0
    NORMAL = 1
    HIGH = 2
    CRITICAL = 3


# Task spec - defines "what to do", independent of runtime state.
@dataclass
class TaskSpec:
    name: str
    model_name: str = ""
    mode: str = "data"
    timeout_seconds: float = 300.0
    user: str = ""
    required_capability: str = ""
    preferred_node_id: str = ""
    # Issue #31 retry node avoidance: hard blacklist (failed nodes carried into retries)
    exclude_nodes: list[str] = field(default_factory=list)
    priority: TaskPriority = TaskPriority.NORMAL
    model_shards: list[dict[str, Any]] = field(default_factory=list)
    input_data: dict[str, Any] | None = None
    parameters: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "model_name": self.model_name,
            "mode": self.mode,
            "timeout_seconds": self.timeout_seconds,
            "user": self.user,
            "required_capability": self.required_capability,
            "preferred_node_id": self.preferred_node_id,
            "exclude_nodes": list(self.exclude_nodes),
            "priority": self.priority.value,
            "model_shards": self.model_shards,
            "input_data": self.input_data,
            "parameters": self.parameters,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TaskSpec:
        priority_val = data.get("priority", 1)
        if isinstance(priority_val, int):
            priority = TaskPriority(priority_val)
        elif isinstance(priority_val, str):
            try:
                priority = TaskPriority[priority_val]
            except KeyError:
                priority = TaskPriority.NORMAL
        else:
            priority = TaskPriority.NORMAL
        return cls(
            name=data.get("name", ""),
            model_name=data.get("model_name", ""),
            mode=data.get("mode", "data"),
            timeout_seconds=data.get("timeout_seconds", 300.0),
            user=data.get("user", ""),
            required_capability=data.get("required_capability", ""),
            preferred_node_id=data.get("preferred_node_id", ""),
            exclude_nodes=data.get("exclude_nodes", []),
            priority=priority,
            model_shards=data.get("model_shards", []),
            input_data=data.get("input_data"),
            parameters=data.get("parameters", {}),
        )
