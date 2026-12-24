"""Worker protocol contract for targeted continue-as-new."""

from __future__ import annotations

from typing import Literal, TypeAlias, TypeGuard

ContinueAsNewTargetBuild: TypeAlias = Literal["inherited", "promoted"]

CAPABILITY = "continue_as_new_target_build"
WORKER_PROTOCOL = "1.21"
PROMOTED_BUILD_UNAVAILABLE = "promoted_build_unavailable"


def valid_target(value: object) -> TypeGuard[ContinueAsNewTargetBuild]:
    return isinstance(value, str) and value in ("inherited", "promoted")
