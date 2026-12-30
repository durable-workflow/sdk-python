"""Shared discovery and worker registration contract for parallel groups."""

from __future__ import annotations

from typing import Literal

ParallelFailurePolicy = Literal["propagate", "cancel_remaining", "settle"]
CAPABILITY = "parallel_group_policies"
POLICIES: tuple[ParallelFailurePolicy, ...] = ("propagate", "cancel_remaining", "settle")
