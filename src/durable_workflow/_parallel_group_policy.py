"""Shared discovery and worker registration contract for parallel groups."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Literal

ParallelFailurePolicy = Literal["propagate", "cancel_remaining", "settle"]
CAPABILITY = "parallel_group_policies"
POLICIES: tuple[ParallelFailurePolicy, ...] = ("propagate", "cancel_remaining", "settle")


def canonical_policies(values: Iterable[str]) -> tuple[ParallelFailurePolicy, ...]:
    names = tuple(values)
    if any(not isinstance(name, str) or name not in POLICIES for name in names) or len(set(names)) != len(names):
        raise ValueError("parallel_group_policies requires distinct version 1 policy names")
    return tuple(name for name in POLICIES if name in names)
