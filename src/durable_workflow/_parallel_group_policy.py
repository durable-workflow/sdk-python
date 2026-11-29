"""Shared discovery and worker registration contract for parallel groups."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Literal

ParallelFailurePolicy = Literal["propagate", "cancel_remaining", "settle"]
CAPABILITY = "parallel_group_policies"
POLICIES: tuple[ParallelFailurePolicy, ...] = ("propagate", "cancel_remaining", "settle")


def canonical_policies(values: Iterable[str]) -> tuple[ParallelFailurePolicy, ...]:
    names = tuple(values)
    if any(not isinstance(name, str) or name not in POLICIES for name in names) or len(set(names)) != len(names):
        raise ValueError("parallel_group_policies requires distinct version 1 policy names")
    return tuple(name for name in POLICIES if name in names)


def read_descriptor(descriptor: object) -> tuple[ParallelFailurePolicy, ...]:
    if (not isinstance(descriptor, Mapping) or set(descriptor) != {"supported", "version", "policies"}
        or descriptor["supported"] is not True or type(descriptor["version"]) is not int
        or descriptor["version"] != 1 or not isinstance(descriptor["policies"], list) or not descriptor["policies"]):
        raise ValueError("parallel_group_policies has an invalid version 1 descriptor")
    return canonical_policies(descriptor["policies"])
