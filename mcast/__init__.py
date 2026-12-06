"""Loopback-only group distribution with bounded repair delegation."""

from .core import Group, Peer, Policy, Segment, Snapshot
from .scenario import compare_repair_modes, compare_scaling, churn_transmission

__all__ = [
    "Group", "Peer", "Policy", "Segment", "Snapshot",
    "compare_repair_modes", "compare_scaling", "churn_transmission",
]
