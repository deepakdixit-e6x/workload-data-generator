"""Workload planner: DDL + workload (+ history, stats) -> workload profile -> plan.json.

from workload_planner import Workload, plan, verify
"""

from .api import PlanningError, PlanResult, VerifyResult, parse_scale_factor, parse_size, plan, verify
from .workload import Query, Workload

__version__ = "0.1.0"

__all__ = [
    "PlanResult",
    "PlanningError",
    "Query",
    "VerifyResult",
    "Workload",
    "parse_scale_factor",
    "parse_size",
    "plan",
    "verify",
]
