"""Workload planner: DDL + workload (+ history, stats) -> workload profile -> plan.json.

from workload_planner import Workload, plan, verify, verify_data
"""

# Import the verify subpackage now: imported later (on the first verify() call), it would replace
# the verify function below as this package's attribute `verify`.
from . import verify as _verify_package  # noqa: F401
from .api import (
    DataVerifyResult,
    PlanningError,
    PlanResult,
    VerifyResult,
    parse_scale_factor,
    parse_size,
    plan,
    verify,
    verify_data,
)
from .errors import DataError
from .workload import Query, Workload

__version__ = "0.1.0rc1"

__all__ = [
    "DataError",
    "DataVerifyResult",
    "PlanResult",
    "PlanningError",
    "Query",
    "VerifyResult",
    "Workload",
    "parse_scale_factor",
    "parse_size",
    "plan",
    "verify",
    "verify_data",
]
