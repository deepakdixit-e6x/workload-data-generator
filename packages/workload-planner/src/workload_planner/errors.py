"""Exceptions of the planner API that do not need its heavy modules."""


class DataError(ValueError):
    """A data folder does not belong to the plan, or its files are missing or changed."""
