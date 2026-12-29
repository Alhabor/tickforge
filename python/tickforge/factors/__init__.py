"""Catalog and extension API. Import the execution engine from .stage2."""

from .diagnostics import aggregate_diagnostics, evaluate_factors
from .registry import (
    ALL_BUILTIN_FACTORS,
    FACTOR_DESCRIPTIONS,
    FACTOR_GROUPS,
    STAGE2_REGISTRY,
    get_stage1_catalog,
    stage2_factor,
)
from .stage2 import TRANSFORM_REGISTRY, neutralize_exposures, register_transform

__all__ = [
    "TRANSFORM_REGISTRY",
    "neutralize_exposures",
    "register_transform",
    "ALL_BUILTIN_FACTORS",
    "FACTOR_DESCRIPTIONS",
    "FACTOR_GROUPS",
    "STAGE2_REGISTRY",
    "aggregate_diagnostics",
    "evaluate_factors",
    "get_stage1_catalog",
    "stage2_factor",
]
