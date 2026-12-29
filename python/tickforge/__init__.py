"""TickForge's Python API. Native replay is loaded only when requested."""

from .adapters import (
    CsvIngestionAdapter,
    DataAdapter,
    PartitionedParquetAdapter,
    SchemaMapping,
    convert_to_canonical_parquet,
)
from .config import DataConfig, DiagnosticsConfig, PipelineConfig, Stage1Config, Stage2Config
from .factors import (
    ALL_BUILTIN_FACTORS,
    FACTOR_DESCRIPTIONS,
    FACTOR_GROUPS,
    STAGE2_REGISTRY,
    aggregate_diagnostics,
    evaluate_factors,
    get_stage1_catalog,
    stage2_factor,
)
from .factors.stage2 import run_stage2_day
from .pipeline import PipelineRunner, PipelineRunResult

__version__ = "0.1.0"

__all__ = [
    "ALL_BUILTIN_FACTORS",
    "FACTOR_DESCRIPTIONS",
    "FACTOR_GROUPS",
    "STAGE2_REGISTRY",
    "CsvIngestionAdapter",
    "DataAdapter",
    "DataConfig",
    "DiagnosticsConfig",
    "PartitionedParquetAdapter",
    "PipelineConfig",
    "PipelineRunResult",
    "PipelineRunner",
    "SchemaMapping",
    "Stage1Config",
    "Stage2Config",
    "aggregate_diagnostics",
    "convert_to_canonical_parquet",
    "evaluate_factors",
    "get_stage1_catalog",
    "run_stage2_day",
    "stage2_factor",
]
