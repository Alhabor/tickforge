"""TickForge's Python API. Native replay is loaded only when requested."""

__version__ = "0.3.0"

from .adapters import (
    CsvIngestionAdapter,
    DataAdapter,
    PartitionedParquetAdapter,
    SchemaMapping,
    convert_to_canonical_parquet,
)
from .agent_io import export_schemas, probe_file, run_doctor
from .config import (
    DataConfig,
    DiagnosticsConfig,
    NeutralizationConfig,
    PipelineConfig,
    Stage1Config,
    Stage2Config,
)
from .contracts import EventType, ExitCode, OrderType, Side
from .factors import (
    ALL_BUILTIN_FACTORS,
    FACTOR_DESCRIPTIONS,
    FACTOR_GROUPS,
    STAGE2_REGISTRY,
    TRANSFORM_REGISTRY,
    aggregate_diagnostics,
    evaluate_factors,
    get_stage1_catalog,
    register_transform,
    stage2_factor,
)
from .factors.stage2 import run_stage2_day
from .market import MarketProfile, SessionWindow, list_market_presets
from .pipeline import PipelineRunner, PipelineRunResult
from .sdk import Engine, factor, mapping, market, transform

__all__ = [
    "Engine",
    "factor",
    "mapping",
    "market",
    "transform",
    "TRANSFORM_REGISTRY",
    "MarketProfile",
    "SessionWindow",
    "list_market_presets",
    "EventType",
    "ExitCode",
    "probe_file",
    "run_doctor",
    "export_schemas",
    "Side",
    "OrderType",
    "NeutralizationConfig",
    "register_transform",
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
