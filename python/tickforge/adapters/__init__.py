"""Public ingestion interfaces."""

from .base import EVENT_SCHEMA, DataAdapter, SchemaMapping
from .csv_adapter import CsvIngestionAdapter
from .parquet import PartitionedParquetAdapter, convert_to_canonical_parquet

__all__ = [
    "EVENT_SCHEMA",
    "CsvIngestionAdapter",
    "DataAdapter",
    "PartitionedParquetAdapter",
    "SchemaMapping",
    "convert_to_canonical_parquet",
]
