"""CSV and gzip-compressed CSV ingestion via Polars."""

from pathlib import Path

import polars as pl

from ..market import MarketProfile
from .base import SchemaMapping
from .parquet import PartitionedParquetAdapter, convert_to_canonical_parquet


class CsvIngestionAdapter(PartitionedParquetAdapter):
    """Read identifiers as strings to preserve leading zeros and full uint64 precision."""

    def __init__(
        self,
        data_dir: str | Path,
        mapping: SchemaMapping | None = None,
        *,
        separator: str = ",",
        encoding: str = "utf8",
    ) -> None:
        super().__init__(data_dir)
        self.mapping = mapping or SchemaMapping()
        self.separator = separator
        self.encoding = encoding

    def convert(
        self,
        date: str,
        *,
        events: str | Path | None = None,
        orders: str | Path | None = None,
        trades: str | Path | None = None,
        num_shards: int = 8,
        market: MarketProfile | None = None,
        allow_approximate_order: bool = False,
    ) -> list[Path]:
        def read(path: str | Path | None) -> pl.DataFrame | None:
            if path is None:
                return None
            return pl.read_csv(
                path, infer_schema=False, separator=self.separator, encoding=self.encoding
            )

        return convert_to_canonical_parquet(
            self.data_dir,
            date,
            events=read(events),
            orders=read(orders),
            trades=read(trades),
            mapping=self.mapping,
            market=market,
            num_shards=num_shards,
            allow_approximate_order=allow_approximate_order,
        )
