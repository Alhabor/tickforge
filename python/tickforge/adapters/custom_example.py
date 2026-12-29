"""Example: expose a legacy directory or a database export to PipelineRunner.

Use LegacyAdapter(data_dir, source, mapping) as the runner's adapter. Populate
data_dir/meta as usual, or override load_symbols/load_forward_returns to query
your security master and return store. Invalidate cached days on source revisions.
"""

from pathlib import Path

import polars as pl

from ..config import canonical_date
from .base import SchemaMapping
from .parquet import PartitionedParquetAdapter, convert_to_canonical_parquet


class LegacyAdapter(PartitionedParquetAdapter):
    """Materialize source/YYYY-MM-DD/<stock>.parquet once per requested day."""

    def __init__(self, data_dir: Path, source: Path, mapping: SchemaMapping) -> None:
        super().__init__(data_dir)
        self.source = source
        self.mapping = mapping

    def discover_dates(self) -> list[str]:
        # For a database, query DISTINCT trading_date from the same snapshot.
        return sorted(p.name for p in self.source.glob("????-??-??") if p.is_dir())

    def fetch(self, date: str) -> pl.DataFrame:
        # ClickHouse: pl.from_arrow(client.query_arrow(sql, parameters={"day": date}))
        # DolphinDB: pl.from_pandas(session.call("eventsForDay", date))
        # Bind the date and select only mapped columns, including the exchange sequence.
        return pl.read_parquet(self.source / canonical_date(date) / "*.parquet")

    def get_shard_paths(self, date: str) -> list[Path]:
        cached = super().get_shard_paths(date)
        if cached:
            return cached
        return convert_to_canonical_parquet(
            self.data_dir, date, events=self.fetch(date), mapping=self.mapping
        )
