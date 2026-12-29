# Recipe 01: Onboard a Vendor L2 Feed

**Goal:** Convert an unknown Parquet, CSV, or CSV.GZ feed into canonical `tickforge.l2_events.v1` shards and pass the 33-column parity gate. **No Rust rebuild required.**

## Files & Symbols

- `python/tickforge/adapters/base.py`: `EVENT_SCHEMA`, `SchemaMapping` (presets: `canonical`, `cn_sse_merged`, `cn_szse_split`, `us_itch_csv`, `crypto_l2`), `DataAdapter`
- `python/tickforge/adapters/parquet.py`: `PartitionedParquetAdapter`, `convert_to_canonical_parquet`
- `python/tickforge/adapters/csv_adapter.py`: `CsvIngestionAdapter`
- `python/tickforge/adapters/custom_example.py`: custom `DataAdapter` reference

## Steps

1. **Preflight & target schema** (confirm `ready: true` and exact column types):
   ```bash
   export TICKFORGE_OUTPUT=json
   tickforge doctor --json
   tickforge schema --target events --json
   ```

2. **Probe the unknown vendor file** (`--market` accepts any preset or YAML path):
   ```bash
   tickforge probe <raw_file> --market cn_a_share --sample-rows 2000 --json
   ```
   Inspect `data.inferred`: `table_role`, `timestamp_format` (`ms_since_midnight | hhmmss_mmm | epoch_ms | iso_datetime`), `price_multiplier`, `qty_multiplier`, `suggested_mapping`, `warnings`, and `suggested_convert_command`.

3. **Save or choose a mapping**:
   - Standard feed: use `--preset cn_sse_merged | cn_szse_split | us_itch_csv | crypto_l2 | canonical`.
   - Custom feed: write `data.inferred.suggested_mapping` to `mapping.yaml` and verify:
     - `price_multiplier`: `1 / market.price_scale` for float quote prices, or `1` if already integer ticks.
     - `qty_multiplier`: `1 / market.qty_scale` for fractional quantities (e.g. `10000` for `crypto_24x7`).
     - `event_type_map`: `1=ADD_ORDER`, `2=CANCEL_ORDER`, `3=TRADE`. Map SZSE trade-table cancels (e.g. `exec_type='4'`) to `2`.
     - `side_map`: `1=BID/ACTIVE_BUY`, `2=ASK/ACTIVE_SELL`, `0=AUCTION/UNKNOWN` (`ADD_ORDER` forbids `0`).
     - Do **not** strip pre-open/auction rows; keep them so the book initializes accurately.

4. **Convert to canonical shards** (`<data_dir>/raw/date=YYYY-MM-DD/shard=XXXX.parquet`):
   ```bash
   # Merged single table
   tickforge convert --date 2025-03-03 --market cn_a_share \
     --events <raw_file> --output data/real --shards 16 --mapping mapping.yaml --json

   # Split orders + trades tables (both must share biz_seq or omit it)
   tickforge convert --date 2025-03-03 --market cn_a_share \
     --orders <orders_file> --trades <trades_file> \
     --output data/real --shards 16 --preset cn_szse_split --json
   ```
   Cross-table same-ms collisions without `biz_seq` fail with exit code `2` unless you explicitly pass `--allow-approx-order`.

5. **Inspect one symbol's LOB & verify parity**:
   ```bash
   tickforge inspect --symbol-id 1 --data-dir data/real --date 2025-03-03 \
     --snapshots 20 --market cn_a_share --json
   tickforge parity --market cn_a_share --data-dir data/real --date 2025-03-03 \
     --symbols 20 --json
   ```

## Expected Output & Gate

- `convert` exits `0` with `{"ok": true, "command": "convert", "version": "0.3.0", "data": {...}}`.
- `inspect` shows `spread_bps > 0` and realistic prices/sizes in `market.timezone`.
- `parity` exits `0` with `data.all_passed == true` (33/33 columns; integer cols exact, floats within `atol=1e-7, rtol=1e-6`, `nan_match=true`).
- If `parity` exits `3` (`PARITY_FAILED`), do not ignore it: inspect failing column names in `data`, check `price_multiplier`, `qty_multiplier`, `timestamp_format`, and pre-open rows.
- If `convert` exits `2` (`VALIDATION_ERROR`), fix the exact schema/null/enum violation in `error.hint`.

## Related

- `docs/adapter-guide.md`, `docs/protocol.md`, `examples/03_multi_market_and_real_data.py`
