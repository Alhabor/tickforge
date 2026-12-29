# Recipe 02: Add a Stage-2 Polars Factor or Transform

**Goal:** Add a market-agnostic derived factor (over `atomic_bars` / `stage1_daily`) or cross-sectional transform. **No Rust rebuild required.**

## Files & Symbols

- `python/tickforge/factors/registry.py`: `@stage2_factor`, `STAGE2_REGISTRY`, `BUILTIN_STAGE2_FACTORS`, `LOB_STAGE2_FACTORS`
- `python/tickforge/factors/stage2.py`: `@register_transform`, `TRANSFORM_REGISTRY`, `run_stage2_day`
- `python/tickforge/config.py`: `Stage2Config`, `NeutralizationConfig`
- `python/tickforge/sdk.py`: `factor`, `transform`, `Engine.sweep`, `Engine.with_params`

## Steps — Derived Factor (`@stage2_factor`)

1. Check existing names first so you do not collide with any Stage-1 or Stage-2 factor:
   ```bash
   TICKFORGE_OUTPUT=json tickforge factors --json
   ```
2. Add the function in `python/tickforge/factors/registry.py` (for a built-in) or in user code imported before `PipelineConfig` loads (via `@tf.factor`):
   ```python
   @stage2_factor(
       "close_window_flow_ofi",
       "Closing-window net active flow ratio weighted by L1 OFI sign",
       requires_atomic_bars=True,
       requires_lob=True,
   )
   def close_window_flow_ofi(
       atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile
   ) -> pl.Expr:
       tail = pl.col("bucket_idx") >= market.close_window_start_bucket
       net = (pl.col("active_buy_amt") - pl.col("active_sell_amt")).filter(tail).sum()
       amt = pl.col("amount").filter(tail).sum()
       ofi = pl.col("bucket_ofi_l1").filter(tail & pl.col("bucket_ofi_l1").is_finite()).sum()
       return pl.when(amt.abs() > 1e-12).then(net / amt) * ofi.sign()
   ```
   - **Invariant:** never hardcode `30`, `120`, `207`, `minute_idx`, or `minute_ofi_l1`. Always use `bucket_idx`, `bucket_ofi_l1`, `market.open_window_end_bucket`, `market.close_window_start_bucket`, `market.first_half_end_bucket`.
   - Set `requires_lob=True` whenever reading `bucket_ofi_l1`, `avg_spread_bps`, or `end_bid1` / `end_ask1`.
   - Set `requires_atomic_bars=False` for row-wise expressions over `stage1_daily` columns.

## Steps — Cross-Sectional Transform (`@register_transform`)

Add in `python/tickforge/factors/stage2.py` (or via `@tf.transform` before loading config):
```python
@register_transform("cs_clip_q05_q95", "Clip each date to 5th-95th percentiles")
def cs_clip_q05_q95(df: pl.DataFrame, factor_cols: Sequence[str]) -> pl.DataFrame:
    exprs = []
    for col in factor_cols:
        x = pl.when(pl.col(col).cast(pl.Float64).is_finite()).then(pl.col(col).cast(pl.Float64))
        exprs.append(x.clip(x.quantile(0.05).over("date"), x.quantile(0.95).over("date")).alias(f"{col}_clip"))
    return df.with_columns(exprs)
```
- **Invariant:** compute strictly per `"date"`, preserve `["date", "symbol_id"]` keys and row order, append new columns (never overwrite raw columns), emit `null`/NaN on degenerate cross sections.

## Verification & Expected JSON

```bash
export TICKFORGE_OUTPUT=json
.venv/bin/ruff check python tests examples
.venv/bin/pytest
tickforge schema --target catalog --json
tickforge sweep --market cn_a_share --data-dir data/demo --date 2025-03-03 \
  --grid-json '[{"mad_k": 2.0}, {"mad_k": 3.0}]' \
  --factors close_window_flow_ofi --json
```
Expected: `ruff` clean, `pytest` green, `schema` lists the new factor under `data.catalog.stage2_factors` (or transform under `data.catalog.transforms`), and `sweep` exits `0` with `{"ok": true, "command": "sweep", "version": "0.3.0", "data": {...}}`.

## Related

- `docs/extending-operators.md`, `examples/02_custom_factors_and_tuning.py`, `tests/test_pipeline.py`
