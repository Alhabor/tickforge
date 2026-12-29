---
name: tickforge-extend
description: Extend or modify TickForge (v0.3.0) source code safely — adding Stage-2 Polars factors or cross-sectional transforms, adding native Rust Stage-1 operators with Pandas Golden Reference parity, adding MarketProfile presets, modifying LOB replay, or fixing bugs while passing all cross-platform and architectural contract checks. Use whenever editing files inside crates/, python/tickforge/, configs/markets/, or tests/.
---

# TickForge Extend Skill (`v0.3.0`)

Read `AGENTS.md` and check `tickforge schema --json` before editing code. Follow the narrowest layer that solves the task.

## 1. Choose the Right Extension Layer

| Goal | Rebuild Rust? | Recipe | Key files |
|---|---|---|---|
| Derived factor from `atomic_bars` / `stage1_daily` | No | `docs/agent-recipes/02-add-stage2-factor.md` | `python/tickforge/factors/registry.py`, `python/tickforge/factors/stage2.py` |
| Cross-sectional transform (`winsorize` / `rank` / `neutralize`) | No | `docs/agent-recipes/02-add-stage2-factor.md` | `python/tickforge/factors/stage2.py`, `python/tickforge/config.py` |
| Tick-level / LOB-level Stage-1 factor | Yes (`--release`) | `docs/agent-recipes/03-add-stage1-rust-operator.md` | `crates/tickforge-core/src/schema.rs`, `crates/tickforge-core/src/factors/`, `python/tickforge/baselines/pandas_ref.py` |
| New built-in `MarketProfile` preset | Yes (`--release`) | `docs/agent-recipes/04-add-market-profile.md` | `crates/tickforge-core/src/market.rs`, `python/tickforge/market.py`, `configs/markets/`, `crates/tickforge-core/src/simulator.rs` |
| One-off custom market (no built-in preset needed) | No | `docs/market-profiles.md` | Standalone YAML passed via `--market <file>` |
| Vendor adapter / feed ingestion | No | `docs/adapter-guide.md` | `python/tickforge/adapters/base.py`, `python/tickforge/adapters/parquet.py`, `python/tickforge/adapters/csv_adapter.py` |

Note: Rust Stage-1 operators live in `crates/tickforge-core/src/factors/` (`mod.rs`, `trade_flow.rs`, `order_flow.rs`, `lob_factors.rs`) — there is no `operators/` directory.

## 2. Adding a Stage-2 Factor or Transform

1. Register factors with `@stage2_factor(name, description, requires_atomic_bars=True, requires_lob=False)` in `python/tickforge/factors/registry.py` (or `@tf.factor(...)` in user code before loading `PipelineConfig`).
2. Use the 3-arg signature `(atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile) -> pl.Expr | pl.DataFrame`.
3. Never hardcode `30`, `120`, `207`, `minute_idx`, or `minute_ofi_l1`. Always use `bucket_idx`, `bucket_ofi_l1`, `market.open_window_end_bucket`, `market.close_window_start_bucket`, and `market.first_half_end_bucket`.
4. Register transforms with `@register_transform(name, description)` in `python/tickforge/factors/stage2.py`. Compute strictly within each `"date"` cross section, preserve `["date", "symbol_id"]` keys and row order, emit `null`/NaN on degenerate inputs, and append new columns rather than overwriting raw inputs.

## 3. Adding a Native Rust Stage-1 Operator

1. Write exact formula, active-session filter, scaling rules, and `EPS = 1e-12` / `NaN` behavior in `docs/factor-spec.md`.
2. Update `crates/tickforge-core/src/schema.rs`: add variant to `factors!` macro, update `ALL_BUILTIN_FACTORS` / `FACTOR_META` array length, update `FactorMask` bit widths, and bump `STAGE1_ENGINE_VERSION`.
3. Implement scalar accumulation & `finalize` in `crates/tickforge-core/src/factors/trade_flow.rs`, `order_flow.rs`, or `lob_factors.rs` (zero per-event heap allocations; use `market.price_scale`, `market.qty_scale`, `market.contract_multiplier`, `SessionClock`).
4. Mirror exact formula in `python/tickforge/baselines/pandas_ref.py` (and `python/tickforge/baselines/polars_engine.py` if non-LOB) plus `python/tickforge/baselines/__init__.py`.
5. Sync Python registries & contracts: bump `STAGE1_ENGINE_VERSION` in `python/tickforge/contracts.py`; update `FACTOR_DESCRIPTIONS` and `FACTOR_GROUPS` slice indices in `python/tickforge/factors/registry.py`.
6. Update expected column count assertions in `tests/test_parity.py` (currently 33 = 11 core + 22 Stage-1).
7. Rebuild with `maturin develop --release` and verify multi-market parity (`cn_a_share` AND `crypto_24x7`).

## 4. Adding a New `MarketProfile` Preset

Update all 4 lockstep locations (details in `docs/agent-recipes/04-add-market-profile.md`):
1. `crates/tickforge-core/src/market.rs` (`impl MarketProfile`, `preset()`, `all_presets()`).
2. `python/tickforge/market.py` (`_PRESETS`).
3. `configs/markets/<name>.yaml` (exact match to serialized profile).
4. `crates/tickforge-core/src/simulator.rs` (optional realistic ticker/sector branch; otherwise falls back to generic `SYM####.<suffix>`).
5. Parametrize `test_simulated_native_parity` in `tests/test_parity.py`.

## 5. Safe LOB Replay Rules (`crates/tickforge-core/src/orderbook.rs` & `python/tickforge/baselines/pandas_ref.py`)

- Mutate `OrderTable`, `bids`, `asks`, and `last_valid_snap` on **every** event across the full day (including pre-open and mid-day breaks).
- Accumulate factor stats, `n_events`, `atomic_bars`, and `prev_continuous_snap` **only** when `SessionClock.is_active(timestamp_ms)` is true.
- Read `pre_trade_mid` from `last_valid_snap` strictly **before** reducing resting bid/ask volume on `EVENT_TRADE`.
- Treat snapshot as valid only when `!bids.is_empty() && !asks.is_empty() && best_bid < best_ask`; skip locked/crossed states without overwriting `last_valid_snap` or `prev_continuous_snap`.
- Keep duplicate active `order_id` as a hard error — never silently swallow it.
- Keep `crates/tickforge-core/src/orderbook.rs` and `python/tickforge/baselines/pandas_ref.py` mathematically identical.

## 6. Cross-Platform & Contract Discipline

- Text I/O: always pass `encoding="utf-8"`.
- Paths: use `pathlib.Path`; avoid hardcoding `/` or `\` separators.
- POSIX-only stdlib: never write bare `import fcntl` or `import resource`; use guarded fallbacks (see `date_lock` in `python/tickforge/config.py`).
- Timezones: depend on `tzdata` so `ZoneInfo` works on Windows.
- Skills sync: if you edit `skills/tickforge-operate/SKILL.md` or `skills/tickforge-extend/SKILL.md`, copy the exact bytes to `python/tickforge/bundled_skills/` (verified by `tests/test_agent_contracts.py`).
- Cited paths: every repo path written in `AGENTS.md`, `CLAUDE.md`, `llms.txt`, `skills/*/SKILL.md`, and `docs/agent-recipes/*.md` must exist on disk.

## 7. Mandatory Verification Gate

Run before declaring any modification done:

```bash
cargo fmt --all -- --check
cargo test -p tickforge-core
cargo clippy --workspace --all-targets -- -D warnings
.venv/bin/ruff check python tests examples
.venv/bin/pytest
```

For any Rust / LOB / Stage-1 / MarketProfile change, also rebuild (`maturin develop --release`) and pass parity (`exit 0`, never ignore `exit 3`) on BOTH integer-qty and fractional-qty markets:

```bash
export TICKFORGE_OUTPUT=json
.venv/bin/tickforge parity --market cn_a_share --data-dir <dir_cn> --date 2025-03-03 --symbols 20 --json
.venv/bin/tickforge parity --market crypto_24x7 --data-dir <dir_crypto> --date 2025-03-03 --symbols 20 --json
```
