# TickForge — Agent Operating Manual (`v0.3.0`)

Market-agnostic high-frequency tick & order-book factor engine: **Rust One-Pass streaming core (`crates/tickforge-core`) + deterministic Top-5 LOB replay + PyO3 bindings (`crates/tickforge-py`) + Polars Stage-2 research layer (`python/tickforge`)**.

---

## 1. First-Command Bootstrap

Always start in deterministic single-channel JSON mode (`stdout` = one UTF-8 JSON object, `allow_nan=False`, zero Rich/ANSI noise):

```bash
export TICKFORGE_OUTPUT=json   # PowerShell: $env:TICKFORGE_OUTPUT="json"

tickforge doctor --json        # Preflight: python, native_core, tzdata, rust, maturin, bundled_skills
tickforge schema --json        # Exact Arrow schemas, Pydantic JSON schemas, enums, presets & factor catalogs
```

Check `doctor` exit code before anything else:

| Exit code | `ExitCode` name (`python/tickforge/agent_io.py`) | Meaning | Required action |
|---:|---|---|---|
| `0` | `OK` | Success | Parse `data` |
| `1` | `RUNTIME_ERROR` | Unexpected OS/IO/runtime failure | Read `error.message` & `error.hint` |
| `2` | `VALIDATION_ERROR` | Bad CLI args, YAML, schema, or data invariant | Fix input per `error.hint`; do not retry unchanged |
| `3` | `PARITY_FAILED` | Rust vs Pandas numerical mismatch | Stop; inspect `data` mismatches with `tickforge inspect --json` |
| `4` | `MISSING_NATIVE_CORE` | `tickforge._core` not built or version mismatch | Run `maturin develop --release` with `VIRTUAL_ENV` set |

Single-channel JSON envelopes:
- Success: `{"ok": true, "command": "<cmd>", "version": "0.3.0", "data": {...}}`
- Error: `{"ok": false, "command": "<cmd>", "version": "0.3.0", "error": {"code": "...", "type": "...", "message": "...", "hint": "..."}}`
- Parity failure (`exit 3`): includes both `"data": {...}` and `"error": {"code": "PARITY_FAILED", ...}`.

Useful discovery commands: `tickforge info --json`, `tickforge markets --json`, `tickforge factors --json`, `tickforge skill list --json`.

---

## 2. Exact Build / Test / Lint / Parity Commands

### Linux / macOS

```bash
# Setup & native release build
make setup && make build
# Equivalent manual build:
# VIRTUAL_ENV=$PWD/.venv .venv/bin/maturin develop --release

# Tests & lint
cargo fmt --all -- --check
cargo test -p tickforge-core
cargo clippy --workspace --all-targets -- -D warnings
.venv/bin/ruff check python tests examples
.venv/bin/pytest

# Multi-market parity (auto-generates data via make if missing)
MARKET=cn_a_share make parity
MARKET=crypto_24x7 make parity
```

### Windows (PowerShell)

```powershell
$env:PYTHONUTF8 = "1"
$env:TICKFORGE_OUTPUT = "json"
$env:VIRTUAL_ENV = "$PWD\.venv"

# Setup & native release build
uv venv --python 3.12 .venv
uv pip install --python .venv\Scripts\python.exe polars pyarrow pandas numpy pydantic pyyaml typer rich psutil tzdata maturin pytest ruff
.venv\Scripts\maturin.exe develop --release

# Tests & lint
cargo fmt --all -- --check
cargo test -p tickforge-core
cargo clippy --workspace --all-targets -- -D warnings
.venv\Scripts\ruff.exe check python tests examples
.venv\Scripts\pytest.exe

# Parity gate (use a fresh temp dir or --overwrite only when replacing synthetic data)
.venv\Scripts\tickforge.exe sim --market cn_a_share --date 2025-03-03 --symbols 20 --events-per-symbol 2000 --shards 4 --output "$env:TEMP\tf_parity\cn_a_share" --seed 42 --json
.venv\Scripts\tickforge.exe parity --market cn_a_share --data-dir "$env:TEMP\tf_parity\cn_a_share" --date 2025-03-03 --symbols 20 --json
```

---

## 3. Repository Map & File Ownership

| Path | Exact responsibility |
|---|---|
| `Cargo.toml` / `pyproject.toml` / `Makefile` | Workspace deps & version (`0.3.0`), maturin/pytest/ruff config, dev targets |
| `crates/tickforge-core/src/schema.rs` | `STAGE1_ENGINE_VERSION` (`0.3.0-v1`), `TickEvent`, `Factor` enum, `ALL_BUILTIN_FACTORS`, `FACTOR_META`, `FactorMask`, Arrow schemas |
| `crates/tickforge-core/src/market.rs` | `MarketProfile` (5 presets), `SessionWindow`, `SessionClock`, scaling helpers, JSON validation |
| `crates/tickforge-core/src/orderbook.rs` | `OrderTable`, `LimitOrderBook`, `LobSnapshot`, dual-snapshot anti-cross gating, `ofi_step` |
| `crates/tickforge-core/src/factors/mod.rs` | `StreamOperator` / `FactorOperator`, `EventContext`, `ReplayRequirements`, `OperatorCatalog`, `BarBucket`, `Buckets` |
| `crates/tickforge-core/src/factors/trade_flow.rs` | 8 `trade_flow` Stage-1 operators + `TradeBar` accumulation |
| `crates/tickforge-core/src/factors/order_flow.rs` | 6 `order_flow` Stage-1 operators (`order_imbalance_amt` .. `mean_cancel_latency_ms`) |
| `crates/tickforge-core/src/factors/lob_factors.rs` | 8 `lob` Stage-1 operators (`ofi_l1_norm` .. `book_depth_slope`) |
| `crates/tickforge-core/src/engine.rs` | Bounded-concurrency Rayon shard scheduler, `Stage1Config`, `run_stage1_day`, `replay_symbol_lob` |
| `crates/tickforge-core/src/io.rs` | Streaming Arrow/Parquet reader & writer with KV metadata |
| `crates/tickforge-core/src/simulator.rs` | Deterministic price/time-priority synthetic L2 generator (`ChaCha8Rng`) |
| `crates/tickforge-core/src/session.rs` | Default-market compatibility clock helpers (prefer `MarketProfile`/`SessionClock`) |
| `crates/tickforge-core/src/lib.rs` / `crates/tickforge-core/src/tests.rs` | Core crate `Error`/`Result` types and Rust unit/integration tests |
| `crates/tickforge-py/src/lib.rs` | PyO3 boundary (`tickforge._core`): `engine_info`, `list_builtin_factors`, `list_market_presets`, `generate_synthetic_day`, `run_stage1_day`, `replay_symbol_lob` |
| `python/tickforge/__init__.py` | Top-level public API & `__version__` (`0.3.0`) |
| `python/tickforge/agent_io.py` | JSON envelope emission, `TICKFORGE_OUTPUT=json` mode, `doctor` / `schema` / `probe` helpers (re-exports `ExitCode`) |
| `python/tickforge/cli.py` | Typer CLI (`doctor`, `schema`, `probe`, `sweep`, `skill`, `init`, `info`, `markets`, `factors`, `sim`, `run`, `parity`, `bench`, `inspect`, `convert`) |
| `python/tickforge/contracts.py` | Protocol IDs, `STAGE1_ENGINE_VERSION` (`0.3.0-v1`), `EventType`, `Side`, `OrderType`, `ExitCode`, plugin Protocols |
| `python/tickforge/market.py` | Pydantic `MarketProfile`, `SessionWindow`, 5 presets, `open_window_end_bucket` / `close_window_start_bucket` / `first_half_end_bucket` |
| `python/tickforge/config.py` | `PipelineConfig`, `Stage1Config`, `Stage2Config`, `NeutralizationConfig`, cross-platform `date_lock` |
| `python/tickforge/sdk.py` | Flat Python SDK: `Engine` (`simulate`, `ingest`, `run`, `verify_parity`, `benchmark`, `inspect`, `sweep`, `with_params`), `market`, `mapping`, `factor`, `transform` |
| `python/tickforge/pipeline.py` | `PipelineRunner`, Stage-1 caching, Stage-2 orchestration |
| `python/tickforge/factors/registry.py` | `FACTOR_DESCRIPTIONS`, `ALL_BUILTIN_FACTORS`, `FACTOR_GROUPS`, `STAGE2_REGISTRY`, `@stage2_factor` (8 built-ins) |
| `python/tickforge/factors/stage2.py` | `TRANSFORM_REGISTRY`, `@register_transform` (`winsorize_mad`, `cs_rank`, `cs_zscore`, `neutralize_exposures`), `run_stage2_day` |
| `python/tickforge/factors/diagnostics.py` | IC / RankIC / quantile return diagnostics |
| `python/tickforge/adapters/base.py` | `EVENT_SCHEMA`, `SchemaMapping` (5 presets: `canonical`, `cn_sse_merged`, `cn_szse_split`, `us_itch_csv`, `crypto_l2`), `DataAdapter` ABC |
| `python/tickforge/adapters/parquet.py` | `PartitionedParquetAdapter`, `convert_to_canonical_parquet` |
| `python/tickforge/adapters/csv_adapter.py` | `CsvIngestionAdapter` (`.csv` / `.csv.gz`) |
| `python/tickforge/adapters/custom_example.py` | Reference custom `DataAdapter` example |
| `python/tickforge/baselines/__init__.py` | `CORE_COLUMNS`, `TRADE_FACTORS`, `ORDER_FACTORS`, `LOB_FACTORS`, `ALL_BUILTIN_FACTORS` |
| `python/tickforge/baselines/pandas_ref.py` | Scalar Pandas Golden Reference oracle (truth for parity gate) |
| `python/tickforge/baselines/polars_engine.py` | LazyFrame non-LOB baseline (`14` non-LOB factors) |
| `python/tickforge/parity.py` / `python/tickforge/benchmark.py` / `python/tickforge/reporting.py` | 33-column parity comparator, isolated subprocess benchmark suite, terminal/HTML reporting |
| `configs/markets/*.yaml` | Canonical YAML mirrors of the 5 built-in `MarketProfile` presets |
| `configs/default.yaml`, `configs/crypto_24x7.yaml`, `configs/us_equity.yaml`, `configs/stress_5000.yaml` | Ready-to-run pipeline YAML configs |
| `examples/` | 3 progressive runnable scripts (`01_a_share_5000_showcase.py`, `02_custom_factors_and_tuning.py`, `03_multi_market_and_real_data.py`) |
| `skills/` & `python/tickforge/bundled_skills/` | Canonical & wheel-bundled Agent Skills (`tickforge-operate`, `tickforge-extend`) — MUST be byte-identical |
| `docs/agent-recipes/` | 4 surgical agent playbooks (`01`..`04`) |
| `tests/` | Unit, adapter, orderbook, pipeline, CLI, SDK, parity (`test_parity.py`), and lockstep contract (`test_agent_contracts.py`) tests |

---

## 4. Modification Decision Tree (6 Recipes)

1. **Onboard external Parquet / CSV / CSV.GZ** → `tickforge probe <file> --json` → save/edit `mapping.yaml` → `tickforge convert --json` → `tickforge inspect --json` → `tickforge parity --json`. Recipe: [docs/agent-recipes/01-onboard-vendor-feed.md](docs/agent-recipes/01-onboard-vendor-feed.md). Primary files: `python/tickforge/adapters/base.py`, `python/tickforge/adapters/parquet.py`, `python/tickforge/adapters/csv_adapter.py`.
2. **Add or tune a Stage-2 Polars factor or cross-sectional transform** → no Rust rebuild required. Recipe: [docs/agent-recipes/02-add-stage2-factor.md](docs/agent-recipes/02-add-stage2-factor.md). Primary files: `python/tickforge/factors/registry.py`, `python/tickforge/factors/stage2.py`, `python/tickforge/sdk.py`.
3. **Add a native Rust Stage-1 operator** → requires `maturin develop --release`, Pandas oracle mirror, and `STAGE1_ENGINE_VERSION` bump. Recipe: [docs/agent-recipes/03-add-stage1-rust-operator.md](docs/agent-recipes/03-add-stage1-rust-operator.md). Primary files: `crates/tickforge-core/src/schema.rs`, `crates/tickforge-core/src/factors/mod.rs`, `crates/tickforge-core/src/factors/trade_flow.rs` / `order_flow.rs` / `lob_factors.rs`, `python/tickforge/baselines/pandas_ref.py`, `python/tickforge/baselines/__init__.py`, `python/tickforge/factors/registry.py`, `tests/test_parity.py`.
4. **Add a new `MarketProfile` preset or custom YAML market** → Recipe: [docs/agent-recipes/04-add-market-profile.md](docs/agent-recipes/04-add-market-profile.md). Primary files: `crates/tickforge-core/src/market.rs`, `python/tickforge/market.py`, `configs/markets/*.yaml`, `crates/tickforge-core/src/simulator.rs`, `tests/test_parity.py`.
5. **Tune parameters / run ablation sweep** → CLI: `tickforge sweep --data-dir <dir> --date <YYYY-MM-DD> --grid-json '[...]' --json`; Python: `tf.Engine(...).sweep(date, param_grid, factors=[...])` (`python/tickforge/sdk.py`). Use `with_params(...)` for immutable clones; remember only the last trial's panel remains on disk in `data_dir`.
6. **Debug parity or LOB mismatch** → `tickforge parity --market <m> --data-dir <dir> --date <d> --symbols 20 --json` (exit `3` on failure) → identify failing column (`nan_match`, `max_abs_err`) → `tickforge inspect --symbol-id <id> --data-dir <dir> --date <d> --snapshots 20 --market <m> --json` → diff `crates/tickforge-core/src/orderbook.rs` & `crates/tickforge-core/src/factors/` against `python/tickforge/baselines/pandas_ref.py`.

---

## 5. Non-Negotiable Invariants & Footguns

- **Lockstep numerical parity**: `crates/tickforge-core` MUST match `python/tickforge/baselines/pandas_ref.py` (`atol=1e-7`, `rtol=1e-6`, exact `nan_match`, zero tolerance on integer columns `n_events`, `n_trades`, `n_orders`, `n_cancels`, `total_volume`). On ANY Stage-1 math or cache semantics change, bump `STAGE1_ENGINE_VERSION` in BOTH `crates/tickforge-core/src/schema.rs` and `python/tickforge/contracts.py` (currently `"0.3.0-v1"`).
- **Lockstep catalogs & version sync**: Keep Rust (`crates/tickforge-core/src/schema.rs`, `crates/tickforge-core/src/market.rs`), Python (`python/tickforge/contracts.py`, `python/tickforge/market.py`, `python/tickforge/factors/registry.py`, `python/tickforge/baselines/__init__.py`), YAML (`configs/markets/*.yaml`), version files (`Cargo.toml`, `pyproject.toml`, `python/tickforge/__init__.py`), and skills (`skills/` ↔ `python/tickforge/bundled_skills/`) strictly in sync. Enforced by `tests/test_agent_contracts.py`.
- **Stage-1 source path note**: Native Stage-1 operators live in `crates/tickforge-core/src/factors/` (NOT `operators/`).
- **Anti-lookahead & anti-cross LOB**: Update `OrderTable`/`LimitOrderBook`/`last_valid_snap` on ALL timestamps (including pre-open/lunch), accumulate factors/bars ONLY when `SessionClock.is_active(ts)` is true, read `pre_trade_mid` strictly before mutating book levels on `TRADE`, and ignore locked/crossed snapshots (`best_bid >= best_ask`).
- **No hardcoded market constants**: Always use `market.price_scale`, `market.qty_scale`, `market.contract_multiplier`, `bucket_idx`, `bucket_ofi_l1`, and `market.open_window_end_bucket` / `close_window_start_bucket` / `first_half_end_bucket`. Never hardcode `30`, `120`, `207`, `minute_idx`, or `minute_ofi_l1`.
- **Economic scaling formula**: `price = price_ticks * price_scale`, `qty = volume * qty_scale`, `notional = price * qty * contract_multiplier`, `vwap = safe_div(total_amount, total_volume * qty_scale * contract_multiplier)`.
- **Cross-platform (Linux / macOS / Windows)**: Always pass `encoding="utf-8"` on text I/O, use `pathlib.Path`, never add bare `import fcntl` or `import resource` (guard with `try/except ImportError` like `date_lock` in `python/tickforge/config.py`), and keep `tzdata` working for `ZoneInfo`.
- **Safety rules**: Never delete `data/` during cleanup; never bypass `overwrite=False` (or `--force`) guards silently; never ignore `ExitCode.PARITY_FAILED` (`3`). Never suppress duplicate active `order_id` errors.
- **No per-event heap allocations** in Rust hot loops (`crates/tickforge-core/src/factors/` and `crates/tickforge-core/src/orderbook.rs`).
- **Separate `orders` + `trades` ingestion**: Provide `biz_seq` on both tables or neither; cross-table same-ms collisions are rejected unless `--allow-approx-order` is explicitly passed.

---

## 6. Mandatory Verification Gate

Run ALL of the following before claiming any change is complete (use `.venv\Scripts\...` on Windows):

```bash
cargo fmt --all -- --check
cargo test -p tickforge-core
cargo clippy --workspace --all-targets -- -D warnings
.venv/bin/ruff check python tests examples
.venv/bin/pytest
TICKFORGE_OUTPUT=json .venv/bin/tickforge parity --market cn_a_share --data-dir <dir> --date <date> --symbols 20 --json
TICKFORGE_OUTPUT=json .venv/bin/tickforge parity --market crypto_24x7 --data-dir <dir> --date <date> --symbols 20 --json
```

If you only edited Python Stage-2 / docs / skills and did not touch Rust, still run `ruff check python tests examples`, `pytest` (which runs `tests/test_agent_contracts.py` to verify byte-identical bundled skills and cited paths), and confirm `git status` shows no unintended files.
