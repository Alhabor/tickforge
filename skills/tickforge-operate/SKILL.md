---
name: tickforge-operate
description: Operate TickForge (v0.3.0) via JSON CLI or Python SDK to check environment readiness, inspect schemas, onboard vendor Parquet/CSV L2 feeds, run multi-market pipelines, execute parameter sweeps, inspect order books, and verify Rust-vs-Pandas parity. Use when running TickForge workflows, diagnosing exit codes 0/1/2/3/4, or answering operational questions without modifying engine source code.
---

# TickForge Operate Skill (`v0.3.0`)

Use this skill whenever operating TickForge for a user. Always prefer deterministic JSON mode and CLI introspection over guessing flags, schemas, or factor names.

## 1. Preflight & Introspection

Enable global single-channel JSON mode first:

```bash
export TICKFORGE_OUTPUT=json   # PowerShell: $env:TICKFORGE_OUTPUT="json"
tickforge doctor --json
tickforge schema --json
```

Targeted schema queries reduce tokens:

```bash
tickforge schema --target events --json       # tickforge.l2_events.v1 (11 primitive cols)
tickforge schema --target market --json       # MarketProfile JSON Schema
tickforge schema --target mapping --json      # SchemaMapping JSON Schema
tickforge schema --target catalog --json      # 5 markets, 22 Stage-1, 8 Stage-2, transforms, 5 mapping presets
tickforge schema --target enums --json        # EventType, Side, OrderType, ExitCode
```

Other discovery commands: `tickforge info --json`, `tickforge markets --json`, `tickforge factors --json`.

## 2. Semantic Exit Codes (`python/tickforge/agent_io.py`)

Every `--json` command writes **one** UTF-8 JSON object (`allow_nan=False`) to `stdout`:
- Success: `{"ok": true, "command": "...", "version": "0.3.0", "data": {...}}`
- Failure: `{"ok": false, "command": "...", "version": "0.3.0", "error": {"code": "...", "type": "...", "message": "...", "hint": "..."}}`

| Code | Name | Meaning | Action |
|---:|---|---|---|
| `0` | `OK` | Success | Consume `data` |
| `1` | `RUNTIME_ERROR` | OS/IO/runtime failure | Inspect `error.message` and `error.hint` |
| `2` | `VALIDATION_ERROR` | Invalid args, YAML, schema, or data invariant | Fix input per `error.hint`; do not retry blindly |
| `3` | `PARITY_FAILED` | Rust != Pandas (`data` is still included) | Stop; report failing cols and run `inspect` |
| `4` | `MISSING_NATIVE_CORE` | `tickforge._core` missing or version drift | Run `maturin develop --release` with `VIRTUAL_ENV` set |

Never ignore exit code `3` (`PARITY_FAILED`). Never pass `--overwrite` or `--force` on user data without explicit intent.

## 3. Onboard Vendor L2 Data (Parquet / CSV / CSV.GZ)

Follow the 4-step probe → convert → inspect → parity workflow (full recipe: `docs/agent-recipes/01-onboard-vendor-feed.md`):

1. **Probe** the unknown input file:
   ```bash
   tickforge probe <raw_file.parquet_or_csv> --market cn_a_share --sample-rows 2000 --json
   ```
   Read `data.inferred.suggested_mapping`, `data.inferred.timestamp_format`, `data.inferred.price_multiplier`, `data.inferred.qty_multiplier`, `data.inferred.warnings`, and `data.inferred.suggested_convert_command`.
2. **Save & review** `mapping.yaml` (verify `price_multiplier`, `qty_multiplier`, `event_type_map`, `side_map`, and keep pre-open/auction events intact).
3. **Convert** to canonical `tickforge.l2_events.v1` shards (use `--preset` for standard feeds: `canonical`, `cn_sse_merged`, `cn_szse_split`, `us_itch_csv`, `crypto_l2`; or `--mapping mapping.yaml`):
   ```bash
   tickforge convert --date 2025-03-03 --market cn_a_share --events <raw_file> --output data/real --shards 16 --mapping mapping.yaml --json
   ```
   For split `orders` + `trades`, pass both `--orders` and `--trades` instead of `--events`. Both tables must share `biz_seq` or omit it; cross-table same-ms collisions fail with exit `2` unless `--allow-approx-order` is intentionally approved.
4. **Inspect & verify parity**:
   ```bash
   tickforge inspect --symbol-id 1 --data-dir data/real --date 2025-03-03 --snapshots 20 --market cn_a_share --json
   tickforge parity --market cn_a_share --data-dir data/real --date 2025-03-03 --symbols 20 --json
   ```
   Confirm spread > 0 in snapshots and parity exits `0` (33/33 columns passed).

## 4. Run Multi-Market Pipelines

Supported built-in presets: `cn_a_share`, `us_equity`, `hk_equity`, `crypto_24x7`, `cn_futures` — or pass any custom YAML path via `--market`.

```bash
# Optional synthetic dataset for smoke tests
tickforge sim --market crypto_24x7 --date 2025-03-03 --symbols 50 --events-per-symbol 3000 --shards 8 --output data/crypto --json

# End-to-end Stage 1 + atomic_bars + Stage 2 + diagnostics + optional HTML report
tickforge run --market crypto_24x7 --data-dir data/crypto --date 2025-03-03 --report reports/crypto.html --json

# Parity gate (must exit 0)
tickforge parity --market crypto_24x7 --data-dir data/crypto --date 2025-03-03 --symbols 20 --json
```

Useful `run` flags: `--config <yaml>`, `--dates YYYY-MM-DD,YYYY-MM-DD`, `--factors trade_flow,ofi_l1_norm`, `--threads N`, `--force` (recompute cached Stage-1 outputs).

Project scaffolding: `tickforge init <dir> --market <preset> --json` creates `tickforge.yaml`, `mapping.yaml`, and `run_custom.py`.

## 5. Run Parameter Sweeps

CLI sweep (returns structured IC, RankIC, `q5_minus_q1_bps`, and `coverage` rows):

```bash
tickforge sweep \
  --market cn_a_share \
  --data-dir data/demo \
  --date 2025-03-03 \
  --grid-json '[{"big_order_threshold": 100000, "mad_k": 2.0}, {"big_order_threshold": 300000, "mad_k": 3.0}]' \
  --factors big_order_net_ratio_winsor,ofi_l1_norm_rank \
  --json
```

Python SDK equivalent (`python/tickforge/sdk.py`):

```python
import tickforge as tf

engine = tf.Engine(market="cn_a_share", data_dir="data/demo")
scores = engine.sweep(
    "2025-03-03",
    [{"big_order_threshold": 100_000, "mad_k": 2.0}, {"big_order_threshold": 300_000, "mad_k": 3.0}],
    factors=["big_order_net_ratio_winsor", "ofi_l1_norm_rank"],
)
```

Note: `sweep` requires enabled diagnostics and `meta/forward_returns_date=YYYY-MM-DD.parquet` (auto-created by `sim`). Each trial writes to the same `data_dir`, so only the final trial's panel stays on disk.

## 6. Inspect Order Books & Diagnose Issues

- Single-symbol LOB snapshots + daily factors: `tickforge inspect --symbol-id <ID> --data-dir <DIR> --date <DATE> --snapshots 10 --market <MARKET> --json`.
- Note: `inspect` formats prices using `market.price_scale`, quantities using `market.qty_scale`, and timestamps in `market.timezone`.
- If `parity` exits `3`: check which columns failed (`nan_match` vs `max_abs_err`), inspect one failing `symbol_id`, and check `mapping.yaml` units/timezones/pre-open retention before suspecting the engine.
- Benchmarks: `tickforge bench --market <MARKET> --data-dir <DIR> --date <DATE> --symbols 200 --events-per-symbol 3000 --pandas-symbols 20 --json`.

## 7. Safety Rules

- Never delete `data/` during cleanup or debugging.
- Never silently overwrite existing raw shards (`overwrite=False` default) or existing skill installs (`--force` required).
- When running on Windows PowerShell, set `$env:PYTHONUTF8="1"` and pass `encoding="utf-8"` in any helper script.
