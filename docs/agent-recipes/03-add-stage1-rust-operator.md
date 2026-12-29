# Recipe 03: Add a Native Rust Stage-1 Operator

**Goal:** Add a streaming tick- or LOB-level factor to `tickforge-core` with lockstep Pandas parity. **Requires Rust release rebuild and `STAGE1_ENGINE_VERSION` bump.**

Note: Stage-1 operators live in `crates/tickforge-core/src/factors/` (NOT `operators/`). `crates/tickforge-py/src/lib.rs` exports `OperatorCatalog::FACTORS` automatically — no PyO3 edit needed unless you change function signatures.

## Files & Symbols (Exact Lockstep List)

1. `docs/factor-spec.md`: exact formula, active-session filter, scaling rule, `EPS = 1e-12` / `NaN` behavior.
2. `crates/tickforge-core/src/schema.rs`:
   - Bump `STAGE1_ENGINE_VERSION` (e.g., `"0.3.0-v1"` → `"0.3.0-v2"`).
   - Add variant to `factors!` macro under `"trade_flow"`, `"order_flow"`, or `"lob"`.
   - Update array lengths in `ALL_BUILTIN_FACTORS: [&str; N]` and `FACTOR_META: [FactorMeta; N]`.
   - Update bit widths in `FactorMask::ALL`, `TRADE`, `NON_LOB`, `ORDER`, `LOB`.
3. `crates/tickforge-core/src/factors/mod.rs` + group module:
   - `trade_flow.rs` (`TradeFlow`), `order_flow.rs` (`OrderFlow`), or `lob_factors.rs` (`LobFactors`).
   - Implement inside `StreamOperator::on_event(&mut self, ctx: &EventContext)` and `finalize(&self, out: &mut [f64; NUM_FACTORS])`.
   - Update `out[..]` slice offsets in `order_flow.rs` / `lob_factors.rs` if an earlier group grew.
   - **Zero per-event heap allocations.** Use `ctx.price`, `ctx.qty`, `ctx.notional`, `ctx.is_active`, and `safe_div`.
4. `python/tickforge/baselines/__init__.py`: append factor name to `TRADE_FACTORS`, `ORDER_FACTORS`, or `LOB_FACTORS`.
5. `python/tickforge/baselines/pandas_ref.py`: implement the exact scalar reference formula (truth oracle).
6. `python/tickforge/baselines/polars_engine.py`: mirror if the factor is non-LOB (`trade_flow` or `order_flow`).
7. `python/tickforge/contracts.py`: bump `STAGE1_ENGINE_VERSION` to match `schema.rs` identically.
8. `python/tickforge/factors/registry.py`: add entry to `FACTOR_DESCRIPTIONS` and update `FACTOR_GROUPS` slice bounds.
9. `tests/test_parity.py`: update column-count assertions (`33` = 11 core + 22 factors; `14` non-LOB if applicable).

## Build & Verification Gate

```bash
export TICKFORGE_OUTPUT=json
cargo fmt --all -- --check
cargo test -p tickforge-core
cargo clippy --workspace --all-targets -- -D warnings

VIRTUAL_ENV=$PWD/.venv .venv/bin/maturin develop --release
.venv/bin/ruff check python tests examples
.venv/bin/pytest

# Dual-market parity (integer-qty + fractional-qty)
tickforge parity --market cn_a_share --data-dir <dir_cn> --date 2025-03-03 --symbols 20 --json
tickforge parity --market crypto_24x7 --data-dir <dir_crypto> --date 2025-03-03 --symbols 20 --json
```

## Expected Output & Gate

- `tickforge doctor --json` exits `0` with matching `data.versions.stage1_engine`.
- `tickforge schema --target catalog --json` includes the new factor in `data.catalog.stage1_factors` with exact `group` and `requires_lob`.
- Both `parity` commands exit `0` with `{"ok": true, "command": "parity", "version": "0.3.0", "data": {"all_passed": true, ...}}` (`nan_match=true`, `atol=1e-7, rtol=1e-6`).
- Any `exit 3` (`PARITY_FAILED`) blocks completion — diff `pandas_ref.py` against `crates/tickforge-core/src/factors/`.

## Related

- `docs/factor-spec.md`, `docs/extending-operators.md`, `tests/test_agent_contracts.py`
