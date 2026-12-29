# Recipe 04: Add a `MarketProfile` Preset

**Goal:** Add a new built-in market preset across Rust, Python, YAML, simulator, and parity tests. (For a one-off custom market, write a standalone YAML per `docs/market-profiles.md` and pass `--market <file>` — no code edit needed.)

## Files & Symbols (Exact Lockstep List)

1. `crates/tickforge-core/src/market.rs`:
   - Add `pub fn <name>() -> Self` on `impl MarketProfile`.
   - Register match arm `"<name>" => Ok(Self::<name>())` in `MarketProfile::preset`.
   - Append `Self::<name>()` in `MarketProfile::all_presets`.
2. `python/tickforge/market.py`:
   - Add `"<name>": dict(...)` in `_PRESETS` with identical field values to Rust.
3. `configs/markets/<name>.yaml`:
   - Write the full serialized YAML matching Rust and Python field-for-field.
4. `crates/tickforge-core/src/simulator.rs` (optional):
   - Add a `"<name>"` arm in `symbol()` for realistic ticker/sector formatting (otherwise falls back to `SYM####.<symbol_suffix>`).
5. `tests/test_parity.py`:
   - Add `"<name>"` to `@pytest.mark.parametrize("name", [...])` in `test_simulated_native_parity`.

## Key Validation Invariants

- `timezone`: valid IANA string loadable via `ZoneInfo` (guaranteed cross-platform by `tzdata`).
- `sessions`: sorted ascending, non-overlapping, `0 <= start_ms < end_ms <= day_ms`.
- `pre_open_start_ms`: `null` or `<= sessions[0].start_ms`.
- `price_ticks` is `Int32` (max `2,147,483,647`): raise `price_scale` (e.g. `0.01`) for high-priced instruments to prevent overflow.
- `ofi_weights`: length must equal `lob_depth` (`1 <= lob_depth <= 5`).
- `small_order_threshold <= big_order_threshold`; `price_scale`, `qty_scale`, `contract_multiplier` strictly positive & finite.
- Economic scaling: `price = price_ticks * price_scale`, `qty = volume * qty_scale`, `notional = price * qty * contract_multiplier`.

## Build & Verification Gate

```bash
export TICKFORGE_OUTPUT=json
cargo fmt --all -- --check
cargo test -p tickforge-core
cargo clippy --workspace --all-targets -- -D warnings

VIRTUAL_ENV=$PWD/.venv .venv/bin/maturin develop --release
.venv/bin/ruff check python tests examples
.venv/bin/pytest

tickforge markets --json
tickforge sim --market <name> --date 2025-03-03 --symbols 20 --events-per-symbol 2000 \
  --shards 4 --output data/test_<name> --seed 42 --json
tickforge parity --market <name> --data-dir data/test_<name> --date 2025-03-03 \
  --symbols 20 --json
```

## Expected Output & Gate

- `pytest` passes including `tests/test_agent_contracts.py` (verifies Rust ↔ Python ↔ `configs/markets/*.yaml` equality) and `test_simulated_native_parity[<name>]`.
- `tickforge markets --json` exits `0` with `<name>` in `data`.
- `tickforge parity --json` exits `0` with `data.all_passed == true` (33/33 columns).

## Related

- `docs/market-profiles.md`, `configs/markets/cn_a_share.yaml`, `configs/markets/crypto_24x7.yaml`, `configs/markets/cn_futures.yaml`
