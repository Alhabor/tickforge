# TickForge examples

Run these scripts from the repository root with TickForge and its Rust extension installed. Each script prints its output location. Use `--output-dir PATH` to choose a fresh directory, or omit it for a new temporary workspace.

## 01 · A-share Level 2, from 200 to 5,000 stocks

The flagship case study simulates 3,000 events per stock, runs both stages, writes an HTML diagnostics report, checks Rust against Pandas on five stocks and samples three order-book snapshots. The 5,000-stock run processes 15 million synthetic events.

```sh
python examples/01_a_share_5000_showcase.py
python examples/01_a_share_5000_showcase.py --symbols 5000 --output-dir runs/ashare-5000
```

## 02 · Custom signals and tuning

```sh
python examples/02_custom_factors_and_tuning.py
```

Register a daily factor and a cross-sectional transform. Compare two large-order thresholds and two MAD clipping radii on the same data. Inspect `sweep.csv` for all four results. To reload `base.yaml`, register the two Python operators first. The panel on disk belongs to the last trial.

## 03 · Market profiles and CSV onboarding

```sh
python examples/03_multi_market_and_real_data.py
```

Switch between US equities, crypto (quantity scale 0.0001) and Chinese futures (contract multiplier 300). The second half converts a four-row sample CSV using `crypto_l2` and checks all 33 Stage 1 measures against Pandas. Replace the sample with a matching feed to try your own data.

For a YAML-first project, run `tickforge init my_project --market crypto_24x7`, then `cd my_project` and `python run_custom.py`. Edit `mapping.yaml` to match vendor headers before using `tickforge convert`.
