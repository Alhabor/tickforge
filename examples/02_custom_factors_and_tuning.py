"""Register Python operators and compare four settings on a single synthetic day."""

import argparse
from pathlib import Path
from tempfile import mkdtemp

import polars as pl

import tickforge as tf


@tf.factor("large_vs_all", "Large-order flow minus total net flow", requires_atomic_bars=False)
def large_vs_all(bars, daily, market):
    return pl.col("big_order_net_ratio") - pl.col("net_inflow_ratio")


@tf.transform("demean", "Subtract the daily cross-sectional mean")
def demean(frame, factors):
    return frame.with_columns(
        (pl.col(c) - pl.col(c).mean().over("date")).alias(f"{c}_demeaned") for c in factors
    )


def main(output: Path) -> None:
    date = "2025-03-03"
    engine = tf.Engine(
        data_dir=output / "data",
        factors=["big_order_net_ratio", "net_inflow_ratio"],
        derived_factors=["large_vs_all"],
        transforms=["winsorize_mad", "demean"],
        cache_bars=False,
    )
    engine.simulate(date, symbols=80, events_per_symbol=800)
    engine.to_yaml(output / "base.yaml")

    # Winsorization feeds the custom transform. Score its output to see the effect of mad_k.
    grid = [
        {"big_order_threshold": threshold, "mad_k": k}
        for threshold in (100_000, 250_000)
        for k in (1.5, 3.0)
    ]
    scores = engine.sweep(date, grid, factors=["large_vs_all_demeaned"], force=False)
    scores.write_csv(output / "sweep.csv")
    print(scores.select("run_id", "big_order_threshold", "mad_k", "ic", "rank_ic", "coverage"))
    print(f"Base settings and sweep results saved in {output}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    main(args.output_dir or Path(mkdtemp(prefix="tickforge-tuning-")))
