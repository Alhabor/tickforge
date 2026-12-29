"""A-share Level 2 reference case. Pass --symbols 5000 for 15 million events."""

import argparse
from pathlib import Path
from tempfile import mkdtemp

import polars as pl

import tickforge as tf


def main(output: Path, symbols: int) -> None:
    date = "2025-03-03"
    engine = tf.Engine(market="cn_a_share", data_dir=output / "data")
    [tape] = engine.simulate(date, symbols=symbols, shards=min(16, symbols))
    result = engine.run(date, report=output / "factors.html")

    # Audit a small, deterministic slice even when replaying the full universe.
    audit = engine.verify_parity(date, symbols=min(5, symbols))
    symbol = pl.read_parquet(result.daily_paths[0], columns=["symbol_id"])["symbol_id"][0]
    quotes = engine.inspect(symbol, date, snapshots=3)

    print(f"A-share L2 | {symbols:,} stocks | {tape['total_events']:,} events")
    print(f"{result.diagnostics.height} signals evaluated in {result.elapsed_sec:.3f}s")
    print(
        f"Parity {sum(r.passed for r in audit.results)}/{len(audit.results)} on {audit.num_symbols} stocks"
    )
    for quote in quotes:
        print(
            f"{symbol:06d} seq {quote['biz_seq']:>4}  mid {quote['mid']:.3f}  spread {quote['spread_bps']:.2f} bps"
        )
    print(f"Report {result.report_path}")
    if not audit.all_passed:
        raise SystemExit("Rust and Pandas disagree")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbols", type=int, default=200)
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    main(args.output_dir or Path(mkdtemp(prefix="tickforge-ashare-")), args.symbols)
