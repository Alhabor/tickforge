"""Switch market profiles and convert a small vendor-style crypto feed."""

import argparse
from pathlib import Path
from tempfile import mkdtemp

import polars as pl

import tickforge as tf


def main(output: Path) -> None:
    date = "2025-03-03"
    # Keep each market's raw partitions, metadata and outputs separate.
    for name in ("us_equity", "crypto_24x7", "cn_futures"):
        engine = tf.Engine(market=name, data_dir=output / name)
        engine.simulate(date, symbols=12, events_per_symbol=400, shards=2)
        result = engine.run(date)
        profile = engine.market
        print(
            f"{name} | {profile.timezone} | qty_scale={profile.qty_scale:g} | "
            f"contract_multiplier={profile.contract_multiplier:g} | "
            f"{result.diagnostics.height} signals"
        )

    # Replace this sample with your decoded CSV. Time is UTC epoch milliseconds.
    # Prices and quantities are decimal units. Each order has a stable numeric ID.
    csv = output / "crypto.csv"
    csv.write_text(
        "symbol_id,sequence,timestamp,type,side,price,qty,order_id,ask_order_id\n"
        "7,1,1740960000000,add,buy,2400.00,0.2500,101,0\n"
        "7,2,1740960000010,add,sell,2400.50,0.5000,102,0\n"
        "7,3,1740960000020,trade,buy,2400.50,0.1234,0,102\n"
        "7,4,1740960060000,cancel,buy,2400.00,0.1000,101,0\n",
        encoding="utf-8",
    )
    # The feed has no exposure metadata or forward returns.
    feed = tf.Engine("crypto_24x7", data_dir=output / "vendor", transforms=[], diagnostics=False)
    feed.ingest(date, events=csv, preset="crypto_l2")
    panel = pl.read_parquet(feed.run(date).panel_paths[0])
    print(panel.select("symbol_id", "n_events", "n_trades", "total_volume"))
    audit = feed.verify_parity(date)
    print(f"CSV parity {sum(r.passed for r in audit.results)}/{len(audit.results)}")
    print(f"Data and panels saved in {output}")
    if not audit.all_passed:
        raise SystemExit("Rust and Pandas disagree")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    main(args.output_dir or Path(mkdtemp(prefix="tickforge-markets-")))
