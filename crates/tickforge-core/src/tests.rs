use crate::{
    engine::*,
    factors::*,
    io::{self, EventWriter},
    orderbook::*,
    schema::*,
    session::*,
    simulator::generate_synthetic_day,
    Error, Result,
};
use arrow::{array::*, record_batch::RecordBatch};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::{
    fs::{self, File},
    path::Path,
};

fn add(id: u64, side: u8, price: i32, volume: i64, time: i64) -> TickEvent {
    TickEvent {
        symbol_id: 1,
        timestamp_ms: time,
        event_type: EVENT_ADD,
        side,
        price_ticks: price * 10_000,
        volume,
        order_id: id,
        order_type: ORDER_LIMIT,
        ..Default::default()
    }
}
fn trade(bid: u64, ask: u64, side: u8, price: i32, volume: i64, time: i64) -> TickEvent {
    TickEvent {
        symbol_id: 1,
        timestamp_ms: time,
        event_type: EVENT_TRADE,
        side,
        price_ticks: price * 10_000,
        volume,
        bid_order_id: bid,
        ask_order_id: ask,
        ..Default::default()
    }
}
fn cancel(id: u64, volume: i64, time: i64) -> TickEvent {
    TickEvent {
        symbol_id: 1,
        timestamp_ms: time,
        event_type: EVENT_CANCEL,
        order_id: id,
        volume,
        ..Default::default()
    }
}

fn close(a: f64, b: f64) {
    assert!(
        (a - b).abs() <= 1e-10 * b.abs().max(1.0) || (a.is_nan() && b.is_nan()),
        "{a} != {b}"
    );
}

#[test]
fn crossed_sweep_retains_mid_until_valid_and_prunes_levels() {
    let mut book = LimitOrderBook::new();
    assert!(book.extract_valid_snapshot().is_none());
    assert!(book
        .apply(&trade(1, 2, SIDE_BID, 10, 50, 0))
        .unwrap()
        .pre_trade_mid
        .is_none());
    assert!(book
        .apply(&add(1, SIDE_BID, 9, 300, 0))
        .unwrap()
        .snapshot
        .is_none());
    book.apply(&add(2, SIDE_ASK, 11, 100, 0)).unwrap();
    book.apply(&add(3, SIDE_ASK, 12, 400, 0)).unwrap();
    let snap = book
        .apply(&add(4, SIDE_ASK, 13, 50, 0))
        .unwrap()
        .snapshot
        .unwrap();
    assert_eq!(
        snap.asks,
        [(110000, 100), (120000, 400), (130000, 50), (0, 0), (0, 0)]
    );
    assert_eq!(snap.bids, [(90000, 300), (0, 0), (0, 0), (0, 0), (0, 0)]);
    assert!(book
        .apply(&add(5, SIDE_BID, 12, 250, AM_START))
        .unwrap()
        .snapshot
        .is_none());
    let first = book
        .apply(&trade(5, 2, SIDE_BID, 11, 100, AM_START))
        .unwrap();
    assert_eq!(first.pre_trade_mid, Some(10.0));
    assert!(first.snapshot.is_none()); // locked at 12
    assert!(book.order(2).is_none());
    assert_eq!(book.order(5).unwrap().remaining_vol, 150);
    let second = book
        .apply(&trade(5, 3, SIDE_BID, 12, 150, AM_START))
        .unwrap();
    assert_eq!(second.pre_trade_mid, Some(10.0));
    let post = second.snapshot.unwrap();
    assert_eq!(post.asks[0], (120000, 250));
    assert_eq!(post.mid(), 10.5);
    assert!(book.order(5).is_none());
    assert_eq!(ofi_levels(&snap, &post), [100., 400., 50., 0., 0.]);
    assert_eq!(ofi_step(&snap, &post), (100., 450.));
    assert_eq!(
        book.apply(&cancel(3, 500, AM_START + 10))
            .unwrap()
            .cancellation,
        Some((250, SIDE_ASK, Some(AM_START + 10)))
    );
    assert_eq!(
        book.apply(&cancel(4, 0, AM_START + 20))
            .unwrap()
            .cancellation,
        Some((50, SIDE_ASK, Some(AM_START + 20)))
    );
    assert!(book.extract_valid_snapshot().is_none());
    let mut missing = cancel(5, 77, AM_START + 30);
    missing.side = SIDE_BID;
    assert_eq!(
        book.apply(&missing).unwrap().cancellation,
        Some((77, SIDE_BID, None))
    );
    book.apply(&add(6, SIDE_BID, 9, 100, 100)).unwrap();
    assert_eq!(
        book.apply(&cancel(6, -1, 50)).unwrap().cancellation,
        Some((100, SIDE_BID, Some(0)))
    );
}

#[test]
fn rank_changes_include_new_and_disappearing_levels() {
    let a = LobSnapshot {
        bids: [(90, 10), (80, 20), (70, 30), (60, 40), (0, 0)],
        asks: [(110, 100), (120, 200), (130, 300), (140, 400), (150, 500)],
    };
    let b = LobSnapshot {
        bids: [(95, 15), (80, 25), (65, 35), (60, 30), (50, 200)],
        asks: [(105, 60), (120, 240), (135, 250), (140, 300), (0, 0)],
    };
    assert_eq!(ofi_levels(&a, &b), [-45., -35., 270., 90., 700.]);
    assert_eq!(ofi_step(&a, &b), (-45., 265.));
    assert_eq!(ofi_step(&b, &a), (45., -265.));
    assert_eq!(ofi_step(&b, &b), (0., 0.));
}

fn tape() -> [TickEvent; 12] {
    [
        add(1, SIDE_BID, 9, 100, CALL_OPEN_START),
        add(2, SIDE_BID, 8, 200, CALL_OPEN_START),
        add(3, SIDE_ASK, 11, 100, CALL_OPEN_START),
        add(4, SIDE_ASK, 12, 300, CALL_OPEN_START),
        add(5, SIDE_BID, 9, 100, AM_START),
        add(6, SIDE_ASK, 11, 100, AM_START + 10),
        add(7, SIDE_BID, 11, 100, AM_START + 20),
        trade(7, 3, SIDE_BID, 11, 100, AM_START + 20),
        cancel(6, 50, AM_START + 60),
        add(8, SIDE_ASK, 9, 100, PM_START),
        trade(1, 8, SIDE_ASK, 9, 100, PM_START),
        cancel(5, 25, PM_START + 100),
    ]
}

#[test]
fn hand_computed_twenty_two_factors_and_atomic_minutes() {
    let config = FactorConfig {
        big_order_threshold_rmb: 1100.,
        small_order_threshold_rmb: 1000.,
        atomic: true,
        ..Default::default()
    };
    let mut acc = SymbolAccumulator::new(1, config);
    for e in tape() {
        acc.push(&e).unwrap();
    }
    let output = acc.finalize();
    let d = &output.daily;
    assert_eq!(
        (d.n_events, d.n_orders, d.n_cancels, d.trade.n_trades),
        (8, 4, 2, 2)
    );
    assert_eq!(
        (d.trade.open, d.trade.high, d.trade.low, d.trade.close),
        (11., 11., 9., 9.)
    );
    assert_eq!((d.trade.volume, d.trade.amount, d.vwap), (200, 2000., 10.));
    // Six changed, uncrossed samples. The second levels stay at 200 and 300.
    let qi = (1. / 3. + 0. + 1. / 3. + 0.6 + 1. / 3. + 0.2) / 6.;
    let di = (0. - 1. / 9. + 0. + 1. / 15. - 1. / 13. - 75. / 625.) / 6.;
    let slope = (200. / 400. - 100. / 400. + 200. / 400. - 200. / 500. + 200. / 400. - 100. / 400.
        + 200. / 400.
        - 50. / 350.
        + 100. / 300.
        - 50. / 350.
        + 75. / 275.
        - 50. / 350.)
        / 6.;
    let r = (9.0_f64 / 11.).ln().abs();
    let expected = [
        -0.1,
        0.55,
        0.1,
        0.55,
        -0.45,
        0.,
        r,
        r / (900e-6 + 1e-12),
        0.,
        75. / 400.,
        25. / 200.,
        50. / 200.,
        -25. / 75.,
        (50 + PM_START + 100 - AM_START) as f64 / 2.,
        -75. / 375.,
        -75. / 375.,
        qi,
        di,
        qi * 1000.,
        2000.,
        2000.,
        slope,
    ];
    for (actual, want) in d.values.into_iter().zip(expected) {
        close(actual, want);
    }
    let m = output.minutes.unwrap();
    assert_eq!(m.iter().filter(|b| b.active()).count(), 2);
    assert_eq!((m[0].n_orders, m[0].n_cancels, m[0].lob_updates), (3, 1, 4));
    assert_eq!(
        (
            m[0].trade.big_buy_amt,
            m[0].trade.amount,
            m[0].minute_ofi_l1
        ),
        (1100., 1100., 50.)
    );
    assert_eq!(
        (
            m[120].end_bid1_vol,
            m[120].end_ask1_vol,
            m[120].minute_ofi_l1
        ),
        (75, 50, -125.)
    );
    assert_eq!(
        (
            m[120].trade.active_sell_amt,
            m[120].add_vol,
            m[120].cancel_vol
        ),
        (900., 100, 25)
    );
    close(m[120].avg_spread_bps(), 2000.);
    for mask in [FactorMask::NON_LOB, FactorMask::TRADE] {
        let mut acc = SymbolAccumulator::new(
            1,
            FactorConfig {
                mask,
                atomic: false,
                enable_lob: false,
                ..config
            },
        );
        for e in tape() {
            acc.push(&e).unwrap();
        }
        let subset = acc.finalize();
        assert!(subset.minutes.is_none());
        for i in mask.indices() {
            close(subset.daily.values[i], expected[i]);
        }
    }
}

#[test]
fn empty_and_unchanged_snapshots_nan_rules() {
    assert!(safe_div(1., EPS).is_nan());
    let config = FactorConfig {
        atomic: true,
        ..Default::default()
    };
    let mut acc = SymbolAccumulator::new(1, config);
    acc.push(&add(1, SIDE_BID, 9, 100, CALL_MATCH)).unwrap();
    acc.push(&cancel(999, 0, AM_START)).unwrap();
    let output = acc.finalize();
    assert!(output.daily.values.iter().all(|v| v.is_nan()));
    assert!(output.daily.vwap.is_nan() && output.daily.trade.open.is_nan());
    let m = output.minutes.unwrap()[0];
    assert!(
        m.active()
            && m.end_ask1.is_nan()
            && m.avg_spread_bps().is_nan()
            && m.minute_ofi_l1.is_nan()
    );
    assert_eq!(m.end_bid1_vol, 0);
    let mut acc = SymbolAccumulator::new(1, config);
    for e in [
        add(1, SIDE_BID, 9, 100, 0),
        add(2, SIDE_ASK, 11, 100, 0),
        cancel(99, 100, AM_START),
        cancel(99, 100, AM_START + 1),
        cancel(99, 100, PM_START),
    ] {
        acc.push(&e).unwrap();
    }
    let output = acc.finalize();
    assert!(output.daily.values[14].is_nan());
    let minutes = output.minutes.unwrap();
    assert_eq!((minutes[0].lob_updates, minutes[120].lob_updates), (1, 0));
    assert_eq!(minutes[0].minute_ofi_l1, 0.);
    assert!(minutes[120].minute_ofi_l1.is_nan());
}

#[test]
fn table_only_tracks_preopen_and_partial_fills() {
    let mut acc = SymbolAccumulator::new(
        1,
        FactorConfig {
            mask: FactorMask::ORDER,
            enable_lob: false,
            ..Default::default()
        },
    );
    for e in [
        add(1, SIDE_BID, 9, 300, CALL_MATCH),
        add(2, SIDE_ASK, 9, 100, AM_START),
        trade(1, 2, SIDE_ASK, 9, 100, AM_START),
        add(3, SIDE_BID, 8, 400, AM_START + 1),
        cancel(1, 500, AM_START + 10),
        cancel(2, 0, AM_START + 20),
    ] {
        acc.push(&e).unwrap();
    }
    let d = acc.finalize().daily;
    close(d.values[9], 200. / 500.);
    close(d.values[10], 0.5);
    close(d.values[13], (AM_START + 10 - CALL_MATCH) as f64);
    assert!(d.values[6].is_nan() && d.values[7].is_nan());
}

fn read(path: &Path) -> Result<RecordBatch> {
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    Ok(reader.next().unwrap()?)
}

#[test]
fn symbol_spans_batch_boundary_and_out_of_order_is_rejected() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("events.parquet");
    let mut out = EventWriter::create(&path)?;
    let mut event = cancel(999, 1, AM_START);
    for seq in 1..=io::BATCH_SIZE as u64 + 1 {
        event.biz_seq = seq;
        out.push(event)?;
    }
    event.symbol_id = 2;
    event.biz_seq = 1;
    out.push(event)?;
    out.close()?;
    let (rows, stats) = io::accumulate_shard(&path, FactorConfig::default(), None)?;
    assert_eq!(stats.events, io::BATCH_SIZE as u64 + 2);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].n_cancels, io::BATCH_SIZE as u64 + 1);
    assert_eq!(rows[1].n_events, 1);
    let mut out = EventWriter::create(&path)?;
    out.push(event)?;
    out.push(event)?;
    out.close()?;
    assert!(io::visit_events(&path, |_| Ok(true)).is_err());
    Ok(())
}

#[test]
fn generated_events_match_resting_orders_and_respect_limits() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let day = generate_synthetic_day(tmp.path(), "2026-12-28", 6, 4000, 3, 42, Some(2), false)?;
    let meta = read(&day.symbols_path)?;
    let ids = meta
        .column(0)
        .as_primitive::<arrow::datatypes::UInt32Type>();
    let prices = meta.column(4).as_primitive::<arrow::datatypes::Int32Type>();
    let mut sweeps = 0;
    let mut delayed = 0;
    for (index, path) in day.shard_paths.iter().enumerate() {
        let mut book = LimitOrderBook::new();
        let (mut seq, mut time, mut price, mut last_fill) = (0, 0, 0, None);
        io::visit_events(path, |e| {
            if e.biz_seq == 1 {
                book = LimitOrderBook::new();
                seq = 0;
                time = 0;
                last_fill = None;
                price = prices.value(
                    ids.values()
                        .iter()
                        .position(|&id| id == e.symbol_id)
                        .unwrap(),
                ) / 100;
            }
            assert_eq!(e.symbol_id as usize % 3, index);
            assert_eq!(e.biz_seq, seq + 1);
            assert!(e.timestamp_ms >= time);
            assert!(e.volume > 0 && e.price_ticks % 100 == 0);
            assert!(((price * 90 + 50) / 100..=(price * 110 + 50) / 100)
                .contains(&(e.price_ticks / 100)));
            seq = e.biz_seq;
            time = e.timestamp_ms;
            if seq > 13 {
                assert!(is_continuous(time));
            }
            match e.event_type {
                EVENT_ADD => {
                    assert!(book.order(e.order_id).is_none());
                    last_fill = None;
                }
                EVENT_TRADE => {
                    let b = book.order(e.bid_order_id).unwrap();
                    let a = book.order(e.ask_order_id).unwrap();
                    assert_eq!((b.side, a.side), (SIDE_BID, SIDE_ASK));
                    assert!(b.remaining_vol >= e.volume && a.remaining_vol >= e.volume);
                    assert!(a.price_ticks <= e.price_ticks && e.price_ticks <= b.price_ticks);
                    assert_eq!(
                        e.price_ticks,
                        if e.side == SIDE_BID {
                            a.price_ticks
                        } else {
                            b.price_ticks
                        }
                    );
                    if last_fill.is_some_and(|p| p != e.price_ticks) {
                        sweeps += 1;
                    }
                    last_fill = Some(e.price_ticks);
                }
                EVENT_CANCEL => {
                    let order = book.order(e.order_id).unwrap();
                    assert_eq!(
                        (order.side, order.price_ticks, order.remaining_vol),
                        (e.side, e.price_ticks, e.volume)
                    );
                    let age = time - order.add_ts_ms;
                    if age != 0 {
                        assert!((50..=30_000).contains(&age));
                        delayed += 1;
                    }
                }
                _ => panic!("unexpected event"),
            }
            let result = book.apply(e)?;
            if seq == 13 {
                assert_eq!(
                    (time, e.side, e.event_type),
                    (CALL_MATCH, SIDE_AUCTION, EVENT_TRADE)
                );
                let snap = result.snapshot.unwrap();
                assert!(snap.bids[4].1 > 0 && snap.asks[4].1 > 0);
            }
            Ok(true)
        })?;
    }
    assert!(sweeps > 0 && delayed > 0);
    Ok(())
}

#[test]
fn end_to_end_all_subset_atomic_replay_and_determinism() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    let date = "2026-12-28";
    let day = generate_synthetic_day(root, date, 8, 800, 3, 17, Some(2), false)?;
    assert_eq!((day.total_events, day.shard_paths.len()), (6400, 3));
    assert_eq!(
        read(&day.forward_returns_path)?.schema(),
        forward_returns_schema()
    );
    assert_eq!(read(&day.symbols_path)?.schema(), symbols_schema());
    let mut config = Stage1Config::new(day.shard_paths.clone(), date, root.join("daily.parquet"));
    config.num_threads = Some(2);
    config.atomic_1m_output_path = Some(root.join("atomic.parquet"));
    let info = run_stage1_day(&config)?;
    assert_eq!(
        (
            info.total_events,
            info.num_symbols,
            info.num_factors,
            info.num_threads
        ),
        (6400, 8, 22, 2)
    );
    assert!(info.enable_lob);
    let all = read(&info.daily_output_path)?;
    assert_eq!(all.schema(), stage1_daily_schema(FactorMask::ALL));
    let ids = all.column(1).as_primitive::<arrow::datatypes::UInt32Type>();
    assert!(ids.values().windows(2).all(|w| w[0] < w[1]));
    for i in 13..35 {
        assert!(all
            .column(i)
            .as_primitive::<arrow::datatypes::Float64Type>()
            .values()
            .iter()
            .all(|x| x.is_finite()));
    }
    let mut reader =
        ParquetRecordBatchReaderBuilder::try_new(File::open(info.atomic_1m_output_path.unwrap())?)?
            .with_batch_size(4096)
            .build()?;
    let bars = reader.next().unwrap()?;
    assert_eq!(bars.schema(), atomic_1m_schema());
    let sid = bars
        .column(1)
        .as_primitive::<arrow::datatypes::UInt32Type>();
    let minute = bars
        .column(2)
        .as_primitive::<arrow::datatypes::UInt16Type>();
    assert!(bars.num_rows() > 8);
    assert!(
        (1..bars.num_rows()).all(|i| (sid.value(i - 1), minute.value(i - 1))
            < (sid.value(i), minute.value(i))
            && minute.value(i) < 237)
    );
    let volume = bars.column(7).as_primitive::<arrow::datatypes::Int64Type>();
    assert_eq!(
        volume.values().iter().sum::<i64>(),
        all.column(10)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .values()
            .iter()
            .sum::<i64>()
    );
    config.atomic_1m_output_path = None;
    config.enable_lob = Some(false);
    config.daily_output_path = root.join("subset.parquet");
    config.selected_factors = Some(vec![
        "mean_cancel_latency_ms".into(),
        "vwap_dev".into(),
        "cancel_rate_vol".into(),
        "amihud_illiq".into(),
    ]);
    let subset = run_stage1_day(&config)?;
    assert!(!subset.enable_lob);
    assert_eq!(subset.num_factors, 4);
    let output = read(&subset.daily_output_path)?;
    assert_eq!(output.num_columns(), 17);
    for field in output.schema().fields() {
        assert_eq!(
            output.column_by_name(field.name()),
            all.column_by_name(field.name())
        );
    }
    config.selected_factors = Some(vec!["active_buy_ratio".into()]);
    config.enable_lob = None;
    config.atomic_1m_output_path = Some(root.join("atomic-subset.parquet"));
    assert!(run_stage1_day(&config)?.enable_lob);
    assert_eq!(
        read(config.atomic_1m_output_path.as_ref().unwrap())?,
        bars.slice(0, 1024.min(bars.num_rows()))
    );
    let shard = &day.shard_paths[1];
    let full = replay_symbol_lob(shard, 1, 800)?;
    let samples = replay_symbol_lob(shard, 1, 7)?;
    assert_eq!(samples.len(), 7);
    for (i, s) in samples.iter().enumerate() {
        assert_eq!(s.biz_seq, full[i * (full.len() - 1) / 6].biz_seq);
        assert!(is_continuous(s.timestamp_ms) && s.book.bids[0].0 < s.book.asks[0].0);
    }
    assert_eq!(replay_symbol_lob(shard, 1, 1)?[0].biz_seq, full[0].biz_seq);
    assert!(replay_symbol_lob(shard, 1, 0)?.is_empty());
    assert!(replay_symbol_lob(shard, 999, 1)?.is_empty());
    let second = generate_synthetic_day(&root.join("serial"), date, 8, 800, 3, 17, Some(1), false)?;
    for (a, b) in day.shard_paths.iter().zip(&second.shard_paths) {
        let mut tape = Vec::new();
        io::visit_events(a, |e| {
            tape.push(*e);
            Ok(true)
        })?;
        let mut expected = tape.into_iter();
        io::visit_events(b, |e| {
            assert_eq!(Some(*e), expected.next());
            Ok(true)
        })?;
        assert!(expected.next().is_none());
    }
    Ok(())
}

fn write_tape(path: &Path, events: impl IntoIterator<Item = TickEvent>) -> Result<()> {
    let mut out = EventWriter::create(path)?;
    for (i, mut event) in events.into_iter().enumerate() {
        event.biz_seq = i as u64 + 1;
        out.push(event)?;
    }
    out.close()
}

#[test]
fn invalid_economic_fields_never_reach_visitor() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("input.parquet");
    let a = add(1, SIDE_BID, 1, 1, 0);
    let c = cancel(1, 0, 86_399_999);
    let t = trade(0, 0, SIDE_AUCTION, 1, 1, AM_START);
    let market = TickEvent {
        order_type: ORDER_MARKET,
        price_ticks: 0,
        ..a
    };
    write_tape(&path, [a, c, market, t])?;
    assert_eq!(io::visit_events(&path, |_| Ok(true))?.events, 4);
    for bad in [
        TickEvent {
            timestamp_ms: -1,
            ..a
        },
        TickEvent {
            timestamp_ms: 86_400_000,
            ..c
        },
        TickEvent { event_type: 4, ..t },
        TickEvent {
            side: SIDE_AUCTION,
            ..a
        },
        TickEvent { side: 3, ..a },
        TickEvent { order_type: 0, ..a },
        TickEvent { volume: 0, ..a },
        TickEvent { order_id: 0, ..a },
        TickEvent {
            bid_order_id: 1,
            ..a
        },
        TickEvent {
            ask_order_id: 1,
            ..a
        },
        TickEvent {
            price_ticks: 0,
            ..a
        },
        TickEvent {
            price_ticks: -1,
            ..a
        },
        TickEvent {
            price_ticks: -1,
            ..market
        },
        TickEvent { side: 3, ..c },
        TickEvent { volume: -1, ..c },
        TickEvent {
            price_ticks: -1,
            ..c
        },
        TickEvent { order_id: 0, ..c },
        TickEvent {
            bid_order_id: 1,
            ..c
        },
        TickEvent {
            ask_order_id: 1,
            ..c
        },
        TickEvent { side: 3, ..t },
        TickEvent { volume: 0, ..t },
        TickEvent { order_id: 1, ..t },
        TickEvent {
            price_ticks: 0,
            ..t
        },
        TickEvent {
            price_ticks: -1,
            ..t
        },
    ] {
        write_tape(&path, [bad])?;
        assert!(matches!(
            io::visit_events(&path, |_| panic!("accepted {bad:?}")),
            Err(Error::Invalid(_))
        ));
    }
    Ok(())
}

#[test]
fn duplicate_live_order_fails_without_mutation_in_all_replay_modes() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("input.parquet");
    let first = add(5, SIDE_BID, 9, 100, CALL_MATCH);
    let duplicate = add(5, SIDE_ASK, 12, 50, AM_START);
    let mut book = LimitOrderBook::new();
    book.apply(&first)?;
    let before = book.apply(&add(6, SIDE_ASK, 10, 20, AM_START))?.snapshot;
    assert!(matches!(book.apply(&duplicate), Err(Error::Invalid(_))));
    assert_eq!(book.extract_valid_snapshot(), before);
    assert_eq!(book.order(5).unwrap().remaining_vol, 100);
    book.apply(&cancel(5, 0, AM_START))?;
    book.apply(&duplicate)?;
    assert_eq!(book.extract_valid_snapshot(), None);

    write_tape(&path, [first, duplicate])?;
    let expected = "Duplicate active order_id 5 for symbol 1";
    assert_eq!(
        replay_symbol_lob(&path, 1, 1).unwrap_err().to_string(),
        expected
    );
    let mut config = Stage1Config::new(vec![path], "2026-12-28", tmp.path().join("daily"));
    config.num_threads = Some(1);
    config.selected_factors = Some(vec!["vwap_dev".into()]);
    for enable in [true, false] {
        config.enable_lob = Some(enable);
        assert_eq!(run_stage1_day(&config).unwrap_err().to_string(), expected);
    }
    assert!(!config.daily_output_path.exists());
    Ok(())
}

#[test]
fn market_orders_only_affect_flow_and_remaining_quantity() -> Result<()> {
    let mut book = LimitOrderBook::new();
    let mut acc = SymbolAccumulator::new(
        1,
        FactorConfig {
            atomic: true,
            ..Default::default()
        },
    );
    let mut initial = None;
    for (idx, e) in [
        add(1, SIDE_BID, 9, 100, CALL_MATCH),
        add(2, SIDE_ASK, 11, 100, CALL_MATCH),
        TickEvent {
            order_type: ORDER_MARKET,
            ..add(3, SIDE_ASK, 0, 80, AM_START)
        },
        TickEvent {
            order_type: ORDER_MARKET,
            ..add(4, SIDE_BID, 9, 100, AM_START)
        },
        trade(4, 3, SIDE_BID, 10, 30, AM_START + 1),
        cancel(3, 0, AM_START + 5),
        cancel(4, 500, AM_START + 15),
    ]
    .into_iter()
    .enumerate()
    {
        acc.push(&e)?;
        let result = book.apply(&e)?;
        if idx == 1 {
            initial = result.snapshot;
            close(initial.unwrap().spread_bps(), 2000.);
        } else if idx > 1 {
            assert_eq!(result.snapshot, initial);
        }
        if idx == 4 {
            assert!(!book.order(3).unwrap().resting);
            assert_eq!(book.order(4).unwrap().remaining_vol, 70);
        }
    }
    assert!(book.order(3).is_none() && book.order(4).is_none());
    let output = acc.finalize();
    close(output.daily.values[8], 1.);
    close(output.daily.values[9], 120. / 180.);
    close(output.daily.values[13], 10.);
    let first = output.minutes.unwrap()[0];
    assert_eq!(first.cancel_vol, 120);
    close(first.avg_spread_bps(), 2000.);
    Ok(())
}

#[test]
fn atomic_without_lob_preserves_flow_and_versions_daily_metadata() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("input.parquet");
    write_tape(&path, tape())?;
    let mut config = Stage1Config::new(vec![path], "2026-12-28", tmp.path().join("daily"));
    config.enable_lob = Some(false);
    config.num_threads = Some(1);
    config.atomic_1m_output_path = Some(tmp.path().join("atomic"));
    config.selected_factors = Some(vec!["vwap_dev".into()]);
    let info = run_stage1_day(&config)?;
    assert!(!info.enable_lob);
    let bars = read(info.atomic_1m_output_path.as_ref().unwrap())?;
    assert_eq!(bars.num_rows(), 2);
    assert_eq!(bars.schema(), atomic_1m_schema());
    for (name, expected) in [
        ("volume", [100, 100]),
        ("add_vol", [300, 100]),
        ("cancel_vol", [50, 25]),
        ("end_bid1_vol", [0, 0]),
        ("end_ask1_vol", [0, 0]),
    ] {
        assert_eq!(
            bars.column_by_name(name)
                .unwrap()
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .as_ref(),
            expected
        );
    }
    for name in ["end_bid1", "end_ask1", "minute_ofi_l1", "avg_spread_bps"] {
        assert!(bars
            .column_by_name(name)
            .unwrap()
            .as_primitive::<arrow::datatypes::Float64Type>()
            .values()
            .iter()
            .all(|v| v.is_nan()));
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(info.daily_output_path)?)?;
    let meta = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .find(|kv| kv.key == "tickforge.stage1")
        .unwrap();
    let value: serde_json::Value = serde_json::from_str(meta.value.as_deref().unwrap()).unwrap();
    assert_eq!(value["engine_version"], "0.1.0-v2");
    config.selected_factors = Some(vec!["ofi_l1_norm".into()]);
    assert!(matches!(run_stage1_day(&config), Err(Error::Invalid(_))));
    Ok(())
}

#[test]
fn simulator_guards_overwrites_and_publishes_dated_universes() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    let date = "2026-12-28";
    let generate = |date, count, shards, seed, overwrite| {
        generate_synthetic_day(root, date, count, 50, shards, seed, Some(1), overwrite)
    };
    let first = generate(date, 3, 3, 42, false)?;
    let dir = root.join("raw/date=2026-12-28");
    let shared = root.join("meta/symbols.parquet");
    let original = read(&first.shard_paths[0])?;
    let symbols = read(&shared)?;
    assert_eq!(
        first.symbols_path,
        root.join("meta/symbols_date=2026-12-28.parquet")
    );
    assert_eq!(read(&first.symbols_path)?, symbols);
    assert!(matches!(
        generate(date, 2, 1, 99, false),
        Err(Error::Invalid(_))
    ));
    assert_eq!(read(&first.shard_paths[0])?, original);
    assert_eq!(read(&shared)?, symbols);
    let other = generate("2026-12-29", 2, 1, 99, false)?;
    assert_eq!(read(&other.symbols_path)?.num_rows(), 2);
    assert_eq!(read(&shared)?, symbols);
    let same = generate("2026-12-30", 3, 1, 99, false)?;
    assert_eq!(read(&shared)?, read(&same.symbols_path)?);
    assert_ne!(read(&shared)?, symbols);
    assert_eq!(read(&first.symbols_path)?, symbols);

    // Force a late metadata failure after the dated file was replaced.
    fs::remove_file(&first.forward_returns_path)?;
    fs::create_dir(&first.forward_returns_path)?;
    assert!(generate(date, 2, 1, 99, true).is_err());
    assert_eq!(read(&first.shard_paths[0])?, original);
    assert_eq!(read(&first.symbols_path)?, symbols);
    fs::remove_dir(&first.forward_returns_path)?;
    fs::write(dir.join("notes"), "keep")?;
    let replacement = generate(date, 2, 1, 99, true)?;
    assert_eq!(read(&replacement.shard_paths[0])?.num_rows(), 100);
    assert!(!first.shard_paths[1].exists() && !first.shard_paths[2].exists());
    assert_eq!(fs::read_to_string(dir.join("notes"))?, "keep");
    assert_eq!(read(&shared)?, read(&replacement.symbols_path)?);
    assert!(fs::read_dir(root.join("raw"))?.all(|e| !e
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with(".staging-")));
    Ok(())
}

#[test]
fn streamed_merge_orders_every_active_minute_across_batches_and_empty_shards() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    let mut paths = Vec::new();
    let mut expected = Vec::new();
    // One shard crosses BATCH_SIZE mid-symbol. Other shards interleave IDs,
    // including an empty stream and a symbol with no continuous events.
    for (index, ids) in [
        vec![2, 4, 100],
        (1..=559).step_by(2).collect(),
        vec![],
        vec![6, 8, 10],
        vec![600],
    ]
    .into_iter()
    .enumerate()
    {
        let path = root.join(format!("input-{index}"));
        let mut out = EventWriter::create(&path)?;
        for id in ids {
            let minutes = if id == 600 { 1 } else { MINUTES };
            for i in 0..minutes {
                let timestamp_ms = if id == 600 {
                    CALL_MATCH
                } else if i < 120 {
                    AM_START + i as i64 * 60_000
                } else {
                    PM_START + (i - 120) as i64 * 60_000
                };
                out.push(TickEvent {
                    symbol_id: id,
                    biz_seq: i as u64 + 1,
                    ..trade(0, 0, SIDE_BID, 9, id as i64, timestamp_ms)
                })?;
                if id != 600 {
                    expected.push((id, i as u16));
                }
            }
        }
        out.close()?;
        paths.push(path);
    }
    expected.sort_unstable();
    let mut config = Stage1Config::new(paths, "2026-12-28", root.join("daily"));
    config.num_threads = Some(2);
    config.enable_lob = Some(false);
    config.atomic_1m_output_path = Some(root.join("minutes/atomic.parquet"));
    let path = run_stage1_day(&config)?.atomic_1m_output_path.unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?)?.build()?;
    let mut expected = expected.into_iter();
    for batch in reader {
        let b = batch?;
        assert_eq!(b.schema(), atomic_1m_schema());
        let ids = b.column(1).as_primitive::<arrow::datatypes::UInt32Type>();
        let minutes = b.column(2).as_primitive::<arrow::datatypes::UInt16Type>();
        let volumes = b.column(7).as_primitive::<arrow::datatypes::Int64Type>();
        for i in 0..b.num_rows() {
            assert_eq!(Some((ids.value(i), minutes.value(i))), expected.next());
            assert_eq!(volumes.value(i), i64::from(ids.value(i)));
        }
    }
    assert_eq!(expected.next(), None);
    assert_eq!(fs::read_dir(path.parent().unwrap())?.count(), 1);
    Ok(())
}

#[cfg(unix)]
#[test]
fn canonical_paths_protect_shards_and_uncreated_outputs() -> Result<()> {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    let shard = root.join("input");
    write_tape(&shard, tape())?;
    symlink(&shard, root.join("alias"))?;
    symlink(root, root.join("link"))?;
    let mut config = Stage1Config::new(vec![shard.clone()], "2026-12-28", root.join("alias"));
    assert!(matches!(run_stage1_day(&config), Err(Error::Invalid(_))));
    config.daily_output_path = root.join("nested/daily");
    config.atomic_1m_output_path = Some(root.join("link/nested/daily"));
    assert!(matches!(run_stage1_day(&config), Err(Error::Invalid(_))));
    config.atomic_1m_output_path = Some(root.join("link/input"));
    assert!(matches!(run_stage1_day(&config), Err(Error::Invalid(_))));
    assert_eq!(read(&shard)?.num_rows(), tape().len());
    Ok(())
}
