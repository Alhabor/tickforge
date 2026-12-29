//! Deterministic price/time-priority simulation. Symbols have independent
//! random streams, so scheduling and shard count cannot change a tape.
use crate::{
    engine::thread_pool,
    io::{self, EventWriter},
    market::{MarketProfile, MAX_LOB_DEPTH},
    schema::*,
    Error, Result,
};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use rayon::prelude::*;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap, VecDeque},
    fs,
    path::{Path, PathBuf},
    time::Instant,
};

const SEED_EVENTS: usize = 2 * MAX_LOB_DEPTH;
const SECTORS: [&str; 8] = [
    "Bank",
    "Tech",
    "Consumer",
    "Pharma",
    "Energy",
    "Manufacturing",
    "Broker",
    "Materials",
];

#[derive(Debug, serde::Serialize)]
pub struct SyntheticDay {
    pub date: String,
    pub num_symbols: usize,
    pub total_events: u64,
    pub num_shards: usize,
    pub elapsed_sec: f64,
    pub events_per_sec: f64,
    pub raw_bytes: u64,
    pub shard_paths: Vec<PathBuf>,
    pub symbols_path: PathBuf,
    pub forward_returns_path: PathBuf,
}

fn stream(seed: u64, day: u64, symbol_id: u32) -> ChaCha8Rng {
    let mut key = [0; 32];
    key[..8].copy_from_slice(&seed.to_le_bytes());
    key[8..16].copy_from_slice(&day.to_le_bytes());
    key[16..20].copy_from_slice(&symbol_id.to_le_bytes());
    ChaCha8Rng::from_seed(key)
}

// Box-Muller gives independent alpha and return noise from one pair of draws.
fn normals(rng: &mut ChaCha8Rng) -> (f64, f64) {
    let radius = (-2.0 * (1.0 - rng.gen::<f64>()).ln()).sqrt();
    let (s, c) = (std::f64::consts::TAU * rng.gen::<f64>()).sin_cos();
    (radius * s, radius * c)
}

fn symbol(index: usize, seed: u64, profile: &MarketProfile) -> SymbolMeta {
    let ordinal = (index + 1) as u32;
    let (id, symbol, exchange, anchor, cap_base) = match profile.name.as_str() {
        "cn_a_share" => {
            let (id, exchange) = if index.is_multiple_of(2) {
                ((index / 2 + 1) as u32, "SZ")
            } else {
                (600_000 + (index / 2) as u32, "SH")
            };
            (id, format!("{id:06}.{exchange}"), exchange, 16.5, 19e9)
        }
        "us_equity" => (ordinal, format!("US{ordinal:04}.US"), "US", 95., 45e9),
        "hk_equity" => (ordinal, format!("{ordinal:05}.HK"), "HK", 42., 30e9),
        "crypto_24x7" => (
            ordinal,
            format!("PAIR{ordinal:04}-USDT"),
            "USDT",
            2400.,
            4e9,
        ),
        "cn_futures" => (ordinal, format!("FUT{ordinal:04}.CFX"), "CFX", 3600., 10e9),
        _ => (
            ordinal,
            format!("SYM{ordinal:04}.{}", profile.symbol_suffix),
            profile.symbol_suffix.as_str(),
            100.,
            10e9,
        ),
    };
    let sectors: &[&str] = match profile.name.as_str() {
        "crypto_24x7" => &["Layer 1", "Layer 2", "DeFi", "Infrastructure", "Payments"],
        "cn_futures" => &[
            "Equity index",
            "Government bond",
            "Metals",
            "Agriculture",
            "Energy",
        ],
        _ => &SECTORS,
    };
    let mut rng = stream(seed, 0, id);
    let (price, cap) = normals(&mut rng);
    let step = profile.price_tick_step;
    let max_steps = i32::MAX / step;
    let units = anchor * (0.68 * price).exp().clamp(0.22, 5.0);
    let steps = (units / profile.price(step)).round() as i32;
    let steps = steps.clamp(60.min(max_steps), (max_steps - 5).max(60.min(max_steps)));
    SymbolMeta {
        symbol_id: id,
        symbol,
        exchange: exchange.into(),
        sector: sectors[rng.gen_range(0..sectors.len())].into(),
        prev_close_ticks: steps * step,
        mkt_cap: cap_base * (1.12 * cap).exp().clamp(0.1, 30.),
    }
}

#[derive(Clone, Copy)]
struct Resting {
    id: u64,
    volume: i64,
}

type Levels = BTreeMap<i32, VecDeque<Resting>>;
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Expiry {
    time: i64,
    id: u64,
    side: u8,
    price: i32,
}

struct Market<'a> {
    writer: &'a mut EventWriter,
    profile: &'a MarketProfile,
    session_end: i64,
    max_lots: i64,
    rng: ChaCha8Rng,
    alpha: f64,
    id: u32,
    seq: u64,
    time: i64,
    close: i32,
    lower: i32,
    upper: i32,
    bids: Levels,
    asks: Levels,
    expiries: BinaryHeap<Reverse<Expiry>>,
}

impl Market<'_> {
    fn levels(&mut self, side: u8) -> &mut Levels {
        if side == SIDE_BID {
            &mut self.bids
        } else {
            &mut self.asks
        }
    }

    fn best(&self, side: u8) -> Option<i32> {
        if side == SIDE_BID {
            self.bids.last_key_value()
        } else {
            self.asks.first_key_value()
        }
        .map(|(&p, _)| p)
    }

    #[inline]
    fn emit(&mut self, mut e: TickEvent) -> Result<()> {
        self.seq += 1;
        e.symbol_id = self.id;
        e.biz_seq = self.seq;
        e.timestamp_ms = self.time;
        self.writer.push(e)
    }
    fn add(&mut self, side: u8, price: i32, volume: i64) -> Result<u64> {
        let id = self.seq + 1;
        self.emit(TickEvent {
            event_type: EVENT_ADD,
            side,
            order_type: ORDER_LIMIT,
            order_id: id,
            price_ticks: price,
            volume,
            ..Default::default()
        })?;
        Ok(id)
    }
    fn rest(&mut self, side: u8, price: i32, volume: i64) -> Result<u64> {
        let id = self.add(side, price, volume)?;
        self.levels(side)
            .entry(price)
            .or_default()
            .push_back(Resting { id, volume });
        Ok(id)
    }
    fn trade(&mut self, side: u8, price: i32, volume: i64, bid: u64, ask: u64) -> Result<()> {
        self.emit(TickEvent {
            event_type: EVENT_TRADE,
            side,
            price_ticks: price,
            volume,
            bid_order_id: bid,
            ask_order_id: ask,
            ..Default::default()
        })
    }
    fn cancel(&mut self, side: u8, price: i32, volume: i64, id: u64) -> Result<()> {
        self.emit(TickEvent {
            event_type: EVENT_CANCEL,
            side,
            price_ticks: price,
            volume,
            order_id: id,
            ..Default::default()
        })
    }

    fn opening(&mut self) -> Result<()> {
        let start = self.profile.sessions[0].start_ms;
        let pre = self.profile.pre_open_start_ms.unwrap_or(start);
        // Keep the auction entirely before trading where the window allows.
        let clearing = pre + (i128::from(start - pre) * 2 / 3) as i64;
        for depth in 1..=MAX_LOB_DEPTH as i64 {
            for side in [SIDE_BID, SIDE_ASK] {
                self.time = pre
                    + (i128::from(clearing - pre) * i128::from(self.seq)
                        / (SEED_EVENTS + 2) as i128) as i64;
                let delta = depth * i64::from(self.profile.price_tick_step);
                let price =
                    self.offset_price(self.close, if side == SIDE_BID { -delta } else { delta });
                let volume = self.size(price, 0.15);
                self.rest(side, price, volume)?;
            }
        }
        if self.profile.pre_open_start_ms.is_some() {
            let qty = self.size(self.close, 0.5);
            self.time = pre.max(clearing - 45_000).max(self.time);
            let bid = self.add(SIDE_BID, self.close, qty)?;
            self.time = pre.max(clearing - 10_000).max(self.time);
            let ask = self.add(SIDE_ASK, self.close, qty)?;
            self.time = clearing;
            self.trade(SIDE_AUCTION, self.close, qty, bid, ask)?;
        }
        Ok(())
    }

    fn offset_price(&self, price: i32, delta: i64) -> i32 {
        (i64::from(price) + delta).clamp(self.lower.into(), self.upper.into()) as i32
    }

    fn size(&mut self, price: i32, big_prob: f64) -> i64 {
        let p = self.profile;
        let cost = p.notional(price, p.lot_size);
        let draw = self.rng.gen::<f64>();
        let small = p.small_order_threshold;
        let big = p.big_order_threshold;
        let amount = if draw < big_prob {
            big * self.rng.gen_range(1.175..3.75)
        } else if draw < 0.76 {
            small * self.rng.gen_range(0.05..0.975)
        } else {
            small + (big - small).max(0.) * self.rng.gen_range(0.0..0.94)
        };
        ((amount / cost) as i64).clamp(1, self.max_lots) * p.lot_size
    }

    fn passive(&mut self) -> Result<()> {
        let side = if self.bids.is_empty() {
            SIDE_BID
        } else if self.asks.is_empty() {
            SIDE_ASK
        } else if self.rng.gen::<f64>() < 0.5 {
            SIDE_BID
        } else {
            SIDE_ASK
        };
        let step = i64::from(self.profile.price_tick_step);
        let bid = self
            .best(SIDE_BID)
            .unwrap_or_else(|| self.offset_price(self.best(SIDE_ASK).unwrap_or(self.close), -step));
        let ask = self
            .best(SIDE_ASK)
            .unwrap_or_else(|| self.offset_price(bid, step));
        let gap = i64::from(ask - bid) / step;
        let offset = if gap > 1 && self.rng.gen_bool(0.55) {
            -(gap / 2)
        } else if self.rng.gen_bool(0.36) {
            0
        } else {
            self.rng.gen_range(1..=5)
        };
        let price = if side == SIDE_BID {
            self.offset_price(bid, -offset * step)
        } else {
            self.offset_price(ask, offset * step)
        };
        let qty = self.size(price, 0.125);
        let id = self.rest(side, price, qty)?;
        if self.rng.gen_bool(0.43) {
            let time = self.time.saturating_add(self.rng.gen_range(50..=30_000));
            if time < self.session_end {
                self.expiries.push(Reverse(Expiry {
                    time,
                    id,
                    side,
                    price,
                }));
            }
        }
        Ok(())
    }

    /// Emit at most one due cancellation. Already-filled orders just expire
    /// from the timer queue, without producing a phantom cancellation.
    fn expire(&mut self, until: i64) -> Result<bool> {
        while self.expiries.peek().is_some_and(|e| e.0.time <= until) {
            let Reverse(Expiry {
                time,
                id,
                side,
                price,
            }) = self.expiries.pop().unwrap();
            let levels = self.levels(side);
            let Some(queue) = levels.get_mut(&price) else {
                continue;
            };
            let Some(pos) = queue.iter().position(|o| o.id == id) else {
                continue;
            };
            let volume = queue.remove(pos).unwrap().volume;
            if queue.is_empty() {
                levels.remove(&price);
            }
            self.time = time;
            self.cancel(side, price, volume, id)?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Reserve space for a residual cancellation. If the event budget is
    /// tight, shrink the incoming order *before* publishing it.
    fn sweep(&mut self, remaining: usize) -> Result<()> {
        let buy = self.rng.gen::<f64>() < 0.5 + 0.017 * self.alpha;
        let (side, other, sign) = if buy {
            (SIDE_BID, SIDE_ASK, 1.0)
        } else {
            (SIDE_ASK, SIDE_BID, -1.0)
        };
        let best = self.best(other).unwrap();
        let depth = match self.rng.gen_range(0..100) {
            0..=64 => 1,
            65..=89 => 2,
            _ => 3,
        };
        let limit = if buy {
            self.asks.keys().take(depth).fold(None, |_, p| Some(p))
        } else {
            self.bids
                .keys()
                .rev()
                .take(depth)
                .fold(None, |_, p| Some(p))
        };
        let limit = *limit.unwrap();
        let mut qty = self.size(best, 0.105 + 0.012 * sign * self.alpha);
        if remaining < 32 {
            // Cap at the first resting order to guarantee room for both events.
            qty = qty.min(self.levels(other)[&best][0].volume);
        }
        let incoming = self.add(side, limit, qty)?;
        let mut available = remaining - 1;
        while qty > 0 && available > 1 {
            let Some(price) = self.best(other) else {
                break;
            };
            if (buy && price > limit) || (!buy && price < limit) {
                break;
            }
            let levels = self.levels(other);
            let queue = levels.get_mut(&price).unwrap();
            let front = queue.front_mut().unwrap();
            let id = front.id;
            let fill = qty.min(front.volume);
            qty -= fill;
            front.volume -= fill;
            if front.volume == 0 {
                queue.pop_front();
            }
            if queue.is_empty() {
                levels.remove(&price);
            }
            let (bid, ask) = if buy { (incoming, id) } else { (id, incoming) };
            self.trade(side, price, fill, bid, ask)?;
            available -= 1;
        }
        if qty > 0 {
            self.cancel(side, limit, qty, incoming)?;
        }
        Ok(())
    }

    fn run(&mut self, count: usize) -> Result<()> {
        self.opening()?;
        let opening = self.seq as usize;
        let sessions = &self.profile.sessions;
        let duration: i64 = sessions.iter().map(|s| s.end_ms - s.start_ms).sum();
        let mut elapsed = 0;
        for session in sessions {
            let length = session.end_ms - session.start_ms;
            elapsed += length;
            // Cumulative integer budgets avoid rounding drift and prevent a
            // multi-fill sweep from using up the next session's allowance.
            let end =
                opening + ((count - opening) as u128 * elapsed as u128 / duration as u128) as usize;
            let first = self.seq as usize;
            self.session_end = session.end_ms;
            self.expiries.clear();
            while (self.seq as usize) < end {
                let remaining = end - self.seq as usize;
                let offset = (self.seq as usize - first) as f64 + self.rng.gen::<f64>();
                let time = session.start_ms
                    + ((offset * length as f64 / (end - first) as f64) as i64).min(length - 1);
                if self.expire(time)? {
                    continue;
                }
                self.time = time;
                if remaining >= 3
                    && !self.bids.is_empty()
                    && !self.asks.is_empty()
                    && self.rng.gen_bool(0.375)
                {
                    self.sweep(remaining)?;
                } else {
                    self.passive()?;
                }
            }
        }
        Ok(())
    }
}

fn simulate(
    writer: &mut EventWriter,
    s: &SymbolMeta,
    seed: u64,
    day: u64,
    count: usize,
    profile: &MarketProfile,
) -> Result<(u32, f64)> {
    let mut rng = stream(seed, day, s.symbol_id);
    let (alpha, noise) = normals(&mut rng);
    let close = s.prev_close_ticks;
    let step = profile.price_tick_step;
    let max_steps = i32::MAX / step;
    let (lower, upper) = if let Some(pct) = profile.price_limit_pct {
        let units = f64::from(close / step);
        let limit = |factor: f64| ((units * factor).round() as i32).clamp(1, max_steps) * step;
        (limit(1. - pct), limit(1. + pct))
    } else {
        (step, max_steps * step)
    };
    let mut market = Market {
        writer,
        rng,
        alpha,
        id: s.symbol_id,
        seq: 0,
        profile,
        session_end: 0,
        max_lots: (i64::MAX / profile.lot_size / count as i64).max(1),
        time: 0,
        close,
        lower,
        upper,
        bids: Levels::new(),
        asks: Levels::new(),
        expiries: BinaryHeap::new(),
    };
    market.run(count)?;
    Ok((s.symbol_id, 0.004 * alpha + 0.025 * noise))
}

fn check_destination(raw: &Path, overwrite: bool) -> Result<Vec<std::ffi::OsString>> {
    let mut keep = Vec::new();
    if raw.is_symlink() {
        return Err(Error::Invalid(format!(
            "Refusing symlink {}",
            raw.display()
        )));
    }
    if raw.try_exists()? {
        for entry in fs::read_dir(raw)? {
            let entry = entry?;
            let name = entry.file_name();
            let bytes = name.as_encoded_bytes();
            if bytes.starts_with(b"shard=") && bytes.ends_with(b".parquet") {
                if !overwrite || !entry.file_type()?.is_file() {
                    return Err(Error::Invalid(format!(
                        "Existing shard {} (set overwrite=True to replace shard files)",
                        entry.path().display()
                    )));
                }
            } else {
                keep.push(name);
            }
        }
    }
    Ok(keep)
}

// Keep metadata visible during replacement. Each successful operation records
// the rename that would undo it, until the new shard directory is in place.
fn publish(
    staging: io::StagingDir,
    raw: &Path,
    keep: Vec<std::ffi::OsString>,
    metadata: &[&Path],
) -> Result<()> {
    let new = staging.0.join("new");
    let old = staging.0.join("old");
    let mut undo = Vec::new();
    let commit = (|| -> Result<()> {
        for (i, &dest) in metadata.iter().enumerate() {
            let src = staging.0.join(dest.file_name().unwrap());
            let restore = if dest.try_exists()? {
                let backup = staging.0.join(format!("backup-{i}"));
                if fs::hard_link(dest, &backup).is_err() {
                    fs::copy(dest, &backup)?;
                }
                (backup, dest.to_owned())
            } else {
                (dest.to_owned(), src.clone())
            };
            fs::rename(src, dest)?;
            undo.push(restore);
        }
        if raw.try_exists()? {
            fs::rename(raw, &old)?;
            undo.push((old.clone(), raw.to_owned()));
            for name in keep {
                let (from, to) = (old.join(&name), new.join(name));
                fs::rename(&from, &to)?;
                undo.push((to, from));
            }
        }
        fs::rename(new, raw)?;
        Ok(())
    })();
    if let Err(err) = commit {
        for (from, to) in undo.into_iter().rev() {
            if let Err(rollback) = fs::rename(from, to) {
                let path = staging.0.clone();
                std::mem::forget(staging);
                return Err(Error::Invalid(format!(
                    "Publish failed ({err}), rollback failed ({rollback}), backups retained at {}",
                    path.display()
                )));
            }
        }
        return Err(err);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn generate_synthetic_day(
    output_dir: &Path,
    date: &str,
    num_symbols: usize,
    events_per_symbol: usize,
    num_shards: usize,
    seed: u64,
    num_threads: Option<usize>,
    overwrite: bool,
    market: &MarketProfile,
) -> Result<SyntheticDay> {
    market.validate()?;
    let started = Instant::now();
    if date.len() != 10
        || !date.bytes().enumerate().all(|(i, b)| {
            if i == 4 || i == 7 {
                b == b'-'
            } else {
                b.is_ascii_digit()
            }
        })
    {
        return Err(Error::Invalid(
            "Expected a date in YYYY-MM-DD format".into(),
        ));
    }
    let min_events = SEED_EVENTS
        + if market.pre_open_start_ms.is_some() {
            3
        } else {
            0
        };
    if !(1..=800_000).contains(&num_symbols)
        || num_shards == 0
        || events_per_symbol < min_events
        || events_per_symbol > i64::MAX as usize
        || num_symbols.checked_mul(events_per_symbol).is_none()
    {
        return Err(Error::Invalid(
            format!("Expected 1..800000 symbols, positive shards and at least {min_events} events per symbol within integer limits"),
        ));
    }
    let raw_root = output_dir.join("raw");
    let raw = raw_root.join(format!("date={date}"));
    check_destination(&raw, overwrite)?;
    let pool = thread_pool(num_threads)?;
    let staging = io::StagingDir::create(&raw_root, &format!("staging-date={date}"))?;
    let new = staging.0.join("new");
    let day = date.bytes().fold(0xcbf29ce484222325u64, |v, b| {
        (v ^ b as u64).wrapping_mul(0x100000001b3)
    });
    let mut symbols: Vec<_> = (0..num_symbols).map(|i| symbol(i, seed, market)).collect();
    symbols.sort_unstable_by_key(|s| s.symbol_id);
    let shard_paths: Vec<_> = (0..num_shards)
        .map(|i| raw.join(format!("shard={i:04}.parquet")))
        .collect();
    let mut groups = vec![Vec::new(); num_shards];
    for s in &symbols {
        groups[s.symbol_id as usize % num_shards].push(s);
    }
    let results = pool.install(|| {
        shard_paths
            .par_iter()
            .zip(groups.par_iter())
            .map(|(path, group)| {
                let path = new.join(path.file_name().unwrap());
                let mut writer = EventWriter::create(&path)?;
                let mut returns = Vec::with_capacity(group.len());
                for s in group {
                    returns.push(simulate(
                        &mut writer,
                        s,
                        seed,
                        day,
                        events_per_symbol,
                        market,
                    )?);
                }
                writer.close()?;
                Ok((returns, fs::metadata(path)?.len()))
            })
            .collect::<Result<Vec<_>>>()
    })?;
    let mut returns = Vec::with_capacity(num_symbols);
    let mut raw_bytes = 0;
    for (mut daily, size) in results {
        returns.append(&mut daily);
        raw_bytes += size;
    }
    returns.sort_unstable_by_key(|r| r.0);
    let meta = output_dir.join("meta");
    let symbols_path = meta.join(format!("symbols_date={date}.parquet"));
    let shared = meta.join("symbols.parquet");
    let forward_returns_path = meta.join(format!("forward_returns_date={date}.parquet"));
    let staged_symbols = staging.0.join(symbols_path.file_name().unwrap());
    io::write_symbols(&staged_symbols, &symbols)?;
    io::write_forward_returns(
        &staging.0.join(forward_returns_path.file_name().unwrap()),
        date,
        &returns,
    )?;

    // Serialize the short publication window, including the universe check.
    #[cfg(unix)]
    let _lock = {
        let dir = fs::File::open(&raw_root)?;
        dir.lock()?;
        dir
    };
    let keep = check_destination(&raw, overwrite)?;
    fs::create_dir_all(&meta)?;
    let mut metadata = vec![symbols_path.as_path(), forward_returns_path.as_path()];
    if overwrite || !shared.try_exists()? || io::same_universe(&shared, &symbols)? {
        fs::copy(&staged_symbols, staging.0.join("symbols.parquet"))?;
        metadata.push(&shared);
    }
    publish(staging, &raw, keep, &metadata)?;
    let total_events = num_symbols as u64 * events_per_symbol as u64;
    let elapsed_sec = started.elapsed().as_secs_f64();
    Ok(SyntheticDay {
        date: date.to_owned(),
        num_symbols,
        total_events,
        num_shards,
        elapsed_sec,
        events_per_sec: total_events as f64 / elapsed_sec,
        raw_bytes,
        shard_paths,
        symbols_path,
        forward_returns_path,
    })
}
