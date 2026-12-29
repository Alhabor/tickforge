//! Deterministic price/time-priority simulation. Symbols have independent
//! random streams, so scheduling and shard count cannot change a tape.
use crate::{
    engine::thread_pool,
    io::{self, EventWriter},
    schema::*,
    session::*,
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

const FEN: i32 = 100;
const OPEN_EVENTS: usize = 13;
const INDUSTRIES: [&str; 8] = [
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

fn symbol(index: usize, seed: u64) -> SymbolMeta {
    let (id, exchange) = if index.is_multiple_of(2) {
        ((index / 2 + 1) as u32, "SZ")
    } else {
        (600_000 + (index / 2) as u32, "SH")
    };
    let mut rng = stream(seed, 0, id);
    let (price, cap) = normals(&mut rng);
    SymbolMeta {
        symbol_id: id,
        symbol: format!("{id:06}.{exchange}"),
        exchange: exchange.into(),
        industry: INDUSTRIES[rng.gen_range(0..8)].into(),
        prev_close_ticks: (1650.0 * (0.68 * price).exp())
            .round()
            .clamp(350.0, 28000.0) as i32
            * FEN,
        mkt_cap_yi: (190.0 * (1.12 * cap).exp()).clamp(20.0, 5000.0),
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
        for depth in 1..=5 {
            for side in [SIDE_BID, SIDE_ASK] {
                self.time =
                    CALL_OPEN_START + (self.seq as i64) * 50_000 + self.rng.gen_range(0..35_000);
                let price = self.close
                    + if side == SIDE_BID {
                        -depth * FEN
                    } else {
                        depth * FEN
                    };
                let volume = self.rng.gen_range(25..=180) * 100;
                self.rest(side, price, volume)?;
            }
        }
        // The two auction orders exactly offset each other at the clearing price.
        self.time = CALL_MATCH - 45_000;
        let qty = self.rng.gen_range(50..=800) * 100;
        let bid = self.add(SIDE_BID, self.close, qty)?;
        self.time = CALL_MATCH - 10_000;
        let ask = self.add(SIDE_ASK, self.close, qty)?;
        self.time = CALL_MATCH;
        self.trade(SIDE_AUCTION, self.close, qty, bid, ask)
    }

    fn size(&mut self, price: i32, big_prob: f64) -> i64 {
        let draw = self.rng.gen::<f64>();
        let amount = if draw < big_prob {
            self.rng.gen_range(235_000..750_000)
        } else if draw < 0.76 {
            self.rng.gen_range(2_000..39_000)
        } else {
            self.rng.gen_range(40_000..190_000)
        };
        // One board lot costs price_ticks / 100 RMB.
        (amount * 100_i64 / price as i64).max(1) * 100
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
        let bid = self
            .best(SIDE_BID)
            .unwrap_or_else(|| self.best(SIDE_ASK).unwrap_or(self.close) - FEN);
        let ask = self.best(SIDE_ASK).unwrap_or(bid + FEN);
        let gap = (ask - bid) / FEN;
        let offset = if gap > 1 && self.rng.gen_bool(0.55) {
            -(gap / 2)
        } else if self.rng.gen_bool(0.36) {
            0
        } else {
            self.rng.gen_range(1..=5)
        };
        let price = if side == SIDE_BID {
            bid - offset * FEN
        } else {
            ask + offset * FEN
        };
        let price = price.clamp(self.lower, self.upper);
        let qty = self.size(price, 0.125);
        let id = self.rest(side, price, qty)?;
        if self.rng.gen_bool(0.43) {
            let time = self.time + self.rng.gen_range(50..=30_000);
            if is_continuous(time) {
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
        let duration = (AM_END - AM_START + PM_END - PM_START) as f64;
        let step = duration / (count - OPEN_EVENTS).max(1) as f64;
        while (self.seq as usize) < count {
            let remaining = count - self.seq as usize;
            let offset = ((self.seq as usize - OPEN_EVENTS) as f64 + self.rng.gen::<f64>()) * step;
            let time = if (offset as i64) < AM_END - AM_START {
                AM_START + offset as i64
            } else {
                PM_START + offset as i64 - (AM_END - AM_START)
            };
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
        Ok(())
    }
}

fn simulate(
    writer: &mut EventWriter,
    s: &SymbolMeta,
    seed: u64,
    day: u64,
    count: usize,
) -> Result<(u32, f64)> {
    let mut rng = stream(seed, day, s.symbol_id);
    let (alpha, noise) = normals(&mut rng);
    let close = s.prev_close_ticks;
    let limit = |percent| ((close / FEN * percent + 50) / 100) * FEN;
    let mut market = Market {
        writer,
        rng,
        alpha,
        id: s.symbol_id,
        seq: 0,
        time: CALL_OPEN_START,
        close,
        lower: limit(90),
        upper: limit(110),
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
                fs::hard_link(dest, &backup)?;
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
) -> Result<SyntheticDay> {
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
    if !(1..=800_000).contains(&num_symbols) || num_shards == 0 || events_per_symbol < OPEN_EVENTS {
        return Err(Error::Invalid(
            "Expected 1..800000 symbols, positive shards and at least 13 events per symbol".into(),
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
    let mut symbols: Vec<_> = (0..num_symbols).map(|i| symbol(i, seed)).collect();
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
                    returns.push(simulate(&mut writer, s, seed, day, events_per_symbol)?);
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
