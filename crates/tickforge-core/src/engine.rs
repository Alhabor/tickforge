use crate::{
    factors::FactorConfig,
    io,
    orderbook::{LimitOrderBook, LobSnapshot},
    schema::FactorMask,
    session::is_continuous,
    Error, Result,
};
use rayon::prelude::*;
use std::{
    fs,
    path::{Component, Path, PathBuf},
    time::Instant,
};

// Resolve existing symlinks without creating output parents during validation.
fn resolved_path(path: &Path) -> Result<PathBuf> {
    let mut components = path.components();
    let mut suffix = Vec::new();
    loop {
        let base = components.as_path();
        let base = if base.as_os_str().is_empty() {
            Path::new(".")
        } else {
            base
        };
        match fs::canonicalize(base) {
            Ok(mut resolved) => {
                for component in suffix.into_iter().rev() {
                    match component {
                        Component::ParentDir => {
                            resolved.pop();
                        }
                        Component::Normal(name) => resolved.push(name),
                        _ => {}
                    }
                }
                return Ok(resolved);
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound && !base.is_symlink() => {
                suffix.push(components.next_back().ok_or(err)?);
            }
            Err(err) => return Err(err.into()),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Stage1Config {
    pub shard_paths: Vec<PathBuf>,
    pub date: String,
    pub daily_output_path: PathBuf,
    pub atomic_1m_output_path: Option<PathBuf>,
    pub selected_factors: Option<Vec<String>>,
    pub big_order_threshold_rmb: f64,
    pub small_order_threshold_rmb: f64,
    pub num_threads: Option<usize>,
    pub enable_lob: Option<bool>,
}

impl Stage1Config {
    pub fn new(
        shard_paths: Vec<PathBuf>,
        date: impl Into<String>,
        daily_output_path: impl Into<PathBuf>,
    ) -> Self {
        Self {
            shard_paths,
            date: date.into(),
            daily_output_path: daily_output_path.into(),
            atomic_1m_output_path: None,
            selected_factors: None,
            big_order_threshold_rmb: 200_000.0,
            small_order_threshold_rmb: 40_000.0,
            num_threads: None,
            enable_lob: None,
        }
    }
    fn resolve(&self) -> Result<FactorConfig> {
        if self.shard_paths.is_empty() {
            return Err(Error::Invalid("No input shards provided".into()));
        }
        let daily = resolved_path(&self.daily_output_path)?;
        let minute = self
            .atomic_1m_output_path
            .as_deref()
            .map(resolved_path)
            .transpose()?;
        if minute.as_ref() == Some(&daily) {
            return Err(Error::Invalid(
                "Input and output paths must be distinct".into(),
            ));
        }
        for shard in &self.shard_paths {
            let shard = resolved_path(shard)?;
            if shard == daily || minute.as_ref() == Some(&shard) {
                return Err(Error::Invalid(
                    "Input and output paths must be distinct".into(),
                ));
            }
        }
        for v in [self.big_order_threshold_rmb, self.small_order_threshold_rmb] {
            if !v.is_finite() || v < 0.0 {
                return Err(Error::Invalid(
                    "Thresholds must be finite and non-negative".into(),
                ));
            }
        }
        let atomic = self.atomic_1m_output_path.is_some();
        let mask = match &self.selected_factors {
            Some(names) => FactorMask::from_names(names)?,
            None if self.enable_lob == Some(false) => FactorMask::NON_LOB,
            None => FactorMask::ALL,
        };
        let enable_lob = self
            .enable_lob
            .unwrap_or(mask.intersects(FactorMask::LOB) || atomic);
        if !enable_lob && mask.intersects(FactorMask::LOB) {
            return Err(Error::Invalid(
                "Selected LOB factors require enable_lob=True".into(),
            ));
        }
        Ok(FactorConfig {
            mask,
            enable_lob,
            atomic,
            big_order_threshold_rmb: self.big_order_threshold_rmb,
            small_order_threshold_rmb: self.small_order_threshold_rmb,
        })
    }
}

#[derive(Debug, serde::Serialize)]
pub struct Stage1Telemetry {
    pub date: String,
    pub num_symbols: usize,
    pub total_events: u64,
    pub num_factors: usize,
    pub selected_factors: Vec<&'static str>,
    pub enable_lob: bool,
    pub num_threads: usize,
    pub elapsed_sec: f64,
    pub io_sec: f64,
    pub compute_sec: f64,
    pub write_sec: f64,
    pub events_per_sec: f64,
    pub daily_output_path: PathBuf,
    pub atomic_1m_output_path: Option<PathBuf>,
}

pub fn cpu_count() -> usize {
    std::thread::available_parallelism().map_or(1, usize::from)
}

pub(crate) fn thread_pool(threads: Option<usize>) -> Result<rayon::ThreadPool> {
    let n = threads.unwrap_or_else(cpu_count);
    if n == 0 || n > rayon::max_num_threads() {
        return Err(Error::Invalid(format!("Invalid thread count {n}")));
    }
    Ok(rayon::ThreadPoolBuilder::new().num_threads(n).build()?)
}

pub fn run_stage1_day(config: &Stage1Config) -> Result<Stage1Telemetry> {
    let started = Instant::now();
    let factors = config.resolve()?;
    let pool = thread_pool(config.num_threads)?;
    let staging = config
        .atomic_1m_output_path
        .as_deref()
        .map(|path| io::StagingDir::create(path.parent().unwrap_or(Path::new(".")), "atomic-1m"))
        .transpose()?;
    let processing = Instant::now();
    let shards = pool.install(|| {
        config
            .shard_paths
            .par_iter()
            .enumerate()
            .map(|(i, path)| {
                let part = staging.as_ref().map(|dir| io::atomic_part(&dir.0, 0, i));
                io::accumulate_shard(
                    path,
                    factors,
                    part.as_deref().map(|p| (p, config.date.as_str())),
                )
            })
            .collect::<Result<Vec<_>>>()
    })?;
    let parallel_sec = processing.elapsed().as_secs_f64();
    let (mut io_work, mut compute_work, mut total_events) = (0.0, 0.0, 0);
    let mut rows = Vec::new();
    for (mut output, stats) in shards {
        total_events += stats.events;
        io_work += stats.io.as_secs_f64();
        compute_work += stats.compute.as_secs_f64();
        rows.append(&mut output);
    }
    rows.sort_unstable_by_key(|r| r.symbol_id);
    if let Some(pair) = rows.windows(2).find(|p| p[0].symbol_id == p[1].symbol_id) {
        return Err(Error::Invalid(format!(
            "Symbol {} occurs in multiple shards",
            pair[0].symbol_id
        )));
    }
    // Scale worker times to the shared parallel interval. Setup, reduction
    // and the global symbol sort are charged to compute.
    let io_sec = parallel_sec * io_work / (io_work + compute_work).max(f64::EPSILON);
    let compute_sec = started.elapsed().as_secs_f64() - io_sec;
    let writing = Instant::now();
    io::write_daily(&config.daily_output_path, &config.date, &rows, factors)?;
    if let (Some(path), Some(dir)) = (&config.atomic_1m_output_path, staging) {
        io::merge_atomic(
            &dir.0,
            config.shard_paths.len(),
            pool.current_num_threads(),
            path,
        )?;
    }
    let write_sec = writing.elapsed().as_secs_f64();
    let elapsed_sec = started.elapsed().as_secs_f64();
    let selected_factors = factors.mask.names();
    Ok(Stage1Telemetry {
        date: config.date.clone(),
        num_symbols: rows.len(),
        total_events,
        num_factors: selected_factors.len(),
        selected_factors,
        enable_lob: factors.enable_lob,
        num_threads: pool.current_num_threads(),
        elapsed_sec,
        io_sec,
        compute_sec,
        write_sec,
        events_per_sec: total_events as f64 / elapsed_sec,
        daily_output_path: config.daily_output_path.clone(),
        atomic_1m_output_path: config.atomic_1m_output_path.clone(),
    })
}

#[derive(Clone, Copy, Debug)]
pub struct ReplaySnapshot {
    pub biz_seq: u64,
    pub timestamp_ms: i64,
    pub book: LobSnapshot,
}

pub fn replay_symbol_lob(
    path: &Path,
    symbol_id: u32,
    max_snapshots: usize,
) -> Result<Vec<ReplaySnapshot>> {
    if max_snapshots == 0 {
        return Ok(Vec::new());
    }
    let total = visit_snapshots(path, symbol_id, |_, _| {})?;
    let count = total.min(max_snapshots);
    if count == 0 {
        return Ok(Vec::new());
    }
    let mut snapshots = Vec::with_capacity(count);
    let mut targets =
        (0..count).map(|i| (i as u128 * (total - 1) as u128 / (count - 1).max(1) as u128) as usize);
    let mut next = targets.next();
    visit_snapshots(path, symbol_id, |index, snap| {
        if Some(index) == next {
            snapshots.push(snap);
            next = targets.next();
        }
    })?;
    Ok(snapshots)
}

fn visit_snapshots(
    path: &Path,
    symbol_id: u32,
    mut visit: impl FnMut(usize, ReplaySnapshot),
) -> Result<usize> {
    let mut book = LimitOrderBook::new();
    let mut count = 0;
    io::visit_events(path, |e| {
        if e.symbol_id != symbol_id {
            return Ok(e.symbol_id < symbol_id);
        }
        let result = book.apply(e)?;
        if is_continuous(e.timestamp_ms) {
            if let Some(book) = result.snapshot {
                visit(
                    count,
                    ReplaySnapshot {
                        biz_seq: e.biz_seq,
                        timestamp_ms: e.timestamp_ms,
                        book,
                    },
                );
                count += 1;
            }
        }
        Ok(true)
    })?;
    Ok(count)
}
