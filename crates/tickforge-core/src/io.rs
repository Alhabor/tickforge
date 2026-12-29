//! Record batches are the unit of I/O. No row conversion to dynamically typed
//! values and no per-event allocation in the reader.
use crate::{
    factors::{BarBucket, DailyFactorRow, FactorConfig, SymbolAccumulator},
    market::MarketProfile,
    schema::*,
    Error, Result,
};
use arrow::{array::*, datatypes::SchemaRef, record_batch::RecordBatch};
use parquet::{
    arrow::{
        arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder},
        ArrowWriter,
    },
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
    format::KeyValue,
};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fs::{self, File},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub const BATCH_SIZE: usize = 65_536;

#[derive(Default)]
pub struct ReadStats {
    pub events: u64,
    pub io: Duration,
    pub compute: Duration,
}

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    let arr = batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .ok_or_else(|| Error::Invalid(format!("Missing or mistyped l2_events column '{name}'")))?;
    if arr.null_count() != 0 {
        return Err(Error::Invalid(format!(
            "Null values in l2_events column '{name}'"
        )));
    }
    Ok(arr)
}

#[inline]
fn validate_event(e: &TickEvent, day_ms: i64) -> Result<()> {
    let valid = (0..day_ms).contains(&e.timestamp_ms)
        && matches!(e.side, SIDE_AUCTION | SIDE_BID | SIDE_ASK)
        && match e.event_type {
            EVENT_ADD | EVENT_CANCEL => {
                e.order_id != 0
                    && e.bid_order_id == 0
                    && e.ask_order_id == 0
                    && if e.event_type == EVENT_CANCEL {
                        e.volume >= 0 && e.price_ticks >= 0
                    } else {
                        e.side != SIDE_AUCTION
                            && e.volume > 0
                            && match e.order_type {
                                ORDER_LIMIT => e.price_ticks > 0,
                                ORDER_MARKET => e.price_ticks >= 0,
                                _ => false,
                            }
                    }
            }
            EVENT_TRADE => e.price_ticks > 0 && e.volume > 0 && e.order_id == 0,
            _ => false,
        };
    if !valid {
        return Err(Error::Invalid(format!("Invalid l2_events row: {e:?}")));
    }
    Ok(())
}

/// Return Ok(false) from the visitor to stop after the target symbol.
pub fn visit_events(
    path: &Path,
    day_ms: i64,
    mut visit: impl FnMut(&TickEvent) -> Result<bool>,
) -> Result<ReadStats> {
    let started = Instant::now();
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?
        .with_batch_size(BATCH_SIZE)
        .build()?;
    let mut stats = ReadStats::default();
    let mut previous = None;
    for batch in reader {
        let b = batch?;
        let symbol = column::<UInt32Array>(&b, "symbol_id")?.values();
        let seq = column::<UInt64Array>(&b, "biz_seq")?.values();
        let ts = column::<Int64Array>(&b, "timestamp_ms")?.values();
        let event = column::<UInt8Array>(&b, "event_type")?.values();
        let side = column::<UInt8Array>(&b, "side")?.values();
        let kind = column::<UInt8Array>(&b, "order_type")?.values();
        let price = column::<Int32Array>(&b, "price_ticks")?.values();
        let vol = column::<Int64Array>(&b, "volume")?.values();
        let order = column::<UInt64Array>(&b, "order_id")?.values();
        let bid = column::<UInt64Array>(&b, "bid_order_id")?.values();
        let ask = column::<UInt64Array>(&b, "ask_order_id")?.values();
        let compute = Instant::now();
        let mut stop = false;
        for i in 0..b.num_rows() {
            let key = (symbol[i], seq[i]);
            if previous.is_some_and(|p| key <= p) {
                return Err(Error::Invalid(format!(
                    "{}: non-increasing (symbol_id,biz_seq) at {key:?}",
                    path.display()
                )));
            }
            previous = Some(key);
            stats.events += 1;
            let e = TickEvent {
                symbol_id: key.0,
                biz_seq: key.1,
                timestamp_ms: ts[i],
                event_type: event[i],
                side: side[i],
                order_type: kind[i],
                price_ticks: price[i],
                volume: vol[i],
                order_id: order[i],
                bid_order_id: bid[i],
                ask_order_id: ask[i],
            };
            validate_event(&e, day_ms)?;
            if !visit(&e)? {
                stop = true;
                break;
            }
        }
        stats.compute += compute.elapsed();
        if stop {
            break;
        }
    }
    stats.io = started.elapsed().saturating_sub(stats.compute);
    Ok(stats)
}

pub fn accumulate_shard(
    path: &Path,
    config: FactorConfig,
    atomic_output: Option<(&Path, &str)>,
) -> Result<(Vec<DailyFactorRow>, ReadStats)> {
    let mut atomic = atomic_output
        .map(|(path, date)| AtomicWriter::create(path, date, config.market))
        .transpose()?;
    let mut rows = Vec::new();
    let mut finish = |acc: &mut SymbolAccumulator| -> Result<()> {
        let row = acc.finalize();
        if let (Some(writer), Some(bars)) = (&mut atomic, row.bars) {
            for (idx, bar) in bars.iter().filter(|(_, b)| b.active()) {
                writer.push(row.daily.symbol_id, idx, *bar)?;
            }
        }
        rows.push(row.daily);
        Ok(())
    };
    let mut current = None;
    let mut stats = visit_events(path, config.market.day_ms, |event| {
        let acc = current.get_or_insert_with(|| SymbolAccumulator::new(event.symbol_id, config));
        if acc.symbol_id != event.symbol_id {
            finish(acc)?;
            acc.reset(event.symbol_id);
        }
        acc.push(event)?;
        Ok(true)
    })?;
    let start = Instant::now();
    if let Some(acc) = &mut current {
        finish(acc)?;
    }
    stats.compute += start.elapsed();
    if let Some(writer) = atomic {
        let start = Instant::now();
        writer.close()?;
        stats.io += start.elapsed();
    }
    Ok((rows, stats))
}

/// Private working directory on the destination filesystem. Only remove a
/// directory we successfully created, including on early returns.
pub(crate) struct StagingDir(pub PathBuf);

impl StagingDir {
    pub fn create(parent: &Path, prefix: &str) -> Result<Self> {
        fs::create_dir_all(parent)?;
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = parent.join(format!(".{prefix}-{}-{nanos}", std::process::id()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for StagingDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn writer(path: &Path, schema: SchemaRef, raw: bool) -> Result<ArrowWriter<File>> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(1)?))
        .set_dictionary_enabled(!raw)
        .set_max_row_group_size(BATCH_SIZE * 2)
        .build();
    Ok(ArrowWriter::try_new(
        File::create(path)?,
        schema,
        Some(props),
    )?)
}

// Monomorphized, contiguous Arrow arrays built one column at a time.
macro_rules! columns {
    ($rows:expr, $r:ident => $($ty:ident: $value:expr),+ $(,)?) => {
        vec![$(Arc::new($ty::from_iter_values($rows.iter().map(|$r| $value))) as ArrayRef),+]
    }
}
fn dates(date: &str, len: usize) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
        date, len,
    )))
}

pub struct EventWriter {
    inner: ArrowWriter<File>,
    schema: SchemaRef,
    events: Vec<TickEvent>,
}

impl EventWriter {
    pub fn create(path: &Path) -> Result<Self> {
        let schema = l2_events_schema();
        let mut inner = writer(path, schema.clone(), true)?;
        inner.append_key_value_metadata(KeyValue::new(
            "tickforge.schema".into(),
            L2_EVENTS_SCHEMA_VERSION.to_owned(),
        ));
        Ok(Self {
            inner,
            schema,
            events: Vec::with_capacity(BATCH_SIZE),
        })
    }
    #[inline]
    pub fn push(&mut self, e: TickEvent) -> Result<()> {
        self.events.push(e);
        if self.events.len() == BATCH_SIZE {
            self.flush()?;
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        if self.events.is_empty() {
            return Ok(());
        }
        let cols = columns!(self.events,e =>
            UInt32Array:e.symbol_id, UInt64Array:e.biz_seq, Int64Array:e.timestamp_ms,
            UInt8Array:e.event_type, UInt8Array:e.side, UInt8Array:e.order_type,
            Int32Array:e.price_ticks, Int64Array:e.volume, UInt64Array:e.order_id,
            UInt64Array:e.bid_order_id, UInt64Array:e.ask_order_id);
        self.inner
            .write(&RecordBatch::try_new(self.schema.clone(), cols)?)?;
        self.events.clear();
        Ok(())
    }
    pub fn close(mut self) -> Result<()> {
        self.flush()?;
        self.inner.close()?;
        Ok(())
    }
}

pub(crate) fn same_universe(path: &Path, symbols: &[SymbolMeta]) -> Result<bool> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?
        .with_batch_size(BATCH_SIZE)
        .build()?;
    let mut ids = Vec::with_capacity(symbols.len());
    for batch in reader {
        let batch = batch?;
        if ids.len() + batch.num_rows() > symbols.len() {
            return Ok(false);
        }
        ids.extend_from_slice(column::<UInt32Array>(&batch, "symbol_id")?.values());
    }
    ids.sort_unstable();
    Ok(ids.into_iter().eq(symbols.iter().map(|s| s.symbol_id)))
}

pub fn write_symbols(path: &Path, symbols: &[SymbolMeta]) -> Result<()> {
    let schema = symbols_schema();
    let mut out = writer(path, schema.clone(), false)?;
    let cols = columns!(symbols,s =>
        UInt32Array:s.symbol_id, StringArray:s.symbol.as_str(), StringArray:s.exchange.as_str(),
        StringArray:s.sector.as_str(), Int32Array:s.prev_close_ticks, Float64Array:s.mkt_cap);
    out.write(&RecordBatch::try_new(schema, cols)?)?;
    out.close()?;
    Ok(())
}

pub fn write_forward_returns(path: &Path, date: &str, returns: &[(u32, f64)]) -> Result<()> {
    let schema = forward_returns_schema();
    let mut out = writer(path, schema.clone(), false)?;
    let mut cols = vec![dates(date, returns.len())];
    cols.extend(columns!(returns,r => UInt32Array:r.0, Float64Array:r.1));
    out.write(&RecordBatch::try_new(schema, cols)?)?;
    out.close()?;
    Ok(())
}

/// Daily rows are globally sorted by the engine.
pub fn write_daily(
    path: &Path,
    date: &str,
    rows: &[DailyFactorRow],
    config: FactorConfig,
) -> Result<()> {
    let schema = stage1_daily_schema(config.mask);
    let mut out = writer(path, schema.clone(), false)?;
    // Keep selection and thresholds with the file for reproducible reads.
    let metadata = serde_json::json!({
        "engine_version": STAGE1_ENGINE_VERSION,
        "schema_version": STAGE1_DAILY_SCHEMA_VERSION,
        "market": config.market,
        "factors": config.mask.names(),
        "big_order_threshold": config.big_order_threshold,
        "small_order_threshold": config.small_order_threshold,
    });
    out.append_key_value_metadata(KeyValue::new(
        "tickforge.stage1".into(),
        metadata.to_string(),
    ));
    for chunk in rows.chunks(BATCH_SIZE) {
        let mut cols = vec![dates(date, chunk.len())];
        cols.extend(columns!(chunk,r =>
            UInt32Array:r.symbol_id, UInt64Array:r.n_events,
            UInt64Array:r.trade.n_trades, UInt64Array:r.n_orders, UInt64Array:r.n_cancels,
            Float64Array:r.trade.open,Float64Array:r.trade.high,Float64Array:r.trade.low,
            Float64Array:r.trade.close, Int64Array:r.trade.volume,
            Float64Array:r.trade.amount, Float64Array:r.vwap));
        for i in config.mask.indices() {
            cols.push(Arc::new(Float64Array::from_iter_values(
                chunk.iter().map(|r| r.values[i]),
            )));
        }
        out.write(&RecordBatch::try_new(schema.clone(), cols)?)?;
    }
    out.close()?;
    Ok(())
}

fn atomic_batch(
    date: &str,
    rows: &[(u32, u32, BarBucket)],
    schema: SchemaRef,
) -> Result<RecordBatch> {
    let mut cols = vec![dates(date, rows.len())];
    cols.extend(columns!(rows,r =>
        UInt32Array:r.0, UInt32Array:r.1, Float64Array:r.2.trade.open, Float64Array:r.2.trade.high,
        Float64Array:r.2.trade.low, Float64Array:r.2.trade.close, Int64Array:r.2.trade.volume,
        Float64Array:r.2.trade.amount, Float64Array:r.2.trade.active_buy_amt,
        Float64Array:r.2.trade.active_sell_amt, Float64Array:r.2.trade.big_buy_amt,
        Float64Array:r.2.trade.big_sell_amt, UInt32Array:r.2.trade.n_trades as u32,
        UInt32Array:r.2.n_orders, UInt32Array:r.2.n_cancels, Int64Array:r.2.cancel_vol,
        Int64Array:r.2.add_vol, Float64Array:r.2.end_bid1, Float64Array:r.2.end_ask1,
        Int64Array:r.2.end_bid1_vol, Int64Array:r.2.end_ask1_vol, Float64Array:r.2.bucket_ofi_l1,
        Float64Array:r.2.avg_spread_bps()));
    Ok(RecordBatch::try_new(schema, cols)?)
}

fn atomic_writer(path: &Path, market: &MarketProfile) -> Result<ArrowWriter<File>> {
    let mut out = writer(path, atomic_bars_schema(), false)?;
    out.append_key_value_metadata(KeyValue::new(
        "tickforge.schema".into(),
        ATOMIC_BARS_SCHEMA_VERSION.to_owned(),
    ));
    out.append_key_value_metadata(KeyValue::new("tickforge.market".into(), market.to_json()?));
    Ok(out)
}

struct AtomicWriter<'a> {
    inner: ArrowWriter<File>,
    date: &'a str,
    batch: Vec<(u32, u32, BarBucket)>,
}

impl<'a> AtomicWriter<'a> {
    fn create(path: &Path, date: &'a str, market: &MarketProfile) -> Result<Self> {
        Ok(Self {
            inner: atomic_writer(path, market)?,
            date,
            batch: Vec::new(),
        })
    }

    fn push(&mut self, id: u32, idx: u32, bucket: BarBucket) -> Result<()> {
        self.batch.push((id, idx, bucket));
        if self.batch.len() == BATCH_SIZE {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if !self.batch.is_empty() {
            self.inner
                .write(&atomic_batch(self.date, &self.batch, atomic_bars_schema())?)?;
            self.inner.flush()?;
            self.batch.clear();
        }
        Ok(())
    }

    fn close(mut self) -> Result<()> {
        self.flush()?;
        self.inner.close()?;
        Ok(())
    }
}

struct AtomicCursor {
    reader: ParquetRecordBatchReader,
    batch: RecordBatch,
    offset: usize,
}

impl AtomicCursor {
    fn next_symbol(&mut self) -> Result<Option<u32>> {
        if self.offset == self.batch.num_rows() {
            let Some(batch) = self.reader.next() else {
                return Ok(None);
            };
            self.batch = batch?;
            self.offset = 0;
        }
        Ok(Some(self.symbols()[self.offset]))
    }

    fn symbols(&self) -> &[u32] {
        self.batch
            .column(1)
            .as_primitive::<arrow::datatypes::UInt32Type>()
            .values()
    }
}

fn merge_group(
    inputs: impl Iterator<Item = PathBuf>,
    output: &Path,
    market: &MarketProfile,
) -> Result<()> {
    let schema = atomic_bars_schema();
    let mut out = atomic_writer(output, market)?;
    let mut cursors = Vec::new();
    let mut heap = BinaryHeap::new();
    for path in inputs {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?
            .with_batch_size(4096)
            .build()?;
        let mut cursor = AtomicCursor {
            reader,
            batch: RecordBatch::new_empty(schema.clone()),
            offset: 0,
        };
        if let Some(id) = cursor.next_symbol()? {
            heap.push(Reverse((id, cursors.len())));
            cursors.push(cursor);
        }
    }
    // A symbol occurs in only one shard. Its bars are already sorted, so
    // each contiguous range can be passed to Arrow as a zero-copy slice.
    while let Some(Reverse((id, index))) = heap.pop() {
        let cursor = &mut cursors[index];
        let len = cursor.symbols()[cursor.offset..].partition_point(|&s| s == id);
        out.write(&cursor.batch.slice(cursor.offset, len))?;
        cursor.offset += len;
        if let Some(next) = cursor.next_symbol()? {
            heap.push(Reverse((next, index)));
        }
    }
    out.close()?;
    Ok(())
}

pub(crate) fn atomic_part(dir: &Path, pass: usize, index: usize) -> PathBuf {
    dir.join(format!("{pass}-{index}.parquet"))
}

/// Bound simultaneous readers even when shards greatly outnumber workers.
pub(crate) fn merge_atomic(
    dir: &Path,
    mut count: usize,
    threads: usize,
    path: &Path,
    market: &MarketProfile,
) -> Result<()> {
    let fan_in = threads.clamp(2, 16);
    let mut pass = 0;
    while count > 1 {
        for (index, start) in (0..count).step_by(fan_in).enumerate() {
            let inputs = (start..(start + fan_in).min(count)).map(|i| atomic_part(dir, pass, i));
            let output = atomic_part(dir, pass + 1, index);
            if inputs.len() == 1 {
                fs::rename(atomic_part(dir, pass, start), output)?;
            } else {
                merge_group(inputs.clone(), &output, market)?;
                for input in inputs {
                    fs::remove_file(input)?;
                }
            }
        }
        count = count.div_ceil(fan_in);
        pass += 1;
    }
    fs::rename(atomic_part(dir, pass, 0), path)?;
    Ok(())
}
