//! Python conversion lives here. The Rust workers never hold Python objects.
use pyo3::{
    exceptions::{PyIOError, PyRuntimeError, PyValueError},
    prelude::*,
    types::{PyDict, PyList},
};
use std::path::Path;
use tickforge_core::{
    engine::{self, Stage1Config},
    schema::{ALL_BUILTIN_FACTORS, FACTOR_META, STAGE1_ENGINE_VERSION, TICK_RMB},
    simulator, Error,
};

fn python_error(e: Error) -> PyErr {
    match e {
        Error::Invalid(message) => PyValueError::new_err(message),
        Error::Io(err) => PyIOError::new_err(err.to_string()),
        _ => PyRuntimeError::new_err(e.to_string()),
    }
}

#[pyfunction]
fn engine_info(py: Python<'_>) -> PyResult<Bound<'_, PyDict>> {
    let info = PyDict::new(py);
    info.set_item("stage1_engine_version", STAGE1_ENGINE_VERSION)?;
    info.set_item("version", env!("CARGO_PKG_VERSION"))?;
    info.set_item(
        "num_cpus",
        engine::cpu_count().min(rayon::max_num_threads()),
    )?;
    info.set_item("builtin_factors", ALL_BUILTIN_FACTORS.to_vec())?;
    let groups = PyDict::new(py);
    for group in ["trade_flow", "order_flow", "lob"] {
        groups.set_item(
            group,
            FACTOR_META
                .iter()
                .filter(|m| m.group == group)
                .map(|m| m.name)
                .collect::<Vec<_>>(),
        )?;
    }
    info.set_item("factor_groups", groups)?;
    Ok(info)
}

#[pyfunction]
fn list_builtin_factors(py: Python<'_>) -> PyResult<Bound<'_, PyList>> {
    let factors = PyList::empty(py);
    for meta in FACTOR_META {
        let d = PyDict::new(py);
        d.set_item("name", meta.name)?;
        d.set_item("group", meta.group)?;
        d.set_item("requires_lob", meta.requires_lob)?;
        d.set_item("description", meta.description)?;
        factors.append(d)?;
    }
    Ok(factors)
}

macro_rules! telemetry {
    ($py:expr,$t:ident, $($key:ident),+ $(,)?) => {{
        let d=PyDict::new($py);
        $(d.set_item(stringify!($key),$t.$key)?;)+
        d
    }}
}

#[pyfunction]
#[pyo3(signature=(output_dir,date,num_symbols=100,events_per_symbol=3000,num_shards=8,seed=42,num_threads=None,overwrite=false))]
#[allow(clippy::too_many_arguments)]
fn generate_synthetic_day(
    py: Python<'_>,
    output_dir: String,
    date: String,
    num_symbols: usize,
    events_per_symbol: usize,
    num_shards: usize,
    seed: u64,
    num_threads: Option<usize>,
    overwrite: bool,
) -> PyResult<Bound<'_, PyDict>> {
    let t = py
        .allow_threads(|| {
            simulator::generate_synthetic_day(
                Path::new(&output_dir),
                &date,
                num_symbols,
                events_per_symbol,
                num_shards,
                seed,
                num_threads,
                overwrite,
            )
        })
        .map_err(python_error)?;
    let result = telemetry!(
        py,
        t,
        date,
        num_symbols,
        total_events,
        num_shards,
        elapsed_sec,
        events_per_sec,
        raw_bytes
    );
    result.set_item(
        "shard_paths",
        t.shard_paths
            .iter()
            .map(|p| p.to_string_lossy())
            .collect::<Vec<_>>(),
    )?;
    result.set_item("symbols_path", t.symbols_path.to_string_lossy())?;
    result.set_item(
        "forward_returns_path",
        t.forward_returns_path.to_string_lossy(),
    )?;
    Ok(result)
}

#[pyfunction]
#[pyo3(signature=(shard_paths,date,daily_output_path,atomic_1m_output_path=None,selected_factors=None,
    big_order_threshold_rmb=200_000.0,small_order_threshold_rmb=40_000.0,num_threads=None,enable_lob=None))]
#[allow(clippy::too_many_arguments)]
fn run_stage1_day(
    py: Python<'_>,
    shard_paths: Vec<String>,
    date: String,
    daily_output_path: String,
    atomic_1m_output_path: Option<String>,
    selected_factors: Option<Vec<String>>,
    big_order_threshold_rmb: f64,
    small_order_threshold_rmb: f64,
    num_threads: Option<usize>,
    enable_lob: Option<bool>,
) -> PyResult<Bound<'_, PyDict>> {
    let config = Stage1Config {
        shard_paths: shard_paths.into_iter().map(Into::into).collect(),
        date,
        daily_output_path: daily_output_path.into(),
        atomic_1m_output_path: atomic_1m_output_path.map(Into::into),
        selected_factors,
        big_order_threshold_rmb,
        small_order_threshold_rmb,
        num_threads,
        enable_lob,
    };
    let t = py
        .allow_threads(|| engine::run_stage1_day(&config))
        .map_err(python_error)?;
    let result = telemetry!(
        py,
        t,
        date,
        num_symbols,
        total_events,
        num_factors,
        selected_factors,
        enable_lob,
        num_threads,
        elapsed_sec,
        io_sec,
        compute_sec,
        write_sec,
        events_per_sec
    );
    result.set_item("daily_output_path", t.daily_output_path.to_string_lossy())?;
    result.set_item(
        "atomic_1m_output_path",
        t.atomic_1m_output_path
            .as_ref()
            .map(|p| p.to_string_lossy()),
    )?;
    Ok(result)
}

#[pyfunction]
#[pyo3(signature=(shard_path,symbol_id,max_snapshots=500))]
fn replay_symbol_lob(
    py: Python<'_>,
    shard_path: String,
    symbol_id: u32,
    max_snapshots: usize,
) -> PyResult<Bound<'_, PyList>> {
    let snapshots = py
        .allow_threads(|| {
            engine::replay_symbol_lob(Path::new(&shard_path), symbol_id, max_snapshots)
        })
        .map_err(python_error)?;
    let output = PyList::empty(py);
    let levels = |values: [(i32, i64); 5]| {
        values
            .into_iter()
            .filter(|&(_, v)| v > 0)
            .map(|(p, v)| (p as f64 * TICK_RMB, v))
            .collect::<Vec<_>>()
    };
    for snap in snapshots {
        let row = PyDict::new(py);
        row.set_item("biz_seq", snap.biz_seq)?;
        row.set_item("timestamp_ms", snap.timestamp_ms)?;
        row.set_item("bids", levels(snap.book.bids))?;
        row.set_item("asks", levels(snap.book.asks))?;
        row.set_item("mid", snap.book.mid())?;
        row.set_item("spread_bps", snap.book.spread_bps())?;
        row.set_item("qi_l1", snap.book.qi_l1())?;
        output.append(row)?;
    }
    Ok(output)
}

#[pymodule]
fn _core(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(engine_info, module)?)?;
    module.add_function(wrap_pyfunction!(list_builtin_factors, module)?)?;
    module.add_function(wrap_pyfunction!(generate_synthetic_day, module)?)?;
    module.add_function(wrap_pyfunction!(run_stage1_day, module)?)?;
    module.add_function(wrap_pyfunction!(replay_symbol_lob, module)?)?;
    Ok(())
}
