"""Rich summaries and standalone HTML reports for TickForge runs."""

from __future__ import annotations

import json
import math
import platform
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from html import escape
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import TYPE_CHECKING, Any

import polars as pl
from rich.console import Console
from rich.table import Table
from rich.text import Text

if TYPE_CHECKING:
    from .benchmark import BenchmarkReport, EngineBenchRow
    from .market import MarketProfile
    from .parity import ParityReport


def _header(*markets: str | MarketProfile | dict[str, Any] | None) -> str:
    names = []
    for market in markets:
        if isinstance(market, dict):
            market = market.get("name")
        name = market if isinstance(market, str) else getattr(market, "name", None)
        if name and name not in names:
            names.append(name)
    return " · ".join(["TICKFORGE / LEVEL 2", *names])


def _value(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:.6g}"
    if isinstance(value, (dict, tuple, list)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return str(value)


def _status(passed: bool) -> str:
    return "PASS" if passed else "FAIL"


def _parity_rows(report: ParityReport) -> Iterable[list[str]]:
    for r in report.results:
        yield [
            r.factor,
            r.group,
            str(r.n_compared),
            str(r.rust_nan_count),
            str(r.pandas_nan_count),
            _status(r.nan_match),
            f"{r.max_abs_err:.3e}",
            f"{r.max_rel_err:.3e}",
            _status(r.passed),
        ]


def _parity_summary(report: ParityReport) -> str:
    passed = sum(r.passed for r in report.results)
    return (
        f"{report.date} · {report.num_symbols:,} symbols · {passed}/{len(report.results)} passed"
        f" · counts and volume exact · floats atol {report.atol:g} · rtol {report.rtol:g}"
        f" · Rust {report.rust_elapsed_sec:.4g} s · Pandas {report.pandas_elapsed_sec:.4g} s"
    )


_RSS_NOTE = (
    "Each workload runs in an isolated subprocess. Peak RSS includes the kernel high-water "
    "mark (ru_maxrss) and parent samples every 2 ms."
)


def _bench_groups(report: BenchmarkReport) -> Iterable[tuple[str, str, list[EngineBenchRow]]]:
    yield "engines", "Engine comparison", report.engine_comparison
    yield "shared", "Shared-I/O scaling", report.shared_io_scaling
    yield "threads", "Multi-core scaling", report.thread_scaling
    if report.stress_test:
        yield "stress", "Full-market stress test · LOB + atomic bars", [report.stress_test]


def _bench_rows(
    group: Sequence[EngineBenchRow], mode: str, *, compact: bool = False
) -> Iterable[list[str]]:
    single = next((r.elapsed_sec for r in group if r.num_threads == 1), None)
    for r in group:
        speedup = r.speedup_vs_pandas
        if mode == "threads":
            speedup = single / r.elapsed_sec if single and r.elapsed_sec else None
        label = r.engine
        if compact:
            label = r.engine.split(" (")[0].removesuffix(" + LOB")
            if r.extrapolated_full_day_sec is not None:
                label += "*"
        yield [
            label,
            str(r.num_factors) + (" + LOB" if r.enable_lob else ""),
            f"{r.num_symbols:,}",
            f"{r.total_events:,}",
            str(r.num_threads),
            f"{r.elapsed_sec:.5g}",
            f"{r.events_per_sec:,.0f}",
            f"{r.peak_rss_mb:,.1f}",
            "—" if speedup is None else f"{speedup:.2f}×",
            _value(r.extrapolated_full_day_sec),
        ]


def _rich_table(
    console: Console, title: str, headers: Sequence[str], rows: Iterable[Sequence[str]]
) -> None:
    table = Table(title=title, title_justify="left", header_style="bold cyan", show_edge=False)
    for i, name in enumerate(headers):
        table.add_column(Text(name), justify="right" if i else "left")
    colors = {"PASS": "bold green", "FAIL": "bold red"}
    for row in rows:
        table.add_row(*(Text(cell, style=colors.get(cell, "")) for cell in row))
    console.print(table)


def render_parity_terminal(report: ParityReport, console: Console | None = None) -> None:
    """Compare errors and missing values without hiding mismatched NaN positions."""
    console = console or Console()
    console.print(Text(_header(report.market), style="bold cyan"))
    console.print(Text(_parity_summary(report)))
    rows = (
        [factor, n, f"{rust}/{pandas}", nan, absolute, relative, passed]
        for factor, _, n, rust, pandas, nan, absolute, relative, passed in _parity_rows(report)
    )
    _rich_table(
        console,
        f"Parity audit · {_status(report.all_passed)}",
        ["Factor", "N", "NaN R/P", "NaNs", "Max abs", "Max rel", "Result"],
        rows,
    )


def render_benchmark_terminal(report: BenchmarkReport, console: Console | None = None) -> None:
    """Show measured wall time and distinguish extrapolated timings."""
    console = console or Console()
    console.print(Text(_header(report.market), style="bold cyan"))
    console.print(Text(f"{report.date} · {report.cpu_count} CPUs · {report.ram_gb:.1f} GB RAM"))
    console.print(Text(_RSS_NOTE))
    for mode, title, group in _bench_groups(report):
        rows = (
            [engine, factors, threads, elapsed, rate, rss, speedup]
            for engine, factors, _, _, threads, elapsed, rate, rss, speedup, _ in _bench_rows(
                group, mode, compact=True
            )
        )
        _rich_table(
            console,
            title,
            [
                "Engine",
                "Factors",
                "Threads",
                "Wall s",
                "Events/s",
                "RSS MB",
                "vs 1T" if mode == "threads" else "vs Pandas",
            ],
            rows,
        )
        for r in group:
            if r.extrapolated_full_day_sec is not None:
                console.print(
                    f"* {r.num_factors} factors · {r.num_symbols:,} symbols measured · "
                    f"{r.extrapolated_full_day_sec:.5g} s estimated for full day"
                )
        if group:
            full = max(group, key=lambda r: r.total_events)
            console.print(
                f"  Full sample · {full.num_symbols:,} symbols · {full.total_events:,} events"
            )


def render_diagnostics_terminal(
    diag_df: pl.DataFrame, console: Console | None = None, market: str | MarketProfile | None = None
) -> None:
    """Preserve the pipeline's diagnostic columns, including custom statistics."""
    console = console or Console()
    if market is not None:
        console.print(Text(_header(market), style="bold cyan"))
    _rich_table(
        console,
        "Factor IC diagnostics",
        diag_df.columns,
        ([_value(v) for v in row] for row in diag_df.iter_rows()),
    )


_STYLE = """
*{box-sizing:border-box}
body{margin:0;background:#f1f5f7;color:#122939;font:15px/1.55 system-ui,sans-serif}
main,footer,header>div{max-width:1180px;margin:auto;padding:28px}
header{background:#102939;border-bottom:4px solid #16ae9c;color:white}
header small{font-weight:700;letter-spacing:2px;color:#89e1d3}
h1,h2,h3,p{margin:0 0 12px}h1{line-height:1.2;margin:10px 0}
h2{font-size:22px}h3{font-size:17px}
section{margin:0 0 24px;border:1px solid #d7e2e6;background:white;padding:24px;border-radius:10px}
p,footer{color:#435d6b}footer{padding-top:0;font-size:13px}
.scroll,figure{overflow-x:auto}figure{margin:16px 0}
table{border-collapse:collapse;width:100%;font:13px/1.5 ui-monospace,monospace}
th,td{padding:8px 9px;text-align:right;white-space:nowrap;border-bottom:1px solid #dce5e9}
th{background:#e9f0f4;color:#334d5c}td:first-child,th:first-child{text-align:left}
tbody tr:nth-child(even){background:#f7fafb}
tbody tr:hover{background:#e7f6f4}.pass{color:#00604f}.fail{color:#ae2413}
.pass,.fail{font-weight:bold}
dl{margin:0;display:grid;grid-template-columns:minmax(120px,1fr) 3fr;gap:10px}
dt{font-weight:600}dd{margin:0}dd,dt,h1{overflow-wrap:anywhere}
svg{display:block;width:100%;min-width:680px;font:14px system-ui,sans-serif;fill:#182e3b}
svg .label{font-weight:650}svg .guide{stroke:#d9e4e9}
@media(max-width:650px){section,main,header>div,footer{padding:14px}h1{font-size:24px}}
@media print{
  body{background:white}header{background:none;color:black}
  main,header>div,footer,section{padding:6px}figure,tr{break-inside:avoid}
  table{font-size:8pt}td,th{padding:4px}svg{min-width:0}.scroll,figure{overflow:visible}
}
"""


def _html_table(headers: Sequence[str], rows: Iterable[Sequence[str]]) -> str:
    head = "".join(f'<th scope="col">{escape(name)}</th>' for name in headers)
    colors = {"PASS": ' class="pass"', "FAIL": ' class="fail"'}
    body = []
    for row in rows:
        cells = "".join(f"<td{colors.get(cell, '')}>{escape(cell)}</td>" for cell in row)
        body.append(f"<tr>{cells}</tr>")
    return (
        f'<div class="scroll"><table><thead><tr>{head}</tr></thead>'
        f"<tbody>{''.join(body)}</tbody></table></div>"
    )


def _svg(label: str, height: int, elements: list[str]) -> str:
    return (
        f'<figure><svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 980 {height}" '
        f'role="img" aria-label="{escape(label)}"><title>{escape(label)}</title>'
        f"{''.join(elements)}</svg></figure>"
    )


def _bars(group: list[EngineBenchRow], *, throughput: bool) -> str:
    """A common zero baseline keeps the two engine workloads directly comparable."""
    if not group:
        return ""
    title = (
        "Engine throughput comparison · events/s"
        if throughput
        else "Shared-I/O cost scaling · seconds"
    )
    values = [r.events_per_sec if throughput else r.elapsed_sec for r in group]
    peak = max(values) or 1.0
    elements = []
    y = 8
    previous = None
    for r, value in zip(group, values, strict=True):
        workload = f"{r.num_factors} factors · " + ("L2 replay" if r.enable_lob else "No LOB")
        if throughput and workload != previous:
            elements.append(f'<text x="0" y="{y + 16}" class="label">{workload}</text>')
            previous = workload
            y += 30
        if throughput:
            name = r.engine.split(" (")[0]
            if r.extrapolated_full_day_sec is not None:
                name += " · subset"
            metric = f"{value:,.0f} events/s"
        else:
            name = f"{r.num_factors} factor" + ("s" if r.num_factors != 1 else "")
            if r.enable_lob:
                name += " + LOB"
            metric = f"{value:.5g} s"
        color = "#006f69" if r.enable_lob else "#285aa4"
        width = 590 * value / peak
        elements.extend(
            [
                f'<text x="0" y="{y + 16}">{escape(name)}</text>',
                f'<rect x="192" y="{y}" width="590" height="21" rx="3" fill="#edf2f5"/>',
                f'<rect x="192" y="{y}" width="{width:.3f}" height="21" rx="3" fill="{color}"/>',
                f'<text x="974" y="{y + 16}" text-anchor="end" class="label">{metric}</text>',
            ]
        )
        y += 36
    return _svg(title, y, elements)


def _speedup(group: list[EngineBenchRow]) -> str:
    times = {r.num_threads: r.elapsed_sec for r in group if r.elapsed_sec > 0}
    if 1 not in times:
        return ""
    speed = [(n, times[1] / times[n]) for n in sorted(times)]
    ceiling = math.ceil(max(v for _, v in speed) * 1.1)
    elements = []
    for step in range(5):
        y = 212 - step * 47
        elements.extend(
            [
                f'<line class="guide" x1="68" y1="{y}" x2="940" y2="{y}"/>',
                f'<text x="56" y="{y + 5}" text-anchor="end">{ceiling * step / 4:g}×</text>',
            ]
        )
    points = []
    labels = []
    last_x = -100
    for n, value in speed:
        x = 68 + 872 * (n - 1) / max(max(times) - 1, 1)
        y = 212 - 188 * value / ceiling
        points.append(f"{x:.2f},{y:.2f}")
        labels.append(
            f'<circle cx="{x}" cy="{y}" r="5" fill="#006f69"><title>'
            f"{n} threads · {value:.3f}×</title></circle>"
        )
        if x - last_x >= 62:
            labels.extend(
                [
                    f'<text x="{x}" y="{y - 12}" text-anchor="middle" class="label">{value:.2f}×</text>',
                    f'<text x="{x}" y="237" text-anchor="middle">{n}</text>',
                ]
            )
            last_x = x
    elements.append(
        f'<polyline points="{" ".join(points)}" fill="none" stroke="#006f69" stroke-width="3"/>'
    )
    elements.extend(labels)
    elements.append('<text x="504" y="262" text-anchor="middle">Threads</text>')
    return _svg("Multi-core speedup curve · relative to one thread", 270, elements)


def _benchmark_html(report: BenchmarkReport) -> Iterable[str]:
    headers = [
        "Engine",
        "Factors",
        "Symbols",
        "Events",
        "Threads",
        "Wall s",
        "Events/s",
        "Peak RSS MB",
    ]
    for mode, title, group in _bench_groups(report):
        if not group:
            continue
        note = ""
        chart = ""
        if mode == "engines":
            title = "Engine throughput comparison"
            note = (
                f"{_RSS_NOTE} Bars show measured events per second. Estimated day times "
                "extrapolate Pandas throughput from evenly spaced symbols by event count."
            )
            chart = _bars(group, throughput=True)
        elif mode == "shared":
            title = "Shared-I/O cost scaling"
            note = "Measured wall time in seconds for a single Rust pass at each factor count."
            chart = _bars(group, throughput=False)
        elif mode == "threads":
            title = "Multi-core speedup curve"
            note = "Single-thread wall time divided by measured wall time with L2 replay enabled."
            chart = _speedup(group)
        columns = [*headers, "vs 1 thread" if mode == "threads" else "vs Pandas", "Est. day s"]
        yield (
            f"<section><h2>{title}</h2><p>{escape(report.date)} · "
            f"{report.cpu_count} CPUs · {report.ram_gb:.1f} GB RAM</p>"
            f"{f'<p>{note}</p>' if note else ''}{chart}{_html_table(columns, _bench_rows(group, mode))}</section>"
        )


def _environment() -> str:
    details = [f"Python {platform.python_version()}", platform.system(), platform.machine()]
    for package in ("tickforge", "polars", "pandas", "numpy", "pyarrow"):
        try:
            details.append(f"{package} {version(package)}")
        except PackageNotFoundError:
            continue
    details.append(datetime.now(UTC).strftime("Generated %Y-%m-%d %H:%M UTC"))
    return escape(" · ".join(details))


def generate_html_report(
    output_path: str | Path,
    benchmark: BenchmarkReport | None = None,
    parity: ParityReport | None = None,
    diagnostics: pl.DataFrame | None = None,
    pipeline_summary: dict[str, Any] | None = None,
    title: str = "TickForge Diagnostic & Benchmark Report",
    market: str | MarketProfile | None = None,
) -> Path:
    """Write a self-contained HTML file with inline SVG and no external assets."""
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    heading = escape(title)
    header = _header(
        market,
        (pipeline_summary or {}).get("market"),
        benchmark.market if benchmark else None,
        parity.market if parity else None,
    )
    parts = [
        '<!doctype html><html lang="en"><head><meta charset="utf-8">',
        '<meta name="viewport" content="width=device-width, initial-scale=1">',
        f"<title>{heading}</title><style>{_STYLE}</style></head><body>",
        f"<header><div><small>{escape(header)}</small><h1>{heading}</h1></div></header><main>",
    ]
    if pipeline_summary:
        parts.append("<section><h2>Pipeline summary</h2><dl>")
        for key, value in pipeline_summary.items():
            parts.append(f"<dt>{escape(str(key))}</dt><dd>{escape(_value(value))}</dd>")
        parts.append("</dl></section>")
    if benchmark is not None:
        parts.extend(_benchmark_html(benchmark))
    if parity is not None:
        headers = [
            "Factor",
            "Group",
            "Compared",
            "Rust NaNs",
            "Pandas NaNs",
            "NaN match",
            "Max abs",
            "Max rel",
            "Result",
        ]
        status = _status(parity.all_passed)
        parts.append(
            f'<section><h2>Parity audit · <span class="{status.lower()}">{status}</span></h2>'
            f"<p>{escape(_parity_summary(parity))}</p>"
            f"{_html_table(headers, _parity_rows(parity))}</section>"
        )
    if diagnostics is not None:
        rows = ([_value(v) for v in row] for row in diagnostics.iter_rows())
        parts.append("<section><h2>Factor IC diagnostics</h2>")
        parts.append(
            "<p>No diagnostic observations.</p>"
            if diagnostics.is_empty()
            else _html_table(diagnostics.columns, rows)
        )
        parts.append("</section>")
    parts.append(f"</main><footer>{_environment()}</footer></body></html>")
    path.write_text("\n".join(parts), encoding="utf-8")
    return path
