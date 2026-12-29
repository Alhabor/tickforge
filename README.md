# TickForge

[![CI](https://github.com/Alhabor/tickforge/actions/workflows/ci.yml/badge.svg)](https://github.com/Alhabor/tickforge/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.11-3.13](https://img.shields.io/badge/Python-3.11--3.13-3776AB.svg)](pyproject.toml)
[![Rust 2021](https://img.shields.io/badge/Rust-2021-orange.svg)](Cargo.toml)

面向 **A 股 Level-2 逐笔数据** 的高性能高频因子计算引擎：**Rust One-Pass 流式引擎 + 确定性 Top-5 订单簿回放 + Polars 截面研究层**，并内置 **Rust vs Pandas 数值一致性自动门禁** 与 **三引擎基准套件**。

> **定位**：把量化团队最痛的「全市场 L2 扫盘慢、订单簿交叉脏数据、多因子重复 I/O、原生加速悄悄算错」一次性用工程化方案解决。

---

## 核心亮点

- **Rust One-Pass + `FactorMask` 共享 I/O**：基于 `parquet`/`arrow` 零拷贝原语列流与 `rayon` 有界并发（$O(\text{num\_threads})$ 内存上界），单次扫描同步产出 22 个内置高频因子与 1 分钟 `atomic_1m` 缓存；1 因子与 22 因子共享同一遍 I/O 与状态更新。
- **确定性 A 股 L2 LOB 回放（零前视、抗瞬态交叉）**：针对深/上交所激进委托先于成交到达导致的 `best_bid >= best_ask` 瞬态交叉，采用 `last_valid_snap` + `prev_continuous_snap` 双快照门控，彻底消除伪负价差并精准计算 Cont-Kukanov-Stoikov 多档 OFI。
- **数值一致性自动门禁 (Numerical Parity Gate)**：每个 Stage-1 原生算子都由纯 Python/Pandas Golden Reference (`tickforge.baselines.pandas_ref`) 逐元素交叉校验（`atol=1e-7`, `rtol=1e-6` + NaN 掩码精确匹配），已接入 GitHub Actions CI。
- **三层解耦研究栈**：Layer 0 (`raw/`) → Layer 1 (`atomic_1m/` + `stage1_daily/`) → Stage 2 (`polars.LazyFrame` 衍生因子 + `winsorize_mad` / `cs_rank` / `cs_zscore` / `neutralize_industry_mktcap`)，高频研究迭代无需重扫原始逐笔数据。
- **开箱即用 CLI & 生产接入**：自带合成 L2 数据生成器、外部行情转换工具 (`tickforge convert`)、单股盘口回放检视 (`tickforge inspect`)、终端表格与独立 HTML 诊断/基准报告。

---

## 架构概览

```mermaid
flowchart LR
    RAW["Layer 0\nRaw L2 Parquet\n(symbol-sharded)"]
    RUST["Stage 1\nRust One-Pass Engine\n(FactorMask + LOB Replay)"]
    L1["Layer 1\natomic_1m Cache +\nstage1_daily (22 Factors)"]
    S2["Stage 2\nPolars LazyFrame\n(8 Derived + Cross-Sectional)"]
    OUT["Diagnostics & Reports\n(IC / RankIC / HTML)"]
    GATE["Parity Gate\n(vs Pandas Oracle)"]

    RAW --> RUST --> L1 --> S2 --> OUT
    RAW -.->|"slice"| GATE
    L1 -.-> GATE
```

深入阅读：[docs/architecture.md](docs/architecture.md) · 数学定义：[docs/factor-spec.md](docs/factor-spec.md) · 实盘数据接入：[docs/adapter-guide.md](docs/adapter-guide.md)

---

## 性能基准

<!-- BENCHMARK_RESULTS_START -->
实测环境：Apple Silicon Mac（10 CPUs · 32 GB RAM · macOS arm64 · Python 3.12 · Rust release build），每个工作负载均在**独立子进程**中运行并采集 OS 内核级峰值内存（`ru_maxrss` + 2 ms 父进程轮询）。复现命令：

```bash
.venv/bin/tickforge bench --symbols 500 --events-per-symbol 4000 --pandas-symbols 20 --stress-symbols 5000 --shards 20
```

#### 1. 三引擎对比（500 股 × 4,000 事件 = 2,000,000 L2 事件；Pandas 测 20 股均匀抽样切片）

| Engine | Mode | Symbols | Events | Factors | LOB | Threads | Wall (s) | Events/s | Peak RSS (MB) | Speedup vs Pandas |
|---|---|---:|---:|---:|---|---:|---:|---:|---:|---:|
| Pandas (naive)* | `non_lob_14` | 20 | 80,000 | 14 | No | 1 | 0.126 | 633,868 | 149.1 | 1.00× |
| Polars (LazyFrame) | `non_lob_14` | 500 | 2,000,000 | 14 | No | 10 | 0.339 | 5,904,734 | 648.5 | 9.32× |
| **Rust One-Pass** | `non_lob_14` | 500 | 2,000,000 | 14 | No | 10 | **0.038** | **52,129,942** | **145.9** | **82.24×** |
| Pandas (naive LOB)* | `full_lob_22` | 20 | 80,000 | 22 | Yes | 1 | 0.340 | 235,315 | 148.7 | 1.00× |
| **Rust One-Pass + LOB** | `full_lob_22` | 500 | 2,000,000 | 22 | Yes | 10 | **0.048** | **41,480,509** | **144.2** | **176.28×** |

> `*` Pandas 20 股切片按事件数外推至 500 股（2M 事件）分别需约 `3.16 s`（14 因子）和 `8.50 s`（22 因子 + LOB）；同口径 14 非 LOB 因子下，Rust One-Pass 比 Polars 快 **8.8×** 且峰值内存低 **4.4×**。

#### 2. 共享 I/O 缩放 & 5,000 股全市场压测

| Workload | Symbols | Events | Factors | LOB | Threads | Wall (s) | Events/s | Peak RSS (MB) |
|---|---:|---:|---:|---|---:|---:|---:|---:|
| Shared-I/O · 1 因子 (`vwap_dev`) | 500 | 2,000,000 | 1 | No | 10 | 0.0315 | 63,483,498 | 142.9 |
| Shared-I/O · 8 因子 (`trade_flow`) | 500 | 2,000,000 | 8 | No | 10 | 0.0304 | 65,831,701 | 138.8 |
| Shared-I/O · 14 因子 (`trade + order`) | 500 | 2,000,000 | 14 | No | 10 | 0.0333 | 59,983,505 | 142.2 |
| Shared-I/O · 22 因子 (`all + LOB`) | 500 | 2,000,000 | 22 | Yes | 10 | 0.0509 | 39,264,286 | 141.7 |
| **全市场压测 (`22 + LOB + atomic_1m`)** | **5,000** | **20,000,000** | **22** | **Yes** | **10** | **1.933** | **10,349,159** | **439.7** |

> **端到端全市场流水线**（`tickforge run --config configs/stress_5000.yaml`）：5,000 股 × 2,000 万 L2 事件完成 Stage 1（22 因子 + LOB + 流式合并 118 万行 `atomic_1m`）+ Stage 2 Polars（8 衍生因子 + MAD 去极值/Rank/Z-Score/行业市值 OLS 中性化）+ IC 诊断 + 独立 HTML 报告仅需 **`2.19 s`**；同期 30 股切片数值对拍 **33/33 列（含 5 项整数精确相等与 22 因子）最大绝对/相对误差均为 `0.000e+00`**。
<!-- BENCHMARK_RESULTS_END -->

---

## 3-Command Quickstart

前置依赖：Python `3.11–3.13`、Rust stable toolchain（`cargo`）、[`uv`](https://docs.astral.sh/uv/)。

```bash
# 1. 创建虚拟环境并安装依赖
make setup

# 2. 编译安装 Rust 原生扩展 (tickforge._core, release 模式)
make build

# 3. 一条命令链跑通：生成合成 L2 -> 端到端流水线 -> 数值一致性门禁 -> 三引擎基准
.venv/bin/tickforge sim --date 2025-03-03 --symbols 200 --events-per-symbol 3000 --shards 8 --output data/demo --overwrite && \
.venv/bin/tickforge run --data-dir data/demo --date 2025-03-03 --report reports/pipeline.html && \
.venv/bin/tickforge parity --data-dir data/demo --date 2025-03-03 --symbols 20 --report reports/parity.html && \
.venv/bin/tickforge bench --data-dir data/bench --date 2025-03-03 --symbols 200 --events-per-symbol 3000 --pandas-symbols 20 --report reports/bench.html
```

也可以直接使用 `Makefile` 快捷目标：`make setup`、`make build`、`make test`、`make parity`、`make demo`、`make bench`、`make bench-5000`。

---

## CLI 命令总览

| 命令 | 说明 | 关键参数 |
|---|---|---|
| `tickforge info` | 打印引擎版本、CPU 核数、Rust 核心状态与内置因子统计 | — |
| `tickforge factors` | 以 Rich 表格列出全部 22 个 Stage-1 内置因子与 Stage-2 衍生因子 | — |
| `tickforge sim` | 生成撮合一致的 A 股 L2 合成 Parquet 分片与元数据 | `--date`, `--days`, `--symbols`, `--events-per-symbol`, `--shards`, `--output`, `--seed`, `--threads` |
| `tickforge run` | 运行端到端流水线（Stage 1 + `atomic_1m` + Stage 2 + 诊断 + 可选 HTML 报告） | `--config`, `--data-dir`, `--date`, `--dates`, `--factors`, `--threads`, `--force`, `--report` |
| `tickforge parity` | 执行 Rust One-Pass vs Pandas Golden Reference 数值一致性门禁 | `--data-dir`, `--date`, `--symbols`, `--rtol`, `--atol`, `--report` |
| `tickforge bench` | 执行三引擎对比、共享 I/O 缩放、线程扩展与峰值 RSS 内存基准 | `--data-dir`, `--date`, `--symbols`, `--events-per-symbol`, `--pandas-symbols`, `--stress-symbols`, `--report`, `--json-out` |
| `tickforge inspect` | 回放并检视单只股票的 Top-5 LOB 快照与日频因子结果 | `--data-dir`, `--date`, `--symbol-id`, `--snapshots` |
| `tickforge convert` | 将外部 CSV 或自定义 Schema Parquet（含分离的 orders + trades）转为规范分片 | `--orders`, `--trades`, `--events`, `--date`, `--output`, `--shards`, `--mapping` |

---

## 文档导航

- [架构设计文档 (`docs/architecture.md`)](docs/architecture.md)：三层数据流、5,000 股瓶颈拆解、One-Pass `FactorMask`、有界并发调度、瞬态交叉盘口回放与 Parity 纪律。
- [因子数学规范 (`docs/factor-spec.md`)](docs/factor-spec.md)：A 股交易时钟、LOB 回放规则、Cont-Kukanov-Stoikov OFI 方程、22 个 Stage-1 因子精确公式、8 个 Stage-2 衍生因子与 4 个截面变换。
- [真实数据接入指南 (`docs/adapter-guide.md`)](docs/adapter-guide.md)：30 分钟完成厂商 Parquet / 分离式逐笔委托成交 / DolphinDB / ClickHouse 接入与自定义因子扩展。

---

## 项目结构

```text
tickforge/
├── Cargo.toml                  # Rust workspace (tickforge-core + tickforge-py)
├── pyproject.toml              # Python 打包、maturin 配置、pytest 与 ruff 规则
├── Makefile                    # 常用开发、测试、Parity 与 Benchmark 入口
├── .github/workflows/ci.yml    # GitHub Actions CI（含 Rust vs Pandas Parity Gate）
├── crates/
│   ├── tickforge-core/         # 原生 L2 回放、合成数据发生器与 One-Pass 引擎
│   └── tickforge-py/           # PyO3 绑定 (tickforge._core)
├── python/tickforge/           # Python 编排层、Stage-2 Polars、Baselines、Parity、报告与 CLI
├── tests/                      # 单元/集成与数值一致性测试
└── docs/                       # 架构、因子规范与真实数据接入文档
```

---

## License & 免责声明

- **许可证**：[MIT License](LICENSE) © 2026 Alhabor。
- **工程与合规声明**：本项目仅用于量化数据工程架构研究与高频微观结构计算演示。默认 Quickstart 与内置发生器使用确定性合成数据；仓库内所有因子定义与报告示例均 **不构成任何投资建议或实盘交易承诺**。接入真实券商/交易所 Level-2 行情数据时，请严格遵守相应数据授权协议与合规要求。
