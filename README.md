# TickForge

[![CI](https://github.com/Alhabor/tickforge/actions/workflows/ci.yml/badge.svg)](https://github.com/Alhabor/tickforge/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![OS: Linux | macOS | Windows](https://img.shields.io/badge/OS-Linux%20%7C%20macOS%20%7C%20Windows-0f766e.svg)](.github/workflows/ci.yml)
[![Python 3.11-3.13](https://img.shields.io/badge/Python-3.11--3.13-3776AB.svg)](pyproject.toml)
[![Rust 2021](https://img.shields.io/badge/Rust-2021-orange.svg)](Cargo.toml)

**通用、跨市场的高频逐笔与订单簿因子计算引擎（Market-Agnostic Tick & Order-Book Factor Engine）**：**Rust One-Pass 流式底座 + 确定性 Top-5 订单簿回放 + Polars 截面研究层**，通过统一的 `MarketProfile` 协议开箱支持 **中国 A 股、美股、港股、Crypto 24/7 与期货**，并内置 **跨市场数值一致性自动门禁** 与 **三引擎基准套件**。

> **定位**：把高频量化团队最痛的「全市场 L2 扫盘慢、跨市场时段/单位/乘数硬编码、瞬态交叉盘口脏数据、多因子重复 I/O、原生加速悄悄算错」一次性用标准化协议与工程化方案解决。

---

## Agent-First 接入（Skill + JSON CLI + `AGENTS.md`）

TickForge **v0.3.0** 原生面向 **AI Coding Agents**（Codex、Claude Code、Antigravity / Gemini CLI、OpenCode、Cursor）设计：零猜测自检、单通道结构化 JSON、语义化退出码与随包分发的开放标准 Skills。

```bash
# 1. 一键安装内置 Agent Skills（支持 codex / claude / gemini / agents / dir）
tickforge skill install --target codex    # 或 claude | gemini | agents

# 2. 开启单通道确定性 JSON 模式（stdout 严格为单个 UTF-8 JSON 对象，无 ANSI 噪声）
export TICKFORGE_OUTPUT=json              # PowerShell: $env:TICKFORGE_OUTPUT="json"

# 3. 零猜测环境自检 + Schema / 目录自省 + 未知数据探测 + 参数网格扫描
tickforge doctor --json                   # 环境 / 原生核 / tzdata / Skills 就绪检查
tickforge schema --json                   # Arrow Schema、Pydantic JSON Schema、枚举与全量目录
tickforge probe vendor_l2.parquet --json  # 自动推断时间戳、缩放乘数并生成 mapping.yaml 与转换命令
tickforge sweep --data-dir data/demo --date 2025-03-03 \
  --grid-json '[{"big_order_threshold": 100000, "mad_k": 2.0}, {"big_order_threshold": 300000, "mad_k": 3.0}]' --json
```

- **语义化退出码**：`0` (`OK`) · `1` (`RUNTIME_ERROR`) · `2` (`VALIDATION_ERROR`) · `3` (`PARITY_FAILED`，仍附带 `data` 偏差详情) · `4` (`MISSING_NATIVE_CORE`)。
- **Agent 上下文与操作手册**：[`AGENTS.md`](AGENTS.md)（通用操作手册） · [`CLAUDE.md`](CLAUDE.md)（Claude Code 入口） · [`llms.txt`](llms.txt)（机器可读索引） · [`skills/`](skills/)（`tickforge-operate` / `tickforge-extend`，与 `python/tickforge/bundled_skills/` 字节一致） · [`docs/agent-recipes/`](docs/agent-recipes/)（4 份原子操作配方）。

---

## 核心亮点

- **跨市场 `MarketProfile` + `SessionClock` 抽象**：内置 **`cn_a_share`、`us_equity`、`hk_equity`、`crypto_24x7`、`cn_futures`** 5 套一等市场预设，支持 15 行 YAML 自定义交易时段、时区、碎片数量 `qty_scale`、合约乘数 `contract_multiplier`、任意聚合周期 `bar_interval_ms` 与暴露列名，零内核改动切换市场。
- **Rust One-Pass + `FactorMask` 共享 I/O**：基于 `parquet`/`arrow` 零拷贝原语列流与 `rayon` 有界并发（$O(\text{num\_threads})$ 内存上界），单次扫描同步产出 22 个内置高频因子与任意周期 `atomic_bars`（`bucket_idx: UInt32`）缓存；1 因子与 22 因子共享同一遍 I/O 与状态更新。
- **确定性 L2 订单簿回放（零前视、抗瞬态交叉）**：针对深/上交所、美股 ITCH 及 Crypto 逐笔增量中激进委托先于成交到达导致的 `best_bid >= best_ask` 瞬态交叉，采用 `last_valid_snap` + `prev_continuous_snap` 双快照门控，精准计算 Cont-Kukanov-Stoikov 多档 OFI。
- **标准化版本化协议 & 可插拔扩展接口**：冻结 4 套协议（`tickforge.l2_events.v1`、`tickforge.atomic_bars.v1`、`tickforge.stage1_daily.v1`、`MarketProfile`）与 5 类扩展入口（Rust `StreamOperator`/`FactorOperator`、`FeedAdapterProtocol`、`SchemaMapping.preset(...)`、`@stage2_factor`、`@register_transform` + `NeutralizationConfig`）。
- **跨市场数值一致性自动门禁 (Parity Gate)**：每个 Stage-1 算子均由纯 Python/Pandas Golden Reference（`tickforge.baselines.pandas_ref`）在相同 `MarketProfile` 下逐列校验（`atol=1e-7`, `rtol=1e-6` + NaN 掩码与整数计数精确匹配），GitHub Actions CI 在 **Linux / macOS / Windows** 全三平台自动验证。
- **低门槛极简 Python SDK 与脚手架**：顶层 `import tickforge as tf` 提供 `tf.Engine` 扁平化调参入口、`engine.with_params(...)` / `engine.sweep(...)` 一行参数消融、`tf.market(...)` / `tf.mapping(...)` 预设克隆、`@tf.factor` / `@tf.transform` 零样板扩展，以及 `tickforge init` 一键生成可运行项目模板。

---

## 极简上手：3 行 Python SDK 与参数消融

```python
import polars as pl
import tickforge as tf

# 1. 一行切换市场与参数（支持 cn_a_share / us_equity / hk_equity / crypto_24x7 / cn_futures 或自定义 YAML）
engine = tf.Engine(market="cn_a_share", data_dir="data/demo", big_order_threshold=200_000)

# 2. 模拟或导入真实数据 -> 端到端计算 -> 自动对拍验证 -> 生成离线 HTML 报告
engine.simulate(date="2025-03-03", symbols=200, events_per_symbol=3000, overwrite=True)
result = engine.run(date="2025-03-03", report="reports/demo.html")
audit = engine.verify_parity(date="2025-03-03", symbols=20)  # 33/33 列严格校验

# 3. 零样板自定义因子 + 一行网格调参
@tf.factor("large_vs_all", "大单净占比与全市场净流入差", requires_atomic_bars=False)
def large_vs_all(bars, daily, market):
    return pl.col("big_order_net_ratio") - pl.col("net_inflow_ratio")

scores = engine.with_params(derived_factors=["large_vs_all"]).sweep(
    "2025-03-03",
    [{"big_order_threshold": 100_000, "mad_k": 2.0}, {"big_order_threshold": 300_000, "mad_k": 3.0}],
    factors=["large_vs_all"],
)
```

> **旗舰参考样例（Reference Case Study）**：我们以高频量化最典型、最硬核的 **「中国 A 股全市场 5,000 股 Level-2 逐笔因子挖掘」** 作为官方默认 Showcase，直接展示整套架构的吞吐、内存控制与端到端产出；详见 [`examples/01_a_share_5000_showcase.py`](examples/01_a_share_5000_showcase.py) 与 [`examples/README.md`](examples/README.md)。

---

## 内置市场预设 (`tickforge markets`)

| Preset | 时区 / 货币 | 关键尺度 (`price_scale` / `qty_scale` / `multiplier`) | 交易时段（60s `total_buckets`） | `big / small` 默认阈值 |
|---|---|---|---|---|
| `cn_a_share` | `Asia/Shanghai` · `CNY` | `1e-4` / `1.0` / `1.0` | `09:30–11:30, 13:00–14:57` (`237`) | `200,000 / 40,000` |
| `us_equity` | `America/New_York` · `USD` | `1e-4` / `1.0` / `1.0` | `09:30–16:00` (`390`) | `50,000 / 10,000` |
| `hk_equity` | `Asia/Hong_Kong` · `HKD` | `1e-4` / `1.0` / `1.0` | `09:30–12:00, 13:00–16:00` (`330`) | `200,000 / 40,000` |
| `crypto_24x7` | `UTC` · `USDT` | `1e-4` / `1e-4` / `1.0` | `00:00–24:00` (`1440`) | `100,000 / 5,000` |
| `cn_futures` | `Asia/Shanghai` · `CNY` | `1e-4` / `1.0` / `300.0` | `09:30–11:30, 13:00–15:00` (`240`) | `5,000,000 / 500,000` |

> 完整参数与自定义 15 行 YAML 教程（含 `5s` / `15s` / `300s` Bar 与自定义暴露列）：[docs/market-profiles.md](docs/market-profiles.md)。

---

## 架构概览

```mermaid
flowchart LR
    MP["MarketProfile\n(SessionClock + Scaling)"]
    RAW["Layer 0\ntickforge.l2_events.v1\n(11 primitive cols)"]
    RUST["Stage 1\nRust One-Pass Engine\n(FactorMask + LOB Replay)"]
    L1["Layer 1\natomic_bars (bucket_idx) +\nstage1_daily (22 Factors)"]
    S2["Stage 2\nPolars LazyFrame\n(@stage2_factor + @register_transform)"]
    OUT["Diagnostics & Reports\n(IC / RankIC / HTML)"]
    GATE["Multi-Market Parity Gate\n(vs Pandas Oracle)"]

    MP --> RUST
    MP --> S2
    MP -.-> GATE
    RAW --> RUST --> L1 --> S2 --> OUT
    RAW -.->|"slice"| GATE
    L1 -.-> GATE
```

深入阅读：[架构设计](docs/architecture.md) · [协议规范](docs/protocol.md) · [市场配置](docs/market-profiles.md) · [因子数学规范](docs/factor-spec.md) · [数据接入](docs/adapter-guide.md) · [扩展算子](docs/extending-operators.md)

---

## 性能基准

<!-- BENCHMARK_RESULTS_START -->
实测版本：**v0.2.0**（以旗舰样例 `cn_a_share` 5,000 股 L2 为代表；所有 5 个内置市场预设及自定义 5 秒桶/3 档配置均已通过 33/33 列 `0.000e+00` 数值对拍）。复现命令：

```bash
tickforge bench --market cn_a_share --symbols 500 --events-per-symbol 4000 --pandas-symbols 20 --stress-symbols 5000 --shards 20
```

实测环境：Apple Silicon Mac（10 CPUs · 32 GB RAM · macOS arm64 · Python 3.12 · Rust release build），每个工作负载均在**独立子进程**中运行并采集 OS 内核级峰值内存（macOS/Linux `ru_maxrss`、Windows `peak_wset` + 2 ms 父进程轮询）。

#### 1. 三引擎对比（500 标的 × 4,000 事件 = 2,000,000 L2 事件；Pandas 测 20 标的均匀抽样切片）

| Engine | Mode | Symbols | Events | Factors | LOB | Threads | Wall (s) | Events/s | Peak RSS (MB) | Speedup vs Pandas |
|---|---|---:|---:|---:|---|---:|---:|---:|---:|---:|
| Pandas (naive)* | `non_lob_14` | 20 | 80,000 | 14 | No | 1 | 0.154 | 518,547 | 149.9 | 1.00× |
| Polars (LazyFrame) | `non_lob_14` | 500 | 2,000,000 | 14 | No | 10 | 0.339 | 5,895,596 | 619.0 | 11.37× |
| **Rust One-Pass** | `non_lob_14` | 500 | 2,000,000 | 14 | No | 10 | **0.036** | **56,105,048** | **151.6** | **108.20×** |
| Pandas (naive LOB)* | `full_lob_22` | 20 | 80,000 | 22 | Yes | 1 | 0.380 | 210,460 | 150.2 | 1.00× |
| **Rust One-Pass + LOB** | `full_lob_22` | 500 | 2,000,000 | 22 | Yes | 10 | **0.051** | **39,532,723** | **148.4** | **187.84×** |

> `*` Pandas 20 标的切片按事件数外推至 500 标的（2M 事件）分别需约 `3.86 s`（14 因子）和 `9.50 s`（22 因子 + LOB）；同口径 14 非 LOB 因子下，Rust One-Pass 比 Polars 快 **9.5×** 且峰值内存低 **4.1×**（单线程 22 因子 + LOB 峰值内存最低仅 **81.8 MB**）。

#### 2. 共享 I/O 缩放 & 5,000 标的全市场旗舰压测

| Workload | Symbols | Events | Factors | LOB | Threads | Wall (s) | Events/s | Peak RSS (MB) |
|---|---:|---:|---:|---|---:|---:|---:|---:|
| Shared-I/O · 1 因子 (`vwap_dev`) | 500 | 2,000,000 | 1 | No | 10 | 0.0297 | 67,435,903 | 144.2 |
| Shared-I/O · 8 因子 (`trade_flow`) | 500 | 2,000,000 | 8 | No | 10 | 0.0319 | 62,782,604 | 145.5 |
| Shared-I/O · 14 因子 (`trade + order`) | 500 | 2,000,000 | 14 | No | 10 | 0.0313 | 63,892,746 | 148.3 |
| Shared-I/O · 22 因子 (`all + LOB`) | 500 | 2,000,000 | 22 | Yes | 10 | 0.0485 | 41,237,998 | 145.2 |
| **全市场压测 (`22 + LOB + atomic_bars`)** | **5,000** | **20,000,000** | **22** | **Yes** | **10** | **1.924** | **10,397,447** | **446.2** |

> **端到端 5,000 股旗舰 Showcase**（`python examples/01_a_share_5000_showcase.py --symbols 5000`）：5,000 只 A 股 × 1,500 万事件完成 Stage 1（22 因子 + Top-5 LOB + 流式 `atomic_bars`）+ Stage 2 Polars（8 衍生因子 + MAD/Rank/Z-Score/OLS 中性化）+ IC 诊断 + 独立 HTML 报告仅需 **`2.47 s`**，同期 33/33 列对拍全过。
<!-- BENCHMARK_RESULTS_END -->

---

## 跨平台 Quickstart（Linux / macOS / Windows）

前置依赖：Python `3.11–3.13`、Rust stable toolchain（`cargo`）、[`uv`](https://docs.astral.sh/uv/)。

### Linux / macOS

```bash
# 1. 创建虚拟环境并安装依赖，编译 Rust release 扩展
make setup && make build

# 2. 一键初始化可运行自定义项目（生成 tickforge.yaml + mapping.yaml + run_custom.py）
.venv/bin/tickforge init my_research --market cn_a_share

# 3. 或直接运行旗舰 Showcase 与多市场示例
.venv/bin/python examples/01_a_share_5000_showcase.py          # 200 股快速演示（加 --symbols 5000 跑全市场）
.venv/bin/python examples/02_custom_factors_and_tuning.py      # 自定义因子 + 参数网格消融
.venv/bin/python examples/03_multi_market_and_real_data.py     # 美股 / Crypto / 期货切换 + CSV 接入
```

### Windows (PowerShell)

```powershell
# 1. 创建虚拟环境、安装依赖并编译 Rust release 扩展
uv venv --python 3.12 .venv
uv pip install --python .venv\Scripts\python.exe polars pyarrow pandas numpy pydantic pyyaml typer rich psutil tzdata maturin pytest ruff
$env:VIRTUAL_ENV = "$PWD\.venv"
.venv\Scripts\maturin.exe develop --release

# 2. 初始化项目或运行示例
.venv\Scripts\tickforge.exe markets
.venv\Scripts\tickforge.exe init my_research --market cn_a_share
.venv\Scripts\python.exe examples\01_a_share_5000_showcase.py
```

Linux/macOS 也支持 `Makefile` 快捷命令：`make demo`、`make demo-crypto`、`make demo-us`、`MARKET=cn_futures make demo`、`make bench-5000`。

---

## CLI 命令总览

> 所有命令均支持 `--json`（或全局环境变量 `TICKFORGE_OUTPUT=json`），输出单通道 JSON 信封并返回语义化退出码 `0/1/2/3/4`。

| 命令 | 说明 | 关键参数 |
|---|---|---|
| `tickforge doctor` | 单次环境与就绪预检（Python、原生核、tzdata、Rust、maturin、Skills） | `--json` |
| `tickforge schema` | 导出机器可读 Arrow / JSON Schema、枚举、市场/因子/映射目录 | `--target`, `--json` |
| `tickforge probe` | 探测任意未知 Parquet / CSV / CSV.GZ 并推断 `SchemaMapping` 与转换命令 | `<FILE>`, `--market`, `--sample-rows`, `--json` |
| `tickforge sweep` | CLI 直接执行多组参数网格消融并返回 IC / RankIC / Q5-Q1 JSON | `--data-dir`, `--date`, `--grid-json`, `--market`, `--config`, `--factors`, `--json` |
| `tickforge skill` | 列出、查看或安装随包分发的开放标准 Agent Skills | `list\|show\|install`, `[NAME]`, `--target`, `--dir`, `--force`, `--json` |
| `tickforge init` | 一键生成可运行的项目模板（`tickforge.yaml` + `mapping.yaml` + `run_custom.py`） | `[DIR]`, `--market`, `--preset`, `--force`, `--json` |
| `tickforge info` | 打印引擎版本、协议版本、CPU 核数、内置市场与因子统计 | `--json` |
| `tickforge markets` | 列出全部内置 `MarketProfile` 预设与缩放/时段参数 | `--json` |
| `tickforge factors` | 列出全部 22 个 Stage-1 内置因子与 Stage-2 衍生因子 | `--json` |
| `tickforge sim` | 生成撮合一致的跨市场 L2 合成 Parquet 分片与元数据 | `--market`, `--date`, `--days`, `--symbols`, `--events-per-symbol`, `--shards`, `--output`, `--seed`, `--threads`, `--overwrite`, `--json` |
| `tickforge run` | 运行端到端流水线（Stage 1 + `atomic_bars` + Stage 2 + 诊断 + HTML 报告） | `--market`, `--config`, `--data-dir`, `--date`, `--dates`, `--factors`, `--threads`, `--force`, `--report`, `--json` |
| `tickforge parity` | 执行 Rust One-Pass vs Pandas Golden Reference 数值一致性门禁（失败退出码 `3`） | `--market`, `--data-dir`, `--date`, `--symbols`, `--rtol`, `--atol`, `--report`, `--json` |
| `tickforge bench` | 执行三引擎对比、共享 I/O 缩放、线程扩展与峰值 RSS 内存基准 | `--market`, `--data-dir`, `--date`, `--symbols`, `--events-per-symbol`, `--pandas-symbols`, `--stress-symbols`, `--report`, `--json-out`, `--json` |
| `tickforge inspect` | 按目标市场时区与 `price_scale` 回放并检视单标的 Top-5 LOB 快照与日频因子 | `--market`, `--data-dir`, `--date`, `--symbol-id`, `--snapshots`, `--json` |
| `tickforge convert` | 将外部 CSV 或自定义 Parquet（含分离式 orders + trades）转为 `tickforge.l2_events.v1` | `--market`, `--preset`, `--orders`, `--trades`, `--events`, `--date`, `--output`, `--shards`, `--mapping`, `--allow-approx-order`, `--json` |

---

## 文档导航

| 文档 | 内容说明 |
|---|---|
| [Agent 操作手册 (`AGENTS.md`)](AGENTS.md) | 通用 AI Agent 接管手册：JSON 自检、构建/测试命令、仓库映射、6 类修改决策树、不变量与验证门禁 |
| [机器可读索引 (`llms.txt`)](llms.txt) | 标准 `llms.txt` 上下文索引（文档、配方、Skills、配置、示例与源码入口） |
| [Agent 配方集 (`docs/agent-recipes/`)](docs/agent-recipes/) | 4 份原子操作配方：接入厂商数据、新增 Stage-2 因子、新增 Stage-1 Rust 算子、新增市场预设 |
| [架构设计文档 (`docs/architecture.md`)](docs/architecture.md) | 三层数据流、瓶颈建模、One-Pass `FactorMask`、有界并发调度、瞬态交叉盘口回放与跨市场 Parity 纪律 |
| [协议与接口规范 (`docs/protocol.md`)](docs/protocol.md) | 4 套版本化协议（`l2_events.v1`、`atomic_bars.v1`、`stage1_daily.v1`、`MarketProfile`）、`SessionClock` 与标准化插件接口 |
| [市场配置指南 (`docs/market-profiles.md`)](docs/market-profiles.md) | 5 个内置市场预设详表、`qty_scale` / `contract_multiplier` 缩放机制、15 行自定义 YAML 示例（5s/15s/300s Bar） |
| [因子数学规范 (`docs/factor-spec.md`)](docs/factor-spec.md) | 通用缩放与 `SessionClock`、LOB 回放规则、CKS OFI 方程、22 个 Stage-1 + 8 个 Stage-2 衍生因子与截面变换 |
| [真实数据接入指南 (`docs/adapter-guide.md`)](docs/adapter-guide.md) | `SchemaMapping.preset(...)` 多市场一键映射（上/深交所、美股 ITCH、Crypto L2）、分离表、CSV 与自定义 `DataAdapter` |
| [扩展算子指南 (`docs/extending-operators.md`)](docs/extending-operators.md) | 自定义 `@stage2_factor`、截面变换 `@register_transform` / `NeutralizationConfig` 与 Rust `StreamOperator` 五步开发纪律 |

---

## 项目结构

```text
tickforge/
├── AGENTS.md                   # 通用 AI Agent 操作手册（v0.3.0）
├── CLAUDE.md                   # Claude Code 精简入口（引用 @AGENTS.md）
├── llms.txt                    # 机器可读文档与源码索引
├── Cargo.toml                  # Rust workspace (tickforge-core + tickforge-py)
├── pyproject.toml              # Python 打包、maturin 配置、pytest 与 ruff 规则
├── Makefile                    # 跨市场开发、测试、Parity 与 Benchmark 入口 (MARKET=...)
├── .github/workflows/ci.yml    # GitHub Actions CI（Linux / macOS / Windows 三平台 Release Wheel + 双市场 Parity）
├── skills/                     # 开放标准 Agent Skills（tickforge-operate / tickforge-extend）
├── configs/                    # 流水线配置与 5 大内置市场预设 YAML
├── examples/                   # 3 个可直接运行的渐进式样例（含 5,000 股 A 股旗舰 Showcase）
├── crates/
│   ├── tickforge-core/         # 原生 MarketProfile、SessionClock、LOB 回放、模拟器与 One-Pass 引擎
│   └── tickforge-py/           # PyO3 绑定 (tickforge._core)
├── python/tickforge/           # agent_io / sdk / contracts / market / adapters / Stage-2 / Baselines / Parity / CLI / bundled_skills
├── tests/                      # 单元、SDK、跨平台、跨市场数值一致性与 Agent 契约测试
└── docs/                       # 架构、协议、市场配置、因子规范、接入、扩展与 agent-recipes/
```

---

## License & 免责声明

- **许可证**：[MIT License](LICENSE) © 2026 Alhabor。
- **工程与合规声明**：本项目仅用于量化数据工程架构研究与高频微观结构计算演示。默认 Quickstart 与内置发生器使用确定性合成数据；仓库内所有因子定义与报告示例均 **不构成任何投资建议或实盘交易承诺**。接入真实交易所或数据厂商 Level-2 行情数据时，请严格遵守相应数据授权协议与合规要求。
