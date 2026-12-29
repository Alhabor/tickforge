# TickForge 架构设计文档

本文档从系统工程与量化微观结构双重视角，完整说明 TickForge 的三层数据流、瓶颈建模、核心设计权衡与数值一致性保障机制。

---

## 1. 总体架构与三层数据流

TickForge 采用 **计算与存储分层、Rust 逐笔流式底座 + Polars 截面研究层解耦** 的架构：

- **Layer 0（Raw L2 Parquet）**：按交易日分区、按 `symbol_id` 哈希分片的列式逐笔事件库，满足严格的 `(symbol_id ASC, biz_seq ASC)` 排序不变量。
- **Stage 1（Rust One-Pass + LOB Replay）**：基于 `parquet`/`arrow` 原生列流与 `rayon` 有界并发，在单次扫描中同步完成 22 个内置高频因子累积、可选 Top-5 订单簿确定性回放，以及 1 分钟原子聚合缓存构建。
- **Layer 1（Atomic 1m Cache + Stage-1 Daily Factors）**：把高频事件压缩为可复用的 `atomic_1m` 面板与日频 `stage1_daily` 因子宽表，避免研究迭代反复回扫原始逐笔数据。
- **Stage 2（Polars Derived & Cross-Sectional）**：基于 `polars.LazyFrame` 在 Layer 1 之上计算 8 个衍生高频因子与截面预处理（MAD 去极值、Rank、Z-Score、行业市值中性化）。
- **Diagnostics & Reports**：输出因子 IC/RankIC/覆盖率诊断与独立 HTML 报告，并由独立 Golden Reference 驱动数值一致性门禁。

```mermaid
flowchart TD
    subgraph L0["Layer 0: Canonical Raw Storage"]
        RAW["raw/date=YYYY-MM-DD/shard=XXXX.parquet\n(sorted by symbol_id ASC, biz_seq ASC)"]
        META["meta/symbols.parquet\nmeta/forward_returns_date=YYYY-MM-DD.parquet"]
    end

    subgraph S1["Stage 1: Rust One-Pass Engine (tickforge-core)"]
        SCHED["Bounded-Concurrency Rayon Pool\n(1 shard batch per worker, O(num_threads) RAM)"]
        ARROW["Zero-Copy Arrow Primitive Streaming\n(columnar typed slices, no row objects)"]
        MASK["FactorMask Dispatch\n(trade_flow | order_flow | lob)"]
        LOB["Deterministic L2 LOB Replay\n(Order Map + BTreeMap + Top-5 Snapshots)"]
        AGG["Per-Symbol Accumulators\n(22 built-in factors + 237 minute buckets)"]
    end

    subgraph L1["Layer 1: Reusable Materialized Cache"]
        A1M["atomic_1m/date=YYYY-MM-DD.parquet\n(minute-level OHLCV / flow / OFI / spread)"]
        S1D["stage1_daily/date=YYYY-MM-DD.parquet\n(13 core cols + up to 22 Stage-1 factors)"]
    end

    subgraph S2["Stage 2: Polars Research Layer"]
        DERIVED["8 Derived Intraday Factors\n(Polars LazyFrame over Layer 1)"]
        CS["Cross-Sectional Transforms\nwinsorize_mad / cs_rank / cs_zscore / neutralize"]
        S2P["stage2_panel/date=YYYY-MM-DD.parquet"]
    end

    subgraph QA["Verification & Reporting"]
        ORACLE["Pandas Golden Reference\n(tickforge.baselines.pandas_ref)"]
        PARITY["Numerical Parity Gate\n(atol=1e-7, rtol=1e-6, NaN exact match)"]
        DIAG["Diagnostics & HTML Report\n(tickforge.reporting)"]
    end

    RAW --> SCHED --> ARROW --> MASK
    MASK -->|"order_flow or lob"| LOB
    MASK --> AGG
    LOB --> AGG
    AGG --> A1M
    AGG --> S1D

    A1M --> DERIVED
    S1D --> DERIVED
    META --> CS
    DERIVED --> CS --> S2P

    RAW -.->|"subset slice"| ORACLE
    ORACLE -.-> PARITY
    S1D -.-> PARITY

    S2P --> DIAG
    META --> DIAG
    PARITY -.-> DIAG
```

### PyO3 边界与线程模型

Python 编排层仅通过 `tickforge._core` 的 5 个粗粒度接口跨越 FFI 边界（`engine_info`、`list_builtin_factors`、`generate_synthetic_day`、`run_stage1_day`、`replay_symbol_lob`）。热循环（逐笔事件解析、订单簿维护、因子累积、Parquet 写出）完全驻留在 `tickforge-core` 内，**不触碰 Python GIL、不构造任何 Python 对象**。

---

## 2. 为什么朴素 Pandas 会在 5,000 只 A 股 L2 上崩盘

考虑一个典型的全市场 A 股单日逐笔回放任务：

- **标的规模**：约 `5,000` 只股票
- **事件密度**：中等合成基准 `3,000` 事件/股 ≈ `1.5 × 10^7` 行/日；真实活跃 A 股 L2 全日（委托 + 撤单 + 成交）可达 `30,000 ~ 100,000+` 事件/股 ≈ `1.5 × 10^8 ~ 5 × 10^8` 行/日。

朴素 Pandas 流水线会在以下四个维度同时撞墙：

| 瓶颈维度 | 朴素 Pandas 行为 | 5,000 股场景后果 | TickForge 解法 |
|---|---|---|---|
| **I/O 放大 (I/O Amplification)** | 每新增一个因子，重新 `read_parquet()` 扫描全天原始事件或重复过滤分组 | 22 个因子 ≈ 多次全量扫盘与重复解码，磁盘带宽与 CPU 解压时间线性爆炸 | 列式分片 + **One-Pass `FactorMask` 共享 I/O**：扫描 1 次同时产出 1~22 个因子与 `atomic_1m` |
| **GIL 串行瓶颈** | `groupby(symbol_id).apply(...)` 与 Python 级 LOB 回放循环受制于 GIL，无法真多核并行 | 多核机器 CPU 利用率徘徊在单核 100%，其余核心空闲 | `rayon` 线程池原生并发，跨 shard 无共享可变状态、无锁竞争 |
| **Python 对象内存膨胀** | `iterrows()`、Python `dict`/`tuple` 存储活动委托、Pandas 索引与中间 copy 导致每条事件/委托占用数十至数百字节 | 全量 DataFrame + 中间 groupby 切片 + Python order dict 轻松突破数十 GB，触发 OOM | 零拷贝 Arrow primitive array 切片 + 紧凑值类型 (`i32`/`i64`/`u64`) + `rustc-hash::FxHashMap` |
| **内存与标的数强耦合** | 一次性将全市场事件和所有股票的中间态加载到内存 | 内存需求 $O(N_{\text{symbols}} \times E_{\text{per\_symbol}})$，扩标即崩溃 | **有界并发分片调度**：内存上界 $O(\text{num\_threads})$，与股票数 $N$ 基本解耦 |

> **关键认知**：高频因子研究里最昂贵的往往不是浮点乘加，而是 **反复反序列化字节流 + 缓存不友好的指针追逐 + Python 运行时调度**。因此 TickForge 把优化重心放在数据布局、单次扫描调度与紧凑状态机上。

---

## 3. TickForge 五大核心工程设计

### 3.1 列式按标的哈希分片 Parquet + 零拷贝 Arrow Primitive Streaming

`raw/date=YYYY-MM-DD/shard=XXXX.parquet` 强制满足两个物理不变量：

1. **标的唯一归属 (Disjoint Symbol Ownership)**：同一交易日内，每个 `symbol_id` **仅出现在一个** shard 文件中（如 `symbol_id % num_shards` 确定性分配）。这意味着不同 shard 之间完全无数据依赖，无需任何跨线程 Shuffle 或归并排序。
2. **局部有序 (Local Strict Ordering)**：每个 shard 内部严格按 `(symbol_id ASC, biz_seq ASC)` 排列。引擎按顺序流式扫描时，一旦检测到 `symbol_id` 切换，即可立刻 finalize 上一只股票的所有 22 个因子与 `atomic_1m` 桶，并释放其全部状态。

数据读取层直接使用 `parquet` + `arrow` crate 的 `RecordBatch` 列读取器，按列强转为原始类型数组（`UInt32Array`、`UInt64Array`、`Int64Array`、`UInt8Array`、`Int32Array`），通过底层连续内存切片 `.values()` 逐行推进游标：

- 价格统一采用定点数 `price_ticks: Int32`（单位 `0.0001 RMB`，1 分钱 = `100 ticks`），作为 `BTreeMap<i32, i64>` 的键可彻底消除浮点精度漂移与哈希不一致问题；
- 仅在统计金额、收益率、基点价差与最终导出时按 `price_ticks as f64 * 1e-4` 转换为 `f64`。

### 3.2 共享 I/O 的 One-Pass 多因子分发 (`FactorMask`)

TickForge 为 22 个内置 Stage-1 因子构建了位掩码 / 依赖解析机制（`FactorMask`）：

- **Family A (`trade_flow`, 8 因子)**：`requires_lob = false`；仅需连续竞价成交与分钟桶聚合。
- **Family B (`order_flow`, 6 因子)**：`requires_lob = false`；但 `actual_cancel` 截断与 `mean_cancel_latency_ms` 需要跟踪活动委托表 (`orders`)。
- **Family C (`lob`, 8 因子)**：`requires_lob = true`；需要同时维护 `orders`、`bids`/`asks` `BTreeMap` 以及 `last_valid_snap` / `prev_continuous_snap`。

按需激活规则严格遵循 `CONTRACT.md`：

```text
track_orders = any_order_flow_enabled || any_lob_enabled
enable_lob   = any_lob_enabled (or explicit override)
```

这样带来两个直接工程收益：

1. **只算 `trade_flow` 时零 LOB 开销**：直接跳过委托哈希表与红黑树更新，吞吐量进一步跃升。
2. **共享 I/O 缩放近乎平坦**：当一次任务需要 1 个、8 个还是全部 22 个因子（同属 LOB 模式）时，Parquet 解压、Arrow 批次遍历与订单簿状态维护只执行 **1 次**。多加因子只是在寄存器/L1 Cache 友好的局部 `SymbolState` 中多做几次标量加法，额外耗时通常仅占总墙钟时间的一小部分。

### 3.3 有界并发的 Rayon 分片调度 ($O(\text{num\_threads})$ 内存上界)

```mermaid
flowchart LR
    Q["Shard Work Queue\nshard=0000 .. shard=K-1"]
    W1["Rayon Worker 1\n1 RecordBatch + 1 SymbolState"]
    W2["Rayon Worker 2\n1 RecordBatch + 1 SymbolState"]
    WN["Rayon Worker T\n1 RecordBatch + 1 SymbolState"]
    OUT["Compact Daily Rows + atomic_1m Rows\nSort by symbol_id ASC & Write Parquet"]

    Q --> W1
    Q --> W2
    Q --> WN
    W1 -->|"emit summaries only"| OUT
    W2 -->|"emit summaries only"| OUT
    WN -->|"emit summaries only"| OUT
```

每个 worker 线程的峰值工作集严格有界：

$$\text{RAM}_{\text{peak}} = O\!\left(T \cdot \big(B_{\text{batch}} + S_{\text{single\_symbol}}\big) + N_{\text{symbols}} \cdot F_{\text{summary}}\right)$$

其中：
- $T$ 为 `num_threads`（并发线程数）；
- $B_{\text{batch}}$ 为单个 Arrow `RecordBatch` 缓冲大小；
- $S_{\text{single\_symbol}}$ 为单只股票某一日的活动委托表与盘口 `BTreeMap`（处理完该股票即清空/释放）；
- $N_{\text{symbols}} \cdot F_{\text{summary}}$ 为极小的结果汇总表（5,000 只股票的日频汇总行数仅 5,000 行，内存占用仅为 MB 级）。

对比传统方案把 5,000 只股票的全天事件和订单簿同时驻留内存，TickForge 可以用固定小内存稳稳跑完 5,000 股全市场单日甚至多日批量任务。

### 3.4 确定性 A 股 L2 订单簿回放与瞬态交叉盘口 (Transient Cross) 处理

在深交所 (SZSE) 与上交所 (SSE) 的真实逐笔委托/逐笔成交数据中，**瞬态交叉盘口 (Transient Cross / Locked-or-Crossed Book)** 是一种常态而非数据错误：

- 当一笔激进限价单（例如买价 ≥ 当前卖一）或市价单到达撮合引擎时，逐笔数据流会先推送该笔 `ADD_ORDER`，紧接着再推送与之撮合产生的 1~N 笔 `TRADE`；
- 在 `ADD_ORDER` 到达之后、对应 `TRADE` 消化之前，直接把委托挂入本地簿会导致短暂的 **`best_bid >= best_ask`**；
- 如果此时天真地采样订单簿，就会产生 **伪负价差 (bogus negative spread)**、失真的中间价 (mid-price)、错误的 microprice 甚至反向 OFI 冲击。

TickForge 通过 **全时段事件更新 + 双快照门控** 解决该问题，并且做到 **严格零前视 (Zero Lookahead)**：

```mermaid
sequenceDiagram
    participant E as Event Stream (biz_seq ASC)
    participant B as Book (orders, bids, asks)
    participant LV as last_valid_snap
    participant PC as prev_continuous_snap
    participant S as LOB & OFI Stats

    E->>B: ADD_ORDER (aggressive buy >= ask1)
    B-->>B: best_bid >= best_ask (transient cross!)
    Note over LV,PC: Invalid book - do not overwrite snapshots or emit spread/OFI sample

    E->>B: TRADE (matches aggressive buy vs ask1)
    Note over LV,B: Capture pre_trade_mid from last_valid_snap BEFORE mutating book (zero lookahead)
    B-->>B: Decrement bid & ask, prune empty levels
    B-->>B: best_bid < best_ask (book restored!)
    B->>LV: Update last_valid_snap = curr_snap (all sessions)
    alt is_continuous(timestamp_ms) and curr_snap != prev_continuous_snap
        PC->>S: Compute CKS OFI_L1 / OFI_L5 (if prev exists)
        B->>S: Accumulate QI_L1, DI_L5, Microprice, Spread, Slope
        B->>PC: prev_continuous_snap = curr_snap
    end
```

两条核心不变量保证了统计干净与严格因果性：

1. **`last_valid_snap`（全时段更新，含 09:15–09:30 开盘集合竞价）**：
   - 仅在 `!bids.is_empty() && !asks.is_empty() && best_bid < best_ask` 时更新；
   - 因此 09:30 连续竞价第一笔成交到来时即可引用有效的开盘前盘口 `pre_trade_mid`，无需等到连续竞价内第一条 snapshot 才开始统计有效价差。
2. **`prev_continuous_snap`（仅在连续竞价更新）**：
   - 只有当 `is_continuous(ts_ms)` 为真、盘口有效 **且** Top-5 完整快照（价格+挂量）发生变化时，才计算 Cont-Kukanov-Stoikov 多档 OFI 并累加盘口微观结构指标；
   - 瞬态交叉、单边空簿、以及未改变 Top-5 的深档挂撤单都不会制造虚假样本或零变化稀释。

> **关于全时段状态更新**：即便在非连续竞价时段（如 09:15–09:30、11:30–13:00），`ADD_ORDER`、`CANCEL_ORDER` 与 `TRADE` **依然会更新** `orders`、`bids` 和 `asks`，因为午休或集合竞价挂出的未成交限价单在连续竞价开盘后仍真实停留在簿上。只是 **因子累加器** 严格过滤 `is_continuous(ts_ms)`。

### 3.5 数值一致性纪律 (Numerical Parity Discipline)

在高频量化基础设施中——无论是人工编写还是 AI 辅助开发的 Rust/C++ 内核——**最危险的 Bug 从来不是 Panic/Segfault，而是静默的数值漂移**：例如 `<=` 写成 `<`、撤单未按 `remaining_vol` 截断、OFI 价格档位迁移符号写反、开盘前挂单未入簿、或 `EPS`/NaN 边界处理不一致。这些 Bug 会让回测夏普虚高或完全失真，却极难通过肉眼审阅发现。

TickForge 将 **Golden Reference Oracle（黄金参考预言机）** 内置为一等公民：

- `tickforge.baselines.pandas_ref` 用纯 Python/Pandas 逐字实现 `CONTRACT.md` 第 2~4 节数学定义，追求 **绝对可读性与零优化技巧**，作为语义真值。
- `tickforge.parity`（及 `tickforge parity` CLI）在相同输入切片上同时运行 Rust One-Pass 与 Pandas Oracle，对全部 22 个因子逐一校验：
  - `nan_match`：NaN 掩码位置必须 **完全一致**；
  - `max_abs_err <= atol`（默认 `1e-7`）与 `max_rel_err <= rtol`（默认 `1e-6`）；
  - 若任意因子未通过，直接返回非零退出码并输出差异明细表/HTML 报告。
- GitHub Actions CI 在每次 push/PR 到 `main` 时自动执行该门禁，防止任何后续性能重构悄然破坏数学正确性。

---

## 4. 存储布局与代码分层边界

### 4.1 规范目录布局

```text
<data_dir>/
├── raw/date=YYYY-MM-DD/shard=XXXX.parquet          # Layer 0: 规范逐笔事件 (11 列)
├── meta/
│   ├── symbols.parquet                             # 标的元数据（行业/市值/昨收）
│   └── forward_returns_date=YYYY-MM-DD.parquet     # 诊断用前瞻收益率
├── atomic_1m/date=YYYY-MM-DD.parquet               # Layer 1: 1 分钟原子聚合缓存 (24 列)
├── stage1_daily/date=YYYY-MM-DD.parquet            # Layer 1: 日频核心列 + Stage-1 因子
└── stage2_panel/date=YYYY-MM-DD.parquet            # Stage 2: 衍生因子 + 截面标准化宽表
```

### 4.2 Rust / Python 职责边界

| 层级 | 模块 | 核心职责 |
|---|---|---|
| Rust 核心库 | `crates/tickforge-core` | `schema` / `session` / `simulator` / `orderbook` / `factors` / `io` / `engine`（确定性合成 L2、Arrow/Parquet 流式读写、`FactorMask`、LOB 回放、One-Pass Stage-1 与 `atomic_1m` 写出） |
| PyO3 胶水层 | `crates/tickforge-py` | 编译为 `tickforge._core`，仅做参数校验、错误映射与结果 dict 转换，不含业务逻辑 |
| Python 编排层 | `python/tickforge/` | 数据适配器与 `convert`、Stage-2 Polars 衍生因子与截面变换、IC/诊断、Pandas/Polars 基准、Parity 校验、Rich/HTML 报告与 Typer CLI |

---

## 5. 为什么拆分 Stage 1 与 Stage 2？

| 维度 | Stage 1 (Rust One-Pass) | Stage 2 (Polars LazyFrame) |
|---|---|---|
| 输入粒度 | 千万~亿级逐笔事件 (`raw/`) | 万~百万级聚合表 (`atomic_1m/` + `stage1_daily/`) |
| 计算特点 | 有状态、强顺序依赖（订单簿、撤单延迟、OFI） | 无状态/可向量化、跨标的截面聚合、回归中性化 |
| 迭代频率 | 低（微观结构基础原语相对稳定） | 高（研究人员每天尝试新组合、新窗口、新中性化） |
| 推荐工具 | Rust（修改后需 `maturin develop --release` 与 Parity 复核） | Python + Polars（秒级迭代，直接复用 Layer 1 缓存） |

通过这层切分，TickForge 同时兼顾了 **基础设施工程师对极致吞吐/确定性/内存上界的要求** 与 **量化研究员对敏捷迭代与表达力的要求**。
