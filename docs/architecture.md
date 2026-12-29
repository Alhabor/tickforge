# TickForge 架构设计文档 (v0.2.0)

本文档从系统工程与量化微观结构双重视角，完整说明 TickForge 作为 **通用、跨市场高频逐笔与订单簿因子计算引擎** 的三层数据流、`MarketProfile` 抽象、瓶颈建模、核心设计权衡与数值一致性保障机制。

---

## 1. 总体架构与三层数据流

TickForge 采用 **市场配置与执行内核解耦、Rust 逐笔流式底座 + Polars 截面研究层分层** 的架构，通过统一的 **`MarketProfile` + `SessionClock`** 原生支持中国 A 股（`cn_a_share`）、美股（`us_equity`）、港股（`hk_equity`）、加密货币 24/7（`crypto_24x7`）与期货（`cn_futures`）及任意自定义市场：

- **Layer 0（`tickforge.l2_events.v1`）**：按交易日分区、按 `symbol_id` 互斥分片的 11 列原语逐笔事件库，满足严格的 `(symbol_id ASC, biz_seq ASC)` 排序不变量。
- **Stage 1（Rust One-Pass + LOB Replay）**：基于 `parquet`/`arrow` 原生列流、`SessionClock` 动态时段桶与 `rayon` 有界并发，单次扫描同步完成 22 个内置高频因子累积、可选 Top-5 订单簿确定性回放，以及任意周期 `atomic_bars` 缓存构建。
- **Layer 1（`tickforge.atomic_bars.v1` + `tickforge.stage1_daily.v1`）**：将高频事件压缩为可复用的 `atomic_bars`（`bucket_idx: UInt32`，支持 1s / 5s / 15s / 60s / 300s 任意周期）与日频 `stage1_daily` 因子宽表，Parquet KV 元数据内嵌完整 `MarketProfile`，研究迭代无需重扫原始逐笔数据。
- **Stage 2（Polars Derived & Cross-Sectional）**：基于 `polars.LazyFrame` 与 `MarketProfile` 相对窗口属性计算 8 个（及用户扩展的 `@stage2_factor`）衍生因子与可插拔截面变换（`winsorize_mad`、`cs_rank`、`cs_zscore`、`neutralize_exposures`）。
- **Diagnostics & Reports**：输出因子 IC / RankIC / 覆盖率诊断与独立 HTML 报告，并由纯 Python/Pandas Golden Reference 驱动跨市场数值一致性门禁。

```mermaid
flowchart TD
    MP["MarketProfile & SessionClock\n(cn_a_share | us_equity | hk_equity |\ncrypto_24x7 | cn_futures | custom.yaml)"]

    subgraph L0["Layer 0: Canonical Raw Storage (tickforge.l2_events.v1)"]
        RAW["raw/date=YYYY-MM-DD/shard=XXXX.parquet\n(11 primitive cols, symbol_id ASC, biz_seq ASC)"]
        META["meta/symbols.parquet (sector, mkt_cap)\nmeta/forward_returns_date=YYYY-MM-DD.parquet"]
    end

    subgraph S1["Stage 1: Rust One-Pass Engine (tickforge-core)"]
        SCHED["Bounded-Concurrency Rayon Pool\n(1 shard batch per worker, O(num_threads) RAM)"]
        ARROW["Zero-Copy Arrow Primitive Streaming\n(columnar typed slices, no row objects)"]
        MASK["FactorMask & ReplayRequirements Dispatch\n(trade_flow | order_flow | lob)"]
        LOB["Deterministic L2 LOB Replay\n(Order Map + BTreeMap + Top-5 Snapshots)"]
        AGG["Per-Symbol Accumulators\n(22 built-in factors + SessionClock buckets)"]
    end

    subgraph L1["Layer 1: Reusable Materialized Cache"]
        AB["atomic_bars/date=YYYY-MM-DD.parquet\n(24 cols, bucket_idx: UInt32, tickforge.atomic_bars.v1)"]
        S1D["stage1_daily/date=YYYY-MM-DD.parquet\n(13 core cols + 22 factors, tickforge.stage1_daily.v1)"]
    end

    subgraph S2["Stage 2: Polars Research Layer"]
        DERIVED["8 Built-in + @stage2_factor\n(market-relative buckets over Layer 1)"]
        CS["@register_transform\nwinsorize_mad / cs_rank / cs_zscore / neutralize_exposures"]
        S2P["stage2_panel/date=YYYY-MM-DD.parquet"]
    end

    subgraph QA["Verification & Reporting"]
        ORACLE["Pandas Golden Reference\n(tickforge.baselines.pandas_ref)"]
        PARITY["Multi-Market Parity Gate\n(atol=1e-7, rtol=1e-6, NaN exact match)"]
        DIAG["Diagnostics & HTML Report\n(tickforge.reporting)"]
    end

    MP --> S1
    MP --> S2
    MP -.-> ORACLE

    RAW --> SCHED --> ARROW --> MASK
    MASK -->|"order_flow or lob"| LOB
    MASK --> AGG
    LOB --> AGG
    AGG --> AB
    AGG --> S1D

    AB --> DERIVED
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

Python 编排层仅通过 `tickforge._core` 的 6 个粗粒度接口跨越 FFI 边界（`engine_info`、`list_builtin_factors`、`list_market_presets`、`generate_synthetic_day`、`run_stage1_day`、`replay_symbol_lob`），以 `market_json: str | None` 一次性下发 `MarketProfile`。热循环（逐笔事件解析、订单簿维护、因子累积、Parquet 写出）完全驻留在 `tickforge-core` 内，**不触碰 Python GIL、不构造任何 Python 对象**。

---

## 2. 为什么朴素 Pandas 会在全市场逐笔数据上崩盘

无论面对 **5,000 只 A 股/美股全市场日盘**，还是 **24/7 全天候 Crypto 永续合约**，单日事件量都极易达到 $10^7 \sim 10^8+$ 行：

- **中等合成基准**：`5,000` 标的 × `4,000` 事件/标的 = `2.0 × 10^7` 事件/日；
- **真实活跃市场**：A 股 / 美股 ITCH / 头部 Crypto 币对单日可达 `1.5 × 10^8 ~ 5 × 10^8+` 条委托、撤单与成交。

朴素 Pandas 流水线会在以下四个维度同时撞墙：

| 瓶颈维度 | 朴素 Pandas 行为 | 大规模场景后果 | TickForge 解法 |
|---|---|---|---|
| **I/O 放大 (I/O Amplification)** | 每新增一个因子，重新 `read_parquet()` 扫描全天原始事件或重复过滤分组 | 22 个因子 ≈ 多次全量扫盘与重复解码，磁盘带宽与 CPU 解压时间线性爆炸 | 列式分片 + **One-Pass `FactorMask` 共享 I/O**：扫描 1 次同时产出 1~22 个因子与 `atomic_bars` |
| **GIL 串行瓶颈** | `groupby(symbol_id).apply(...)` 与 Python 级 LOB 回放循环受制于 GIL，无法真多核并行 | 多核机器 CPU 利用率徘徊在单核 100%，其余核心空闲 | `rayon` 线程池原生并发，跨 shard 无共享可变状态、无锁竞争 |
| **Python 对象内存膨胀** | `iterrows()`、Python `dict`/`tuple` 存储活动委托、Pandas 索引与中间 copy 导致每条事件/委托占用数十至数百字节 | 全量 DataFrame + 中间 groupby 切片 + Python order dict 轻松突破数十 GB，触发 OOM | 零拷贝 Arrow primitive array 切片 + 紧凑定点数 (`i32`/`i64`/`u64`) + `rustc-hash::FxHashMap` |
| **内存与标的数强耦合** | 一次性将全市场事件和所有标的的中间态加载到内存 | 内存需求 $O(N_{\text{symbols}} \times E_{\text{per\_symbol}})$，扩标或拉长 24/7 时段即崩溃 | **有界并发分片调度**：内存上界 $O(\text{num\_threads})$，与标的数量 $N$ 基本解耦 |

> **关键认知**：高频因子研究里最昂贵的往往不是浮点乘加，而是 **反复反序列化字节流 + 缓存不友好的指针追逐 + Python 运行时调度**。因此 TickForge 把优化重心放在数据布局、单次扫描调度、定点尺度编码与紧凑状态机上。

---

## 3. TickForge 五大核心工程设计

### 3.1 列式按标的哈希分片 Parquet + 零拷贝 Arrow Primitive Streaming

`raw/date=YYYY-MM-DD/shard=XXXX.parquet` 强制满足两个物理不变量：

1. **标的唯一归属 (Disjoint Symbol Ownership)**：同一交易日内，每个 `symbol_id` **仅出现在一个** shard 文件中（如 `symbol_id % num_shards` 确定性分配）。这意味着不同 shard 之间完全无数据依赖，无需任何跨线程 Shuffle 或归并排序。
2. **局部有序 (Local Strict Ordering)**：每个 shard 内部严格按 `(symbol_id ASC, biz_seq ASC)` 排列。引擎按顺序流式扫描时，一旦检测到 `symbol_id` 切换，即可立刻 finalize 上一只标的的所有 22 个因子与 `atomic_bars` 桶，并释放其全部状态。

数据读取层直接使用 `parquet` + `arrow` crate 的 `RecordBatch` 列读取器，按列强转为原始类型数组切片：

- 价格统一采用定点数 `price_ticks: Int32`（真实价格 = `price_ticks * market.price_scale`），作为 `BTreeMap<i32, i64>` 的键彻底消除浮点精度漂移与哈希不一致问题；
- 数量统一采用定点数 `volume: Int64`（真实数量 = `volume * market.qty_scale`），原生支持 **Crypto 碎片数量**（如 `qty_scale = 1e-4` 表示最小 `0.0001` 枚）；
- 仅在计算名义金额、收益率、VWAP 与最终导出时按 `notional = price * qty * market.contract_multiplier` 转换为 `f64`，同时兼容 **股指/商品期货合约乘数**。

### 3.2 共享 I/O 的 One-Pass 多因子分发 (`FactorMask` + `ReplayRequirements`)

TickForge 为 22 个内置 Stage-1 因子构建了位掩码与依赖解析机制（`FactorMask` + `ReplayRequirements`）：

- **Family A (`trade_flow`, 8 因子)**：`needs_lob = false`；仅需活跃时段成交与 `atomic_bars` 桶聚合。
- **Family B (`order_flow`, 6 因子)**：`needs_lob = false`；但 `actual_cancel` 截断与 `mean_cancel_latency_ms` 需要跟踪活动委托表 (`needs_order_table = true`)。
- **Family C (`lob`, 8 因子)**：`needs_lob = true`；需要同时维护 `orders`、`bids`/`asks` `BTreeMap` 以及 `last_valid_snap` / `prev_continuous_snap`。

按需激活规则：

```text
needs_order_table = any_order_flow_enabled || any_lob_enabled  # 或按协议校验活跃 order_id
needs_lob         = any_lob_enabled (or explicit override)
```

这样带来两个直接工程收益：

1. **只算 `trade_flow` 时零 LOB 开销**：直接跳过红黑树盘口维护与 OFI 计算，吞吐量进一步跃升。
2. **共享 I/O 缩放近乎平坦**：在同属 LOB 模式下，一次任务选择 1 个、8 个还是全部 22 个因子，Parquet 解压、Arrow 批次遍历与订单簿状态维护只执行 **1 次**。

### 3.3 有界并发的 Rayon 分片调度 ($O(\text{num\_threads})$ 内存上界)

```mermaid
flowchart LR
    Q["Shard Work Queue\nshard=0000 .. shard=K-1"]
    W1["Rayon Worker 1\n1 RecordBatch + 1 SymbolState"]
    W2["Rayon Worker 2\n1 RecordBatch + 1 SymbolState"]
    WN["Rayon Worker T\n1 RecordBatch + 1 SymbolState"]
    OUT["Compact Daily Rows + atomic_bars Rows\nSort by symbol_id ASC & Write Parquet"]

    Q --> W1
    Q --> W2
    Q --> WN
    W1 -->|"emit summaries only"| OUT
    W2 -->|"emit summaries only"| OUT
    WN -->|"emit summaries only"| OUT
```

每个 worker 线程的峰值工作集严格有界：

$$\text{RAM}_{\text{peak}} = O\!\left(T \cdot \big(B_{\text{batch}} + S_{\text{single\_symbol}}\big) + N_{\text{symbols}} \cdot F_{\text{summary}}\right)$$

其中 $T$ 为并发线程数，$B_{\text{batch}}$ 为单个 Arrow `RecordBatch` 缓冲大小，$S_{\text{single\_symbol}}$ 为单只标的当日活动委托表、盘口 `BTreeMap` 与 `SessionClock` 桶数组（处理完该标的即释放），$N_{\text{symbols}} \cdot F_{\text{summary}}$ 为极小的日频汇总表。

### 3.4 确定性 L2 订单簿回放与瞬态交叉盘口 (Transient Cross) 处理

在深/上交所（SZSE/SSE）逐笔数据、美股 Nasdaq ITCH 撮合流以及部分交易所 Crypto 逐笔增量中，激进委托或市价单往往先于与之成交的 `TRADE` 消息到达，导致本地簿出现短暂的 **`best_bid >= best_ask` 瞬态交叉**。

TickForge 通过 **全时段事件更新 + 双快照门控** 解决该问题，并保证 **严格零前视 (Zero Lookahead)**：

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
    alt clock.is_active(timestamp_ms) and curr_snap != prev_continuous_snap
        PC->>S: Compute CKS OFI_L1 / OFI_L5 (if prev exists)
        B->>S: Accumulate QI_L1, DI_L5, Microprice, Spread, Slope
        B->>PC: prev_continuous_snap = curr_snap
    end
```

两条核心不变量：

1. **`last_valid_snap`（全时段更新，含盘前集合竞价 / 盘前时段）**：仅在 `!bids.is_empty() && !asks.is_empty() && best_bid < best_ask` 时更新；确保开盘第一笔成交即可引用有效的 `pre_trade_mid`。
2. **`prev_continuous_snap`（仅在 `SessionClock.is_active(ts_ms)` 更新）**：只有当盘口有效 **且** Top-5 完整快照发生变化时，才计算 Cont-Kukanov-Stoikov 多档 OFI 并累加微观结构指标。

> **跨市场时段兼容**：在非活跃时段（如 A 股/港股午休、集合竞价、期货休盘），未成交限价单仍真实留在簿上，因此 `ADD`/`CANCEL`/`TRADE` 仍全时段维护 `orders`/`bids`/`asks`；对 24/7 Crypto（`sessions: [[0, 86_400_000]]`, `pre_open_start_ms: null`），所有事件自然落入活跃时段。

### 3.5 跨市场数值一致性纪律 (Numerical Parity Discipline)

高频内核最危险的 Bug 从来不是 Panic，而是静默的数值漂移（例如 `qty_scale` / `contract_multiplier` 漏乘、撤单未按 `remaining_vol` 截断、OFI 符号写反、或跨市场窗口硬编码）。

TickForge 将 **Golden Reference Oracle** 内置为一等公民，并在 CI 中对 **多个差异化市场预设**（如整数股票 `cn_a_share` + 碎片数量 24/7 `crypto_24x7`）自动执行校验：

- `tickforge.baselines.pandas_ref` 接收完全相同的 `MarketProfile`，用直白的纯 Python/Pandas 逐字实现 `docs/factor-spec.md` 定义；
- `tickforge parity --market <name>` 逐列验证 5 项整数精确相等、NaN 掩码精确一致以及 `atol=1e-7`, `rtol=1e-6` 浮点误差上界；
- 任意列不通过直接返回非零退出码并输出差异明细表 / HTML 报告。

---

## 4. 存储布局与代码分层边界

### 4.1 规范目录布局

```text
<data_dir>/
├── raw/date=YYYY-MM-DD/shard=XXXX.parquet          # Layer 0: tickforge.l2_events.v1 (11 列)
├── meta/
│   ├── symbols.parquet                             # 标的元数据 (sector / mkt_cap; 兼容 industry / mkt_cap_yi)
│   └── forward_returns_date=YYYY-MM-DD.parquet     # 诊断用前瞻收益率
├── atomic_bars/date=YYYY-MM-DD.parquet             # Layer 1: tickforge.atomic_bars.v1 (24 列, bucket_idx: UInt32)
├── stage1_daily/date=YYYY-MM-DD.parquet            # Layer 1: tickforge.stage1_daily.v1 (13 核心 + 22 因子)
└── stage2_panel/date=YYYY-MM-DD.parquet            # Stage 2: 衍生因子 + 截面变换宽表
```

### 4.2 Rust / Python 职责边界

| 层级 | 模块 | 核心职责 |
|---|---|---|
| Rust 核心库 | `crates/tickforge-core` | `market` / `schema` / `session` / `simulator` / `orderbook` / `factors`（及 `operators` 算子契约）/ `io` / `engine` |
| PyO3 胶水层 | `crates/tickforge-py` | 编译为 `tickforge._core`，接收 `market_json` 并做参数校验、错误映射与 dict 转换，不含业务逻辑 |
| Python 编排层 | `python/tickforge/` | `market.py` / `contracts.py` / 数据适配器与 `SchemaMapping.preset(...)` / Stage-2 Polars 与 `@register_transform` / 诊断 / Pandas & Polars 基准 / Parity / HTML 报告 / Typer CLI |

---

## 5. 为什么拆分 Stage 1 与 Stage 2？

| 维度 | Stage 1 (Rust One-Pass) | Stage 2 (Polars LazyFrame) |
|---|---|---|
| 输入粒度 | 千万~亿级逐笔事件 (`raw/`) | 万~百万级聚合表 (`atomic_bars/` + `stage1_daily/`) |
| 计算特点 | 有状态、强顺序依赖（订单簿、撤单延迟、OFI） | 无状态/可向量化、跨标的截面聚合、暴露回归中性化 |
| 迭代频率 | 低（微观结构基础原语相对稳定） | 高（研究员每天尝试新组合、相对窗口与自定义中性化） |
| 推荐工具 | Rust（修改后需 `maturin develop --release` 与跨市场 Parity 复核） | Python + Polars（秒级迭代，直接复用 Layer 1 缓存） |

通过这层切分，TickForge 同时兼顾了 **基础设施工程师对极致吞吐/跨市场确定性/内存上界的要求** 与 **量化研究员对敏捷迭代与表达力的要求**。

---

## 相关文档

- [标准化协议与插件接口 (`docs/protocol.md`)](protocol.md)
- [市场配置指南 (`docs/market-profiles.md`)](market-profiles.md)
- [因子数学规范 (`docs/factor-spec.md`)](factor-spec.md)
- [真实数据接入指南 (`docs/adapter-guide.md`)](adapter-guide.md)
- [扩展算子与变换 (`docs/extending-operators.md`)](extending-operators.md)
