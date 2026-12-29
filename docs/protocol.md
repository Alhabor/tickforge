# TickForge 标准化协议与接口规范 (v0.2.0)

本文档定义 TickForge v0.2.0 的 **4 套版本化核心数据协议** 与 **标准化插件扩展接口**。所有协议在 Rust 内核（`crates/tickforge-core`）、PyO3 边界（`crates/tickforge-py`）、Python 编排层（`python/tickforge`）与 Parquet 元数据之间保持严格一致，确保跨市场（A 股、美股、港股、Crypto 24/7、期货）零歧义互操作。

---

## 协议总览

| 协议标识符 | 存储路径 / 载体 | Schema 粒度 | 关键 Parquet KV 元数据 |
|---|---|---|---|
| `tickforge.l2_events.v1` | `raw/date=YYYY-MM-DD/shard=XXXX.parquet` | 11 列原语逐笔事件流 | —（由调用方 `MarketProfile` 解释尺度与时段） |
| `tickforge.atomic_bars.v1` | `atomic_bars/date=YYYY-MM-DD.parquet` | 24 列任意周期原子聚合 Bar（`bucket_idx: UInt32`） | `tickforge.schema`, `tickforge.market` |
| `tickforge.stage1_daily.v1` | `stage1_daily/date=YYYY-MM-DD.parquet` | 13 核心列 + 最多 22 个内置因子 | `tickforge.stage1` (JSON) |
| `MarketProfile` | `configs/markets/*.yaml` / PyO3 `market_json` / Parquet KV | 市场时钟、定点缩放、LOB 深度与中性化配置 | 嵌入于 `atomic_bars` 与 `stage1_daily` |

> **配套标的元数据 (`instruments`)**：默认存放于 `meta/symbols_date=YYYY-MM-DD.parquet`（优先时点快照）或 `meta/symbols.parquet`（亦兼容读取 `meta/instruments_date=YYYY-MM-DD.parquet`），规范列为 `symbol_id: UInt32`、`symbol: Utf8`、`exchange: Utf8`、`sector: Utf8`、`prev_close_ticks: Int32`、`mkt_cap: Float64`。为平滑兼容 v0.1.0 存量文件，适配器与中性化层自动识别历史列名 `industry` 与 `mkt_cap_yi`。

---

## 1. `tickforge.l2_events.v1` — 原语逐笔事件协议

Layer 0 输入协议采用与市场解耦的 **11 个定长原语列**，不包含任何交易所专属字符串或浮点价格，以便 Rust 引擎通过 Arrow `RecordBatch` 连续内存切片零拷贝消费。

### 1.1 列定义

| # | 列名 | Arrow 类型 | 取值域与语义 |
|---:|---|---|---|
| 1 | `symbol_id` | `UInt32` | 标的数字 ID（同一交易日内跨 shard 互斥） |
| 2 | `biz_seq` | `UInt64` | 单标的当日严格递增事件序号 |
| 3 | `timestamp_ms` | `Int64` | 市场本地时区当日午夜起算毫秒数，满足 `0 <= timestamp_ms < market.day_ms`（默认 `86_400_000`） |
| 4 | `event_type` | `UInt8` | `1 = ADD_ORDER`，`2 = CANCEL_ORDER`，`3 = TRADE` |
| 5 | `side` | `UInt8` | `1 = BID / ACTIVE_BUY`，`2 = ASK / ACTIVE_SELL`，`0 = AUCTION / UNKNOWN` |
| 6 | `order_type` | `UInt8` | `1 = LIMIT`，`2 = MARKET`，`0 = N/A` |
| 7 | `price_ticks` | `Int32` | 定点价格整数，真实价格 = `price_ticks * market.price_scale` |
| 8 | `volume` | `Int64` | 定点数量整数（严格 `> 0`），真实数量 = `volume * market.qty_scale` |
| 9 | `order_id` | `UInt64` | `ADD` / `CANCEL` 委托唯一 ID（非零）；`TRADE` 置 `0` |
| 10 | `bid_order_id` | `UInt64` | `TRADE` 买方委托 ID；非成交置 `0` |
| 11 | `ask_order_id` | `UInt64` | `TRADE` 卖方委托 ID；非成交置 `0` |

### 1.2 物理与经济不变量

任何实现或转换器产出的 `tickforge.l2_events.v1` 分片必须同时满足：

1. **标的互斥归属 (Disjoint Symbol Ownership)**：同一交易日内，每个 `symbol_id` 仅出现在一个 `shard=XXXX.parquet` 文件中，杜绝跨 shard Shuffle 与重复统计。
2. **局部严格有序 (Local Strict Ordering)**：每个 shard 内严格按 `(symbol_id ASC, biz_seq ASC)` 排序；单标的内 `biz_seq` 不得重复。
3. **非空与枚举合法性**：11 列均不允许 `null`；`event_type ∈ {1, 2, 3}`、`side ∈ {0, 1, 2}`、`order_type ∈ {0, 1, 2}`、`volume > 0`、`0 <= timestamp_ms < market.day_ms`。
4. **委托 ID 完整性**：
   - `ADD_ORDER` 禁止 `side == 0` 且禁止 `order_id == 0`；同一标的不允许存在重复活跃 `order_id`（重复直接报错拒绝，防止幽灵流动性）。
   - `CANCEL_ORDER` 禁止 `order_id == 0`；若 `order_id` 命中活动委托表，`actual_cancel = min(volume, remaining_vol)`（若 `volume == 0` 则视为全额撤单）并记录撤单延迟 `max(timestamp_ms - add_ts_ms, 0)`；未命中时回退使用事件自身 `side` 与 `max(volume, 0)`，`latency_ms = None`。
   - `TRADE` 的 `order_id` 为 `0`，仅通过 `bid_order_id` / `ask_order_id` 扣减活动委托剩余量。
5. **限价入簿不变量**：仅 `order_type == 1 (LIMIT)` 的 `ADD_ORDER` 挂入显示买/卖盘口；市价单（`order_type == 2`）仅登记于活动委托表以支持成交扣减与 IOC 残余撤单统计。
6. **全时段建簿、活跃时段统计**：`ADD`/`CANCEL`/`TRADE` 在全天所有时段（包括盘前集合竞价、午休挂撤单）均更新订单簿与 `last_valid_snap`；因子与 Bar 聚合仅在 `SessionClock.is_active(timestamp_ms)` 为真时累积。
7. **零前视与抗瞬态交叉**：
   - 成交前中间价 `pre_trade_mid` 必须严格在扣减买卖盘口 **之前** 从 `last_valid_snap` 读取。
   - 盘口有效条件为 `!bids.is_empty() && !asks.is_empty() && best_bid < best_ask`；瞬态交叉期间不覆写任一快照，也不发出价差/OFI 样本。

### 1.3 跨引擎经济缩放不变量（Rust = Pandas = Polars）

给定任意 `MarketProfile`，三套引擎必须采用完全一致的缩放公式：

```text
price         = (price_ticks as f64) * market.price_scale
qty           = (volume as f64) * market.qty_scale
notional      = price * qty * market.contract_multiplier
vwap          = safe_div(total_amount, (total_volume as f64) * market.qty_scale * market.contract_multiplier)
amihud_illiq  = mean(|r_b| / (bucket_notional * 1e-6 + EPS))
pre_trade_mid = 0.5 * (bid1_ticks + ask1_ticks) as f64 * market.price_scale
```

其中 `EPS = 1e-12`，`safe_div(u, v) = u / v if |v| > EPS else NaN`。
- 当 `qty_scale < 1`（如 Crypto `1e-4` 支持最小 `0.0001` 枚代币）或 `contract_multiplier > 1`（如股指期货 `300.0`）时，上述 `vwap` 公式始终精确还原计价货币下的成交均价。
- 相对比率类指标（`microprice_bias_bps`、`rel_quoted_spread_bps`、`effective_spread_bps`、`queue_imbalance_l1`、`depth_imbalance_l5`、`ofi_*_norm`）对 `price_scale` / `qty_scale` 天然无量纲不变。

---

## 2. `tickforge.atomic_bars.v1` — 任意周期原子聚合缓存协议

`atomic_bars/date=YYYY-MM-DD.parquet` 将高频逐笔事件压缩为按 `(symbol_id ASC, bucket_idx ASC)` 排列的可复用时间桶面板。v0.2.0 将 v0.1.0 的 `minute_idx: UInt16` 泛化为 `bucket_idx: UInt32`，支持任意 `bar_interval_ms`（例如 24/7 Crypto 1 秒 Bar = `86,400` 桶，或 5 秒 Bar = `17,280` 桶）。

### 2.1 列定义（共 24 列）

| 组别 | 列名 | Arrow 类型 | 语义与空值边界 |
|---|---|---|---|
| 主键 (3) | `date` | `Utf8` | 规范交易日 `YYYY-MM-DD` |
|  | `symbol_id` | `UInt32` | 标的数字 ID |
|  | `bucket_idx` | `UInt32` | `SessionClock.bucket_index(timestamp_ms)`，范围 `0..total_buckets - 1` |
| 行情 (6) | `open`, `high`, `low`, `close` | `Float64` | 计价货币价格；`n_trades == 0` 时为 `NaN` |
|  | `volume` | `Int64` | 原始定点整数成交量之和（真实数量 = `volume * qty_scale`） |
|  | `amount` | `Float64` | 名义成交额（`sum(price * qty * contract_multiplier)`，计价货币） |
| 资金流 (4) | `active_buy_amt`, `active_sell_amt` | `Float64` | 主动买 / 卖名义成交额；无成交为 `0.0` |
|  | `big_buy_amt`, `big_sell_amt` | `Float64` | 满足 `notional >= market.big_order_threshold` 的大单主动买 / 卖额 |
| 计数与委托 (5) | `n_trades`, `n_orders`, `n_cancels` | `UInt32` | 桶内活跃时段成交、新增委托、撤单笔数 |
|  | `cancel_vol`, `add_vol` | `Int64` | 桶内 `actual_cancel` 与新增委托定点总量 |
| 盘口快照 (6) | `end_bid1`, `end_ask1` | `Float64` | 桶内最后一次有效盘口买一/卖一价（计价货币）；`lob_updates == 0` 时为 `NaN` |
|  | `end_bid1_vol`, `end_ask1_vol` | `Int64` | 对应买一/卖一定点挂量；无更新为 `0` |
|  | `bucket_ofi_l1` | `Float64` | 桶内一档 CKS OFI 累计值；`lob_updates == 0` 时为 `NaN` |
|  | `avg_spread_bps` | `Float64` | 桶内有效相对价差算术均值（bps）；`lob_updates == 0` 时为 `NaN` |

> **输出过滤**：仅写出至少满足 `n_trades > 0 || n_orders > 0 || n_cancels > 0 || lob_updates > 0` 的活跃时间桶，避免静默时段或冷门标的产生稀疏膨胀。

### 2.2 Parquet KV 元数据

| Metadata Key | Value |
|---|---|
| `tickforge.schema` | `"tickforge.atomic_bars.v1"` |
| `tickforge.market` | JSON 序列化的 `MarketProfile` |

---

## 3. `tickforge.stage1_daily.v1` — 日频因子宽表协议

`stage1_daily/date=YYYY-MM-DD.parquet` 存放 Stage-1 Rust One-Pass 引擎的单日输出，按 `symbol_id ASC` 排序。

### 3.1 列定义（13 核心列 + 最多 22 个内置因子）

- **13 个固定核心列（严格保序）**：
  `date: Utf8`, `symbol_id: UInt32`, `n_events: UInt64`, `n_trades: UInt64`, `n_orders: UInt64`, `n_cancels: UInt64`, `open: Float64`, `high: Float64`, `low: Float64`, `close: Float64`, `total_volume: Int64`, `total_amount: Float64`, `vwap: Float64`。
- **最多 22 个内置因子列（`Float64`，按规范顺序排列）**：
  - `trade_flow` (8): `vwap_dev`, `active_buy_ratio`, `net_inflow_ratio`, `big_order_net_ratio`, `small_order_net_ratio`, `trade_count_imbalance`, `realized_vol_1m`, `amihud_illiq`
  - `order_flow` (6): `order_imbalance_amt`, `cancel_rate_vol`, `bid_cancel_rate`, `ask_cancel_rate`, `cancel_imbalance`, `mean_cancel_latency_ms`
  - `lob` (8): `ofi_l1_norm`, `ofi_l5_norm`, `queue_imbalance_l1`, `depth_imbalance_l5`, `microprice_bias_bps`, `rel_quoted_spread_bps`, `effective_spread_bps`, `book_depth_slope`

> **命名稳定性说明**：`realized_vol_1m` 保留稳定规范列名，以避免下游研究脚本与因子注册表发生破坏性变更；当 `market.bar_interval_ms != 60_000` 时，其实际计算周期由 Parquet KV 元数据中的 `market.bar_interval_ms` 唯一标识。

### 3.2 Parquet KV 元数据 (`tickforge.stage1`)

```json
{
  "engine_version": "0.2.0-v1",
  "schema_version": "tickforge.stage1_daily.v1",
  "market": { "...": "完整的 MarketProfile JSON" },
  "factors": ["vwap_dev", "..."],
  "big_order_threshold": 200000.0,
  "small_order_threshold": 40000.0
}
```

---

## 4. `MarketProfile` Schema 与 `SessionClock` 语义

`MarketProfile` 是 TickForge 跨语言的唯一市场定义，在 Rust (`crates/tickforge-core/src/market.rs`)、Python (`python/tickforge/market.py`)、YAML 配置 (`configs/markets/*.yaml`)、PyO3 `market_json` 以及 Parquet KV 元数据之间精确共享。

### 4.1 JSON / YAML Schema 示例

```json
{
  "name": "cn_a_share",
  "timezone": "Asia/Shanghai",
  "quote_currency": "CNY",
  "price_scale": 0.0001,
  "qty_scale": 1.0,
  "contract_multiplier": 1.0,
  "bar_interval_ms": 60000,
  "day_ms": 86400000,
  "sessions": [
    {"name": "morning", "start_ms": 34200000, "end_ms": 41400000},
    {"name": "afternoon", "start_ms": 46800000, "end_ms": 53820000}
  ],
  "pre_open_start_ms": 33300000,
  "lot_size": 100,
  "price_tick_step": 100,
  "price_limit_pct": 0.10,
  "lob_depth": 5,
  "ofi_weights": [1.0, 0.8, 0.6, 0.4, 0.2],
  "big_order_threshold": 200000.0,
  "small_order_threshold": 40000.0,
  "symbol_suffix": "CN",
  "neutralize_categorical": ["industry"],
  "neutralize_log_continuous": ["mkt_cap"]
}
```

### 4.2 校验不变量

| 字段 | 约束规则 |
|---|---|
| `price_scale`, `qty_scale`, `contract_multiplier` | 必须为有限浮点数且严格 `> 0.0` |
| `bar_interval_ms`, `day_ms` | 严格 `> 0`（`day_ms` 通常为 `86_400_000`） |
| `sessions` | 非空数组；每项满足 `0 <= start_ms < end_ms <= day_ms`；按升序排列且严格不重叠（`sessions[i].end_ms <= sessions[i+1].start_ms`） |
| `pre_open_start_ms` | 可选（24/7 连续市场如 Crypto 设为 `null`）；非空时须满足 `0 <= pre_open_start_ms <= sessions[0].start_ms` |
| `lob_depth` | v0.2.0 内置快照数组支持 `MAX_LOB_DEPTH = 5`，校验 `1 <= lob_depth <= 5`（协议设计预留至 10 档）；默认 `5` |
| `ofi_weights` | 长度必须等于 `lob_depth`；默认 `[1.0, 0.8, 0.6, 0.4, 0.2][..lob_depth]` |
| `big_order_threshold`, `small_order_threshold` | `>= 0.0`（计价货币名义金额阈值） |
| `lot_size`, `price_tick_step` | 整数 `>= 1` |
| `neutralize_categorical`, `neutralize_log_continuous` | 截面默认中性化暴露列名列表，可按市场或研究任务覆盖 |

### 4.3 `SessionClock` 派生时钟函数

对每个交易时段 `s = [start_ms, end_ms)`（左闭右开）：

```text
buckets_in_session(s) = (s.end_ms - s.start_ms + bar_interval_ms - 1) // bar_interval_ms  # 向上取整
offset[0]             = 0
offset[k + 1]         = offset[k] + buckets_in_session(sessions[k])
total_buckets         = sum(buckets_in_session)                                           # u32
```

- `is_active(ts_ms) -> bool`：当且仅当存在某个时段 `s` 使 `s.start_ms <= ts_ms < s.end_ms`。
- `bucket_index(ts_ms) -> Option<u32>`：命中时段 `s` 时返回 `Some(s.offset + ((ts_ms - s.start_ms) / bar_interval_ms) as u32)`，否则返回 `None`。
- **相对窗口辅助属性（供 Stage-2 跨市场复用）**：
  - `open_window_end_bucket`：`max(1, min(round(30 min / bar_interval_ms), total_buckets // 6))`（60s Bar 下 A 股 / 美股 / 港股 / Crypto 均为 `30`）
  - `close_window_start_bucket`：`total_buckets - open_window_end_bucket`（60s Bar 下分别为 `207` / `360` / `300` / `1410`）
  - `first_half_end_bucket`：多时段市场取 `sessions[1].offset`（A 股 `120`、港股 `150`、期货 `120`）；单时段市场取 `total_buckets // 2`（美股 `195`、Crypto `720`）

> 5 个内置市场预设完整对比与自定义 YAML 写法见 [docs/market-profiles.md](market-profiles.md)。

---

## 5. 标准化插件扩展接口

### 5.1 Rust 核心算子协议 (`crates/tickforge-core/src/operators/`)

原生 Stage-1 流式算子（契约概念上统称为 `StreamOperator`，在 Rust 模块中以零成本静态分发的 `FactorOperator` trait 落地）通过以下 4 个组件解耦事件回放与因子逻辑：

| 组件 | 职责 |
|---|---|
| `ReplayRequirements` | 声明 `needs_order_table: bool`、`needs_lob: bool`、`needs_bar_returns: bool`，由 `FactorMask` 按需启用以消除冗余状态维护 |
| `EventContext<'a>` | 向 `trade_flow` / `order_flow` / `lob_factors` 模块提供当前 `TickEvent`、`MarketProfile`、时间桶索引、`pre_trade_mid` 与可选快照引用 |
| `FactorOperator` (`StreamOperator` 契约) | 统一因子生命周期抽象，配合 `SymbolAccumulator` 内的零成本静态分发，热循环无虚表开销、无堆分配 |
| `OperatorCatalog` | 注册内置算子的元信息（`name`、`group`、`requires_lob`、`requires_order_table`、`description`），直接驱动 PyO3 `list_builtin_factors()` 与 CLI `tickforge factors` |

### 5.2 Python 插件协议 (`python/tickforge/contracts.py`)

| 协议 / 装饰器 | 规范签名与说明 |
|---|---|
| `MarketProfile` | Pydantic v2 模型；提供 `MarketProfile.preset(name)`、`MarketProfile.from_yaml(path)`、`MarketProfile.resolve(spec)`、`to_rust_json()` 与 `list_market_presets()`（Python 侧返回预设名列表，PyO3 侧返回 dict 列表） |
| `FeedAdapterProtocol` / `DataAdapter` | 抽象数据源适配接口，要求实现 `discover_dates()`、`get_shard_paths(date)`、`load_symbols(date=None)` 与 `load_forward_returns(date)` |
| `SchemaMapping.preset(name)` | 内置映射预设：`"canonical"`、`"cn_sse_merged"`、`"cn_szse_split"`、`"us_itch_csv"`、`"crypto_l2"` |
| `@stage2_factor(...)` | `@stage2_factor(name, description, requires_atomic_bars=True, requires_lob=False)`；推荐签名 `fn(atomic: pl.DataFrame \| None, daily: pl.DataFrame, market: MarketProfile) -> pl.Expr \| pl.DataFrame`，同时通过签名检查向后兼容 2 参数 `fn(atomic, daily)` |
| `@register_transform(name, description)` | 标准化 Stage-2 截面变换注册表（遵循 `CrossSectionalTransformProtocol`: `fn(df: pl.DataFrame, factor_cols: Sequence[str], /) -> pl.DataFrame`；内置 `winsorize_mad`、`cs_rank`、`cs_zscore`、`neutralize_exposures`，历史名称 `neutralize_industry_mktcap` 自动别名映射至 `neutralize_exposures`） |
| `NeutralizationConfig` | 通用暴露配置：`categorical_cols: list[str]`、`continuous_cols: list[str]`、`log_continuous_cols: list[str]` |

### 5.3 PyO3 边界协议 (`tickforge._core` v0.2.0)

所有热循环完全驻留在 Rust 且释放/不触碰 GIL，Python 仅通过 6 个粗粒度函数跨界通信：

- `engine_info() -> dict[str, Any]`（新增 `schema_version`、`builtin_markets`）
- `list_builtin_factors() -> list[dict[str, Any]]`
- `list_market_presets() -> list[dict[str, Any]]`
- `generate_synthetic_day(..., market_json: str | None = None) -> dict[str, Any]`
- `run_stage1_day(..., big_order_threshold: float | None = None, small_order_threshold: float | None = None, market_json: str | None = None) -> dict[str, Any]`（阈值传 `None` 时自动采用 `market` 中的默认值）
- `replay_symbol_lob(shard_path, symbol_id, max_snapshots=500, market_json: str | None = None) -> list[dict[str, Any]]`

> 当 `market_json` 为 `None` 时，引擎默认使用 `cn_a_share` 预设以保持 v0.1.0 向后兼容。

---

## 6. 数值一致性验收标准 (Numerical Parity)

任何内置市场预设下的 Stage-1 实现与改动，均须通过 `tickforge parity --market <name>` 与纯 Python/Pandas Golden Reference（`tickforge.baselines.pandas_ref`）的交叉验证：

1. **5 项整数计数精确相等**：`n_events`、`n_trades`、`n_orders`、`n_cancels`、`total_volume` 逐行 `diff == 0`；
2. **NaN 掩码精确一致**：所有浮点列 `rust_isnan == pandas_isnan`；
3. **误差上界受控**：非 NaN 样本满足 $|r_i - p_i| \le \text{atol} + \text{rtol} \cdot |p_i|$（默认 `atol=1e-7`, `rtol=1e-6`）。

---

## 相关文档

- [市场配置指南 (`docs/market-profiles.md`)](market-profiles.md)
- [扩展算子与变换 (`docs/extending-operators.md`)](extending-operators.md)
- [真实数据接入指南 (`docs/adapter-guide.md`)](adapter-guide.md)
- [因子数学规范 (`docs/factor-spec.md`)](factor-spec.md)
- [架构设计文档 (`docs/architecture.md`)](architecture.md)
