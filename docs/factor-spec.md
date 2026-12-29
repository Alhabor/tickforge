# TickForge 因子数学规范 (v0.1.0)

本文档为 TickForge 全部计算语义的权威数学参考，与 `CONTRACT.md`（冻结接口规范）、Rust 引擎（`crates/tickforge-core`）以及 Pandas Golden Reference（`tickforge.baselines.pandas_ref`）保持 100% 一致。

---

## 1. 全局数值约定与交易时钟

### 1.1 定点价格与安全除法

- **定点价格**：原始事件 `price_ticks: Int32` 以 `0.0001 RMB` 为最小单位（`1 分钱 = 100 ticks`）。
  $$\text{price\_rmb} = \text{price\_ticks} \times 10^{-4}, \qquad \text{amt} = \text{price\_rmb} \times \text{volume}$$
- **容差常量**：$\varepsilon = 10^{-12}$。
- **安全除法**：
  $$\operatorname{safe\_div}(u, v) = \begin{cases} u / v, & |v| > \varepsilon \\ \mathrm{NaN}, & |v| \le \varepsilon \end{cases}$$
- **默认大小单阈值**（可通过参数覆盖）：
  - 大单：`big_order_threshold_rmb = 200_000.0`（$\text{amt} \ge 200{,}000$ 元）
  - 小单：`small_order_threshold_rmb = 40_000.0`（$\text{amt} < 40{,}000$ 元）

### 1.2 A 股交易时钟与分钟桶 (`minute_bucket`)

时间戳 `timestamp_ms: Int64` 为 Asia/Shanghai 当日午夜起算的毫秒数：

| 常量 | 毫秒值 | 墙钟时间 | 说明 |
|---|---:|---|---|
| `CALL_OPEN_START` | `33_300_000` | `09:15:00.000` | 开盘集合竞价起始 |
| `AM_START` | `34_200_000` | `09:30:00.000` | 上午连续竞价起始（含） |
| `AM_END` | `41_400_000` | `11:30:00.000` | 上午连续竞价结束（不含） |
| `PM_START` | `46_800_000` | `13:00:00.000` | 下午连续竞价起始（含） |
| `PM_END` | `53_820_000` | `14:57:00.000` | 下午连续竞价结束（不含） |

- **连续竞价过滤**：
  $$\operatorname{is\_continuous}(t) \iff (t \in [\text{AM\_START}, \text{AM\_END})) \lor (t \in [\text{PM\_START}, \text{PM\_END}))$$
- **分钟桶映射**（共 `237` 个桶，索引 `0..236`）：
  $$\operatorname{minute\_bucket}(t) = \begin{cases} \lfloor (t - \text{AM\_START}) / 60{,}000 \rfloor \in [0, 119], & t \in [\text{AM\_START}, \text{AM\_END}) \\ 120 + \lfloor (t - \text{PM\_START}) / 60{,}000 \rfloor \in [120, 236], & t \in [\text{PM\_START}, \text{PM\_END}) \\ \mathrm{None}, & \text{otherwise} \end{cases}$$

> **重要语义区分**：**订单簿状态变更**（`orders`、`bids`、`asks` 及 `last_valid_snap`）在 **全时段所有事件** 上执行；而 **因子累加器与核心统计量**（`n_events`、`n_trades`、OHLCV、OFIs、LOB 均值、`atomic_1m`）**严格仅在 `is_continuous(timestamp_ms)` 为真时** 执行。

---

## 2. 确定性 L2 订单簿回放规则

每只标的维护独立状态：
- `orders`: `HashMap<u64, { side: u8, price_ticks: i32, remaining_vol: i64, add_ts_ms: i64 }>`
- `bids`: `BTreeMap<i32, i64>`（`price_ticks -> resting_vol > 0`，买一为最大键）
- `asks`: `BTreeMap<i32, i64>`（`price_ticks -> resting_vol > 0`，卖一为最小键）
- `last_valid_snap: Option<LobSnapshot>`（全时段更新，含集合竞价）
- `prev_continuous_snap: Option<LobSnapshot>`（仅在连续竞价更新）

其中 `LobSnapshot` 为 Top-5 档位数组（买盘按价格降序、卖盘按价格升序；不足 5 档以 `(0, 0)` 补零）：
- `bids: [(i32, i64); 5]`
- `asks: [(i32, i64); 5]`
- 相等判定：`a.bids == b.bids && a.asks == b.asks`。

### 2.1 三类事件的状态迁移（全时段执行）

1. **`ADD_ORDER (event_type = 1)`**：
   - 校验同一标的当日不存在重复活跃 `order_id`（重复则立即报错，防止幽灵流动性）。
   - 向 `orders` 插入 `order_id -> { side, price_ticks, remaining_vol: volume, add_ts_ms: timestamp_ms, resting: order_type == 1 }`。
   - **仅当 `order_type == 1 (LIMIT)` 时**挂入显示盘口：`side == 1` 累加 `bids[price_ticks] += volume`，`side == 2` 累加 `asks[price_ticks] += volume`；市价单 (`order_type == 2`) 仅跟踪活动委托表以支持成交扣减与 IOC 残余撤单统计，**绝不污染显示买卖档位**。
2. **`CANCEL_ORDER (event_type = 2)`**：
   - 在 `orders` 中查找 `order_id`：
     - **命中活动委托**：
       - `actual_cancel = if volume > 0 { min(volume, remaining_vol) } else { remaining_vol }`
       - `latency_ms = Some(max(timestamp_ms - add_ts_ms, 0))`
       - `cancel_side = entry.side`
       - 扣减 `entry.remaining_vol` 与 `bids/asks[entry.price_ticks]`；档位量 $\le 0$ 时删除档位，委托剩余量 $= 0$ 时从 `orders` 移除。
     - **未命中活动委托**：
       - `actual_cancel = max(volume, 0)`，`latency_ms = None`，`cancel_side = event.side`。
3. **`TRADE (event_type = 3)`**：
   - **严格先于状态变更** 读取成交前中间价（零前视）：
     $$\text{pre\_trade\_mid} = \text{last\_valid\_snap.map}\!\left(s \mapsto 0.5 \cdot (s.\text{bids}[0].p + s.\text{asks}[0].p) \times 10^{-4}\right)$$
   - 若 `bid_order_id` 在 `orders` 中：扣减 `dec = min(volume, entry.remaining_vol)` 并同步清理空档位与已完结委托。
   - 若 `ask_order_id` 在 `orders` 中：同理扣减买/卖对应侧与清理。

### 2.2 事件后盘口有效性检查与瞬态交叉过滤

定义有效盘口条件：

$$\text{valid} \iff \neg\text{bids.is\_empty()} \land \neg\text{asks.is\_empty()} \land (\text{best\_bid} < \text{best\_ask})$$

仅当 `valid` 成立时构造 `curr_snap`：
1. 始终更新 `last_valid_snap = Some(curr_snap)`（全时段）。
2. 若 `is_continuous(timestamp_ms)` 且 `curr_snap != prev_continuous_snap`（或 `prev_continuous_snap` 为 `None`）：
   - 若存在 `prev_continuous_snap`，计算 CKS 多档 OFI 并累加（见第 3 节）。
   - 累加盘口快照统计量并 `lob_sample_count += 1`，同时更新当前分钟桶的 `lob_updates`、`spread_bps_sum`、`end_bid1`、`end_ask1`、`end_bid1_vol`、`end_ask1_vol`。
   - 更新 `prev_continuous_snap = Some(curr_snap)`。

瞬态交叉（`best_bid >= best_ask`）或单边空簿期间，**不覆写任一快照，也不输出任何 OFI 或价差样本**。

---

## 3. Cont-Kukanov-Stoikov (CKS) 多档订单流失衡 (OFI) 方程

当连续竞价内产生新旧两个不同有效快照 $(P^{\text{prev}}, Q^{\text{prev}}) \to (P^{\text{curr}}, Q^{\text{curr}})$ 时，对每一档 $k \in \{0, 1, 2, 3, 4\}$ 定义买侧与卖侧净流量：

买侧第 $k$ 档（价格用 $p_k^b$、挂量用 $q_k^b$ 表示，空档记 $p=0$）：

$$e_b^{(k)} = \begin{cases} q_k^{b,\text{curr}}, & p_k^{b,\text{prev}} > 0,\, p_k^{b,\text{curr}} > 0,\, p_k^{b,\text{curr}} > p_k^{b,\text{prev}} \\ q_k^{b,\text{curr}} - q_k^{b,\text{prev}}, & p_k^{b,\text{prev}} > 0,\, p_k^{b,\text{curr}} > 0,\, p_k^{b,\text{curr}} = p_k^{b,\text{prev}} \\ -q_k^{b,\text{prev}}, & p_k^{b,\text{prev}} > 0,\, p_k^{b,\text{curr}} > 0,\, p_k^{b,\text{curr}} < p_k^{b,\text{prev}} \\ q_k^{b,\text{curr}}, & p_k^{b,\text{prev}} = 0,\, p_k^{b,\text{curr}} > 0 \\ -q_k^{b,\text{prev}}, & p_k^{b,\text{prev}} > 0,\, p_k^{b,\text{curr}} = 0 \\ 0, & p_k^{b,\text{prev}} = 0,\, p_k^{b,\text{curr}} = 0 \end{cases}$$

卖侧第 $k$ 档（注意价格改善方向与买侧相反：卖价**下降**为卖盘增强）：

$$e_a^{(k)} = \begin{cases} q_k^{a,\text{curr}}, & p_k^{a,\text{prev}} > 0,\, p_k^{a,\text{curr}} > 0,\, p_k^{a,\text{curr}} < p_k^{a,\text{prev}} \\ q_k^{a,\text{curr}} - q_k^{a,\text{prev}}, & p_k^{a,\text{prev}} > 0,\, p_k^{a,\text{curr}} > 0,\, p_k^{a,\text{curr}} = p_k^{a,\text{prev}} \\ -q_k^{a,\text{prev}}, & p_k^{a,\text{prev}} > 0,\, p_k^{a,\text{curr}} > 0,\, p_k^{a,\text{curr}} > p_k^{a,\text{prev}} \\ q_k^{a,\text{curr}}, & p_k^{a,\text{prev}} = 0,\, p_k^{a,\text{curr}} > 0 \\ -q_k^{a,\text{prev}}, & p_k^{a,\text{prev}} > 0,\, p_k^{a,\text{curr}} = 0 \\ 0, & p_k^{a,\text{prev}} = 0,\, p_k^{a,\text{curr}} = 0 \end{cases}$$

单步第 $k$ 档 OFI 与五档线性衰减加权 OFI（权重 $w = [1.0, 0.8, 0.6, 0.4, 0.2]$）：

$$\mathrm{OFI}^{(k)}_t = e_b^{(k)} - e_a^{(k)}, \qquad \mathrm{OFI}^{L5}_t = \sum_{k=0}^{4} w_k \, \mathrm{OFI}^{(k)}_t$$

逐日累加：
- `ofi_l1_sum += ofi_0`；`ofi_l1_abs_sum += |ofi_0|`；当前分钟桶 `minute_ofi_l1 += ofi_0`
- `ofi_l5_sum += ofi_l5_step`；`ofi_l5_abs_sum += |ofi_l5_step|`

---

## 4. `stage1_daily` 核心元数据列与 22 个内置因子

### 4.1 固定核心元数据列（共 13 列，严格保序）

`date: Utf8`, `symbol_id: UInt32`, `n_events: UInt64`, `n_trades: UInt64`, `n_orders: UInt64`, `n_cancels: UInt64`, `open: Float64`, `high: Float64`, `low: Float64`, `close: Float64`, `total_volume: Int64`, `total_amount: Float64`, `vwap: Float64`

- 计数与 OHLCV 均仅统计连续竞价事件；当 `n_trades == 0` 时，`open`、`high`、`low`、`close`、`vwap` 均为 `NaN`。

### 4.2 Family A: `trade_flow`（8 个因子，`requires_lob = false`）

记连续竞价成交集合为 $\mathcal{T}$，$\text{total\_amount} = \sum_{i \in \mathcal{T}} \text{amt}_i$，$\text{vwap} = \operatorname{safe\_div}(\text{total\_amount}, \text{total\_volume})$。

| # | 因子名 | 数学公式 | 边界 / NaN 规则 |
|---:|---|---|---|
| 1 | `vwap_dev` | $\operatorname{safe\_div}(\text{close} - \text{vwap},\; \text{vwap})$ | `n_trades == 0` 或 `|vwap| <= EPS` → `NaN` |
| 2 | `active_buy_ratio` | $\operatorname{safe\_div}\!\left(\sum_{i \in \mathcal{T}, s_i=1} \text{amt}_i,\; \text{total\_amount}\right)$ | `total_amount <= EPS` → `NaN` |
| 3 | `net_inflow_ratio` | $\operatorname{safe\_div}\!\left(\text{buy\_amt} - \text{sell\_amt},\; \text{total\_amount}\right)$ | `s=1` 买、`s=2` 卖；`total_amount <= EPS` → `NaN` |
| 4 | `big_order_net_ratio` | $\operatorname{safe\_div}\!\left(\text{big\_buy\_amt} - \text{big\_sell\_amt},\; \text{total\_amount}\right)$ | 仅纳入 `amt >= big_order_threshold_rmb` |
| 5 | `small_order_net_ratio` | $\operatorname{safe\_div}\!\left(\text{small\_buy\_amt} - \text{small\_sell\_amt},\; \text{total\_amount}\right)$ | 仅纳入 `amt < small_order_threshold_rmb` |
| 6 | `trade_count_imbalance` | $\operatorname{safe\_div}\!\left(n_{\text{buy}} - n_{\text{sell}},\; n_{\text{buy}} + n_{\text{sell}}\right)$ | 无主动买卖笔数 → `NaN` |
| 7 | `realized_vol_1m` | $\sqrt{\sum_{j=1}^{M-1} r_j^2},\quad r_j = \ln(\text{close}_{b_j} / \text{close}_{b_{j-1}})$ | $b_0 < \dots < b_{M-1}$ 为 `n_trades > 0` 的分钟桶；$M < 2$ → `NaN` |
| 8 | `amihud_illiq` | $\frac{1}{M-1}\sum_{j=1}^{M-1} \frac{|r_j|}{\text{amt}_{b_j} \times 10^{-6} + \varepsilon}$ | 同一组相邻活跃分钟桶对；$M - 1 = 0$ → `NaN` |

### 4.3 Family B: `order_flow`（6 个因子，`requires_lob = false`）

> **实现一致性说明**：`actual_cancel` 截断与 `mean_cancel_latency_ms` 依赖活动委托表 `orders`。只要 `order_flow` 或 `lob` 中任意一个因子被启用，引擎就会维护 `orders` 表，确保跨配置数值一致。

以下聚合仅针对连续竞价内的 `ADD_ORDER` 与 `CANCEL_ORDER`：

| # | 因子名 | 数学公式 | 边界 / NaN 规则 |
|---:|---|---|---|
| 9 | `order_imbalance_amt` | $\operatorname{safe\_div}(\text{bid\_add\_amt} - \text{ask\_add\_amt},\; \text{bid\_add\_amt} + \text{ask\_add\_amt})$ | 无连续竞价新增委托 → `NaN` |
| 10 | `cancel_rate_vol` | $\operatorname{safe\_div}(\text{bid\_cancel\_vol} + \text{ask\_cancel\_vol},\; \text{bid\_add\_vol} + \text{ask\_add\_vol})$ | 使用 `actual_cancel`；分母 $\le \varepsilon$ → `NaN` |
| 11 | `bid_cancel_rate` | $\operatorname{safe\_div}(\text{bid\_cancel\_vol},\; \text{bid\_add\_vol})$ | `bid_add_vol == 0` → `NaN` |
| 12 | `ask_cancel_rate` | $\operatorname{safe\_div}(\text{ask\_cancel\_vol},\; \text{ask\_add\_vol})$ | `ask_add_vol == 0` → `NaN` |
| 13 | `cancel_imbalance` | $\operatorname{safe\_div}(\text{bid\_cancel\_vol} - \text{ask\_cancel\_vol},\; \text{bid\_cancel\_vol} + \text{ask\_cancel\_vol})$ | 无撤单量 → `NaN` |
| 14 | `mean_cancel_latency_ms` | $\operatorname{safe\_div}\!\left(\sum \text{latency\_ms},\; N_{\text{matched\_cancel}}\right)$ | 仅统计命中 `orders` 的连续竞价撤单；无命中 → `NaN` |

### 4.4 Family C: `lob`（8 个因子，`requires_lob = true`）

设 $N_{\text{lob}}$ 为连续竞价内有效且相对 `prev_continuous_snap` 发生变化的 Top-5 快照次数。每个采样点记 $b_{1p}, a_{1p}$（单位 RMB）、$b_{1v}, a_{1v}$、$m = \frac{1}{2}(b_{1p}+a_{1p})$、$b_{5v}=\sum_{k=0}^4 q_k^b$、$a_{5v}=\sum_{k=0}^4 q_k^a$、$\text{microprice} = \frac{b_{1p} a_{1v} + a_{1p} b_{1v}}{b_{1v} + a_{1v}}$。

| # | 因子名 | 数学公式 | 边界 / NaN 规则 |
|---:|---|---|---|
| 15 | `ofi_l1_norm` | $\operatorname{safe\_div}\!\left(\sum \mathrm{OFI}^{(0)}_t,\; \sum |\mathrm{OFI}^{(0)}_t|\right)$ | 无有效变化对或全零 OFI → `NaN`；值域 $[-1, 1]$ |
| 16 | `ofi_l5_norm` | $\operatorname{safe\_div}\!\left(\sum \mathrm{OFI}^{L5}_t,\; \sum |\mathrm{OFI}^{L5}_t|\right)$ | 同上；值域 $[-1, 1]$ |
| 17 | `queue_imbalance_l1` | $\operatorname{safe\_div}\!\left(\sum \frac{b_{1v} - a_{1v}}{b_{1v} + a_{1v}},\; N_{\text{lob}}\right)$ | $N_{\text{lob}} = 0$ → `NaN`；值域 $[-1, 1]$ |
| 18 | `depth_imbalance_l5` | $\operatorname{safe\_div}\!\left(\sum \frac{b_{5v} - a_{5v}}{b_{5v} + a_{5v}},\; N_{\text{lob}}\right)$ | $N_{\text{lob}} = 0$ → `NaN`；值域 $[-1, 1]$ |
| 19 | `microprice_bias_bps` | $\operatorname{safe\_div}\!\left(\sum \frac{\text{microprice} - m}{m} \times 10^4,\; N_{\text{lob}}\right)$ | $N_{\text{lob}} = 0$ → `NaN` |
| 20 | `rel_quoted_spread_bps` | $\operatorname{safe\_div}\!\left(\sum \frac{a_{1p} - b_{1p}}{m} \times 10^4,\; N_{\text{lob}}\right)$ | 恒为正（因 `best_bid < best_ask`）；$N_{\text{lob}} = 0$ → `NaN` |
| 21 | `effective_spread_bps` | $\operatorname{safe\_div}\!\left(\sum_{i \in \mathcal{T}^*} v_i \cdot \frac{2|p_i - m_i^{\text{pre}}|}{m_i^{\text{pre}}} \times 10^4,\; \sum_{i \in \mathcal{T}^*} v_i\right)$ | $\mathcal{T}^*$ 为存在 `pre_trade_mid > 0` 的连续竞价成交 |
| 22 | `book_depth_slope` | $\operatorname{safe\_div}\!\left(\sum \left(\frac{b_{1v}}{b_{5v}} - \frac{a_{1v}}{a_{5v}}\right),\; N_{\text{lob}}\right)$ | 衡量买/卖挂单向一档集中度的差异；$N_{\text{lob}} = 0$ → `NaN` |

---

## 5. `atomic_1m` 原子分钟聚合 Schema（24 列）

仅对满足 `n_trades > 0 || n_orders > 0 || n_cancels > 0 || lob_updates > 0` 的 `(symbol_id, minute_idx)` 桶输出，按 `(symbol_id ASC, minute_idx ASC)` 排序：

| 组别 | 列名与 Arrow 类型 | 边界规则 |
|---|---|---|
| 主键 | `date: Utf8`, `symbol_id: UInt32`, `minute_idx: UInt16` | `minute_idx ∈ 0..236` |
| 行情 | `open: Float64`, `high: Float64`, `low: Float64`, `close: Float64`, `volume: Int64`, `amount: Float64` | `n_trades == 0` 时 OHLC 为 `NaN` |
| 成交资金流 | `active_buy_amt: Float64`, `active_sell_amt: Float64`, `big_buy_amt: Float64`, `big_sell_amt: Float64` | 无成交时为 `0.0` |
| 事件与委托 | `n_trades: UInt32`, `n_orders: UInt32`, `n_cancels: UInt32`, `cancel_vol: Int64`, `add_vol: Int64` | 连续竞价累计 |
| 盘口快照 | `end_bid1: Float64`, `end_ask1: Float64`, `end_bid1_vol: Int64`, `end_ask1_vol: Int64`, `minute_ofi_l1: Float64`, `avg_spread_bps: Float64` | `lob_updates == 0` 时价格/`avg_spread_bps` 为 `NaN`，挂量为 `0` |

---

## 6. Stage-2 衍生因子与截面变换 (Polars)

Stage 2 在 `atomic_1m` 与 `stage1_daily` 之上使用 `polars.LazyFrame` 构建，输出 `stage2_panel/date=YYYY-MM-DD.parquet`。

### 6.1 8 个 Stage-2 衍生高频因子（`python/tickforge/factors/registry.py`）

全部 8 个内置 Stage-2 因子均注册于 `STAGE2_REGISTRY`（`BUILTIN_STAGE2_FACTORS`），默认在 `atomic_1m` 上按 `(date, symbol_id)` 聚合计算，无需回扫 Layer 0 原始逐笔事件。定义：

- 活跃成交分钟：$\mathcal{M}_{\text{act}} = \{ b \mid \text{n\_trades}_b > 0 \}$
- 分钟净主动流入：$\text{net}_b = \text{active\_buy\_amt}_b - \text{active\_sell\_amt}_b$
- 尾盘 30 分钟：$\mathcal{M}_{\text{tail}} = \{ b \mid \text{minute\_idx}_b \ge 207 \}$（对应 `207..236`）
- 上午 / 下午：$\mathcal{M}_{\text{AM}} = \{ b \mid \text{minute\_idx}_b < 120 \}$，$\mathcal{M}_{\text{PM}} = \{ b \mid \text{minute\_idx}_b \ge 120 \}$
- 活跃分钟对数收益率：$r_j = \ln(\text{close}_{b_j}) - \ln(\text{close}_{b_{j-1}})$

| # | 因子名 | 数学公式 | 依赖 LOB | 说明 / 边界 |
|---:|---|---|:-:|---|
| 1 | `open_30m_ofi_ratio` | $\operatorname{safe\_div}\!\left(\sum_{b < 30, \text{finite}} \text{ofi}_b,\; \sum_{b < 30, \text{finite}} |\text{ofi}_b|\right)$ | 是 | 开盘 30 分钟（桶 `0..29`）L1 OFI 归一化（自动过滤非有限静默分钟） |
| 2 | `tail_30m_net_inflow` | $\sum_{b \ge 207} \text{net}_b$ | 否 | 尾盘 30 分钟净主动成交额（单位：RMB） |
| 3 | `am_pm_flow_diff` | $\operatorname{safe\_div}\!\left(\sum_{\text{AM}} \text{net}_b, \sum_{\text{AM}} \text{amt}_b\right) - \operatorname{safe\_div}\!\left(\sum_{\text{PM}} \text{net}_b, \sum_{\text{PM}} \text{amt}_b\right)$ | 否 | 早盘与午盘净主动流入占比之差 |
| 4 | `intraday_vol_skew` | $\operatorname{skew}_{\text{bias}=\text{False}}(\{r_j\})$ | 否 | 活跃分钟对数收益率的无偏样本偏度 |
| 5 | `price_vol_corr_1m` | $\operatorname{corr}(\{\text{close}_b\}_{b \in \mathcal{M}_{\text{act}}},\; \{\text{volume}_b\}_{b \in \mathcal{M}_{\text{act}}})$ | 否 | 活跃分钟收盘价与成交量 Pearson 相关系数 |
| 6 | `big_order_close_tilt` | $\operatorname{safe\_div}\!\left(\sum_{b \ge 207} (\text{big\_buy}_b - \text{big\_sell}_b), \sum_{b \ge 207} \text{amt}_b\right) - \operatorname{safe\_div}\!\left(\sum (\text{big\_buy}_b - \text{big\_sell}_b), \sum \text{amt}_b\right)$ | 否 | 尾盘 30 分钟大单净占比相对于全天大单净占比的偏移 |
| 7 | `spread_vol_ratio` | $\operatorname{safe\_div}\!\left(\operatorname{mean}(\text{avg\_spread\_bps}),\; \sqrt{\sum r_j^2} \times 10^4\right)$ | 是 | 分钟平均相对价差与已实现波动率之比（均为 bps；`avg_spread_bps` 中 NaN 先转 null） |
| 8 | `smart_money_imbalance` | 设 $s_b = \operatorname{safe\_div}(|\text{close}_b/\text{open}_b - 1|, \sqrt{\text{volume}_b})$（$b \in \mathcal{M}_{\text{act}}$），取 $\mathcal{S} = \{ b \mid s_b \ge Q_{0.8}(s) \}$，计算 $\operatorname{safe\_div}\!\left(\sum_{b \in \mathcal{S}} \text{net}_b, \sum_{b \in \mathcal{S}} \text{amt}_b\right)$ | 否 | 单位根号成交量驱动价格变动最大的前 20% 分钟桶净流入占比 |

> [!IMPORTANT]
> `LOB_STAGE2_FACTORS = {"open_30m_ofi_ratio", "spread_vol_ratio"}`。`PipelineConfig` 会在校验期阻止 `stage1.enable_lob = false` 与这两个因子同时启用。

### 6.2 4 个标准截面变换

对任意日频截面因子向量 $x = (x_1, \dots, x_N)$（按 `date` 截面独立执行，避免未来信息泄露）：

1. **`winsorize_mad`（MAD 中位数绝对偏差去极值）**：
   $$\text{med} = \operatorname{median}(x), \qquad \mathrm{MAD} = \operatorname{median}(|x - \text{med}|), \qquad \sigma_{\text{rob}} = 1.4826 \cdot \mathrm{MAD}$$
   将 $x_i$ 截断至 $[\text{med} - k \cdot \sigma_{\text{rob}},\; \text{med} + k \cdot \sigma_{\text{rob}}]$（`Stage2Config.mad_k` 默认值为 `3.0`；若 $\mathrm{MAD} \le \varepsilon$ 则保持原值或返回未截断序列）。
2. **`cs_rank`（截面分位排名）**：
   在有效非空样本上计算均匀化分位排名（映射到 $[0, 1]$ 或标准并列平均排名），消除量纲并增强对极端尾部的鲁棒性。
3. **`cs_zscore`（截面 Z-Score 标准化）**：
   $$z_i = \operatorname{safe\_div}(x_i - \mu,\; \sigma)$$
   其中 $\mu, \sigma$ 为同日截面有效样本均值与标准差；$\sigma \le \varepsilon$ 时输出 `NaN`/`null`。
4. **`neutralize_industry_mktcap`（行业 + 对数市值 OLS 残差中性化）**：
   使用 `meta/symbols_date=YYYY-MM-DD.parquet`（优先时点元数据，缺失时回退至 `meta/symbols.parquet`）中的 `industry`（One-Hot 哑变量）与 $\ln(\text{mkt\_cap\_yi})$ 构造设计矩阵 $X$，拟合横截面最小二乘回归 $x = X \beta + \epsilon$。当有效样本数 $n \le \operatorname{rank}(X)$（回归饱和）或残差标准差 $\le 10^{-10} \cdot \sigma_x$（退化为纯浮点舍入噪声）时输出 `null`/`NaN`，防止伪信号污染 IC 评估。

---

## 7. 数值一致性验收标准

`tickforge parity` 对全部 **33 列**（11 个数值核心列 + 22 个 Stage-1 因子）执行 Rust One-Pass 与 Pandas Golden Reference 对比：

1. **5 项整数列严格相等**：`n_events`、`n_trades`、`n_orders`、`n_cancels`、`total_volume` 必须逐行 `diff == 0`；
2. **浮点列 NaN 掩码精确一致**：`rust_isnan == pandas_isnan` 逐行相等；
3. **浮点误差受控**：对所有非 NaN 样本，
   $$|r_i - p_i| \le \text{atol} + \text{rtol} \cdot |p_i|$$
   默认 `atol = 1e-7`, `rtol = 1e-6`。
