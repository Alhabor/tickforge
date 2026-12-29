# TickForge 因子数学规范 (v0.2.0)

本文档为 TickForge 全部计算语义的权威数学参考，与 [docs/protocol.md](protocol.md)、Rust 引擎（`crates/tickforge-core`）以及 Pandas Golden Reference（`tickforge.baselines.pandas_ref`）在 **任意 `MarketProfile`** 下保持 100% 一致。

---

## 1. 全局数值约定与 `SessionClock` 交易时钟

### 1.1 通用定点缩放与安全除法

给定任意 `MarketProfile`（包含 `price_scale`、`qty_scale`、`contract_multiplier`、`bar_interval_ms`、`day_ms`、`sessions`、`big_order_threshold`、`small_order_threshold` 与 `ofi_weights`）：

- **价格、数量与名义金额**：
  $$\text{price} = \text{price\_ticks} \times \text{price\_scale}, \qquad \text{qty} = \text{volume} \times \text{qty\_scale}, \qquad \text{notional} = \text{price} \times \text{qty} \times \text{contract\_multiplier}$$
  - 例如：`cn_a_share` 取 `price_scale = 1e-4`, `qty_scale = 1.0`, `contract_multiplier = 1.0`；
  - `crypto_24x7` 取 `qty_scale = 1e-4` 以定点数精确表达 `0.0001` 枚代币；
  - `cn_futures`（IF 模板）取 `contract_multiplier = 300.0` 以精确反映股指合约名义额。
- **容差常量**：$\varepsilon = 10^{-12}$。
- **安全除法**：
  $$\operatorname{safe\_div}(u, v) = \begin{cases} u / v, & |v| > \varepsilon \\ \mathrm{NaN}, & |v| \le \varepsilon \end{cases}$$
- **大小单阈值**（由 `MarketProfile` 提供，亦可被 CLI/API 参数覆盖）：
  - 大单：`notional >= market.big_order_threshold`（含边界）
  - 小单：`notional < market.small_order_threshold`（不含边界）

### 1.2 `SessionClock` 与任意周期时间桶 (`bucket_idx`)

时间戳 `timestamp_ms: Int64` 为 `market.timezone` 当日午夜起算的毫秒数，满足 $0 \le t < \text{market.day\_ms}$。对每个活跃时段 $s_k = [\text{start}_k, \text{end}_k)$（升序、互不重叠）：

$$B_k = \left\lceil \frac{\text{end}_k - \text{start}_k}{\text{bar\_interval\_ms}} \right\rceil, \qquad \text{offset}_0 = 0, \qquad \text{offset}_{k+1} = \text{offset}_k + B_k, \qquad B_{\text{total}} = \sum_k B_k$$

- **活跃时段过滤**：
  $$\operatorname{is\_active}(t) \iff \exists k:\; t \in [\text{start}_k, \text{end}_k)$$
- **时间桶映射**（索引 `0 .. B_total - 1`，类型为 `UInt32`）：
  $$\operatorname{bucket\_index}(t) = \begin{cases} \text{offset}_k + \lfloor (t - \text{start}_k) / \text{bar\_interval\_ms} \rfloor, & t \in [\text{start}_k, \text{end}_k) \\ \mathrm{None}, & \text{otherwise} \end{cases}$$

以 `bar_interval_ms = 60_000` 为例：
- `cn_a_share`：`[09:30–11:30, 13:00–14:57]` → `237` 桶（`0..236`）
- `us_equity`：`[09:30–16:00]` → `390` 桶（`0..389`）
- `hk_equity`：`[09:30–12:00, 13:00–16:00]` → `330` 桶（`0..329`）
- `crypto_24x7`：`[00:00–24:00)` → `1440` 桶（`0..1439`）
- `cn_futures`：`[09:30–11:30, 13:00–15:00]` → `240` 桶（`0..239`）

> **重要语义区分**：**订单簿状态变更**（`orders`、`bids`、`asks` 及 `last_valid_snap`）在 **全时段所有事件** 上执行；而 **因子累加器与核心统计量**（`n_events`、`n_trades`、OHLCV、OFI、LOB 均值、`atomic_bars`）**严格仅在 `SessionClock.is_active(timestamp_ms)` 为真时** 执行。

---

## 2. 确定性 L2 订单簿回放规则

每只标的维护独立状态：
- `orders`: `HashMap<u64, { side: u8, price_ticks: i32, remaining_vol: i64, add_ts_ms: i64, resting: bool }>`
- `bids`: `BTreeMap<i32, i64>`（`price_ticks -> resting_vol > 0`，买一为最大键）
- `asks`: `BTreeMap<i32, i64>`（`price_ticks -> resting_vol > 0`，卖一为最小键）
- `last_valid_snap: Option<LobSnapshot>`（全时段更新，含盘前时段 / 集合竞价）
- `prev_continuous_snap: Option<LobSnapshot>`（仅在活跃时段更新）

其中 `LobSnapshot` 为 Top-$D$ 档位数组（`D = market.lob_depth`，v0.2.0 内置支持 `1 <= D <= 5`；不足 $D$ 档以 `(0, 0)` 补零）。

### 2.1 三类事件的状态迁移（全时段执行）

1. **`ADD_ORDER (event_type = 1)`**：
   - 校验同一标的当日不存在重复活跃 `order_id`（重复则立即报错）。
   - 向 `orders` 插入 `{ side, price_ticks, remaining_vol: volume, add_ts_ms: timestamp_ms, resting: order_type == 1 }`。
   - **仅当 `order_type == 1 (LIMIT)` 时** 挂入显示盘口：`side == 1` 累加 `bids[price_ticks] += volume`，`side == 2` 累加 `asks[price_ticks] += volume`；市价单仅跟踪活动委托表以支持成交扣减与 IOC 残余撤单统计。
2. **`CANCEL_ORDER (event_type = 2)`**：
   - 命中活动委托：`actual_cancel = if volume > 0 { min(volume, remaining_vol) } else { remaining_vol }`，`latency_ms = Some(max(timestamp_ms - add_ts_ms, 0))`，`cancel_side = entry.side`，扣减并清理空档位与已完结委托。
   - 未命中活动委托：`actual_cancel = max(volume, 0)`，`latency_ms = None`，`cancel_side = event.side`。
3. **`TRADE (event_type = 3)`**：
   - **严格先于状态变更** 读取成交前中间价（零前视）：
     $$\text{pre\_trade\_mid} = \text{last\_valid\_snap.map}\!\left(s \mapsto 0.5 \cdot (s.\text{bids}[0].p + s.\text{asks}[0].p) \times \text{price\_scale}\right)$$
   - 若 `bid_order_id` / `ask_order_id` 存在于 `orders` 中：分别扣减 `min(volume, entry.remaining_vol)` 并同步清理空档位与已完结委托。

### 2.2 盘口有效性检查与瞬态交叉过滤

$$\text{valid} \iff \neg\text{bids.is\_empty()} \land \neg\text{asks.is\_empty()} \land (\text{best\_bid} < \text{best\_ask})$$

仅当 `valid` 成立时构造 `curr_snap`：
1. 始终更新 `last_valid_snap = Some(curr_snap)`（全时段）。
2. 若 `SessionClock.is_active(timestamp_ms)` 且 `curr_snap != prev_continuous_snap`（或为首次快照）：
   - 若存在 `prev_continuous_snap`，计算 CKS 多档 OFI 并累加（见第 3 节）。
   - 累加盘口快照统计量并 `lob_sample_count += 1`，同时更新当前时间桶的 `lob_updates`、`spread_bps_sum`、`end_bid1`、`end_ask1`、`end_bid1_vol`、`end_ask1_vol`。
   - 更新 `prev_continuous_snap = Some(curr_snap)`。

瞬态交叉（`best_bid >= best_ask`）或单边空簿期间，**不覆写任一快照，也不输出任何 OFI 或价差样本**。

---

## 3. Cont-Kukanov-Stoikov (CKS) 多档订单流失衡 (OFI) 方程

当活跃时段内产生新旧两个不同有效快照 $(P^{\text{prev}}, Q^{\text{prev}}) \to (P^{\text{curr}}, Q^{\text{curr}})$ 时，对每一档 $k \in \{0, \dots, D-1\}$ 定义买侧与卖侧净流量（空档记 $p=0$）：

$$e_b^{(k)} = \begin{cases} q_k^{b,\text{curr}}, & p_k^{b,\text{prev}} > 0,\, p_k^{b,\text{curr}} > p_k^{b,\text{prev}} \\ q_k^{b,\text{curr}} - q_k^{b,\text{prev}}, & p_k^{b,\text{prev}} > 0,\, p_k^{b,\text{curr}} = p_k^{b,\text{prev}} \\ -q_k^{b,\text{prev}}, & p_k^{b,\text{prev}} > 0,\, 0 < p_k^{b,\text{curr}} < p_k^{b,\text{prev}} \\ q_k^{b,\text{curr}}, & p_k^{b,\text{prev}} = 0,\, p_k^{b,\text{curr}} > 0 \\ -q_k^{b,\text{prev}}, & p_k^{b,\text{prev}} > 0,\, p_k^{b,\text{curr}} = 0 \\ 0, & p_k^{b,\text{prev}} = 0,\, p_k^{b,\text{curr}} = 0 \end{cases}$$

$$e_a^{(k)} = \begin{cases} q_k^{a,\text{curr}}, & p_k^{a,\text{prev}} > 0,\, 0 < p_k^{a,\text{curr}} < p_k^{a,\text{prev}} \\ q_k^{a,\text{curr}} - q_k^{a,\text{prev}}, & p_k^{a,\text{prev}} > 0,\, p_k^{a,\text{curr}} = p_k^{a,\text{prev}} \\ -q_k^{a,\text{prev}}, & p_k^{a,\text{prev}} > 0,\, p_k^{a,\text{curr}} > p_k^{a,\text{prev}} \\ q_k^{a,\text{curr}}, & p_k^{a,\text{prev}} = 0,\, p_k^{a,\text{curr}} > 0 \\ -q_k^{a,\text{prev}}, & p_k^{a,\text{prev}} > 0,\, p_k^{a,\text{curr}} = 0 \\ 0, & p_k^{a,\text{prev}} = 0,\, p_k^{a,\text{curr}} = 0 \end{cases}$$

单步第 $k$ 档 OFI 与多档加权 OFI（权重 $w = \text{market.ofi\_weights}$，默认 `[1.0, 0.8, 0.6, 0.4, 0.2]`）：

$$\mathrm{OFI}^{(k)}_t = e_b^{(k)} - e_a^{(k)}, \qquad \mathrm{OFI}^{L5}_t = \sum_{k=0}^{D-1} w_k \, \mathrm{OFI}^{(k)}_t$$

逐日累加：`ofi_l1_sum += ofi_0`、`ofi_l1_abs_sum += |ofi_0|`、当前桶 `bucket_ofi_l1 += ofi_0`、`ofi_l5_sum += ofi_l5_step`、`ofi_l5_abs_sum += |ofi_l5_step|`。

---

## 4. `tickforge.stage1_daily.v1` 核心列与 22 个内置因子

### 4.1 固定核心元数据列（共 13 列，严格保序）

`date: Utf8`, `symbol_id: UInt32`, `n_events: UInt64`, `n_trades: UInt64`, `n_orders: UInt64`, `n_cancels: UInt64`, `open: Float64`, `high: Float64`, `low: Float64`, `close: Float64`, `total_volume: Int64`, `total_amount: Float64`, `vwap: Float64`

- 计价货币下的精确 VWAP：
  $$\text{vwap} = \operatorname{safe\_div}\!\left(\text{total\_amount},\; \text{total\_volume} \times \text{qty\_scale} \times \text{contract\_multiplier}\right)$$
- 当 `n_trades == 0` 时，`open`, `high`, `low`, `close`, `vwap` 均为 `NaN`。

### 4.2 Family A: `trade_flow`（8 个因子，`requires_lob = false`）

记活跃时段成交集合为 $\mathcal{T}$，相邻活跃时间桶索引为 $b_0 < \dots < b_{M-1}$（`n_trades > 0`），$r_j = \ln(\text{close}_{b_j} / \text{close}_{b_{j-1}})$。

| # | 因子名 | 数学公式 | 边界 / NaN 规则 |
|---:|---|---|---|
| 1 | `vwap_dev` | $\operatorname{safe\_div}(\text{close} - \text{vwap},\; \text{vwap})$ | `n_trades == 0` 或 `|vwap| <= EPS` → `NaN` |
| 2 | `active_buy_ratio` | $\operatorname{safe\_div}\!\left(\sum_{i \in \mathcal{T}, s_i=1} \text{notional}_i,\; \text{total\_amount}\right)$ | `total_amount <= EPS` → `NaN` |
| 3 | `net_inflow_ratio` | $\operatorname{safe\_div}\!\left(\text{buy\_amt} - \text{sell\_amt},\; \text{total\_amount}\right)$ | `s=1` 买、`s=2` 卖；`total_amount <= EPS` → `NaN` |
| 4 | `big_order_net_ratio` | $\operatorname{safe\_div}\!\left(\text{big\_buy\_amt} - \text{big\_sell\_amt},\; \text{total\_amount}\right)$ | 仅纳入 `notional >= market.big_order_threshold` |
| 5 | `small_order_net_ratio` | $\operatorname{safe\_div}\!\left(\text{small\_buy\_amt} - \text{small\_sell\_amt},\; \text{total\_amount}\right)$ | 仅纳入 `notional < market.small_order_threshold` |
| 6 | `trade_count_imbalance` | $\operatorname{safe\_div}\!\left(n_{\text{buy}} - n_{\text{sell}},\; n_{\text{buy}} + n_{\text{sell}}\right)$ | 无主动买卖笔数 → `NaN` |
| 7 | `realized_vol_1m` | $\sqrt{\sum_{j=1}^{M-1} r_j^2}$ | 命名保持稳定，实际桶周期由 `market.bar_interval_ms` 决定；$M < 2$ → `NaN` |
| 8 | `amihud_illiq` | $\frac{1}{M-1}\sum_{j=1}^{M-1} \frac{|r_j|}{\text{amt}_{b_j} \times 10^{-6} + \varepsilon}$ | 同一组相邻活跃时间桶对；$M - 1 = 0$ → `NaN` |

### 4.3 Family B: `order_flow`（6 个因子，`requires_lob = false`，依赖 `orders` 表）

以下聚合仅针对活跃时段内的 `ADD_ORDER` 与 `CANCEL_ORDER`：

| # | 因子名 | 数学公式 | 边界 / NaN 规则 |
|---:|---|---|---|
| 9 | `order_imbalance_amt` | $\operatorname{safe\_div}(\text{bid\_add\_amt} - \text{ask\_add\_amt},\; \text{bid\_add\_amt} + \text{ask\_add\_amt})$ | 无活跃时段新增委托 → `NaN` |
| 10 | `cancel_rate_vol` | $\operatorname{safe\_div}(\text{bid\_cancel\_vol} + \text{ask\_cancel\_vol},\; \text{bid\_add\_vol} + \text{ask\_add\_vol})$ | 使用 `actual_cancel`（`qty_scale` 在分子分母自然约掉） |
| 11 | `bid_cancel_rate` | $\operatorname{safe\_div}(\text{bid\_cancel\_vol},\; \text{bid\_add\_vol})$ | `bid_add_vol == 0` → `NaN` |
| 12 | `ask_cancel_rate` | $\operatorname{safe\_div}(\text{ask\_cancel\_vol},\; \text{ask\_add\_vol})$ | `ask_add_vol == 0` → `NaN` |
| 13 | `cancel_imbalance` | $\operatorname{safe\_div}(\text{bid\_cancel\_vol} - \text{ask\_cancel\_vol},\; \text{bid\_cancel\_vol} + \text{ask\_cancel\_vol})$ | 无撤单量 → `NaN` |
| 14 | `mean_cancel_latency_ms` | $\operatorname{safe\_div}\!\left(\sum \text{latency\_ms},\; N_{\text{matched\_cancel}}\right)$ | 仅统计命中 `orders` 的活跃撤单；无命中 → `NaN` |

### 4.4 Family C: `lob`（8 个因子，`requires_lob = true`）

设 $N_{\text{lob}}$ 为活跃时段内有效且发生变化的 Top-$D$ 快照次数。每个采样点记缩放后买一/卖一价 $b_{1p}, a_{1p}$、挂量 $b_{1v}, a_{1v}$、$m = \frac{1}{2}(b_{1p}+a_{1p})$、$b_{Dv}=\sum_{k=0}^{D-1} q_k^b$、$a_{Dv}=\sum_{k=0}^{D-1} q_k^a$、$\text{microprice} = \frac{b_{1p} a_{1v} + a_{1p} b_{1v}}{b_{1v} + a_{1v}}$。

| # | 因子名 | 数学公式 | 边界 / NaN 规则 |
|---:|---|---|---|
| 15 | `ofi_l1_norm` | $\operatorname{safe\_div}\!\left(\sum \mathrm{OFI}^{(0)}_t,\; \sum |\mathrm{OFI}^{(0)}_t|\right)$ | 无有效变化对或全零 OFI → `NaN`；值域 $[-1, 1]$ |
| 16 | `ofi_l5_norm` | $\operatorname{safe\_div}\!\left(\sum \mathrm{OFI}^{L5}_t,\; \sum |\mathrm{OFI}^{L5}_t|\right)$ | 同上；使用 `market.ofi_weights` 加权 |
| 17 | `queue_imbalance_l1` | $\operatorname{safe\_div}\!\left(\sum \frac{b_{1v} - a_{1v}}{b_{1v} + a_{1v}},\; N_{\text{lob}}\right)$ | $N_{\text{lob}} = 0$ → `NaN`；值域 $[-1, 1]$ |
| 18 | `depth_imbalance_l5` | $\operatorname{safe\_div}\!\left(\sum \frac{b_{Dv} - a_{Dv}}{b_{Dv} + a_{Dv}},\; N_{\text{lob}}\right)$ | $N_{\text{lob}} = 0$ → `NaN`；值域 $[-1, 1]$ |
| 19 | `microprice_bias_bps` | $\operatorname{safe\_div}\!\left(\sum \frac{\text{microprice} - m}{m} \times 10^4,\; N_{\text{lob}}\right)$ | 价格缩放因子自动约掉；$N_{\text{lob}} = 0$ → `NaN` |
| 20 | `rel_quoted_spread_bps` | $\operatorname{safe\_div}\!\left(\sum \frac{a_{1p} - b_{1p}}{m} \times 10^4,\; N_{\text{lob}}\right)$ | 恒为正（`best_bid < best_ask`）；$N_{\text{lob}} = 0$ → `NaN` |
| 21 | `effective_spread_bps` | $\operatorname{safe\_div}\!\left(\sum_{i \in \mathcal{T}^*} v_i \cdot \frac{2|p_i - m_i^{\text{pre}}|}{m_i^{\text{pre}}} \times 10^4,\; \sum_{i \in \mathcal{T}^*} v_i\right)$ | $\mathcal{T}^*$ 为存在 `pre_trade_mid > 0` 的活跃成交 |
| 22 | `book_depth_slope` | $\operatorname{safe\_div}\!\left(\sum \left(\frac{b_{1v}}{b_{Dv}} - \frac{a_{1v}}{a_{Dv}}\right),\; N_{\text{lob}}\right)$ | 买/卖挂单向一档集中度差异；$N_{\text{lob}} = 0$ → `NaN` |

---

## 5. `tickforge.atomic_bars.v1` 原子时间桶 Schema（24 列）

仅对满足 `n_trades > 0 || n_orders > 0 || n_cancels > 0 || lob_updates > 0` 的 `(symbol_id, bucket_idx)` 桶输出，按 `(symbol_id ASC, bucket_idx ASC)` 排序：

| 组别 | 列名与 Arrow 类型 | 边界规则 |
|---|---|---|
| 主键 | `date: Utf8`, `symbol_id: UInt32`, `bucket_idx: UInt32` | `bucket_idx ∈ 0 .. total_buckets - 1` |
| 行情 | `open`, `high`, `low`, `close` (`Float64`), `volume: Int64`, `amount: Float64` | `n_trades == 0` 时 OHLC 为 `NaN`；`amount` 为计价货币名义额 |
| 成交资金流 | `active_buy_amt`, `active_sell_amt`, `big_buy_amt`, `big_sell_amt` (`Float64`) | 按 `market.big_order_threshold` 判定；无成交时为 `0.0` |
| 事件与委托 | `n_trades`, `n_orders`, `n_cancels` (`UInt32`), `cancel_vol`, `add_vol` (`Int64`) | 活跃时段定点整数累计 |
| 盘口快照 | `end_bid1`, `end_ask1` (`Float64`), `end_bid1_vol`, `end_ask1_vol` (`Int64`), `bucket_ofi_l1`, `avg_spread_bps` (`Float64`) | `lob_updates == 0` 时价格/`bucket_ofi_l1`/`avg_spread_bps` 为 `NaN`，挂量为 `0` |

---

## 6. Stage-2 跨市场衍生因子与通用截面变换 (Polars)

Stage 2 在 `atomic_bars` 与 `stage1_daily` 之上使用 `polars.LazyFrame` 与 `MarketProfile` 相对窗口构建，输出 `stage2_panel/date=YYYY-MM-DD.parquet`。

### 6.1 8 个内置 Stage-2 衍生因子

定义市场无关的时间桶集合（直接读取 `MarketProfile`）：
- 活跃成交桶：$\mathcal{M}_{\text{act}} = \{ b \mid \text{n\_trades}_b > 0 \}$
- 桶净主动流入：$\text{net}_b = \text{active\_buy\_amt}_b - \text{active\_sell\_amt}_b$
- 开盘窗口：$\mathcal{M}_{\text{open}} = \{ b \mid \text{bucket\_idx}_b < \text{market.open\_window\_end\_bucket} \}$
- 尾盘窗口：$\mathcal{M}_{\text{tail}} = \{ b \mid \text{bucket\_idx}_b \ge \text{market.close\_window\_start\_bucket} \}$
- 前/后半场：$\mathcal{M}_{H1} = \{ b \mid \text{bucket\_idx}_b < \text{market.first\_half\_end\_bucket} \}$，$\mathcal{M}_{H2} = \{ b \mid \text{bucket\_idx}_b \ge \text{market.first\_half\_end\_bucket} \}$
- 活跃桶对数收益率：$r_j = \ln(\text{close}_{b_j}) - \ln(\text{close}_{b_{j-1}})$

| # | 因子名 | 数学公式 | 依赖 LOB | 边界说明 |
|---:|---|---|:-:|---|
| 1 | `open_30m_ofi_ratio` | $\operatorname{safe\_div}\!\left(\sum_{b \in \mathcal{M}_{\text{open}}, \text{finite}} \text{bucket\_ofi\_l1}_b,\; \sum_{b \in \mathcal{M}_{\text{open}}, \text{finite}} |\text{bucket\_ofi\_l1}_b|\right)$ | 是 | 自动过滤非有限静默桶 |
| 2 | `tail_30m_net_inflow` | $\sum_{b \in \mathcal{M}_{\text{tail}}} \text{net}_b$ | 否 | 计价货币名义净主动成交额 |
| 3 | `am_pm_flow_diff` | $\operatorname{safe\_div}\!\left(\sum_{H1} \text{net}_b, \sum_{H1} \text{amt}_b\right) - \operatorname{safe\_div}\!\left(\sum_{H2} \text{net}_b, \sum_{H2} \text{amt}_b\right)$ | 否 | 前/后半场净主动流入占比之差（多时段按午休切分，单时段按中点切分） |
| 4 | `intraday_vol_skew` | $\operatorname{skew}_{\text{bias}=\text{False}}(\{r_j\})$ | 否 | 活跃桶对数收益率无偏样本偏度 |
| 5 | `price_vol_corr_1m` | $\operatorname{corr}(\{\text{close}_b\}_{b \in \mathcal{M}_{\text{act}}},\; \{\text{volume}_b\}_{b \in \mathcal{M}_{\text{act}}})$ | 否 | 活跃桶收盘价与成交量 Pearson 相关系数 |
| 6 | `big_order_close_tilt` | $\operatorname{safe\_div}\!\left(\sum_{\text{tail}} (\text{big\_buy}_b - \text{big\_sell}_b), \sum_{\text{tail}} \text{amt}_b\right) - \operatorname{safe\_div}\!\left(\sum (\text{big\_buy}_b - \text{big\_sell}_b), \sum \text{amt}_b\right)$ | 否 | 尾盘窗口大单净占比相对于全日大单净占比的偏移 |
| 7 | `spread_vol_ratio` | $\operatorname{safe\_div}\!\left(\operatorname{mean}(\text{avg\_spread\_bps}),\; \sqrt{\sum r_j^2} \times 10^4\right)$ | 是 | 桶平均相对价差与已实现波动率之比（均为 bps；NaN 先转 null） |
| 8 | `smart_money_imbalance` | 设 $s_b = \operatorname{safe\_div}(|\text{close}_b/\text{open}_b - 1|, \sqrt{\text{volume}_b})$（$b \in \mathcal{M}_{\text{act}}$），$\mathcal{S} = \{ b \mid s_b \ge Q_{0.8}(s) \}$，取 $\operatorname{safe\_div}\!\left(\sum_{b \in \mathcal{S}} \text{net}_b, \sum_{b \in \mathcal{S}} \text{amt}_b\right)$ | 否 | 单位根号量驱动涨跌幅最大的前 20% 桶净流入占比 |

> 自定义 Stage-2 因子与截面变换扩展方法见 [docs/extending-operators.md](extending-operators.md)。

### 6.2 4 个标准截面变换（可扩展 `@register_transform`）

1. **`winsorize_mad`**：$\text{med} \pm k \cdot 1.4826 \cdot \mathrm{MAD}$（默认 $k = 3.0$；$\mathrm{MAD} \le \varepsilon$ 时保留原值）。
2. **`cs_rank`**：单日截面平均并列分位排名，映射至 $(0, 1]$。
3. **`cs_zscore`**：单日截面总体 Z-Score；$\sigma \le \varepsilon$ 时输出 `null`/`NaN`。
4. **`neutralize_exposures`**（兼容历史别名 `neutralize_industry_mktcap`）：由 `NeutralizationConfig`（`categorical_cols`、`continuous_cols`、`log_continuous_cols`）动态构造设计矩阵 $X$，默认取 `market.neutralize_categorical`（如 A 股 `["industry"]`、其他预设 `["sector"]`）与 `market.neutralize_log_continuous`（如 `["mkt_cap"]`，向后兼容 `mkt_cap_yi`），执行单日横截面 OLS 残差中性化。样本数 $n \le \operatorname{rank}(X)$ 或残差标准差 $\le 10^{-10} \cdot \sigma_x$ 时输出 `null`/`NaN`。

---

## 7. 数值一致性验收标准

`tickforge parity --market <name>` 对全部 **33 列**（11 个数值核心列 + 22 个 Stage-1 因子）执行 Rust One-Pass 与 Pandas Golden Reference 对比：

1. **5 项整数列严格相等**：`n_events`、`n_trades`、`n_orders`、`n_cancels`、`total_volume` 逐行 `diff == 0`；
2. **浮点列 NaN 掩码精确一致**：`rust_isnan == pandas_isnan`；
3. **浮点误差受控**：$|r_i - p_i| \le \text{atol} + \text{rtol} \cdot |p_i|$（默认 `atol = 1e-7`, `rtol = 1e-6`）。
