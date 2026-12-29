# MarketProfile 市场配置指南 (v0.2.0)

TickForge 通过 **`MarketProfile`** 将交易时段、时区、计价货币、定点价格/数量缩放、合约乘数、时间桶周期、大小单阈值与默认中性化暴露列名统一收敛为单一声明式配置。同一份配置在 Rust 引擎、Python 编排层、PyO3 `market_json` 与 Parquet KV 元数据中共享，无需修改任何一行内核代码即可切换市场。

---

## 1. 5 个开箱即用的内置市场预设

运行 `tickforge markets` 可随时在终端查看全部内置预设；下表汇总了 v0.2.0 冻结的 5 个一等市场配置：

| Preset Name | 时区 | 计价货币 | `price_scale` | `qty_scale` | `contract_multiplier` | `bar_interval_ms` | 活跃交易时段 | `total_buckets` (60s) | `pre_open_start_ms` | `big / small` 阈值 |
|---|---|---|---:|---:|---:|---:|---|---:|---:|---|
| `cn_a_share` | `Asia/Shanghai` | `CNY` | `1e-4` | `1.0` | `1.0` | `60_000` | `[09:30–11:30, 13:00–14:57]` | `237` | `09:15` (`33_300_000`) | `200_000 / 40_000` |
| `us_equity` | `America/New_York` | `USD` | `1e-4` | `1.0` | `1.0` | `60_000` | `[09:30–16:00]` | `390` | `09:00` (`32_400_000`) | `50_000 / 10_000` |
| `hk_equity` | `Asia/Hong_Kong` | `HKD` | `1e-4` | `1.0` | `1.0` | `60_000` | `[09:30–12:00, 13:00–16:00]` | `330` | `09:00` (`32_400_000`) | `200_000 / 40_000` |
| `crypto_24x7` | `UTC` | `USDT` | `1e-4` | `1e-4` | `1.0` | `60_000` | `[00:00–24:00]` | `1440` | `null` | `100_000 / 5_000` |
| `cn_futures` | `Asia/Shanghai` | `CNY` | `1e-4` | `1.0` | `300.0` | `60_000` | `[09:30–11:30, 13:00–15:00]` | `240` | `09:25` (`33_900_000`) | `5_000_000 / 500_000` |

### 派生 Stage-2 相对窗口（默认 `bar_interval_ms = 60_000`）

Stage-2 内置因子不再硬编码 `30`、`120`、`207`，而是自动从 `MarketProfile` 的 `SessionClock` 读取：

| Preset Name | `total_buckets` | `open_window_end_bucket` | `close_window_start_bucket` | `first_half_end_bucket` |
|---|---:|---:|---:|---:|
| `cn_a_share` | `237` | `30` | `207` | `120`（午休切分） |
| `us_equity` | `390` | `30` | `360` | `195`（全日中点） |
| `hk_equity` | `330` | `30` | `300` | `150`（午休切分） |
| `crypto_24x7` | `1440` | `30` | `1410` | `720`（全日中点） |
| `cn_futures` | `240` | `30` | `210` | `120`（午休切分） |

### 各内置预设微结构要点

- **`cn_a_share`（中国 A 股）**：沪深北两段连续竞价，保留 `09:15–09:30` 开盘集合竞价挂单入簿，`14:57` 截断尾盘集合竞价；`lot_size: 100`、`price_tick_step: 100`（`0.01 CNY`）、`price_limit_pct: 0.10`、`symbol_suffix: "CN"`、`neutralize_categorical: ["industry"]`。
- **`us_equity`（美股现货）**：单段连续交易 `09:30–16:00 ET`（390 分钟），`09:00` 起纳入盘前活跃挂单；无涨跌停限制，`price_tick_step: 100`、`symbol_suffix: "US"`、默认 `neutralize_categorical: ["sector"]`，按美元名义额设定 `50,000 / 10,000 USD` 大小单阈值。
- **`hk_equity`（港股现货）**：早市 `09:30–12:00` 与午市 `13:00–16:00`（330 分钟），保留 `09:00` 竞价前时段，午休 `12:00–13:00` 期间订单照常维护但不产生因子统计样本；`lot_size: 100`、`price_tick_step: 100`、`symbol_suffix: "HK"`。
- **`crypto_24x7`（加密货币 24/7 现货/永续）**：UTC 全天候 `[00:00, 24:00)`（1440 个 1 分钟桶），`pre_open_start_ms: null`、`symbol_suffix: "USDT"`，通过 **`qty_scale: 1e-4`** 用定点数 `Int64` 精确表达最小 `0.0001` 枚代币的碎片化成交量，彻底避免浮点累加误差。
- **`cn_futures`（中国金融期货，以中金所股指期货为默认模板）**：`09:30–11:30`、`13:00–15:00`（240 分钟），`price_tick_step: 2000`（`0.2` 点）、`price_limit_pct: 0.10`、`symbol_suffix: "CFE"`，通过 **`contract_multiplier: 300.0`** 精确放大每手名义金额，并将大小单阈值同步提升至 `5,000,000 / 500,000 CNY`。

---

## 2. 经济缩放机制：`qty_scale` 与 `contract_multiplier`

TickForge 的 Layer 0 事件协议始终使用整数定点数 `price_ticks: Int32` 与 `volume: Int64`，并在 `SessionClock` / 累加器中通过统一公式还原经济含义：

```text
price    = price_ticks * price_scale
qty      = volume * qty_scale
notional = price * qty * contract_multiplier
vwap     = safe_div(total_amount, total_volume * qty_scale * contract_multiplier)
```

- **碎片数量（Crypto）**：假设某笔 BTC 成交 `0.0125 BTC` @ `95,432.50 USDT`，在 `price_scale = 1e-4`、`qty_scale = 1e-4` 下编码为 `price_ticks = 954_325_000`、`volume = 125`（若币价超 `214,748.36` 超过 `Int32` 上限，可将自定义预设的 `price_scale` 设为 `0.01`）。还原时 `qty = 125 * 1e-4 = 0.0125`，`notional = 95432.50 * 0.0125 = 1192.90625 USDT`。
- **期货合约乘数（Futures）**：假设 IF 股指期货成交 `2` 手 @ `4000.2` 点，`contract_multiplier = 300.0`，则 `notional = 4000.2 * 2 * 300.0 = 2,400,120.0 CNY`，同时 `vwap = 2,400,120.0 / (2 * 1.0 * 300.0) = 4000.2`——**精确等于报价点数**，不会因乘数被错误放大 300 倍。
- **跨尺度一致性**：由于 Rust、Pandas Oracle 与 Polars 使用完全相同的公式，切换任意 `qty_scale` / `contract_multiplier` 后仍可满足 `atol=1e-7, rtol=1e-6` 的数值一致性门禁。

> [!TIP]
> **高价标的防 `Int32` 溢出提示**：`price_ticks` 为有符号 32 位整数（上限 `2,147,483,647`）。当 `price_scale = 1e-4` 时可表达最高约 `214,748.36`；对于更高单价标的，只需在自定义 YAML 中把 `price_scale` 调为 `0.01` 或 `0.1` 即可。

---

## 3. 15 行编写自定义市场 YAML

任何自定义市场（含高频 5s / 15s / 300s 聚合周期、夜间期货连续盘、自定义中性化暴露列）只需保存为一个简洁 YAML 文件，并通过 `--market path/to/profile.yaml` 或 `MarketProfile.from_yaml(...)` 加载。

### 示例 A：5 秒高频 Crypto 永续合约（碎片数量 + 自定义周期 + 暴露列）

```yaml
name: crypto_perp_5s
timezone: UTC
quote_currency: USDT
price_scale: 0.01                  # 最高支持 2,147 万美元单价
qty_scale: 0.0001                  # 精确支持 0.0001 枚合约碎片量
contract_multiplier: 1.0           # 若为张本位合约可设为如 0.01 或 10.0
bar_interval_ms: 5000              # 5 秒桶 -> 全天 17,280 桶 (bucket_idx: UInt32)
sessions:
  - { name: continuous, start_ms: 0, end_ms: 86400000 }
pre_open_start_ms: null
lob_depth: 5
big_order_threshold: 250000.0
small_order_threshold: 10000.0
neutralize_categorical: [category] # 如 layer1 / defi / meme
neutralize_log_continuous: [adv_usd]
```

> 只需把 `bar_interval_ms` 改为 `15000`（15 秒，`5,760` 桶）或 `300000`（5 分钟，`288` 桶），`SessionClock` 与 `atomic_bars.bucket_idx: UInt32` 会自动重算全部窗口索引，无需修改任何下游代码。

### 示例 B：自定义夜盘/日盘商品期货（乘数 + 多时段）

```yaml
name: shfe_copper_15s
timezone: Asia/Shanghai
quote_currency: CNY
price_scale: 0.1
qty_scale: 1.0
contract_multiplier: 5.0           # 沪铜每手 5 吨
bar_interval_ms: 15000             # 15 秒原子 Bar
sessions:
  - { name: morning_1, start_ms: 32400000, end_ms: 36900000 } # 09:00–10:15
  - { name: morning_2, start_ms: 37800000, end_ms: 41400000 } # 10:30–11:30
  - { name: afternoon, start_ms: 48600000, end_ms: 54000000 } # 13:30–15:00
pre_open_start_ms: 32100000        # 08:55 集合竞价
lob_depth: 5
big_order_threshold: 2000000.0
small_order_threshold: 200000.0
neutralize_categorical: [sector]
neutralize_log_continuous: [mkt_cap]
```

> **提示**：未显式填写的可选字段（如 `day_ms: 86400000`、`lot_size: 1`、`price_tick_step: 1`、`ofi_weights`）将按协议校验默认值自动补全。`sessions` 须按 `start_ms` 升序排列且互不重叠。

---

## 4. 在 CLI、Python 与 Makefile 中使用

### CLI（支持预设名或 YAML 文件路径）

```bash
# 列出全部内置市场预设
tickforge markets

# 生成美股合成 L2 并运行端到端流水线 + Parity 验证
tickforge sim --market us_equity --date 2025-03-03 --symbols 200 --events-per-symbol 3000 --output data/us --overwrite
tickforge run --market us_equity --data-dir data/us --date 2025-03-03 --report reports/us_pipeline.html
tickforge parity --market us_equity --data-dir data/us --date 2025-03-03 --symbols 20

# 使用自定义 5 秒 Crypto 配置
tickforge sim --market configs/crypto_perp_5s.yaml --date 2025-03-03 --symbols 50 --events-per-symbol 4000 --output data/crypto --overwrite
tickforge inspect --market configs/crypto_perp_5s.yaml --data-dir data/crypto --date 2025-03-03 --symbol-id 1 --snapshots 20
```

### Makefile 快捷入口

```bash
MARKET=us_equity make demo
MARKET=crypto_24x7 make parity
MARKET=cn_futures make bench
make demo-crypto
make demo-us
```

### Python API

```python
from tickforge.market import MarketProfile, list_market_presets

print(list_market_presets())  # ['cn_a_share', 'us_equity', 'hk_equity', 'crypto_24x7', 'cn_futures']

crypto = MarketProfile.preset("crypto_24x7")
print(crypto.total_buckets, crypto.open_window_end_bucket, crypto.close_window_start_bucket)

custom = MarketProfile.from_yaml("configs/crypto_perp_5s.yaml")
market_json = custom.to_rust_json()  # 可直接透传给 tickforge._core PyO3 API
```

---

## 相关文档

- [协议规范 (`docs/protocol.md`)](protocol.md)
- [扩展算子与变换 (`docs/extending-operators.md`)](extending-operators.md)
- [真实数据接入指南 (`docs/adapter-guide.md`)](adapter-guide.md)
