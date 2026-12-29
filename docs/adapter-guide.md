# 30 分钟将 TickForge 接入任意市场真实 L2 数据 (v0.2.0)

本文档提供四套可直接落地的实战接入方案，涵盖 **内置 `SchemaMapping.preset(...)` 快速映射（A 股沪/深、美股 ITCH CSV、Crypto L2）→ 自定义 YAML 转换 → 分离式委托/成交表 → 数据库 / 目录树自定义 `DataAdapter`**。

> **核心原则**：无论上游数据是上交所/深交所逐笔、Nasdaq ITCH 导出的 CSV/Parquet、Binance/OKX Crypto 增量 L2、还是中金所/商品期货逐笔，只要在入口处对齐到 `tickforge.l2_events.v1` 协议并配合对应的 `MarketProfile`，下游 Rust One-Pass 引擎、LOB 回放、Parity 门禁与报告层即可 **零改动复用**。

---

## 接入前先检查：规范目标 Schema (`tickforge.l2_events.v1`)

转换后的文件必须写入 `<data_dir>/raw/date=YYYY-MM-DD/shard=XXXX.parquet`，每个 `symbol_id` **仅出现在一个** shard 内（`symbol_id % num_shards`），且 shard 内严格按 `(symbol_id ASC, biz_seq ASC)` 排序：

| 列名 | Arrow 类型 | 关键语义与校验约束 |
|---|---|---|
| `symbol_id` | `UInt32` | 数字标的 ID（字符串会自动剥离市场后缀） |
| `biz_seq` | `UInt64` | 单标的当日严格递增序号（不允许重复） |
| `timestamp_ms` | `Int64` | 市场本地时区当日午夜起算毫秒，区间 `[0, market.day_ms)`（默认 `86_400_000`） |
| `event_type` | `UInt8` | `1 = ADD_ORDER`, `2 = CANCEL_ORDER`, `3 = TRADE` |
| `side` | `UInt8` | `1 = BID / ACTIVE_BUY`, `2 = ASK / ACTIVE_SELL`, `0 = AUCTION / UNKNOWN`（`ADD_ORDER` 禁止为 `0`） |
| `order_type` | `UInt8` | `1 = LIMIT`, `2 = MARKET`, `0 = N/A` |
| `price_ticks` | `Int32` | 定点价格整数：`round(price / market.price_scale)` |
| `volume` | `Int64` | 定点数量整数（严格 `> 0`）：`round(qty / market.qty_scale)` |
| `order_id` | `UInt64` | `ADD` / `CANCEL` 委托唯一 ID（非零）；`TRADE` 自动归零 |
| `bid_order_id` | `UInt64` | `TRADE` 买方委托 ID；非成交自动归零 |
| `ask_order_id` | `UInt64` | `TRADE` 卖方委托 ID；非成交自动归零 |

> **常见踩坑提醒**：
> - `convert_to_canonical_parquet` 会严格校验 **非空且无 null**，以及 `event_type` / `side` / `order_type` / `order_id` / `timestamp_ms` / `volume` 合法性。
> - **价格与数量缩放**：当配合 `--market` 使用时，转换器默认读取 `MarketProfile` 的 `timezone`、`price_scale` 与 `qty_scale`（如 `crypto_24x7` 自动将浮点数量按 `qty_scale = 1e-4` 放大为整数 `volume`）。若原始文件本身已是定点数 ticks/整数股，请在映射中显式将乘数设为 `1`。
> - **时间格式**：支持 `ms_since_midnight`、`hhmmss_mmm`、`epoch_ms`、`iso_datetime`（均按目标市场的 `market.timezone` 转换并校验自然日与 `--date` 一致）。
> - **不要**提前过滤盘前集合竞价或盘前时段事件（如 A 股 `09:15–09:30`、美股 `09:00–09:30`）！它们必须保留在 raw 分片中用于正确建簿，引擎会在统计阶段按 `SessionClock.is_active()` 自动过滤。

---

## 场景 1：使用内置 `SchemaMapping.preset(...)` 一键转换多市场数据

v0.2.0 内置 5 个开箱即用的 `SchemaMapping` 预设：

| Preset Name | 典型上游源 | 搭配 `--market` 建议 |
|---|---|---|
| `canonical` | 已对齐 11 列的规范 Parquet | 任意市场 |
| `cn_sse_merged` | 上交所合并逐笔事件流（`orders`+`trades` 单表） | `cn_a_share` |
| `cn_szse_split` | 深交所分离式 `orders` + `trades` 表（含 `exec_type='4'` 撤单） | `cn_a_share` |
| `us_itch_csv` | Nasdaq ITCH 风格 CSV（美股逐笔挂撤成交） | `us_equity` |
| `crypto_l2` | Crypto 交易所 L2 逐笔事件（UTC + 碎片数量） | `crypto_24x7` |

```bash
# 上交所合并逐笔
.venv/bin/tickforge convert \
  --market cn_a_share \
  --preset cn_sse_merged \
  --events /mnt/l2/20250303/sse_events.parquet \
  --date 2025-03-03 --output data/cn --shards 16

# 深交所分离式 orders + trades
.venv/bin/tickforge convert \
  --market cn_a_share \
  --preset cn_szse_split \
  --orders /mnt/l2/20250303/sz_orders.parquet \
  --trades /mnt/l2/20250303/sz_trades.parquet \
  --date 2025-03-03 --output data/sz --shards 16

# 美股 ITCH CSV
.venv/bin/tickforge convert \
  --market us_equity \
  --preset us_itch_csv \
  --events /mnt/itch/20250303/nasdaq_itch.csv.gz \
  --date 2025-03-03 --output data/us --shards 16

# Crypto 24/7 L2
.venv/bin/tickforge convert \
  --market crypto_24x7 \
  --preset crypto_l2 \
  --events /mnt/crypto/20250303/binance_l2.parquet \
  --date 2025-03-03 --output data/crypto --shards 8
```

也可在 Python 中加载并微调预设：

```python
from tickforge.adapters.base import SchemaMapping

mapping = SchemaMapping.preset("crypto_l2")
```

---

## 场景 2：厂商自定义 Parquet（以 A 股 / 期货通用 YAML 为例）

若上游列名与内置预设不同，编写一份 `mapping.yaml` 配合 `--mapping` 传入即可：

```yaml
# 厂商统一逐笔表 -> tickforge.l2_events.v1
# columns 也支持别名 column_map / rename
columns:
  security_id: symbol_id
  channel_seq: biz_seq
  trade_time: timestamp_ms
  msg_type: event_type
  bs_flag: side
  ord_type: order_type
  price: price_ticks
  qty: volume
  appl_seq_num: order_id
  bid_appl_seq_num: bid_order_id
  offer_appl_seq_num: ask_order_id

price_multiplier: 10000          # 若原始价格为浮点计价货币且 price_scale=1e-4（已是 ticks 则填 1）
timestamp_format: hhmmss_mmm     # ms_since_midnight | hhmmss_mmm | epoch_ms | iso_datetime

event_type_map:
  A: 1                           # ADD_ORDER
  D: 2                           # CANCEL_ORDER
  T: 3                           # TRADE

side_map:
  B: 1                           # BID / ACTIVE_BUY
  S: 2                           # ASK / ACTIVE_SELL
  U: 0                           # AUCTION / UNKNOWN
```

```bash
# 转换并写入分片（原子替换目标日期目录，自动清理遗留旧 shard）
.venv/bin/tickforge convert \
  --market cn_a_share \
  --events /mnt/l2/20250303/vendor_events.parquet \
  --date 2025-03-03 \
  --output data/real \
  --shards 16 \
  --mapping mapping.yaml

# 抽样检视 Top-5 快照（自动使用市场时区与 price_scale 格式化）
.venv/bin/tickforge inspect --market cn_a_share --data-dir data/real --date 2025-03-03 --symbol-id 1 --snapshots 20

# 运行 Rust vs Pandas 数值一致性门禁
.venv/bin/tickforge parity --market cn_a_share --data-dir data/real --date 2025-03-03 --symbols 20
```

> **期货接入示例**：对中金所股指期货（`--market cn_futures`），只需确保原始 `volume` 为手数（`qty_scale = 1.0`）并将合约乘数写入 `MarketProfile`（如 `contract_multiplier = 300.0`），引擎会自动放大名义成交额并保持 `vwap` 精确等于报价点数。

---

## 场景 3：分离式 `orders` + `trades` 表（深交所风格）与 CSV

在 `SchemaMapping` 中，可通过 `orders_columns` 与 `trades_columns` 覆盖 `columns` 中的同名映射：

```yaml
columns:
  code: symbol_id
  time: timestamp_ms
  px: price_ticks
  qty: volume
  seq: biz_seq
orders_columns:
  action: event_type
  id: order_id
trades_columns:
  buyer: bid_order_id
  seller: ask_order_id
price_multiplier: 10000
timestamp_format: hhmmss_mmm
event_type_map: {A: 1, C: 2}
side_map: {B: 1, S: 2, U: 0}
```

> [!WARNING]
> **分离式委托/成交表两项关键约束**：
> 1. **`biz_seq` 必须两边同时提供或同时省略**：若两表带同一通道递增序号（如 `ApplSeqNum`），按该序号统一回放；若都不带且发生跨表同毫秒碰撞，转换器**默认拒绝静默猜测顺序**，必须提供共享 `biz_seq` 或显式传入 `--allow-approx-order` 确认近似排序。
> 2. **成交表混有撤单行（如深交所 `exec_type == '4'`）**：在 `SchemaMapping` 中配置 `event_type` 映射（`'4' -> 2`、`'F' -> 3`），转换器会自动将其转为 `CANCEL_ORDER`，从唯一非零买/卖委托号提取 `order_id` 并清零买卖腿。
> 3. **时区自然日校验**：当 `timestamp_format` 为 `epoch_ms` 或 `iso_datetime` 时，转换器按 `market.timezone`（如 `Asia/Shanghai`、`America/New_York`、`UTC`）校验全部行的自然日是否与 `--date` 一致。

### CSV / Gzip CSV 编程接口 (`CsvIngestionAdapter`)

```python
from tickforge.adapters.base import SchemaMapping
from tickforge.adapters.csv_adapter import CsvIngestionAdapter

mapping = SchemaMapping.preset("us_itch_csv")
adapter = CsvIngestionAdapter("data/us", mapping=mapping, separator=",")
adapter.convert(
    "2025-03-03",
    events="/mnt/itch/20250303/nasdaq_itch.csv.gz",
    num_shards=16,
)
```

配套标的元数据 `meta/symbols_date=YYYY-MM-DD.parquet` 或 `meta/symbols.parquet` 推荐使用规范列名：`symbol_id`, `symbol`, `exchange`, `sector`, `prev_close_ticks`, `mkt_cap`（同时向后兼容 `industry` / `mkt_cap_yi` 与 `meta/instruments_date=YYYY-MM-DD.parquet`）。

---

## 场景 4：自定义 `DataAdapter`（DolphinDB / ClickHouse / Kafka 归档 / 单股目录树）

`FeedAdapterProtocol`（`python/tickforge/contracts.py`）与 `DataAdapter` ABC（`python/tickforge/adapters/base.py`）要求实现 4 个方法：

- `discover_dates(self) -> list[str]`
- `get_shard_paths(self, date: str) -> list[Path]`
- `load_symbols(self, date: str | None = None) -> pl.DataFrame`
- `load_forward_returns(self, date: str) -> pl.DataFrame`

可直接继承 `PartitionedParquetAdapter` 懒加载并复用本地规范分片：

```python
from pathlib import Path
import polars as pl

from tickforge.adapters.base import SchemaMapping
from tickforge.adapters.parquet import PartitionedParquetAdapter, convert_to_canonical_parquet
from tickforge.config import canonical_date


class ExchangeFeedAdapter(PartitionedParquetAdapter):
    """将数据库（ClickHouse / DolphinDB）或单标的目录树懒加载为规范分片。"""

    def __init__(self, data_dir: Path, source: Path, mapping: SchemaMapping) -> None:
        super().__init__(data_dir)
        self.source = source
        self.mapping = mapping

    def discover_dates(self) -> list[str]:
        return sorted(p.name for p in self.source.glob("????-??-??") if p.is_dir())

    def fetch(self, date: str) -> pl.DataFrame:
        # ClickHouse: pl.from_arrow(client.query_arrow(sql, parameters={"day": date}))
        # DolphinDB:  pl.from_pandas(session.call("eventsForDay", date))
        return pl.read_parquet(self.source / canonical_date(date) / "*.parquet")

    def get_shard_paths(self, date: str) -> list[Path]:
        if cached := super().get_shard_paths(date):
            return cached
        return convert_to_canonical_parquet(
            self.data_dir, date, events=self.fetch(date), mapping=self.mapping, num_shards=16
        )
```

> 若需要扩展 Stage-2 衍生因子、自定义截面中性化变换或新增 Rust 原生 `StreamOperator`，请继续阅读 [docs/extending-operators.md](extending-operators.md)。

---

## 30 分钟接入 CheckList

- [ ] 已选定匹配的 `MarketProfile`（内置预设或自定义 YAML），确认 `timezone`、`price_scale`、`qty_scale` 与 `contract_multiplier`
- [ ] `raw/date=YYYY-MM-DD/shard=XXXX.parquet` 11 列符合 `tickforge.l2_events.v1`，分片互斥且 `(symbol_id ASC, biz_seq ASC)` 严格有序
- [ ] 盘前挂撤单事件已保留；若分离式 `trades` 表混有撤单，已映射至 `event_type = 2`
- [ ] `tickforge inspect --market <name>` 抽样盘口价差全部 `> 0`，数量级符合该市场微观结构
- [ ] `tickforge parity --market <name>` 全部 33 列通过（5 项整数精确相等、`nan_match = True`、`atol=1e-7`, `rtol=1e-6`）
- [ ] `meta/symbols.parquet`（`sector` / `mkt_cap`）就绪，`tickforge run --market <name>` 顺利产出 `atomic_bars`、`stage1_daily`、`stage2_panel` 与 HTML 报告
