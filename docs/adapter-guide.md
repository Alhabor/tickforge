# 30 分钟把 TickForge 对接到公司真实 A 股 L2 数据

本文档面向刚接触 TickForge 的量化工程师与实习生，提供四套可直接落地的实战接入方案，涵盖 **厂商自定义 Parquet → 分离式委托/成交表与 CSV → DolphinDB / ClickHouse / 单股目录树自定义 `DataAdapter` → 自定义 Stage-2 / Stage-1 因子扩展**。

> **核心原则**：无论上游数据来自 Wind / 恒生 / 通联 / 券商落盘 / DolphinDB / ClickHouse，只要在入口处对齐到 `CONTRACT.md` 定义的 `l2_events` 规范 Schema 并满足 `(symbol_id ASC, biz_seq ASC)` 分片不变量，下游 Rust One-Pass 引擎、LOB 回放、Parity 校验与报告层即可 **零改动复用**。

---

## 接入前先检查：规范目标 Schema (`l2_events`)

转换后的文件必须写入 `<data_dir>/raw/date=YYYY-MM-DD/shard=XXXX.parquet`，每个 `symbol_id` **仅出现在一个** shard 内（`symbol_id % num_shards`），且 shard 内严格按 `(symbol_id ASC, biz_seq ASC)` 排序：

| 列名 | Arrow 类型 | 关键语义与校验约束 |
|---|---|---|
| `symbol_id` | `UInt32` | 数字证券代码（字符串会自动剥离 `.SZ` / `.SH` / `.BJ` 后缀） |
| `biz_seq` | `UInt64` | 单股票当日严格递增序号，从 `1` 开始（不允许重复） |
| `timestamp_ms` | `Int64` | 当日午夜起算毫秒，区间 `[0, 86_399_999]`（`09:30:00.000` = `34_200_000`） |
| `event_type` | `UInt8` | `1 = ADD_ORDER`, `2 = CANCEL_ORDER`, `3 = TRADE` |
| `side` | `UInt8` | `1 = BID / ACTIVE_BUY`, `2 = ASK / ACTIVE_SELL`, `0 = AUCTION / UNKNOWN`（`ADD_ORDER` 禁止为 `0`） |
| `order_type` | `UInt8` | `1 = LIMIT`, `2 = MARKET`, `0 = N/A` |
| `price_ticks` | `Int32` | 定点价格，单位 `0.0001 RMB`（`round(price_rmb * 10000)`） |
| `volume` | `Int64` | 成交或委托股数（严格 `> 0`） |
| `order_id` | `UInt64` | `ADD`/`CANCEL` 委托唯一 ID（非零）；`TRADE` 自动归零 |
| `bid_order_id` | `UInt64` | `TRADE` 买方委托 ID；非成交自动归零 |
| `ask_order_id` | `UInt64` | `TRADE` 卖方委托 ID；非成交自动归零 |

> **常见踩坑提醒**：
> - `convert_to_canonical_parquet` 会严格校验 **非空且无 null**，以及 `event_type` / `side` / `order_type` / `order_id` / `timestamp_ms` / `volume` 合法性。
> - 若价格单位已是 `0.0001 RMB` ticks，保持 `price_multiplier: 1`；若价格单位为元（`Float64`），设置 `price_multiplier: 10000`。
> - 时间戳为 `HHMMSSmmm`（如 `93005120`）时，设置 `timestamp_format: hhmmss_mmm`（注意下划线）。支持的值共 4 种：`ms_since_midnight`、`hhmmss_mmm`、`epoch_ms`、`iso_datetime`（均按 `Asia/Shanghai` 转换）。
> - **不要**提前过滤掉 `09:15–09:30` 开盘集合竞价事件！它们必须保留在 raw 分片中用于正确建簿，引擎会在因子统计阶段自动按 `is_continuous()` 过滤。

---

## 场景 1：厂商 Parquet 列名不同、价格为元、时间为 `HHMMSSmmm`

使用 `tickforge convert` 配合 `SchemaMapping` YAML（定义于 `python/tickforge/adapters/base.py`，启用了 `extra="forbid"`，请严格使用下列字段名）。

### Step 1：编写 `mapping.yaml`

```yaml
# 厂商统一逐笔表 -> TickForge l2_events 规范 Schema
# columns 也支持别名 column_map / rename
columns:
  security_id: symbol_id
  channel_seq: biz_seq
  trade_time: timestamp_ms
  msg_type: event_type
  bs_flag: side
  ord_type: order_type
  price_rmb: price_ticks
  qty: volume
  appl_seq_num: order_id
  bid_appl_seq_num: bid_order_id
  offer_appl_seq_num: ask_order_id

price_multiplier: 10000          # 元 -> 0.0001 RMB 定点 ticks（已是 ticks 则填 1）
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

### Step 2：运行 `tickforge convert`

```bash
.venv/bin/tickforge convert \
  --events /mnt/l2/20250303/vendor_events.parquet \
  --date 2025-03-03 \
  --output data/real \
  --shards 16 \
  --mapping mapping.yaml
```

`convert_to_canonical_parquet`（`python/tickforge/adapters/parquet.py`）会在临时目录生成全部分片后再原子替换目标日期目录，并自动清理重分片遗留的旧 `shard=*.parquet`，杜绝 Rust 引擎读到同一只股票的两份拷贝。

### Step 3：抽样验证盘口与数值一致性

```bash
# 检视单只标的回放出的 Top-5 快照（确认价差 > 0、数量级合理）
.venv/bin/tickforge inspect --data-dir data/real --date 2025-03-03 --symbol-id 1 --snapshots 20

# 运行 Rust vs Pandas 数值一致性门禁
.venv/bin/tickforge parity --data-dir data/real --date 2025-03-03 --symbols 20
```

---

## 场景 2：分离式 `orders.parquet` + `trades.parquet`（深交所风格）与 CSV

### 2A. 委托表 + 成交表 (`--orders` + `--trades`)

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

```bash
.venv/bin/tickforge convert \
  --orders /mnt/l2/20250303/sz_orders.parquet \
  --trades /mnt/l2/20250303/sz_trades.parquet \
  --date 2025-03-03 \
  --output data/real \
  --shards 16 \
  --mapping mapping_szse.yaml
```

> [!WARNING]
> **深交所撤单与序列号两项关键注意事项**：
> 1. **`biz_seq` 必须两边同时提供或同时省略**：两表若带同一通道递增序号（如 `ApplSeqNum`），按该序号统一回放；若都不带且发生跨表同毫秒碰撞，转换器**默认拒绝静默猜测顺序**，必须提供共享 `biz_seq` 或显式传入 `--allow-approx-order` 确认近似排序（并打印精确碰撞计数）。
> 2. **深交所成交表内含撤单行（`exec_type == '4'`）**：只要在 `SchemaMapping` 中提供 `event_type` 映射（例如 `exec_type -> event_type`，`'4' -> 2`、`'F' -> 3`），`SchemaMapping.normalize(..., table="trades")` 会自动将映射为 `2` 的行转为 `CANCEL_ORDER`，从唯一非零买/卖委托号提取 `order_id` 并清零买卖腿（若两腿同时非零或全零则直接报错拒绝）。
> 3. **交易日历校验**：当 `timestamp_format` 为 `epoch_ms` 或 `iso_datetime` 时，转换器会自动按 `Asia/Shanghai` 校验全部行的自然日是否与目标 `--date` 一致，防止跨日脏数据混入同一交易日分区。

### 2B. CSV / Gzip CSV 输入 (`CsvIngestionAdapter`)

对于 `.csv` 或 `.csv.gz` 文件，`python/tickforge/adapters/csv_adapter.py` 中的 `CsvIngestionAdapter` 会以字符串读入全部字段（保护前导零股票代码与完整 `uint64` 精度），再交由 `SchemaMapping` 校验转换：

```python
from tickforge.adapters.base import SchemaMapping
from tickforge.adapters.csv_adapter import CsvIngestionAdapter

mapping = SchemaMapping.from_yaml("mapping.yaml")
adapter = CsvIngestionAdapter("data/real", mapping=mapping, separator=",")
adapter.convert(
    "2025-03-03",
    events="/mnt/l2/20250303/events.csv.gz",
    num_shards=16,
)
```

别忘了同时准备好 `meta/symbols.parquet`（字段见 `CONTRACT.md` §1.2：`symbol_id`, `symbol`, `exchange`, `industry`, `prev_close_ticks`, `mkt_cap_yi`），即可直接运行 Stage-2 行业市值中性化与诊断报告。

---

## 场景 3：编写自定义 `DataAdapter`（DolphinDB / ClickHouse / 单股文件目录树）

`DataAdapter` 抽象基类位于 `python/tickforge/adapters/base.py`，只需实现 4 个方法：

- `discover_dates(self) -> list[str]`
- `get_shard_paths(self, date: str) -> list[Path]`
- `load_symbols(self) -> pl.DataFrame`
- `load_forward_returns(self, date: str) -> pl.DataFrame`

仓库内置了 `LegacyAdapter` 模板（`python/tickforge/adapters/custom_example.py`），直接继承 `PartitionedParquetAdapter`，按需物化并复用本地规范分片：

```python
from pathlib import Path
import polars as pl

from tickforge.adapters.base import SchemaMapping
from tickforge.adapters.parquet import PartitionedParquetAdapter, convert_to_canonical_parquet
from tickforge.config import canonical_date


class CompanyL2Adapter(PartitionedParquetAdapter):
    """将按股票单文件目录树 / DolphinDB / ClickHouse 懒加载并物化为规范分片。"""

    def __init__(self, data_dir: Path, source: Path, mapping: SchemaMapping) -> None:
        super().__init__(data_dir)
        self.source = source
        self.mapping = mapping

    def discover_dates(self) -> list[str]:
        # 数据库场景可改为查询 DISTINCT trading_date
        return sorted(p.name for p in self.source.glob("????-??-??") if p.is_dir())

    def fetch(self, date: str) -> pl.DataFrame:
        # ClickHouse: pl.from_arrow(client.query_arrow(sql, parameters={"day": date}))
        # DolphinDB:  pl.from_pandas(session.call("eventsForDay", date))
        # 单股目录树:
        return pl.read_parquet(self.source / canonical_date(date) / "*.parquet")

    def get_shard_paths(self, date: str) -> list[Path]:
        if cached := super().get_shard_paths(date):
            return cached
        return convert_to_canonical_parquet(
            self.data_dir, date, events=self.fetch(date), mapping=self.mapping, num_shards=16
        )
```

> **提示**：若上游数据存在修订，记得在修订后删除对应 `raw/date=YYYY-MM-DD/` 缓存目录触发重建；对于 5,000 股超大日数据，可在数据库查询层直接按 `symbol_id % num_shards` 分桶拉取，进一步压低转换阶段峰值内存。

---

## 场景 4：扩展自定义因子（Stage-2 Polars vs Stage-1 Rust）

| 需求类型 | 应放在哪一层 | 迭代速度 | 是否需重编译 Rust |
|---|---|---|---|
| 基于 `atomic_1m` 或 `stage1_daily` 的组合、时段占比、滚动/截面衍生特征 | **Stage 2 (Polars)** | 秒级 | 否 |
| 需要直接扫描原始逐笔事件、访问订单存活时间或 Top-5 盘口迁移路径 | **Stage 1 (Rust)** | 分钟级 | 是（`maturin develop --release`） |

### 4A. 新增 Stage-2 Polars 因子 (`@stage2_factor`)

TickForge 在 `python/tickforge/factors/registry.py` 中提供了原生 `@stage2_factor` 装饰器。被装饰函数的签名为 `fn(atomic: pl.DataFrame | None, daily: pl.DataFrame) -> pl.Expr | pl.DataFrame`：

- 返回 `pl.Expr` 时：`requires_atomic_1m=True`（默认）表示在 `atomic_1m` 上按 `(date, symbol_id)` 分组聚合；`requires_atomic_1m=False` 表示在 `daily` 上按行向量化计算。
- 返回 `pl.DataFrame` 时：必须包含 `date`、`symbol_id` 以及与 `name` 同名的输出列。
- **注意**：需在加载 `PipelineConfig` 前完成注册，且 `name` 不能与已有 Stage-1/Stage-2 因子重名。

```python
import polars as pl
from tickforge.factors.registry import stage2_factor


@stage2_factor(
    name="close_30m_inflow_ratio",
    description="尾盘 30 分钟净主动流入占比（基于 Layer 1 atomic_1m 缓存）",
    requires_atomic_1m=True,
)
def close_30m_inflow_ratio(atomic: pl.DataFrame | None, daily: pl.DataFrame) -> pl.Expr:
    # 下午连续竞价共 117 分钟 (minute_idx 120..236)，尾盘 30 分钟对应 >= 207
    tail = pl.col("minute_idx") >= 207
    net = (pl.col("active_buy_amt") - pl.col("active_sell_amt")).filter(tail).sum()
    amt = pl.col("amount").filter(tail).sum()
    return pl.when(amt.abs() > 1e-12).then(net / amt)
```

注册完成后，在流水线 YAML 的 `stage2.derived_factors` 中加入 `"close_30m_inflow_ratio"`（或直接调用对应 Stage-2 计算入口），即可复用 `atomic_1m` 缓存，无需重新扫盘原始 L2。

### 4B. 新增 Stage-1 Rust 逐笔算子（标准 5 步纪律）

1. **定义数学规范**：先在 `docs/factor-spec.md` 中写清精确公式、连续竞价过滤规则与 NaN/EPS 边界。
2. **实现 Rust 内核**：在 `crates/tickforge-core/src/factors/` 注册新因子 ID、归属 family（`trade_flow` / `order_flow` / `lob`）及 `requires_lob` 标志，并在 `SymbolState` 中添加标量累积字段与 `FactorMask` 开关。
3. **同步 Golden Reference**：在 `python/tickforge/baselines/pandas_ref.py` 中用最直白的纯 Python/Pandas 写出同一公式。
4. **重新编译与验证 Parity**：
   ```bash
   make build
   make test-rust
   make parity
   ```
5. **基准复核**：运行 `make bench` 确认新算子未破坏共享 I/O 缩放或引入额外堆分配。

---

## 30 分钟接入 CheckList

- [ ] `raw/date=YYYY-MM-DD/shard=XXXX.parquet` 11 列名称、类型、`price_multiplier` 与 `timestamp_format` 核对无误
- [ ] 开盘集合竞价事件 (`09:15–09:30`) 已保留，`symbol_id` 分片互斥且 shard 内严格有序
- [ ] 若深交所 `trades` 表混有撤单记录，已拆分并映射到 `event_type = 2`
- [ ] `tickforge inspect` 抽样盘口价差全部 `> 0`，数量级符合 A 股现实（如 `1~30 bps`）
- [ ] `tickforge parity` 全部 22 个因子显示 PASS（`nan_match = True`, `atol=1e-7`, `rtol=1e-6`）
- [ ] `meta/symbols.parquet` 已就绪，`tickforge run` 顺利产出 `stage1_daily`、`atomic_1m`、`stage2_panel` 与 HTML 报告
