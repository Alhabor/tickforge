# 扩展自定义算子、变换与 Rust 内核 (v0.2.0)

TickForge 将研究迭代与底层流式执行彻底分层。本文档用最小示例说明如何在不破坏跨市场兼容性与数值一致性门禁的前提下，扩展 3 类核心插件：

| 扩展目标 | 推荐位置 | 是否需要重编译 Rust | 典型迭代周期 |
|---|---|---|---|
| 基于 `atomic_bars` / `stage1_daily` 的衍生因子 | Stage 2 (`@stage2_factor`) | 否 | 秒级 |
| 截面预处理、标准化、多因子暴露中性化 | Stage 2 (`@register_transform`) | 否 | 秒级 |
| 需扫描原始逐笔事件、订单存活期或 Top-5 盘口迁移路径 | Stage 1 (`crates/tickforge-core/src/operators/`) | 是（`maturin develop --release`） | 分钟级 |

---

## 1. 新增跨市场 Stage-2 Polars 因子 (`@stage2_factor`)

Stage-2 因子复用 `atomic_bars` 与 `stage1_daily` 缓存，完全无需回扫原始逐笔分片。装饰器定义于 `python/tickforge/contracts.py`（并在 `tickforge.factors.registry` 中统一导出）：

```python
@stage2_factor(
    name: str,
    description: str,
    requires_atomic_bars: bool = True,
    requires_lob: bool = False,
)
```

- **推荐 3 参数签名**：`fn(atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile) -> pl.Expr | pl.DataFrame`（引擎亦通过签名检查兼容旧版 2 参数 `fn(atomic, daily)`）。
- **返回值**：
  - 返回 `pl.Expr` 且 `requires_atomic_bars=True`：在 `atomic_bars` 上按 `(date, symbol_id)` 分组聚合。
  - 返回 `pl.Expr` 且 `requires_atomic_bars=False`：在 `stage1_daily` 上按行向量化计算。
  - 返回 `pl.DataFrame`：必须包含 `date`、`symbol_id` 以及与 `name` 同名的列。
- **跨市场黄金规则**：严禁硬编码 `30`、`120`、`207`、`minute_idx` 或 `minute_ofi_l1`；始终使用 `bucket_idx`、`bucket_ofi_l1` 以及 `market` 的相对窗口属性（`open_window_end_bucket`、`close_window_start_bucket`、`first_half_end_bucket`）。

### 示例：尾盘净主动流入与 OFI 共振因子

```python
import polars as pl
from tickforge.contracts import MarketProfile
from tickforge.factors.registry import stage2_factor


@stage2_factor(
    name="close_window_flow_ofi",
    description="Closing window net active inflow ratio weighted by L1 OFI sign",
    requires_atomic_bars=True,
    requires_lob=True,
)
def close_window_flow_ofi(
    atomic: pl.DataFrame | None,
    daily: pl.DataFrame,
    market: MarketProfile,
) -> pl.Expr:
    # A 股 60s -> >= 207；美股 60s -> >= 360；Crypto 60s -> >= 1410；5s Bar 自动缩放！
    close_mask = pl.col("bucket_idx") >= market.close_window_start_bucket
    net = (pl.col("active_buy_amt") - pl.col("active_sell_amt")).filter(close_mask).sum()
    amt = pl.col("amount").filter(close_mask).sum()
    ofi = pl.col("bucket_ofi_l1").filter(close_mask & pl.col("bucket_ofi_l1").is_finite()).sum()
    flow_ratio = pl.when(amt.abs() > 1e-12).then(net / amt)
    return flow_ratio * ofi.sign()
```

将因子名加入流水线 YAML 的 `stage2.derived_factors` 即可启用；因声明了 `requires_lob=True`，配置校验器会自动确保 Stage 1 开启 LOB 回放（防止误关盘口导致输入缺失）。

> **小贴士**：注册代码应在加载 `PipelineConfig` 之前被 import；`name` 不能与内置 Stage-1 或 Stage-2 因子重名。

---

## 2. 新增自定义截面变换 (`@register_transform`)

TickForge 内置 4 个标准截面变换：`winsorize_mad`、`cs_rank`、`cs_zscore` 与 `neutralize_exposures`（兼容历史别名 `neutralize_industry_mktcap`）。

所有暴露列均通过 `NeutralizationConfig` 解耦（不绑定 A 股的 `industry` 或 `mkt_cap_yi`）：

```python
from tickforge.contracts import NeutralizationConfig

cfg = NeutralizationConfig(
    categorical_cols=["sector", "country"],   # 或 Crypto 的 ["category"]
    continuous_cols=["beta"],                 # 线性连续暴露
    log_continuous_cols=["mkt_cap"],          # 自动取自然对数（或 ["adv_usd"]）
)
```

要新增可复用的自定义截面变换，使用 `@register_transform(name, description)` 注册并在流水线配置 `stage2.transforms` 中引用：

```python
from collections.abc import Sequence
import polars as pl
from tickforge.contracts import register_transform


@register_transform(
    name="cs_clip_quantile",
    description="Cross-sectional symmetric quantile clipping (5th-95th percentile)",
)
def cs_clip_quantile(df: pl.DataFrame, factor_cols: Sequence[str]) -> pl.DataFrame:
    """Append {col}_clip columns computed strictly within each trading date."""
    exprs = []
    for col in factor_cols:
        x = pl.col(col).cast(pl.Float64)
        finite = pl.when(x.is_finite()).then(x)
        lo = finite.quantile(0.05).over("date")
        hi = finite.quantile(0.95).over("date")
        exprs.append(finite.clip(lo, hi).alias(f"{col}_clip"))
    return df.with_columns(exprs)
```

> 编写截面变换时请始终按 **单一交易日截面** 计算统计量，并在退化情形（样本不足、标准差 `<= 1e-12`、回归矩阵满秩饱和）输出 `null`/`NaN`，避免引入未来函数或舍入噪声。

---

## 3. 新增原生 Rust Stage-1 算子 (`crates/tickforge-core`)

`crates/tickforge-core/src/operators/` 采用 **Trait 抽象 + 零成本静态分发** 设计，使代码结构清晰且热循环零虚表开销：

- `ReplayRequirements`：声明 `needs_order_table`、`needs_lob`、`needs_bar_returns`，让 `FactorMask` 精确关闭不需要的状态表；
- `EventContext<'a>`：向 `trade_flow`、`order_flow`、`lob_factors` 模块传入当前 `TickEvent`、`MarketProfile`、`bucket_idx` 与可选 `pre_trade_mid` / `LobSnapshot`；
- `FactorOperator`（`StreamOperator` 契约）+ `OperatorCatalog`：集中声明算子的 `name`、`group`、`requires_lob`、`requires_order_table` 与 `description`，自动同步至 PyO3 `list_builtin_factors()` 与 `tickforge factors`。

### 新增 Stage-1 算子的标准 5 步纪律

1. **冻结数学规范**：先在 [docs/factor-spec.md](factor-spec.md) 写明精确公式、活跃时段过滤条件、缩放规则以及 `EPS` / `NaN` 边界。
2. **实现 Rust 算子并注册 Catalog**：
   - 在 `crates/tickforge-core/src/operators/`（`trade_flow` / `order_flow` / `lob_factors`）中实现标量累积字段与 `finalize()` 输出；
   - **禁止硬编码市场常量**：始终使用 `market.price_scale`、`market.qty_scale`、`market.contract_multiplier` 与 `SessionClock`；
   - 在 `FactorMask`、`ReplayRequirements` 与 `OperatorCatalog` 中登记新算子 ID 及依赖标志。
3. **同步纯 Python/Pandas Golden Reference**：在 `python/tickforge/baselines/pandas_ref.py` 中用最直白无优化的代码实现同一公式，作为语义真值。
4. **重新编译并运行跨市场 Parity 门禁**：
   ```bash
   make build
   make test-rust
   MARKET=cn_a_share make parity
   MARKET=crypto_24x7 make parity
   ```
   至少同时验证 **整数定点市场（`cn_a_share`）** 与 **碎片数量连续市场（`crypto_24x7`）**，确保所有列满足 `nan_match = True` 与 `atol=1e-7, rtol=1e-6`。
5. **基准复核**：运行 `make bench` 确认热循环未引入逐事件堆分配，共享 I/O 缩放曲线依然平坦。

---

## 相关文档

- [协议规范 (`docs/protocol.md`)](protocol.md)
- [市场配置指南 (`docs/market-profiles.md`)](market-profiles.md)
- [因子数学规范 (`docs/factor-spec.md`)](factor-spec.md)
- [架构设计文档 (`docs/architecture.md`)](architecture.md)
