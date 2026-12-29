# ADR-0003: 多源数据架构（Tushare 2,000 积分 + AKShare）、原价/复权分离与分层质检

- 状态：已采纳（2026-12-28；2026-12-29 移除 QMT 数据采集路径）

## 背景

Qlib 官方 A 股数据长期断更，且个人实盘常面临单一免费/低积分数据源覆盖不全、字段单位不统一、供应商前复权（`qfq`）引入未来函数、不同平台复权口径不一致（Tushare 等比乘数复权 vs 东方财富部分接口减法/定点复权）以及爬虫源全量拉取触发反爬等问题。当前采用 **Tushare Pro 2,000 积分 + AKShare** 组合，后续可经统一协议扩展其他行情源。QMT 仅保留为 Phase 4 券商目标文件跟随通道，不作为数据采集源。

## 决策

1. **统一 `DataSource` 协议与双源互补路由**：
   - `data/sources/` 提供插件式适配器（`tushare.py`、`akshare.py`），原始响应按来源隔离归档于 `raw/{provider}/{dataset}/`，规范化边界统一代码格式（`XSHG:600000`）与标准单位（元、股、小数）。
   - 提供 `qw data probe` 权限探针，实测当前 token 与网络可用性并生成 `capabilities.yaml`；通过 `sources.yaml` 按数据集配置主源与备源。
   - **Tushare 2,000 积分（历史全量研究主库）**：`daily`、`adj_factor`、`daily_basic`、`stk_limit`、`suspend_d` 等全部按 `trade_date` 维度批量拉取（禁止按 5,000 只股票循环），带限流退避与断点续传；用 `stock_basic(L/D/P)` 覆盖全量退市股；用 `namechange` 重建历史 ST/风险警示区间；若新版申万历史行业需 5,000 积分不可用，先以 AKShare 行业分类过渡并显式标记 `industry_pit_quality: current_snapshot_approx`。
   - **AKShare（免费补充与校验源）**：补充 Tushare 2,000 积分缺口（如行业分类/部分指数），并承担盘后全市场快照校验与模拟盘行情备选。
2. **未复权原价与复权彻底分离**：
   - 本地真相源永远只存 **未复权原价 OHLCV + `adj_factor` + `dividend` 明细**，禁止以供应商算好的 `qfq`/`hfq` 作为主表。
   - 同一标的的 `adj_factor` 历史序列严禁跨数据源混拼（统一以 Tushare 为唯一复权因子源）。
   - 信号/标签/Qlib 导出所需的 PIT 后复权全收益序列（`raw × adj_factor`，仅用截至决策日已知因子）在本地 `data/adjust.py` 计算；回测与实盘账本全程使用未复权原价 + `dividend` 公司行动。
3. **同表兜底合并与三层实用质检**：
   - 备源补缺仅填充主源缺失的 `(instrument_id, trade_date)` 行，记录 `source` 字段与降级日志，绝不静默覆盖主源已有记录。
   - **Layer 1（每日全市场 DuckDB 硬质检，阻断发布）**：OHLC 顺序、`turnover / volume ∈ [low, high]`（反单位错乱检查）、交易日历与股票数量覆盖骤降检测、除权日 `adj_factor` 变动与 `dividend` 一致性。
   - **Layer 2（每日盘后轻量双源对账）**：使用 **AKShare 1 次全市场快照请求**核对 Tushare 当日 `daily`（收盘价绝对容差 `<= 0.01 CNY`，成交额允许千元取整容差）。
   - **Layer 3（按需异常复核）**：历史回填或发现异常跳变时，仅对异常标的调 AKShare 复核；复权因子核对使用基期无关的相邻日比值 `adj[t] / adj[t-1]`。

## 影响

- **正面**：保留低成本、全历史无幸存者偏差和盘后快照校验能力，同时移除 QMT 数据导出脚本、目录心跳和 `.fin` 文件校验的运维依赖。
- **权衡**：盘后校验与模拟盘行情依赖 AKShare 可用性；QMT 实盘通道仍在 ADR-0005 的目标文件契约下独立演进。
