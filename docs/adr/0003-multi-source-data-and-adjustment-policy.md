# ADR-0003: 多源数据架构（Tushare 2,000 积分 + QMT 内置导出 + AKShare）、原价/复权分离与分层质检

- 状态：已采纳（2026-12-28；补充 QMT 内置行情导出模块）

## 背景

Qlib 官方 A 股数据长期断更，且个人实盘常面临单一免费/低积分数据源覆盖不全、字段单位不统一、供应商前复权（`qfq`）引入未来函数、不同平台复权口径不一致（Tushare 等比乘数复权 vs 东方财富部分接口减法/定点复权）以及爬虫源全量拉取触发反爬等问题。用户初始阶段采用 **Tushare Pro 2,000 积分 + QMT 客户端自带行情（内置脚本导出） + AKShare** 组合，后续可能需要扩展其他行情源。

## 决策

1. **统一 `DataSource` 协议与三源互补路由**：
   - `data/sources/` 提供插件式适配器（首期实现 `tushare.py`、`qmt_export.py`、`akshare.py`），原始响应按来源隔离归档于 `raw/{provider}/{dataset}/`，规范化边界统一代码格式（`XSHG:600000`）与标准单位（元、股、小数）。
   - 提供 `quant data probe` 权限与目录探针，实测当前 token/网络/QMT 导出目录可用性并生成 `capabilities.yaml`；通过 `sources.yaml` 按数据集配置主源与备源。
   - **Tushare 2,000 积分（历史全量研究主库）**：`daily`、`adj_factor`、`daily_basic`、`stk_limit`、`suspend_d` 等全部按 `trade_date` 维度批量拉取（禁止按 5,000 只股票循环），带限流退避与断点续传；用 `stock_basic(L/D/P)` 覆盖全量退市股；用 `namechange` 重建历史 ST/风险警示区间；若新版申万历史行业需 5,000 积分不可用，先以 AKShare 行业分类过渡并显式标记 `industry_pit_quality: current_snapshot_approx`。
   - **QMT 内置导出（`qmt_export`，盘前/盘中/盘后高可信补充与对账源）**：通过零第三方依赖的 QMT 客户端内置脚本（`qmt_exporter_script.py`，仅用标准库 + 原生 `get_market_data_ex(dividend_type='none')`、`get_full_tick`、`get_instrumentdetail`、`run_time`，**不引入 `xtquant`**）按原子 `.tmp → fsync → os.replace → .fin` 协议导出当日全市场未复权 OHLCV、涨跌停价、停牌状态与实时快照到本地目录（`QUANT_QMT_EXPORT_DIR`）；主系统 `qmt_export.py` 仅在 `.fin` 与 `sha256` 校验通过后读取。仅限本人本机自用，禁止对外转发。
   - **AKShare（免费补充与离线备选校验源）**：补充 Tushare 2,000 积分缺口（如行业分类/部分指数），并在 QMT 终端未开机时作为盘后全市场快照校验与模拟盘行情备选。
2. **未复权原价与复权彻底分离**：
   - 本地真相源永远只存 **未复权原价 OHLCV + `adj_factor` + `dividend` 明细**，禁止以供应商（含 QMT/AKShare）算好的 `qfq`/`hfq` 作为主表。
   - 同一标的的 `adj_factor` 历史序列严禁跨数据源混拼（统一以 Tushare 为唯一复权因子源）。
   - 信号/标签/Qlib 导出所需的 PIT 后复权全收益序列（`raw × adj_factor`，仅用截至决策日已知因子）在本地 `data/adjust.py` 计算；回测与实盘账本全程使用未复权原价 + `dividend` 公司行动。
3. **同表兜底合并与三层实用质检**：
   - 备源补缺仅填充主源缺失的 `(instrument_id, trade_date)` 行，记录 `source` 字段与降级日志，绝不静默覆盖主源已有记录。
   - **Layer 1（每日全市场 DuckDB 硬质检，阻断发布）**：OHLC 顺序、`turnover / volume ∈ [low, high]`（反单位错乱检查，同时自动核验 QMT 终端 `volume` 是手还是股）、交易日历与股票数量覆盖骤降检测、除权日 `adj_factor` 变动与 `dividend` 一致性。
   - **Layer 2（每日盘后轻量双源对账）**：收盘后优先使用 **QMT 导出的当日全市场未复权快照**（更准且零反爬），QMT 不可用时回退 **AKShare 1 次全市场快照请求**，核对 Tushare 当日 `daily`（收盘价绝对容差 `<= 0.01 CNY`，成交额允许千元取整容差）。
   - **Layer 3（按需异常复核）**：历史回填或发现异常跳变时，仅对异常标的调备源（QMT/AKShare）复核；复权因子核对使用基期无关的相邻日比值 `adj[t] / adj[t-1]`。

## 影响

- **正面**：兼顾低成本（2,000 积分 + 券商自带 QMT 行情 + 免费 AKShare）、全历史无幸存者偏差、盘后校验零反爬且与实盘柜台口径一致、零 `xtquant` 依赖。
- **权衡**：QMT 导出依赖本地 Windows QMT 客户端开启；未开机时系统可平滑降级至 AKShare 快照校验。
