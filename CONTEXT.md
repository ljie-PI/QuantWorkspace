# QuantWorkspace Domain Context

> 依据 `docs/agents/domain.md` 维护。变更若与 `docs/adr/` 冲突，必须显式提出而非静默覆盖。

## 1. 系统边界与核心模块

QuantWorkspace 是一个**个人 A 股日频实盘（现金账户、纯多头、无杠杆、周/月调仓为主）**的轻量 5 模块系统，作为上游 Qlib 研究环境的配套与实盘闭环：

| 模块 | 目录 | 职责边界 |
|---|---|---|
| 核心契约 | `src/qw/core/` | 共享数据模型、配置加载、交易日历工具、结构化错误码与轻量运行日志 |
| 数据底座 | `src/qw/data/` | 多源采集（Tushare 2,000 积分 + AKShare，可扩展）、原始归档、Parquet/DuckDB 存储、分层质检、历史 PIT 股票池、本地复权与 Qlib 单向导出 |
| 研究桥接 | `src/qw/research/` | 标准 `signals.parquet` 契约加载、Purged/Embargo 切分校验、HAC 稳健统计与 5 元最低佣金资金敏感性诊断、原生 Qlib 工作流模板 |
| 组合构建 | `src/qw/portfolio/` | 面向个人资金的可交易 Top-K（停牌锁仓、行业/单票上限、百股整手可买性）、可选轻量 CVXPY 优化、先卖后买持仓差额计算 |
| 回测与账本 | `src/qw/backtest/` | 版本化 A 股规则库、含 5 元最低佣金的成本模型、未复权事件溯源账本、无前视保守日 bar 撮合器、原生 A 股日频回测引擎与双轨归因报告 |
| 模拟与实盘 | `src/qw/live/` | SQLite(WAL) 防重状态与 Kill Switch、盘前风控、模拟盘及回测偏差日报、统一 `TargetFilePackage`（QMT 内置策略 / PTrade）、盘后快照对账与告警 |

## 2. 领域词汇表（Glossary）

数据就绪、质量证据与规范写入代次见 [GLOSSARY.md](GLOSSARY.md)；下列日频及财报时钟定义不变。

- **`instrument_id`**：稳定证券标识，格式 `{EXCHANGE}:{CODE}`（如 `XSHG:600000`、`XSHE:000001`、`XBSE:430047`）。供应商代码仅在 `data/sources/` 边界转换。
- **`session_id` / `trade_date`**：交易所本地交易日（A 股为 `Asia/Shanghai`，`YYYYMMDD` / `YYYY-MM-DD`）。所有窗口按交易日历计算，禁止用自然日推算。
- **未复权原价（Raw Price）**：交易所真实成交价，**回测撮合、账本估值、整手计算、费用与分红入账一律使用未复权原价**。
- **PIT 后复权全收益价（Total Return Price）**：本地由 `raw_price × adj_factor` 按决策时点可见因子算得，仅用于特征/因子计算、标签计算、Qlib 导出和**只读可视化展示**；撮合、账本估值、整手、费用、分红仍用未复权原价。禁止存储供应商前复权（`qfq`）作为主表。
- **日频 PIT（Daily PIT）**：单时间轴（`trade_date`）的历史时点视角，指在某一交易日 `T` 仅依据 `<= T` 可见信息确定的后复权行情、日频估值指标与历史可交易股票池。_避免_：与财报修订史混称“PIT”。
- **财报 PIT（Financial PIT）**：双时间轴（**`report_period`** × **`effective_date`**）的财务报表版本演进视角，完整保留同一报告期的原始披露与历次更正/重述，用于无前视泄漏的基本面特征计算。
- **`report_period`（报告期）**：财务报表所覆盖的会计季度标识，规范格式为 `YYYY0Q`（如 `202401`–`202404`，对应标准季末 `03-31`、`06-30`、`09-30`、`12-31`）。
- **`ann_date`（公告披露日）**：某版本财报实际对外公告的自然日（原始披露取首次公告日，更正/重述取更正公告日），区别于报表期末日。
- **`effective_date`（有效可见日）**：写入 Qlib PIT 二进制索引、供研究与回测决策首次读取该财报版本的日期。默认 `shift=+1` 取公告后的下一开市日（早于日历首个开市日的原 `ann_date` 仅作旧行为兼容，不代表已验证为交易日）；独立导出显式 `shift=0` 则原样返回 `ann_date`，它是自然日，不必是交易日。
- **闭市自然日例外**：显式仅更新 `financial_pit` 可在闭市自然日采集并按该自然日质检；不构造开市 session，也不改披露生效日的交易日规则。统一快照仍以最后开市日作为财报截止日，独立财报导出可显式选自然日，见 [ADR-0006 Amendment](docs/adr/0006-financial-pit-and-qlib-binary-bridge.md#amendment-2026-12-29-generation-bound-data-readiness)。
- **`metric_kind`（指标口径）**：财报指标的会计与复权语义分类，取值为 `flow_ytd`（年初至今累计流量，如利润表/现金流量表项）、`stock_point`（期末时点存量，如资产负债表项）、`ratio`（无量纲小数比率，如 ROE/毛利率）或 `per_share_raw`（未复权每股指标，禁止直接除以复权价）。
- **`signals.parquet`**：研究层与下游组合/回测/实盘之间的唯一信号契约表，必含 `decision_date`、`instrument_id`、`score`、`model_version`、`signal_id`。
- **`AccountSnapshot`**：账户在某一时点的真实资金、冻结资金、持仓股数、`sellable_shares`（T+1 可卖量）、`today_bought`、应收分红与净值（NAV）。
- **`TargetFilePackage`**：主系统与券商托管薄策略（QMT 内置 / PTrade）共享的不可变目标仓位包，含 `package_id`、有效时间窗、`execution_policy` 与 `content_sha256`，采用临时文件 + `fsync` + `os.replace` + `qw.core.atomic_package` 定义的 `.fin` 原子落盘契约（共享 `FinMarker` 与 sha256 校验）。
- **模拟盘行情与盘前状态降级**：模拟盘实时价格使用 AKShare 实时快照；AKShare 不提供权威的盘前涨跌停价与停牌状态，因此在接入独立权威数据源前，盘前涨跌停/停牌校验必须处于降级/人工确认模式，禁止将其当作权威交易所状态。QMT 仅保留 Phase 4 目标文件实盘跟随设计，不再承担行情采集。
- **Kill Switch**：异常保护开关（账实不平、数据质检阻断、行情/心跳超时时触发），暂停下发新目标包，必须人工排查后显式解除。

## 3. 不可妥协的工程不变量

1. **禁止未来数据泄漏（PIT）**：任何 `T` 日决策只能读取 `<= T` 可见的数据；多日标签训练必须满足 `label_available_time <= fit_cutoff`；开盘撮合禁止使用当日全天 `high`/`low`/`volume` 事后倒推。
2. **原始价与复权价职责严格隔离**：复权因子绝不跨数据源拼接；禁止同时把复权涨幅和同一笔现金分红重复计入账本净值。
3. **账本会计恒等式**：任意交易日收盘恒满足 `NAV == cash + dividend_receivables + Σ(shares × raw_close)`，费用按 `0.01 CNY` `ROUND_HALF_UP` 精确入账。
4. **回测与实盘核心逻辑同源**：回测与实盘共享同一套 `backtest/rules.py`、`backtest/cost.py`、`backtest/ledger.py` 与 `portfolio/position_diff.py`。
5. **幂等与安全失败**：目标包按 `package_id` 防重、成交按 `exec_id` 去重；超时或状态未知置 `UNKNOWN`，查清前绝不自动重发；数据异常或优化不可行显式报错，禁止静默降级或复用过期目标。

## 4. 关键架构决策（ADRs）

- [`docs/adr/0001-lean-personal-live-architecture.md`](docs/adr/0001-lean-personal-live-architecture.md)：从 24 模块机构蓝图重构为 5 模块个人实盘架构
- [`docs/adr/0002-qlib-upstream-file-decoupling.md`](docs/adr/0002-qlib-upstream-file-decoupling.md)：Qlib 作为独立上游研究环境，通过文件契约解耦
- [`docs/adr/0003-multi-source-data-and-adjustment-policy.md`](docs/adr/0003-multi-source-data-and-adjustment-policy.md)：多源数据架构（Tushare 2,000 积分 + AKShare）、原价/复权分离与分层质检
- [`docs/adr/0004-native-backtest-drop-backtrader.md`](docs/adr/0004-native-backtest-drop-backtrader.md)：放弃 Backtrader，采用原生 A 股日频回测引擎 + 三道校验
- [`docs/adr/0005-single-broker-target-file-live-execution.md`](docs/adr/0005-single-broker-target-file-live-execution.md)：收敛为单券商半自动目标仓位文件跟随（QMT 内置 / PTrade），砍掉双通道自动容灾
- [`docs/adr/0006-financial-pit-and-qlib-binary-bridge.md`](docs/adr/0006-financial-pit-and-qlib-binary-bridge.md)：财报 PIT 单源禁混、保守披露偏移、总额优先口径与零 `pyqlib` 依赖二进制桥接
