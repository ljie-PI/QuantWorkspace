# QuantWorkspace 个人 A 股量化数据、真实回测与实盘执行系统设计

> 版本：v3.0（个人实盘精简版） · 2026-12-28 · 状态：设计定稿，待分阶段实施
> 目标场景：个人 A 股股票、现金账户、纯多头、无杠杆、日频（周/月调仓为主）。
> 核心定位：**作为上游 Qlib 研究环境的配套系统，专注补足 Qlib 在个人 A 股实盘链路上的五大短板**（A 股 PIT 数据、防多日标签泄漏与统计虚高、真实 A 股日频回测与账本、个人资金可交易组合构建、单券商目标文件实盘与对账）。
> 注：v2.2 机构级 24 模块完整设计稿保留于 git 历史（`e69f939`）；本次重构决策见 [ADR-0001](adr.md#adr-0001)。

---

## 1. 系统定位、边界与核心原则

### 1.1 我们解决什么问题（以及刻意不做什么）

Qlib 已经把**因子表达式（Alpha158/360）与机器学习建模（LightGBM/深度模型）**做得足够好，但它不是生产级 A 股数据仓库，也不是真实 A 股交易与账本系统。个人用 Qlib 做 A 股实盘时，最容易踩的五个坑是：

1. **数据失真与幸存者偏差**：Qlib 官方 A 股数据长期断更，社区转存数据常缺退市股、历史 ST 区间、准确停复牌和真实分红送转；且 `.bin` 格式不便于每日增量更新与质检。
2. **多日标签泄漏与统计虚高**：周/月调仓使用多日持有期标签时，若只按日期截断训练窗，边界样本会泄漏验证集行情；重叠标签下的普通 t 值也容易把噪声当有效因子。
3. **回测脱离个人账户真实摩擦**：Qlib 用复权价和理想权重回测，忽略个人账户强敏感的 **100 股（科创板 200 股）整手可买性、5 元最低佣金、T+1 可卖量、一字涨跌停、停牌持仓锁死与未复权除权分红**。
4. **组合构建缺少硬约束**：Qlib 优化器失败可能静默放松约束，停牌/跌停持仓处理不安全，且未针对小中资金规模处理高价股买不起 1 手的问题。
5. **研究到实盘断层**：Qlib 停在 `pred.pkl`，没有基于真实持仓与可用现金的调仓差额、盘前风控、防重单、券商通道对接和盘后对账。

**首个验证闭环**：在真实历史全量股票池（含退市/ST/停牌）、明确个人资金规模（例如 10 万–50 万 CNY）与真实 A 股税费/5 元最低佣金假设下，检验 Qlib 产出的多因子信号经真实组合构建与原生 A 股回测后，相对等权/宽基基准是否仍有稳定样本外净超额收益，并能无缝过渡到模拟盘与小资金单券商实盘。

**明确不做（Non-goals，个人阶段不投入）**：
- 不在核心包内运行时包装 `pyqlib`（避免 Python 版本锁死与 `.bin` 缓存反复物化）；
- 不引入 Backtrader（5,000 只股动态股票池性能差、缺 A 股规则、双账本易错且带 GPL-3.0 负担）；
- 不建完整基本面 Barra 风险模型（用行业/市值中性化 + 行业权重上限 + 可选收缩协方差覆盖 90% 效果）；
- 不建因子指数、因子择时、多策略原子内部净额（个人先跑稳 1–2 个主策略）；
- 不建双券商自动容灾切换与盘中 TWAP/VWAP/POV 拆单算法（日频调仓遇通道异常告警人工介入比自动主备切换更安全）；
- 不建高频/盘口逐笔撮合、多币种、融资融券及衍生品。

### 1.2 核心工程原则

1. **时点可信（PIT）**：`T` 日收盘后的决策只读取 `<= T` 可见的数据；多日标签训练强制校验 `label_available_time <= fit_cutoff`；开盘撮合禁止使用全天高低点或成交量事后倒推。
2. **原价与复权彻底分离**：本地真相源永远只存**未复权原价 + `adj_factor` + `dividend` 明细**；信号与 Qlib 导出使用本地算出的 PIT 后复权全收益价，回测撮合与实盘账本全程使用未复权原价与真实公司行动。
3. **回测与实盘核心代码同源**：回测引擎与实盘执行共享同一套 A 股规则库、成本模型、事件账本与持仓差额计算，不维护两套语义相近的记账逻辑。
4. **账本会计守恒**：任意交易日收盘恒满足 `NAV == 现金 + 应收分红 + Σ(真实股数 × 未复权收盘价)`，费用精确到 `0.01 CNY`（`ROUND_HALF_UP`），禁止复权涨幅与现金分红重复计入。
5. **安全失败与幂等**：数据质检失败、优化不可行、目标包过期或账实不平时显式阻断并告警，触发 Kill Switch；目标包按 `package_id` 防重、成交按 `exec_id` 去重，超时状态置 `UNKNOWN` 查清前绝不重发。

---

## 2. 总体架构与模块划分（5 模块 + 上游 Qlib 解耦）

采用单仓库、扁平清晰的 Python 模块化结构。**核心包 `qw` 不依赖 `pyqlib`、不依赖 `backtrader`**，Python 要求 `>=3.12`。

```mermaid
flowchart LR
    subgraph Sources["多数据源（可插拔）"]
        TS["Tushare Pro (2000 积分历史主库)"]
        AK["AKShare (免费补充 / 盘后快照校验 / 模拟盘实时行情)"]
    end

    subgraph Core["QuantWorkspace 核心系统（5 个核心模块）"]
        Data["1. data/\nParquet + DuckDB 真相源\n分层质检 · PIT 股票池 · 本地复权"]
        Research["2. research/\nsignals 校验 · Purged-CV\nHAC 稳健统计 · 资金敏感性"]
        Portfolio["3. portfolio/\n个人资金可交易 Top-K\n可选 CVXPY · 先卖后买差额"]
        Backtest["4. backtest/\nA 股规则库 · 5元最低佣金\n未复权账本 · 原生日频回测"]
        Live["5. live/\nSQLite 防重 · 盘前风控\n模拟盘 · TargetFilePackage · 对账"]
    end

    subgraph Qlib["独立上游研究环境（可选独立 .venv-qlib）"]
        QE["原生 Qlib\nAlpha158/360 · LightGBM\n或其他 Polars/ML 脚本"]
    end

    subgraph Broker["单券商托管薄执行（二选一）"]
        QMT["QMT 内置策略\n(目标文件跟随)"]
        PT["PTrade 云端沙箱\n(目标文件跟随)"]
    end

    TS --> Data
    AK --> Data
    Data -- "export-qlib\n(PIT 后复权 + 股票池)" --> QE
    QE -- "signals.parquet\n(date, id, score)" --> Research
    Data --> Research
    Research --> Portfolio
    Data --> Portfolio
    Portfolio --> Backtest
    Data --> Backtest
    Backtest -. "共享 rules / cost / ledger" .-> Live
    Portfolio --> Live
    Live -- "原子 TargetFilePackage (.fin)" --> QMT
    Live -- "原子 TargetFilePackage (.fin)" --> PT
    QMT -- "全量快照对账" --> Live
    PT -- "全量快照对账" --> Live
```

### 目录结构

```text
src/qw/
├── __init__.py
├── __main__.py                  # CLI 入口（[project.scripts] qw = "qw.__main__:main"）
├── core/                        # 轻量共享模型、配置、交易日历、错误码、run_meta 日志、共享 .fin 原子包契约
│   ├── models.py
│   ├── config.py
│   ├── calendar.py
│   ├── errors.py
│   ├── run_log.py
│   └── atomic_package.py        # 共享 FinMarker / sha256 / 原子写出与校验契约（Phase 4 复用）
├── data/                        # 【模块 1】多源数据底座与 Qlib 导出
│   ├── sources/
│   │   ├── base.py              # DataSource Protocol
│   │   ├── tushare.py           # Tushare Pro（按 trade_date 批量拉取、限流退避、断点续传）
│   │   ├── akshare.py           # AKShare（行业/指数补充、盘后快照校验、模拟盘实时行情）
│   │   └── probe.py             # Tushare/AKShare 权限探针 → config/capabilities.yaml
│   ├── store.py                 # Parquet 分区归档 + DuckDB 统一视图
│   ├── quality.py               # 三层实用质检（单源硬质检 / 盘后快照对账 / 异常复核）
│   ├── universe.py              # 历史 PIT 股票池（退市/ST/停牌/次新/流动性/行业）
│   ├── adjust.py                # PIT 后复权全收益序列与持有期标签
│   └── qlib_export.py           # 单向导出 Qlib 数据目录
├── research/                    # 【模块 2】Qlib 上游桥接与统计防坑
│   ├── signals.py               # signals.parquet 契约加载与校验
│   ├── splits.py                # Purged + Embargo 切分与标签成熟度校验
│   ├── diagnostics.py           # RankIC/ICIR、HAC(Newey-West)、分组收益、资金规模与最低佣金敏感性
│   └── templates/               # 原生 Qlib Alpha158 + LightGBM 工作流与导出脚本模板
├── portfolio/                   # 【模块 3】面向个人资金的组合构建
│   ├── builder.py               # 可交易 Top-K（过滤/缓冲带/停牌锁仓/行业与个股上限/百股可买性）
│   ├── optimizer.py             # 可选轻量 CVXPY 优化（[optimize] extra，默认不启用）
│   └── position_diff.py         # 目标权重 + 账户快照 → 先卖后买、整手与 5 元最低佣金感知差额
├── backtest/                    # 【模块 4】A 股规则、账本与原生日频回测
│   ├── rules.py                 # 按生效区间版本化的 A 股市场规则库
│   ├── cost.py                  # 费用（5 元最低佣金/印花税/过户费）、滑点与参与率模型
│   ├── ledger.py                # 事件溯源账本（未复权现金/持仓/T+1 可卖量/除权分红送转）
│   ├── matcher.py               # 无前视保守日 bar 撮合器
│   ├── engine.py                # 原生 A 股日频回测引擎（~400–600 行）
│   └── report.py                # 绩效统计、费用拆解与 Qlib 无摩擦曲线双轨差异瀑布归因
└── live/                        # 【模块 5】模拟盘与单券商半自动实盘
    ├── state.py                 # SQLite(WAL)：package_id 防重、exec_id 去重、账本与 Kill Switch
    ├── pretrade.py              # 盘前风控（数据新鲜度、质检状态、价格漂移、仓位限额）
    ├── paper.py                 # 模拟盘驱动与回测-模拟盘偏差日报
    ├── target_package.py        # 统一 TargetFilePackage 编解码与原子落盘（.tmp → fsync → replace → .fin）
    ├── reconcile.py             # 券商全量快照 vs 本地账本对账
    ├── notify.py                # Webhook 通知（微信/钉钉/飞书，调仓预览与异常告警）
    └── brokers/
        ├── base.py              # BrokerChannel Protocol
        ├── qmt_builtin/         # QMT 内置目标跟随适配器 + 零第三方依赖客户端薄脚本
        └── ptrade/              # PTrade 云端目标跟随适配器 + 沙箱薄脚本
```

**包依赖方向（严格单向无环）**：
`core` ← `data` ← `research` / `portfolio` ← `backtest` ← `live`。
- 跨阶段交易数据模型（`TargetPortfolio`/`AccountSnapshot`/`OrderIntent`/`FillEvent` 等）与 `RuleChecker`/`CostCalculator` 协议定义在 `core/`，因此 `portfolio/` 只依赖 `core/`（绝不反向导入 `backtest/`），由 `backtest/engine.py` 与 `live/` 注入具体的规则与成本实现。

---

## 3. 模块 1：多源数据底座与 Qlib 导出（`data/`）

### 3.1 统一标识、单位与原始/规范分离

| 逻辑字段 | 规范格式与单位 | Tushare 转换 | AKShare 转换 |
|---|---|---|---|
| `instrument_id` | `{EXCHANGE}:{CODE}`（如 `XSHG:600000`） | `.SH→XSHG`、`.SZ→XSHE`、`.BJ→XBSE` | 交易所前缀规则映射 |
| `trade_date` | `YYYY-MM-DD`（交易所本地交易日） | `YYYYMMDD` 解析 | 日期解析 |
| `open/high/low/close` | **未复权原价**，CNY（Decimal/float64） | `daily` 原价（元） | 未复权 `adjust=""`（元） |
| `volume_shares` | **股**（`int64`） | `daily.vol × 100`（原单位：手） | 按接口显式换算为股 |
| `turnover_cny` | **元**（CNY） | `daily.amount × 1000`（原单位：千元） | 原单位元 |
| `adj_factor` | 无量纲乘数（float64） | `adj_factor.adj_factor` | 不与 Tushare 混拼 |
| `circ_mv_cny` / `total_mv_cny` | **元**（CNY） | `daily_basic.circ_mv × 10,000`（万元） | 统一为元 |
| `turnover_rate` | **小数**（`0.05` 表示 5%） | `daily_basic.turnover_rate ÷ 100` | 统一为小数 |

### 3.2 Tushare 2,000 积分 + AKShare 多源分工与合并规则

> 说明：QMT 行情采集已移除（见 ADR-0003 Amendment）；QMT 仅保留 Phase 4 目标文件实盘跟随设计（ADR-0005）。

1. **权限探针先行（`qw data probe`）**：实测计划使用的全部 Tushare/AKShare 接口可用性，输出 `config/capabilities.yaml`，标明每个数据源的 `verified / denied / rate_limit`。
2. **Tushare 2,000 积分按 `trade_date` 批量拉取（历史全量研究主库）**：`daily`、`adj_factor`、`daily_basic`、`stk_limit`、`suspend_d` 一律按交易日维度批量拉取（1 天 1 次请求覆盖全市场 ~5,000 股，10 年历史仅 ~2,430 次请求；支持断点续传与限流退避；之后每日盘后增量只需 ~5 次请求）。
3. **AKShare（免费补充、盘后快照校验与模拟盘实时行情源）**：
   - 补充 Tushare 2,000 积分受限接口的缺口（如行业分类，显式标记 `industry_pit_quality: current_snapshot_approx`）；
   - 作为 `daily_verify` 默认源提供 1 次全市场盘后批量快照请求，用于 Layer 2 收盘价/成交额轻对账；
   - 作为模拟盘实时价格与异常标的复核源。**能力边界**：AKShare **不提供权威的盘前涨跌停价或停牌状态**；在接入独立权威数据源前，盘前涨跌停/停牌校验必须处于降级/人工确认模式，不得将其当作交易所权威状态。
4. **数据集分工与兜底合并**：
   - `raw/{provider}/{dataset}/` 按来源严格隔离存档，互不覆盖。
   - 通过 `config/sources.yaml` 为每个数据集声明 `primary`、`fallback`、`daily_verify` 与 `missing_policy`：
     - 历史研究主库（Tushare）：`trade_cal`、`stock_basic(L/D/P 全量含退市)`、`namechange(重建历史 ST 区间)`、`daily`、`adj_factor`、`dividend`、`daily_basic`、`stk_limit`、`suspend_d`、`index_daily`、`index_weight`；
     - 免费补充与校验源（AKShare）：`trade_cal`/`daily`/`dividend`/`index_daily`/`industry_map` 的缺行兜底，盘后 `daily_verify` 快照对账与模拟盘实时行情；
     - `stk_limit` 与 `suspend` 以 Tushare 为主源、`fallback: []`（当前无权威备源），保留 `missing_policy: derive_in_backtest` / `infer_missing_bar`；同步被 skip 或显式失败的断点在 Layer 1 质检中以 warning 可见。
   - **同表兜底合并**：主源当日缺行或故障时，仅用备源填充缺失的 `(instrument_id, trade_date)` 行，每行保留 `source` 标记并写降级日志；**绝不静默覆盖主源已有记录**。
   - **复权因子禁混铁律**：同一只标的的 `adj_factor` 全历史必须来自单一数据源（默认 Tushare），严禁将 AKShare 的复权因子与 Tushare 拼接。

### 3.3 原价与本地 PIT 复权（`data/adjust.py`）

- 采集层**禁止**将供应商 `qfq`/`hfq` 价格作为主表入库。
- 信号与 Qlib 导出使用本地算出的 **PIT 后复权全收益序列**：在决策日 `T`，仅用 `trade_date <= T` 已公布的 `adj_factor` 计算 `P_tr(t) = P_raw(t) × adj_factor(t)`（乘数复权保证历史上 `P_tr` 不因未来分红改写，无前视泄漏）。
- 回测撮合与实盘记账全程使用 `P_raw` + `dividend` 表（记录股权登记日、除权除息日、派息到账日、每股现金股息 `cash_div`、送转比例 `bonus_ratio`）。
- 持有期开盘到开盘研究标签（`h >= 1` 个交易日）：
  $$y_{i,t,h} = \frac{P^{TR}_{i,t+1+h,\text{open}}}{P^{TR}_{i,t+1,\text{open}}} - 1$$
  每条标签显式附带 `entry_date`、`exit_date` 与 `label_available_time`（读取 `quality_log.parquet` 的 `available_at`：当日增量取实测质检通过时间 `observed`，历史补拉取保守盘后时间 `exit_date 16:30+08:00` 标 `estimated`）。持有期内退市或长期停牌按终值政策给出确定值或标记 `unavailable`，严禁填 0 或直接删除亏损样本。

### 3.4 三层实用数据质检（`data/quality.py`）

1. **Layer 1：每日全市场 DuckDB 硬质检（秒级，阻断发布）**
   - 价格序：`high >= max(open, close) >= min(open, close) >= low > 0`；
   - **反单位错乱校验**：有成交时，成交均价 `turnover_cny / volume_shares` 必须落在 `[low * 0.99, high * 1.01]`（立即抓出手/股、千元/元换算错误）；
   - 覆盖完整度：对照交易日历检查缺失交易日与当日股票数骤降（如较前 5 日均值跌超 5% 阻断）；
   - 除权自洽：除权日 `adj_factor[t] / adj_factor[t-1]` 与 `dividend` 分红送转理论乘数一致性校验。
2. **Layer 2：每日盘后轻量双源对账（默认 `daily_verify: [akshare]`）**
   - 收盘后按配置的 `daily_verify` 顺序尝试来源（默认 **AKShare 1 次全市场批量快照请求**），核对 Tushare 当日 `daily`：未复权 `close` 绝对容差 `<= 0.01 CNY`，`turnover_cny` 相对容差 `<= 0.1%`（或 `<= 1,000 CNY` 以兼容 Tushare 千元取整）。`SOURCE_UNSUPPORTED` / `SOURCE_DATA_NOT_READY` 等源级不可用可回退下一源，`DATA_QUALITY_BLOCKER` 绝不静默回退。异常行输出差异表并告警。
3. **Layer 3：按需精准复核**
   - 历史回填或发现异常跳变（如单日复权收益 `|r| > 25%` 且非新股/北交所）时，仅对异常标的调用备源复核；复权因子核对比较基期无关的**相邻日比值** `adj[t] / adj[t-1]`。

### 3.5 历史 PIT 股票池（`data/universe.py`）

清晰区分三类集合：
- **研究样本**：`T` 日已上市且未退市的全部股票（含未来会退市的股票，消除幸存者偏差）；
- **决策候选**：在 `T` 日按当时已知状态过滤——排除由 `namechange` 重建的当时 `ST`/`*ST`、上市不足 `N` 个交易日（如 250 日或可配置）、停牌（`suspend_d` 或当日无成交）、过去 20 日均成交额（ADV）低于阈值；
- **账户现有持仓**：即使已调出候选池（如突遇 ST 或停牌），仍保留在账户中估值并受规则管理退出。

### 3.6 Qlib 单向导出（`data/qlib_export.py`）

`qw data export-qlib --output <qlib_dir>` 将质检通过的本地 DuckDB 数据按 Qlib 目录结构导出（交易日历、历史股票池成分、后复权 OHLCV 与 `factor`、市值/换手等辅助字段），供独立 Qlib 环境直接 `qlib.init(provider_uri=<qlib_dir>)` 使用。

---

## 4. 模块 2：Qlib 上游桥接与统计防坑（`research/`）

### 4.1 标准化信号契约 `signals.parquet`

无论上游使用 Qlib（Alpha158 + LightGBM / 深度模型）还是自定义 Polars/scikit-learn 脚本，下游只认一张标准化信号表：

| 字段 | 类型 | 说明 |
|---|---|---|
| `decision_date` | `date` | 决策日 `T`（收盘后生成，用于 `T+1` 开盘调仓） |
| `instrument_id` | `str` | 稳定证券 ID（如 `XSHG:600000`） |
| `score` | `float64` | 截面排序分数（越大越看好），无 `NaN`/`inf` |
| `expected_return` | `float64 \| null` | 可选，经滚动历史校准的持有期小数预期收益（供 CVXPY 优化使用） |
| `model_version` | `str` | 模型与特征集版本标识 |
| `signal_id` | `str` | 本批信号唯一摘要 ID（便于实盘溯源） |

### 4.2 专门补齐 Qlib 研究侧的三个短板

1. **多日标签防泄漏切分校验（`splits.py`）**：
   - 验证训练/验证/滚动测试集严格按交易日整体切分；
   - 对持有期 `h` 天的标签，强制剔除 `exit_date > fit_cutoff` 或 `label_available_time > fit_cutoff` 的训练样本，并支持 `embargo_sessions` 隔离区；
   - 为原生 Qlib 提供已配好 Purge 边界的 `templates/qlib_alpha158_lgb.yaml` 与导出脚本。
2. **重叠标签稳健统计检验（`diagnostics.py`）**：
   - 计算逐日截面 Pearson IC / Spearman RankIC、ICIR、正值占比、5/10 分组单调性与衰减曲线；
   - 默认用 **Newey-West / HAC** 计算重叠持有期标签的稳健标准误与 t 值（同时支持非重叠抽样对照），避免普通 t 值虚高误判有效因子。
3. **个人资金规模与 5 元最低佣金敏感性扫描（`diagnostics.py`）**：
   - 快速扫描不同资金量（如 5 万 / 20 万 / 50 万 / 100 万 CNY）与持股数（10 / 20 / 30 / 50 只）组合下的实际有效费率、高价股不可买比例与换手消耗，在进入正式回测前先否决“名义有效但被 5 元最低佣金吃光”的假策略。

---

## 5. 模块 3：面向个人资金的组合构建（`portfolio/`）

### 5.1 规则化可交易 Top-K（首期默认主路径，`builder.py`）

针对个人 A 股资金，一个做好边界处理的规则化 Top-K 往往比复杂黑盒优化器更稳健、可解释：
1. **锁定不可交易持仓**：已持有且次日停牌的标的，数量保持不变（按前收占用组合资金，**禁止清零**）；已持有且受 T+1 限制不可卖的标的保留底仓。
2. **换手缓冲带（Dropout / Buffer）**：例如选前 20 只，已持仓只要仍在排名前 35 名内即继续持有，减少为了微小排名抖动支付双边 5 元最低佣金和印花税。
3. **单票与行业权重上限**：默认支持单票上限（如 `<= 10%`）与行业权重上限（如 `<= 25%`）；超出时按排名顺延递补。
4. **个人资金整手可买性过滤**：计算目标单票金额 `target_value` 与 1 手门槛（主板 `100 × price`、科创板 `200 × price`）。若 1 手价格超过 `max_single_weight × total_equity`（买 1 手即超风控上限），显式跳过并记录 `skipped_reason=lot_exceeds_max_weight` 后顺延替补。
5. **现金缓冲**：保留可配置现金缓冲（如 `2%`），吸收开盘价格漂移与费用。

### 5.2 可选轻量 CVXPY 优化（`optimizer.py`，默认关闭）

仅在 Top-K 基线已通过样本外检验、且信号已校准为小数 `expected_return` 时按需启用（安装 `[optimize]` extra）：
- 目标：$\max_w w^\top \alpha - \frac{\lambda}{2} w^\top \Sigma w - \gamma \|w - w_{prev}\|_1$（其中 $\Sigma$ 用 Ledoit-Wolf 收缩协方差或对角波动率）；
- 硬约束：纯多头、权重和 + 现金缓冲 = 1、单票/行业上限、换手上限、**停牌持仓股数精确锁定**；
- 不可行直接返回 `OPT_INFEASIBLE` 与冲突诊断，**绝不静默放松约束**。

### 5.3 持仓差额与先卖后买（`position_diff.py`）

输入 `TargetPortfolio` + 执行时点 `AccountSnapshot` + 参考价 → 输出有序委托意图：
1. **先生成全部卖单**（受 `sellable_shares` 约束；持仓零股允许一次性清仓，部分卖出按规则取整）；
2. **再按“可用现金 + 预计卖出净回款（扣费用）”生成买单**（按板块 `buy_min`/`buy_step` 向下取整，精确扣减含 5 元最低佣金的预计费用，确保现金绝不透支）；
3. 差额金额低于最小调仓阈值（如 `< 1,000 CNY` 且非清仓）时跳过微调，避免无意义交 5 元佣金。

---

## 6. 模块 4：A 股规则库、事件账本与原生日频回测（`backtest/`）

### 6.1 版本化 A 股市场规则库与成本模型（`rules.py`, `cost.py`）

规则按 **交易所 × 板块 × 是否 ST × 生效日期区间 `[effective_from, effective_to)`** 精确匹配（配置于 `config/cn_market_rules.yaml`），回测与实盘共享：

| 维度 | A 股生效规则要点 |
|---|---|
| 涨跌幅限制 | 沪深主板普通 `10%`；**沪深主板风险警示（ST）2026-07-06 前为 `5%`，自 2026-07-06 起调整为 `10%`**（依据上交所 2026-04-24 / 深交所深证上〔2026〕551 号修订公告）；创业板/科创板 `20%`；北交所 `30%`；新股上市前 5 个交易日无涨跌幅限制 |
| 整手规则 | 主板/创业板买最小 100 股、步长 100 股；**科创板买最小 200 股、超过 200 股按 1 股递增**；卖出最小 1 股且允许零股一次清仓 |
| T+1 | 当日买入记入 `today_bought` 不可卖，下一交易日盘前结转为 `sellable_shares` |
| 费用与取整 | 佣金双边可配 + **单笔最低 `5.00 CNY`**；印花税仅卖出（2023-08-28 前 `0.1%`，2023-08-28 起 `0.05%`）；过户费双边 `0.001%`；分项全精度计算后 `ROUND_HALF_UP` 至 `0.01 CNY` |
| 滑点与参与率 | 可配置固定 bps 滑点（如单边 `5 bps`）与最大成交量参与率（如 `<= 10%` 当日/历史 ADV） |

### 6.2 未复权事件溯源账本（`ledger.py`）

- 仅通过不可变事件更新状态：`FillEvent`、`CorporateActionEvent`（股息登记/除权/到账、送转股）、`DayEndRollEvent`、`CashTransferEvent`。
- 严格区分**股权登记日收盘持仓**（享有分红/送转）与**除权日开盘新买持仓**（不享有当次分红）；除权日立即增加送转股数并记入 `dividend_receivable`（按规则版本决定到账日转入可用现金；首期按税前口径入账，提供可配 `dividend_tax_rate` 默认 `0.0`），绝不因除权跳空产生虚假亏损。
- 每日收盘强断言会计恒等式：`NAV == cash + dividend_receivable + Σ(shares × raw_close)`，误差超过 `0.01 CNY` 立即报错中止。

### 6.3 无前视保守日 bar 撮合器与原生回测引擎（`matcher.py`, `engine.py`）

每日事件循环仅 4 步（~400–600 行纯 Python/NumPy，5,000 只股 × 10 年秒级完成）：
1. **盘前**：结转昨日 `today_bought → sellable_shares`；执行当日除权除息/送转与到账股息。
2. **开盘撮合**：取 `T-1` 盘后冻结的 `TargetPortfolio`，用 `position_diff` 计算先卖后买委托，按 `T` 日开盘规则逐笔撮合：
   - 停牌：买卖一律拒绝，原持仓股数冻结；
   - **一字板无前视拦截**：开盘价等于涨停价时买单直接拒绝（**严禁因为下午盘中开板 `low < high` 而事后按开盘价成交**）；开盘价等于跌停价时卖单直接拒绝；
   - 非一字板按 `open ± slippage` 成交，并受成交量参与率与真实可用现金/可卖量硬限制。
3. **记账**：将 `FillEvent` 写入 `ledger`。
4. **收盘估值**：按当日未复权 `close` 估值（停牌股沿用最后可得收盘价并标 `stale`），校验会计恒等式并记录当日净值。

### 6.4 三道可靠性校验（替代 Backtrader）

1. **5 场景黄金手工算例（精确到 `0.01 CNY`）**：
   - S1：T+1 当日卖出被拒、次日结转成功卖出；
   - S2：停牌持仓目标调 0 后仍保持原股数、复牌后才可卖出；
   - S3：一字涨停买单被拒（即使全天曾短暂开板）vs 正常低开触板成交对照；
   - S4：资金 `10,050 CNY` 买 `10.00` 元股票向下取整为 `1,000` 股 + 最低 `5.00 CNY` 佣金，余款 `45.00 CNY`；
   - S5：除权日派现 `0.50` + 10 送 2，旧仓持仓变 `1,200` 股、应收股息 `500 CNY`、净值无跳空亏损。
2. **防未来函数扰动测试**：随机篡改 `T` 日之后的全部行情与除权事件，断言截至 `T` 日的所有决策、成交与净值逐字节一致。
3. **与 Qlib 双轨差异瀑布归因（`report.py`）**：关闭摩擦项后与 Qlib `backtest_daily` 核对基础曲线一致；打开 A 股规则后，将净值差额显式拆解为：成交时点差、涨跌停/停牌未成交、T+1 限制、整手与高价股过滤、5 元最低佣金与税费滑点、真实分红到账延迟。

---

## 7. 模块 5：模拟盘与单券商半自动实盘（`live/`）

### 7.1 统一目标仓位文件跟随契约（`TargetFilePackage`）

承接 PR #35 收敛结论，**QMT 内置策略**与 **PTrade** 共用同一套不可变目标包契约，不在券商托管端放置任何 Alpha、因子或核心风控逻辑：

```yaml
package_id: "cn_mf_v1:20260706:1"     # 批次级幂等键：{strategy_id}:{decision_date}:{seq}
account_id: "acc_personal_01"
strategy_id: "cn_multifactor_v1"
strategy_version: "1.0.0"
signal_id: "sha256:..."
target_date: "2026-07-07"
valid_from: "2026-07-07T09:15:00+08:00"
valid_until: "2026-07-07T14:50:00+08:00"
execution_policy:
  order_type: limit
  sell_before_buy: true
  slice_count: 1                      # 个人日频默认 1 次，可选 2–3 次简单定时切片
  slice_interval_sec: 300
  price_drift_threshold_bps: 100.0
  price_drift_action: skip            # skip | proceed_as_is
positions:
  - {instrument_id: "XSHG:600000", target_weight: 0.05, ref_price: "10.2500"}
cash_buffer_weight: 0.02
content_sha256: "<canonical payload sha256>"
```

- **原子文件交换**：先写同目录隐藏临时文件 → `flush()` + `os.fsync()` → `os.replace()` 原子改名 → 再原子写同名 `.fin` 标志文件；读端仅在 `.fin` 就绪后读取。该 `.fin` 契约（`FinMarker` Schema、sha256、`verify_fin_and_read_bytes`、原子写出）由中性核心 `qw.core.atomic_package` 统一提供。
- **QMT 内置策略薄脚本**：零第三方依赖，仅用 QMT 内置 Python 标准库 + `passorder`、`get_trade_detail_data`、`run_time` 定时器（主线程定时扫描 `.fin`、拒绝重复/过期 `package_id`、先卖后买、定时导出全量 `account/orders/fills` 快照与心跳），**不安装、不依赖 `xtquant`**。
- **PTrade 薄脚本**：遵守平台库白名单，在 `before_trading_start` 校验并加载目标包，`handle_data` 先卖后买，`after_trading_end` 导出委托/成交/持仓快照。

### 7.2 个人实盘日常闭环（半自动守护模式）

```text
[T 日 15:40 盘后]  qw live prepare
  ├─ 拉取当日 Tushare 数据 → Layer1 硬质检 + Layer2 AKShare 快照对账
  ├─ 加载当日 signals.parquet → 结合当前真实持仓生成 TargetPortfolio 与预估调仓单
  └─ 推送调仓预览到微信/钉钉/飞书（含调出/调入明细、预计费用、跳过的高价/停牌股、任何警告）

[T+1 日 09:00–09:15 盘前]  qw live emit [--confirm]
  ├─ pretrade.py 校验：Kill Switch 未激活、数据新鲜且质检通过、目标未过期、仓位/单票限额合规
  ├─ SQLite 记录 package_id（已发过则幂等拒绝，防重单）
  └─ 原子写入 TargetFilePackage + .fin（初期默认 manual_confirm 人工确认，稳定后可切 auto_guarded）

[T+1 日 盘中 & 15:20 盘后]  qw live reconcile
  ├─ 读取券商端导出的全量 account/orders/fills 快照（不单靠异步回调流水）
  ├─ 按 exec_id 去重入本地 ledger，核对现金与每股持仓
  └─ 若差额超容差（> 0.05 CNY 或股数不符）或发现未知委托 → 告警并自动开启 Kill Switch
```

- **超时安全规则**：下发目标包后未收到端内回执，批次置 `UNKNOWN`，**严禁生成新 `package_id` 自动重发**；必须先查全量委托/成交快照确认柜台无此批次委托、落盘 `NOT_FOUND_CONFIRMED` 且人工授权后才允许重发。
- **模拟盘（`paper.py`）**：使用 **AKShare 实时价格快照**，配合 `backtest` 同一套规则/账本连续运行，每日输出 **回测 vs 模拟盘成交偏差日报**（价格偏离、未成交原因、费用差），作为进入小资金实盘前的准入证据。**降级与人工确认约束**：AKShare 不提供权威的盘前涨跌停价或停牌状态，因此在接入独立权威数据源前，模拟盘/盘前对涨跌停与停牌的判断必须显式标记为降级并进入人工确认流程，不得假装拥有 QMT 盘前/实时行情馈送。

---

## 8. 技术栈与实施阶段总览

### 8.1 精简技术栈

| 类别 | 选型 | 说明 |
|---|---|---|
| 语言与包管理 | Python `>=3.12` + `uv` + `hatchling` | 核心包不锁 3.12；上游 Qlib 如有需要放独立 `.venv-qlib`（3.12） |
| 核心依赖 | `pydantic>=2`、`pyyaml`、`numpy`、`pandas`、`pyarrow`、`duckdb`、`scipy`、`psutil` | 极简核心，秒级安装（`psutil` 用于跨平台峰值内存记录） |
| 可选 extras | `[sources]`(`tushare`,`akshare`)、`[research]`(`statsmodels`,`scikit-learn`,`lightgbm`)、`[optimize]`(`cvxpy`,`clarabel`,`osqp`)、`[dev]`(`pytest`,`ruff`,`mypy`) | 按需安装，离线测试零外网依赖 |
| 存储 | Parquet + DuckDB（行情/因子/信号）；SQLite WAL（实盘状态/账本/防重） | 单机零运维 |

### 8.2 四阶段落地顺序（详见 `docs/plans/`）

| 阶段 | 文档 | 核心交付 | 验收标准 |
|---|---|---|---|
| **Phase 1** | [`p1-data-and-qlib-bridge.md`](https://github.com/ljie-PI/QuantWorkspace/blob/987a4272674eca15dc2b22380f5172398688aef2/docs/plans/p1-data-and-qlib-bridge.md) | 工程初始化、`core/`、`data/`（Tushare 2,000 积分探针与按日拉取、AKShare 适配、Parquet/DuckDB、三层质检、PIT 股票池、本地复权、`export-qlib`） | 离线 Fixture 测试全绿；真实 2,000 积分探针跑通并成功导出 Qlib 目录 |
| **Phase 2** | [`p2-research-validation-and-portfolio.md`](plans/p2-research-validation-and-portfolio.md) | `research/`（`signals.parquet` 契约、Purged-CV、HAC、5 元最低佣金敏感性、Qlib 模板）+ `portfolio/`（可交易 Top-K、可选 CVXPY、`position_diff`） | 独立校验多日标签泄漏拦截、HAC 数值、20 万资金整手可买性与停牌锁仓 |
| **Phase 3** | [`p3-native-backtest-and-ledger.md`](plans/p3-native-backtest-and-ledger.md) | `backtest/`（版本化 A 股规则库、5 元最低佣金成本模型、未复权事件账本、无前视日 bar 撮合器、原生日频回测引擎、Qlib 双轨差异归因） | 5 场景黄金算例精确到 `0.01 CNY`、未来扰动零漂移、无摩擦曲线与 Qlib 对齐 |
| **Phase 4** | [`p4-paper-and-live-execution.md`](plans/p4-paper-and-live-execution.md) | `live/`（SQLite 防重与 Kill Switch、盘前风控、模拟盘偏差日报、统一 `TargetFilePackage`、QMT 内置 / PTrade 薄脚本与适配器、盘后对账与告警） | 脱敏录像演练（超时查单、重复/过期包拒单、重复成交去重、账实不平 Kill Switch）全通过；小资金实盘对账一致 |

---

## 附录：关键 A 股规则核验来源

- 沪深主板风险警示股票涨跌幅限制自 `2026-07-06` 起由 `5%` 调整为 `10%`：上交所 2026-04-24 公告（https://www.sse.com.cn/aboutus/mediacenter/hotandd/c/c_20260424_10816474.shtml）、深交所深证上〔2026〕551 号（https://szse.cn/www/lawrules/rule/stock/trade/t20260424_620190.html）。
- 证券交易印花税自 `2023-08-28` 起由卖出单边 `0.1%` 减半征收为 `0.05%`。
- 科创板限价申报单笔买入数量不低于 `200` 股，超过 `200` 股可按 `1` 股递增；具体费率与交易规则实现时按交易所最新公告核验并版本化配置。
