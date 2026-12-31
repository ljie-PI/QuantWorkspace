# QuantWorkspace 个人 A 股量化数据、真实回测与实盘执行系统设计

> 范围：Phase 2–4 的系统设计及上游数据约束。
> 目标场景：个人 A 股股票、现金账户、纯多头、无杠杆、日频（周/月调仓为主）。
> 决策依据见[架构决策](adr/)，交付次序和验收见[实施方案](plans/README.md)。

---

## 1. 系统定位、边界与核心原则

### 1.1 我们解决什么问题（以及刻意不做什么）

Qlib 负责**因子表达式与模型训练**。本项目的后续阶段聚焦以下研究与交易问题：

1. **多日标签泄漏与统计虚高**：周/月调仓使用多日持有期标签时，若只按日期截断训练窗，边界样本会泄漏验证集行情；重叠标签下的普通 t 值也容易把噪声当有效因子。
2. **回测脱离个人账户真实摩擦**：回测必须计入 **100 股（科创板 200 股）整手可买性、5 元最低佣金、T+1 可卖量、一字涨跌停、停牌持仓锁死与未复权除权分红**。
3. **组合构建缺少硬约束**：优化失败不能静默放松约束；组合必须考虑停牌锁仓和高价股的整手交易门槛。
4. **研究到实盘断层**：从预测生成基于真实持仓与可用现金的调仓差额，落实盘前风控、防重、券商执行和盘后对账。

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
2. **原价与复权彻底分离**：因子和标签使用 PIT 后复权全收益价；回测撮合与实盘账本使用未复权原价和真实公司行动。
3. **回测与实盘核心代码同源**：回测引擎与实盘执行共享同一套 A 股规则库、成本模型、事件账本与持仓差额计算，不维护两套语义相近的记账逻辑。
4. **账本会计守恒**：任意交易日收盘恒满足 `NAV == 现金 + 应收分红 + Σ(真实股数 × 未复权收盘价)`，费用精确到 `0.01 CNY`（`ROUND_HALF_UP`），禁止复权涨幅与现金分红重复计入。
5. **安全失败与幂等**：数据质检失败、优化不可行、目标包过期或账实不平时显式阻断并告警，触发 Kill Switch；目标包按 `package_id` 防重、成交按 `exec_id` 去重，超时状态置 `UNKNOWN` 查清前绝不重发。

---

## 2. 总体架构与上游 Qlib 解耦

采用单仓库和扁平的 Python 模块。**核心包 `qw` 不依赖 `pyqlib` 或 `backtrader`**。

```mermaid
flowchart LR
    Data["已发布的 PIT 数据"]

    subgraph Core["QuantWorkspace 待实现模块"]
        Research["research/\nsignals 校验 · Purged-CV\nHAC 稳健统计 · 资金敏感性"]
        Portfolio["portfolio/\n个人资金可交易 Top-K\n可选 CVXPY · 先卖后买差额"]
        Backtest["backtest/\nA 股规则库 · 5元最低佣金\n未复权账本 · 原生日频回测"]
        Live["live/\nSQLite 防重 · 盘前风控\n模拟盘 · TargetFilePackage · 对账"]
    end

    subgraph Qlib["独立上游研究环境（可选独立 .venv-qlib）"]
        QE["原生 Qlib\nAlpha158/360 · LightGBM\n或其他 Polars/ML 脚本"]
    end

    subgraph Broker["单券商托管薄执行（二选一）"]
        QMT["QMT 内置策略\n(目标文件跟随)"]
        PT["PTrade 云端沙箱\n(目标文件跟随)"]
    end

    Data -- "已发布的 Qlib 快照" --> QE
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

### 待实现的目录

```text
src/qw/
├── research/                    # Qlib 上游桥接与统计校验
│   ├── signals.py               # signals.parquet 契约加载与校验
│   ├── splits.py                # Purged + Embargo 切分与标签成熟度校验
│   ├── diagnostics.py           # RankIC/ICIR、HAC(Newey-West)、分组收益、资金规模与最低佣金敏感性
│   └── templates/               # 原生 Qlib Alpha158 + LightGBM 工作流与导出脚本模板
├── portfolio/                   # 面向个人资金的组合构建
│   ├── builder.py               # 可交易 Top-K（过滤/缓冲带/停牌锁仓/行业与个股上限/百股可买性）
│   ├── optimizer.py             # 可选轻量 CVXPY 优化（[optimize] extra，默认不启用）
│   └── position_diff.py         # 目标权重 + 账户快照 → 先卖后买、整手与 5 元最低佣金感知差额
├── backtest/                    # A 股规则、账本与原生日频回测
│   ├── rules.py                 # 按生效区间版本化的 A 股市场规则库
│   ├── cost.py                  # 费用（5 元最低佣金/印花税/过户费）、滑点与参与率模型
│   ├── ledger.py                # 事件溯源账本（未复权现金/持仓/T+1 可卖量/除权分红送转）
│   ├── matcher.py               # 无前视保守日 bar 撮合器
│   ├── engine.py                # 原生 A 股日频回测引擎（~400–600 行）
│   └── report.py                # 绩效统计、费用拆解与 Qlib 无摩擦曲线双轨差异瀑布归因
└── live/                        # 模拟盘与单券商半自动实盘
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

## 3. 下游数据边界与只读复用

- **研究与组合**：区分历史在市样本、当日可交易候选和真实持仓。对退出日尚未经质检或无可靠终值的标签保留不可用标记，不填零、不静默丢弃。财报、行业近似及价格口径分别遵循 [ADR-0006](adr/0006-financial-pit-and-qlib-binary-bridge.md) 和 [ADR-0003](adr/0003-multi-source-data-and-adjustment-policy.md)。
- **回测与实盘**：证券即使调出候选池，也要按规则估值、锁仓或退出。`cash_div_per_share` 是每股税前现金股息，`bonus_ratio` 是每股送股与转增之和；[Phase 3 账本](plans/p3-native-backtest-and-ledger.md#23-未复权事件溯源账本ledgerpy)负责税率和入账时点。盘前质检与缺权威状态时的人工确认见 [Phase 4 规格](plans/p4-paper-and-live-execution.md)。
- **后续只读页面**：复用现有 Marimo 入口的查询及图形边界，生产模块不反向依赖 `viz`。Phase 2 展示已发布信号、RankIC/HAC、Top-K 暴露和佣金敏感性；Phase 3 展示运行产物中的净值、回撤、双轨归因及成交；Phase 4 展示已归档的模拟盘偏差和对账差异。页面不回补或改写输入，不触发下单。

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

- **原子文件交换**：目标包与券商快照都复用 [`qw.core.atomic_package`](../src/qw/core/atomic_package.py) 的 `.fin` 契约；两端校验及状态迁移见 [Phase 4 规格](plans/p4-paper-and-live-execution.md)。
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

## 附录：关键 A 股规则核验来源

- 沪深主板风险警示股票涨跌幅限制自 `2026-07-06` 起由 `5%` 调整为 `10%`：上交所 2026-04-24 公告（https://www.sse.com.cn/aboutus/mediacenter/hotandd/c/c_20260424_10816474.shtml）、深交所深证上〔2026〕551 号（https://szse.cn/www/lawrules/rule/stock/trade/t20260424_620190.html）。
- 证券交易印花税自 `2023-08-28` 起由卖出单边 `0.1%` 减半征收为 `0.05%`。
- 科创板限价申报单笔买入数量不低于 `200` 股，超过 `200` 股可按 `1` 股递增；具体费率与交易规则实现时按交易所最新公告核验并版本化配置。
