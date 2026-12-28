# Phase 2 实施方案：Qlib 上游桥接、统计防坑与个人资金组合构建

> 对应包：`src/quant/research/`、`src/quant/portfolio/`
> 配套架构：[`docs/quant-workspace.md`](../quant-workspace.md) §4–§5、[`docs/adr/0002-qlib-upstream-file-decoupling.md`](../adr/0002-qlib-upstream-file-decoupling.md)

---

## 0. 阶段目标、边界与出口门禁

### 0.1 目标
1. 定义并校验研究与下游之间的唯一契约 `signals.parquet`，让上游 Qlib（或任意自定义 Polars/LightGBM 脚本）与本系统完全文件解耦。
2. 提供可直接套用的**原生 Qlib 工作流模板**（Alpha158 + LightGBM，内置多日标签防泄漏切分参数 + 一键导出 `signals.parquet`）。
3. 补齐 Qlib 研究侧最容易误导实盘的三个统计工具：
   - **Purged + Embargo 滚动切分与标签成熟度校验**（杜绝多日标签边界泄漏）；
   - **Newey-West / HAC 稳健 IC/收益检验**（杜绝重叠标签普通 t 值虚高）；
   - **个人资金规模 × 5 元最低佣金 × 持股数敏感性扫描**（在回测前先否决“被最低佣金吃光”的假 Alpha）。
4. 实现面向个人资金的**规则化可交易 Top-K 组合构建器**（停牌锁仓、换手缓冲带、行业/单票上限、百股整手可买性过滤、现金缓冲），以及**可选轻量 CVXPY 优化器**与**先卖后买持仓差额计算器**（`position_diff.py`）。

### 0.2 明确不做（Non-goals）
- 不在 `src/quant/` 中导入 `pyqlib` 或重写因子表达式引擎；
- 不实现完整基本面 Barra 风险模型（用行业/市值中性化与行业上限覆盖核心风控）；
- 不实现因子指数、因子择时、多策略资金分配与内部净额。

### 0.3 出口门禁（全部满足才进入 Phase 3）
1. `uv run pytest tests/research tests/portfolio` 全绿（离线无网络、零 `pyqlib` 依赖）；
2. 标签泄漏拦截测试通过：持有期 `h=20` 日标签进入 `fit_cutoff` 前 20 个交易日内未成熟窗口时必报错；
3. HAC 与 RankIC 测试与独立手算/参考值一致；常量横截面标记 `NaN`/无定义不崩溃；
4. 个人资金组合测试通过：
   - `200,000 CNY` 资金 + 单票上限 `10%`（即 `20,000 CNY`）时，股价 `250.00 CNY`（1 手 `25,000 CNY`）的标的被显式跳过并记录 `lot_exceeds_max_weight`，顺延替补下一名；
   - 已持有且次日停牌的 `500` 股在目标组合中被精确锁定保留，不被清零；
   - `position_diff` 严格先卖后买，考虑 5 元最低佣金后可用现金绝不为负。

---

## 1. 文件清单与依赖

```text
config/
  portfolio_200k.yaml            # 个人 20 万资金默认 Top-K 组合构建参数示例
src/quant/
  research/
    __init__.py
    signals.py                   # signals.parquet 加载、Schema/覆盖/异常值校验
    splits.py                    # Purged + Embargo 滚动切分与 label_available_time 校验
    diagnostics.py               # RankIC/ICIR、HAC(Newey-West)、分组收益、资金与 5 元最低佣金敏感性
    cli.py                       # qw research validate
    templates/
      README.md                  # 如何在独立 .venv-qlib 中使用本系统导出的数据跑 Alpha158 + LightGBM
      qlib_alpha158_lgb.yaml     # 原生 Qlib workflow 配置模板（含 Purge 边界）
      export_qlib_signals.py     # 将 Qlib pred.pkl 转为标准 signals.parquet 的独立脚本
  portfolio/
    __init__.py
    builder.py                   # 规则化可交易 Top-K（缓冲带、停牌锁仓、行业/单票上限、百股可买性）
    optimizer.py                 # 可选轻量 CVXPY 凸优化（[optimize] extra，默认关闭）
    position_diff.py             # TargetPortfolio + AccountSnapshot → 先卖后买、整手与 5 元最低佣金差额
    cli.py                       # qw portfolio build
tests/
  research/
    test_signals_contract.py
    test_purged_splits.py
    test_diagnostics_hac.py
  portfolio/
    test_topk_builder.py
    test_position_diff.py
    test_cvxpy_optimizer.py      # 若未安装 cvxpy 自动 skip 或在 [optimize] 环境必跑
```

**依赖 extra**：`uv sync --extra dev --extra research`（引入 `statsmodels`、`scikit-learn`、`lightgbm`）；需要测试可选优化器时再加 `--extra optimize`。

---

## 2. `research/` 详细规格

### 2.1 `signals.parquet` 标准契约（`research/signals.py`）

| 列名 | 类型 | 校验规则 |
|---|---|---|
| `decision_date` | `date` | 必须是有效 A 股交易日（对照 `trade_cal`） |
| `instrument_id` | `str` | 符合 `{EXCHANGE}:{CODE}` 格式；`(decision_date, instrument_id)` 主键唯一 |
| `score` | `float64` | 有限数值，无 `NaN`/`inf`；单截面非全常量（否则告警并标 `degenerate_section`） |
| `expected_return` | `float64`（可选） | 若存在，必须为小数收益（范围校验如 `[-0.5, 1.0]`，防误把 z-score 当收益率） |
| `model_version` | `str` | 非空字符串 |
| `signal_id` | `str` | 批次标识或内容摘要 |

- 提供辅助函数 `export_signals_from_dataframe(df, path, model_version)`，确保上游 Qlib 脚本或自定义 Polars/LightGBM 脚本产出的信号文件自动通过契约校验并按 `(decision_date, instrument_id)` 排序落盘。

### 2.2 Purged + Embargo 切分校验（`research/splits.py`）

```python
class SplitSpec(BaseModel):
    train_start: date
    train_end: date               # 训练集标签退出日上限
    fit_cutoff: AwareDatetime     # 模型拟合截止时刻（所有训练标签必须已在此前通过质检成熟）
    valid_start: date
    valid_end: date
    holding_sessions: int         # 多日持有期 h >= 1
    embargo_sessions: int = 1     # train_end 与 valid_start 之间的隔离交易日数（>= 1）
```

- **硬校验规则（三条全部满足，无二选一歧义）**：对训练集中的每一条样本 `(decision_date, entry_date, exit_date, label_available_time)`，必须同时满足：
  1. `exit_date <= train_end`（严格禁止任何在训练截止日后才退出的标签进入拟合）；
  2. `label_available_time <= fit_cutoff`；
  3. 交易日历上 `train_end` 与 `valid_start` 之间至少间隔 `embargo_sessions` 个交易日（当 `embargo_sessions >= 1` 时自然保证 `exit_date < valid_start`）。
- 违反任一条直接抛 `QuantError(code="PIT_LABEL_NOT_MATURED")`，列出泄漏样本数与最晚泄漏 `exit_date`。
- 提供 `make_rolling_splits(calendar, start, end, train_sessions, test_sessions, holding_sessions, embargo_sessions)` 生成器，可直接把安全日期段写进 Qlib workflow YAML。

### 2.3 稳健统计诊断与最低佣金敏感性（`research/diagnostics.py`）

`validate_signals(signals, labels, universe, capital_grid=[50_000, 200_000, 500_000, 1_000_000], top_k_grid=[10, 20, 30, 50])` 输出 `SignalValidationReport`（JSON + Markdown）：
1. **覆盖与截面健康**：每期候选池覆盖率、缺失原因、常量截面计数。
2. **IC / RankIC 与 HAC 检验（精确统计口径）**：
   - 逐日横截面 Pearson IC 与 Spearman RankIC（并列按平均秩）；
   - 普通 `t_stat` 按样本标准差 `ddof=1` 计算（`mean / (std(ddof=1) / sqrt(T))`）；
   - **Newey-West HAC 稳健 `t_stat_hac` / 双侧 `p_value_hac`**：统一调用 `statsmodels.api.OLS(ic_series, ones).fit(cov_type="HAC", cov_kwds={"maxlags": maxlags, "use_correction": True})`（Bartlett 核、有限样本自由度校正），默认滞后阶数 `maxlags = max(holding_sessions - 1, int(4 * (T / 100) ** (2 / 9)))`，直接取 `fit().tvalues[0]` 与 `fit().pvalues[0]`；同时给出非重叠步长抽样对照。单测须验证：`maxlags=0` 时与经典样本 `ddof=1` t 检验精确一致（误差 `< 1e-10`），且固定种子 AR(1) 序列的 HAC 结果与 `statsmodels` 参考值一致。
3. **分组收益与衰减**：5/10 组等权收益与单调性（组 1 到组 N Spearman 相关），支持对比 1/5/10/20 日持有期衰减。
4. **个人资金 × 5 元最低佣金敏感性矩阵**：
   - 对每个 `(capital, top_k)` 组合估算单票平均调仓额 `trade_amt = capital / top_k`，计算**实际有效双边佣金率** `max(5.0, trade_amt * comm_rate) / trade_amt`、加上卖出印花税（`0.05%`）与过户费后的单次换手总摩擦，以及**1 手价格超过 `max_single_weight × capital` 的候选股占比**。
   - 若某组合有效费率超过毛超额的 50% 或高价股不可买比例 `> 20%`，报告中自动标红警示。

### 2.4 原生 Qlib 上游模板（`research/templates/`）

- `qlib_alpha158_lgb.yaml`：标准 Qlib Workflow 配置（`provider_uri` 指向 Phase 1 导出的目录，标签为开盘到开盘 `Ref($open, -(h+1)) / Ref($open, -1) - 1`，并明确写清避免 `Ref($close, 0)` 陷阱与按 `splits.py` 计算的安全 train/valid 日期）。
- `export_qlib_signals.py`：在独立 `.venv-qlib` 里运行，读取 Qlib Recorder 产出的 `pred.pkl`，转换代码（`SH600000 → XSHG:600000`）并写出符合 §2.1 契约的 `signals.parquet`。

---

## 3. `portfolio/` 详细规格

### 3.1 规则化可交易 Top-K（`portfolio/builder.py`）

```python
class TopKConfig(BaseModel):
    top_k: int = 20
    hold_buffer_rank: int = 35             # 已持仓只要排名 <= 35 保留，降低无效换手
    max_single_weight: float = 0.10        # 单票权重上限
    max_industry_weight: float = 0.25      # 单行业权重上限（无行业数据时跳过并记警告）
    cash_buffer_weight: float = 0.02       # 现金缓冲
    weighting: Literal["equal", "score_tilted"] = "equal"
    min_rebalance_notional_cny: float = 1000.0  # 非清仓微调低于此金额跳过，省 5 元佣金
```

**确定性构建步骤**（并列分数按 `instrument_id` 字典序升序）：
1. **锁定不可交易持仓**：检查 `current_holdings` 中在决策日已知停牌的标的 → 强制保留当前股数（按参考价计算其占用权重 `locked_weight`），不参与卖出。
2. **筛选可交易候选**：仅保留 `in_tradable == True` 且有有效 `score` 和参考价的标的；按 `score` 降序排名 `1..M`。
3. **个人资金 1 手可买性预筛**：对新买入候选，按板块规则（主板 `100` 股、科创板 `200` 股）计算 `min_lot_value = buy_min * ref_price`。若 `min_lot_value > max_single_weight * total_equity`，跳过并记录 `skipped(instrument_id, reason="lot_exceeds_max_weight")`。
4. **应用换手缓冲带与行业上限**：
   - 先保留当前持有、可交易、且 `rank <= hold_buffer_rank` 的旧仓（受行业上限约束）；
   - 再按排名依次补入新候选，直至达到 `top_k` 或无合格候选（受单行业累计权重 `<= max_industry_weight` 约束）。
5. **分配目标权重**：可用权重 `available_weight = max(0.0, 1.0 - cash_buffer_weight - locked_weight)` 按 `weighting` 分配给可调仓入选标的，并截断至 `max_single_weight`（截断余量按权重重分，仍超限时留作现金）。
6. 输出不可变 `TargetPortfolio`（含每个标的的 `target_weight`、`locked_shares`、`rank`、`reason` 以及全部 `skipped_candidates` 明细）。

### 3.2 先卖后买持仓差额（`portfolio/position_diff.py`）

> **无循环依赖约束**：跨模块共享交易模型（`TargetPortfolio`、`TargetPosition`、`AccountSnapshot`、`Position`、`OrderIntent`、`FeeBreakdown`、`RuleDecision`）与 `LotRuleProvider` / `CostCalculator` Protocol 统一定义于 `src/quant/core/`（在拆出 Phase 2 子卡前先行冻结）。`portfolio/` **只依赖 `core/`，绝不导入 `backtest/`**；Phase 3 的 `backtest/engine.py` 实现这些 Protocol 并注入 `build_position_diff(...)`。

输入：`TargetPortfolio`、`AccountSnapshot`（真实 `cash`、每股 `total_shares` 与 `sellable_shares`）、执行时点参考价 `prices`、以及注入的 `lot_rules: LotRuleProvider` 与 `cost_calc: CostCalculator`。

**核心逻辑**：
1. **生成卖单队列（优先）**：
   - 锁定持仓（停牌）不生成任何委托；
   - 目标清仓（不在 `TargetPortfolio` 中）→ `sell_qty = sellable_shares`（允许零股一次性清仓；若 `total_shares > sellable_shares` 说明部分受 T+1 限制，只卖 `sellable_shares` 并记录 `t1_locked_shares`）；
   - 目标减仓 → 差额金额 `>= min_rebalance_notional_cny` 才减仓，受 `sellable_shares` 限制；
   - 逐笔调用费用模型精确计算预计净回款 `est_sell_proceeds = gross - est_fee`。
2. **计算可买现金池**：`buy_cash_pool = account.cash + sum(est_sell_proceeds) - total_equity * cash_buffer_weight`（实盘模式下若保守不依赖未成交卖单回款，可配置 `allow_sell_proceeds_reuse=False` 分步执行）。
3. **生成买单队列（按目标缺口/分数顺序）**：
   - 对每个需增持标的，算理论买入股数并按板块规则（主板 `100`、科创板 `200+1`）**向下取整**；
   - 差额金额 `< min_rebalance_notional_cny` 且已持有则跳过；
   - 精确计算含 **5 元最低佣金 + 过户费** 的总支出 `qty * price + est_fee`；若超出剩余 `buy_cash_pool`，按步长向下递减股数直至不透支（不足最小 `buy_min` 股则跳过并记录 `insufficient_cash_for_min_lot`）。
4. 强断言：`sum(buy_notional + buy_fees) <= account.cash + sum(est_sell_proceeds)`。

### 3.3 可选轻量 CVXPY 优化器（`portfolio/optimizer.py`）

- 仅当配置 `builder_type: cvxpy` 且安装 `[optimize]` extra 时加载；
- 校验输入 `expected_return` 非空（仅有无量纲 `score` 时报错 `OPT_UNCALIBRATED_SCORE`，拒绝误用）；
- 约束矩阵：纯多头、权重和 + 现金缓冲 = 1、单票与行业上限、双边换手上限、**停牌持仓权重/股数等式锁定**；
- 求解失败或不可行直接返回 `OptimizeResult(status="infeasible", conflicts=...)`，绝不静默返回等权或上期权重。

---

## 4. 核心测试用例（`tests/research/` & `tests/portfolio/`）

| 测试文件 | 必测场景与断言 |
|---|---|
| `test_signals_contract.py` | 缺列 / `NaN` / 重复键 / 非交易日 / 常量截面均被准确检出；`expected_return=3.5`（疑似 z-score）触发量纲告警 |
| `test_purged_splits.py` | `h=20` 时，训练样本 `decision_date` 距 `valid_start` 仅 10 个交易日 → 必抛 `PIT_LABEL_NOT_MATURED`；经 `make_rolling_splits` 生成的切分全部通过校验 |
| `test_diagnostics_hac.py` | 完美同序截面 `RankIC == 1.0`、逆序 `-1.0`、常量截面 `NaN`；构造强正自相关重叠序列，验证 `t_stat_hac < t_stat_naive`；验证 `50,000 CNY / 50 股`（单票 1,000 元）下 5 元最低佣金有效费率精确等于 `0.5%`（50 bps）并标红告警 |
| `test_topk_builder.py` | 20 万资金 + 单票上限 10% 时，`250 CNY` 股票被跳过并顺延替补；停牌旧仓 `500` 股锁死不被卖出；缓冲带内旧仓不被无效换出；行业上限 `25%` 严格生效 |
| `test_position_diff.py` | 先卖后买顺序；零股清仓允许卖 `137` 股；T+1 当日买入不可卖；资金 `10,004 CNY` 买 `10.00` 元股票因含 `5.00` 元最低佣金总价 `10,005 > 10,004`，自动降为 `900` 股不透支；科创板 `200` 股起步 + `1` 股递增正确取整 |
| `test_cvxpy_optimizer.py` | 停牌持仓股数在最优解中严格不变；故意设置矛盾硬约束（单票上限 `0.05` × 仅 10 只标的且要求满仓）→ 返回 `OPT_INFEASIBLE` 不静默降级 |

---

## 5. 任务卡拆分（Phase 2）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T2.1** | 实现 `research/signals.py` 与 `research/splits.py`（契约校验 + Purged/Embargo 校验）+ 测试 | Phase 1 | 与 T2.3 并行 |
| **T2.2** | 实现 `research/diagnostics.py`（IC/RankIC、HAC、分组、资金×5 元最低佣金敏感性）、CLI 与 `research/templates/`（原生 Qlib 配置与导出脚本）+ 测试 | T2.1 | 与 T2.4 并行 |
| **T2.3** | 实现 `portfolio/builder.py`（规则化可交易 Top-K：停牌锁仓、缓冲带、行业/单票上限、个人资金整手可买性）+ 测试 | Phase 1 | 与 T2.1 并行 |
| **T2.4** | 实现 `portfolio/position_diff.py`（先卖后买、精确费用防透支、整手/科创板/零股清仓）与 `portfolio/optimizer.py`（可选 CVXPY）+ CLI + 测试 | T2.3 | 与 T2.2 并行 |
