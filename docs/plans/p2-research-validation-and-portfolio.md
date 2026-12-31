# Phase 2 实施方案：Qlib 上游桥接、统计防坑与个人资金组合构建

> 对应包：`src/qw/research/`、`src/qw/portfolio/`
> 配套架构：[`docs/quant-workspace.md`](../quant-workspace.md) §4–§5、[ADR-0002](../adr.md#adr-0002)

---

## 0. 阶段目标、边界与出口门禁

### 0.1 目标
1. 定义并校验研究与下游之间的唯一契约 `signals.parquet`，提供可选的**横截面行业+市值中性化**与**时序 EMA 平滑**后处理，让上游 Qlib（或任意自定义 Polars/LightGBM 脚本）与本系统完全文件解耦。
2. 提供可直接套用的**原生 Qlib 工作流模板**（Alpha158 + LightGBM，内置多日标签防泄漏切分参数 + 一键导出 `signals.parquet`）。
3. 补齐 Qlib 研究侧最容易误导实盘的四个统计防坑工具：
   - **Purged + Embargo 滚动切分与标签成熟度校验**（杜绝多日标签边界泄漏）；
   - **Newey-West / HAC 稳健 IC/收益检验 + 可交易 IC 校验**（杜绝重叠标签普通 t 值虚高，以及次日开盘一字涨停不可买造成的纸面假 IC）；
   - **行业+市值中性化残差 IC 与 Top-K 风格/板块/换手率暴露诊断**（区分真选股 Alpha 与隐形微盘/行业/高换手/20% 板块押注）；
   - **个人资金规模 × 5 元最低佣金 × 持股数敏感性扫描**（在回测前先否决“被最低佣金吃光”的假 Alpha）。
4. 实现面向个人资金的**规则化可交易 Top-K 组合构建器**（停牌锁仓、换手缓冲带、行业/单票上限、可选最小流通市值门槛、百股整手可买性过滤、现金缓冲），以及**可选轻量 CVXPY 优化器**（含行业上限与可选市值暴露约束）与**先卖后买持仓差额计算器**（`position_diff.py`）。

### 0.2 明确不做（Non-goals）
- 不在 `src/qw/` 中导入 `pyqlib` 或重写因子表达式引擎；
- 不实现完整基本面 Barra 风险模型（用行业/市值中性化与行业上限覆盖核心风控）；
- 不实现因子指数、因子择时、多策略资金分配与内部净额。

### 0.3 出口门禁（全部满足才进入 Phase 3）
1. `uv run pytest tests/research tests/portfolio` 全绿（离线无网络、零 `pyqlib` 依赖）；
2. 标签泄漏拦截测试通过：持有期 `h=20` 日标签进入 `fit_cutoff` 前 20 个交易日内未成熟窗口时必报错；
3. HAC 与 RankIC 测试与独立手算/参考值一致；常量横截面标记 `NaN`/无定义不崩溃；
4. 信号后处理与风格/可达性诊断测试通过：
   - 构造纯行业偏置 + `log(circ_mv)` 线性组合信号，经横截面中性化后触发近零残差保护（全截面置精确 `0.0`、`zero_residual=True`，不因 `standardize=True` 放大浮点噪声），对应残差 RankIC 为 `NaN`（常量截面）并触发退化警示；对叠加独立噪声的合成信号中性化后，各行业残差均值为 0 且与 `log(circ_mv)` 相关系数 `< 1e-10`；`smooth_signals_ema` 扰动 `decision_date > T` 数据时 `<= T` 的输出逐字节不变；
   - `validate_signals` 并列输出原始/中性化残差/剔除次日开盘停牌与一字涨停后的可交易 RankIC 与 Top-K 市值分位、换手率分位、板块及行业集中度，纯风格信号或仅靠涨停不可买股撑起的信号触发对应警示；
5. 个人资金组合测试通过：
   - `200,000 CNY` 资金 + 单票上限 `10%`（即 `20,000 CNY`）时，股价 `250.00 CNY`（1 手 `25,000 CNY`）的标的被显式跳过并记录 `lot_exceeds_max_weight`，顺延替补下一名；
   - 已持有且次日停牌的 `500` 股在目标组合中被精确锁定保留、不被清零，且占用对应行业权重上限与 `top_k` 名额；
   - `position_diff` 严格先卖后买，非清仓部分减仓严格按整手规则取整，计入 5 元最低佣金及可选滑点预留后可用现金绝不为负。

---

## 1. 文件清单与依赖

```text
config/
  portfolio_200k.yaml            # 个人 20 万资金默认 Top-K 组合构建参数示例
src/qw/
  research/
    __init__.py
    signals.py                   # signals.parquet 加载、契约校验、可选横截面行业/市值中性化与时序 EMA 平滑
    splits.py                    # Purged + Embargo 滚动切分与 label_available_time 校验
    diagnostics.py               # RankIC/ICIR、HAC、可交易 IC、残差 IC 与风格/板块/换手暴露、分组收益、5 元最低佣金敏感性
    cli.py                       # qw research validate
    templates/
      README.md                  # 如何在独立 .venv-qlib 中跑 Alpha158 + LightGBM（含按需 Label 中性化指引）
      qlib_alpha158_lgb.yaml     # 原生 Qlib workflow 配置模板（含 Purge 边界）
      export_qlib_signals.py     # 将 Qlib pred.pkl 转为标准 signals.parquet 的独立脚本
  portfolio/
    __init__.py
    builder.py                   # 规则化可交易 Top-K（缓冲带、停牌锁仓、行业/单票上限、最小市值门槛、百股可买性）
    optimizer.py                 # 可选轻量 CVXPY 凸优化（含行业上限与可选市值暴露偏离约束，[optimize] extra，默认关闭）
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
- **可选信号横截面中性化（`neutralize_signals`）**：
  - 签名：`neutralize_signals(signals, universe, daily_basic, *, by_industry=True, by_log_mv=True, min_section_obs=10, min_residual_dof=2, rcond=1e-10, standardize=True) -> NeutralizeResult`（返回中性化后的 `signals` DataFrame 与审计摘要 `warnings`/`skipped_dates`/`exposure_before`/`exposure_after`/`zero_residual_dates`）；
  - **口径（严格 PIT、零前视）**：按每个 `decision_date` 横截面，关联当日 `universe` 的 `industry_l1`（与 `industry_pit_quality`）以及 `daily_basic` 的当日 `circ_mv_cny`（仅使用 `trade_date == decision_date`），对 `score` 做 OLS 回归 `score ~ intercept + industry_dummies(drop_first) + log(circ_mv_cny)` 取残差（可选按截面 z-score 标准化）；
  - **缺值、SVD 秩与自由度保护**：缺失 `industry_l1` 或 `circ_mv_cny <= 0` / 非有限的标的不得用 0 填补市值（从当日回归样本剔除并记入 `dropped_missing_exposure`）；以 SVD（相对奇异值阈值 `rcond=1e-10`）计算设计矩阵有效秩 `rank`，要求有效样本数 `>= min_section_obs`、满秩且残差自由度 `n_obs - rank >= min_residual_dof`（防止单一标的行业或哑变量共线导致秩亏）；任一不满足时显式报错 `SIGNAL_CONTRACT_INVALID` 或记录 `skipped_dates`，**绝不静默把原始 `score` 冒充中性化残差**；
  - **近零残差保护**：在 `standardize=True` 除以残差标准差之前，先检查 `‖residual‖ <= eps * ‖centered_y‖ * n_obs`；若命中近零残差（如纯风格合成信号），直接将当日残差置为精确 `0.0`、跳过标准化并在审计结果标记 `zero_residual=True`，防止把 `~1e-16` 浮点误差放大成随机 z-score 信号；
  - **近似行业透明提示**：若关联到的行业记录含 `industry_pit_quality == "current_snapshot_approx"`，必须在结果 `warnings` 中显式标记“行业中性化基于当前快照近似分类，存在历史行业变更近似误差”。
- **可选信号时序 EMA 平滑（`smooth_signals_ema`）**：
  - 签名：`smooth_signals_ema(signals, *, alpha: float = 0.5, reset_gap_sessions: int | None = None) -> pd.DataFrame`（`0 < alpha <= 1`，非法参数抛 `CFG_INVALID`）；
  - **口径（严格因果、零前视）**：按每个 `instrument_id` 按 `decision_date` 升序单向递推 `score_ema[t] = alpha * score[t] + (1 - alpha) * score_ema[t-1]`（首条记录 `score_ema[0] = score[0]`），修改任何 `decision_date > T` 的输入行不得改变 `<= T` 的输出；**缺日策略**：默认按该标的在 `signals` 中的实际观测步连续递推（中间停牌或短暂退池缺日不插值、不隐式衰减），若调用方传入 `reset_gap_sessions` 且相邻观测间隔交易日数超过阈值则重置 `score_ema[t] = score[t]`；仅作用于无量纲 `score`（不改写 `expected_return` 以防破坏收益率量纲），用于平抑日频量价信号抖动、降低个人账户无效换手与 5 元最低佣金摩擦。

### 2.2 Purged + Embargo 切分校验（`research/splits.py`）

```python
class SplitSpec(BaseModel):
    train_start: date
    train_end: date               # 训练集标签退出日上限
    fit_cutoff: AwareDatetime     # 模型拟合截止时刻（所有训练标签必须已在此前通过质检成熟）
    valid_start: date
    valid_end: date
    holding_sessions: int         # 多日持有期 h >= 1
    embargo_sessions: int = 1     # train_end 与 valid_start 之间不含端点的隔离交易日数（>= 1）
```

- **硬校验规则（全部满足，无二选一歧义）**：对训练集中的每一条样本 `(decision_date, entry_date, exit_date, status, label_available_time)`，必须同时满足：
  0. **缺失/未就绪与质量证据门禁**：禁止 `status == "unavailable"`、`exit_date is None/NaT` 或 `label_available_time is None/NaT` 进入训练集（杜绝 `NaT` 比较静默放行）；当校验入口绑定 `DataStore`（或传入质量证据）时，须核验样本依赖的 `entry_date`、`exit_date`、`terminal_date` 的 Layer 1 证据与当前规范写入代次 `data_generation` 及 `policy_fingerprint` 一致，防止规范行情改写未重检导致旧 `label_available_time` 放行新收益；
  1. `exit_date <= train_end`（严格禁止任何在训练截止日后才退出的标签进入拟合）；
  2. `label_available_time <= fit_cutoff`；
  3. 交易日历上 `train_end` 与 `valid_start` 之间**不含端点**的开市日数至少为 `embargo_sessions`（即 `cal_idx(valid_start) - cal_idx(train_end) - 1 >= embargo_sessions`；`embargo_sessions >= 1` 时自然保证 `exit_date < valid_start`）。
- 违反任一条直接抛 `QuantError(code="PIT_LABEL_NOT_MATURED")`，列出泄漏/无效样本数、原因分类与最晚泄漏 `exit_date`。
- 提供 `make_rolling_splits(calendar, start, end, train_sessions, test_sessions, holding_sessions, embargo_sessions)` 生成器，可直接把安全日期段写进 Qlib workflow YAML。

### 2.3 稳健统计诊断与最低佣金敏感性（`research/diagnostics.py`）

`validate_signals(signals, labels, universe, *, daily_basic=None, entry_bars=None, stk_limit=None, suspend=None, min_valid_per_date=5, capital_grid=[50_000, 200_000, 500_000, 1_000_000], top_k_grid=[10, 20, 30, 50])` 输出 `SignalValidationReport`（JSON + Markdown）：
1. **覆盖与截面健康**：每期候选池覆盖率、缺失原因、常量截面计数与有效配对数不足（`< min_valid_per_date`）跳过计数（报告保留完整日期索引并标明跳过原因）。
2. **IC / RankIC、HAC 检验与可交易 IC（精确统计口径）**：
   - 逐日横截面 Pearson IC 与 Spearman RankIC（并列按平均秩）；单日有效配对 `< min_valid_per_date`（默认 `5`）或任一侧为常量截面时，当日 IC 记为 `NaN` 且不参与均值与 HAC 拟合；
   - 普通 `t_stat` 按样本标准差 `ddof=1` 计算（`mean / (std(ddof=1) / sqrt(T))`）；
   - **Newey-West HAC 稳健 `t_stat_hac` / 双侧 `p_value_hac`**：统一调用 `statsmodels.api.OLS(ic_series, ones).fit(cov_type="HAC", cov_kwds={"maxlags": maxlags, "use_correction": True})`（Bartlett 核、有限样本自由度校正），默认滞后阶数 `maxlags = max(holding_sessions - 1, int(4 * (T / 100) ** (2 / 9)))`，直接取 `fit().tvalues[0]` 与 `fit().pvalues[0]`；同时给出非重叠步长抽样对照。单测须验证：`maxlags=0` 时与经典样本 `ddof=1` t 检验精确一致（误差 `< 1e-10`），且固定种子 AR(1) 序列的 HAC 结果与 `statsmodels` 参考值一致；
   - **可交易 IC（Tradable RankIC）**：当提供 `entry_bars`（含 `entry_date` 的未复权 `open`、`volume_shares`）与 `stk_limit`（含 `entry_date` 的未复权 `up_limit`）时（可选关联 `suspend` 表）：
     - 不可买判定包含：① `entry_date` 开盘停牌（复用 Phase 1 `qw.data._pit_helpers.is_open_suspended(suspend_type, suspend_timing)`，区分全天/早盘临停与仅午后临停）或无成交（`volume_shares <= 0` / 缺失 bar）；② **开盘一字涨停**：将 `open` 与 `up_limit` 统一以 `Decimal` `ROUND_HALF_UP` 量化至 `0.01` 元后精确比较 **`open >= up_limit`**（与 Phase 3 `matcher.py` 保持一致，**禁止使用 `- 0.01` 容差**以免错杀低于涨停价 1 分钱的正常开盘股）；
     - 先在过滤前的**原始 Top-K** 上统计不可买（停牌 / 开盘一字涨停）占比，再剔除不可买样本计算 `tradable_rank_ic` / `tradable_t_stat_hac`；若全样本 IC 显著但可交易 IC 大幅衰减，报告自动标红警示（未传数据时显式标 `not_evaluated`）。
3. **行业+市值中性化残差 IC 与 Top-K 风格/板块/换手率暴露诊断**：
   - 当提供 `daily_basic`（含 `circ_mv_cny`）及 `universe` 行业字段时，复用 `neutralize_signals` 对信号做横截面行业+市值中性化，并列报告**原始 RankIC / HAC t 值**与**中性化残差 RankIC / HAC t 值**及其保留比例（`residual_ic / raw_ic`）；若中性化后全截面落入近零残差（`zero_residual=True`），残差 RankIC 明确记为 `NaN`（常量截面无定义）并标红提示“纯风格信号无独立残差 Alpha”；
   - 统计各 `top_k` 组合的以下现成截面暴露（零多月滚动窗口负担；Rolling Beta 与滚动波动率留待 Phase 3 `backtest/report.py` 基于真实持仓净值计算）：
     - **流通市值截面分位均值**（相对当日可交易池，`0.0` 为最小微盘、`1.0` 为最大权重大盘）；
     - **换手率截面分位均值**（来自 `daily_basic.turnover_rate`，`0.0` 最低换手、`1.0` 最高换手）；
     - **板块权重占比**（`main` 10% 板块 vs `chinext`/`star` 20% 板块，来自 `universe.board`）；
     - **单行业最大权重占比均值/峰值**（来自 `universe.industry_l1`）；
   - 若残差 RankIC 退化为 `NaN` 或较原始 IC 断崖式衰减（例如原始显著而残差 `|t_stat_hac| < 1.5` 或符号反转）、或 Top-K 出现微盘扎堆（市值分位 `< 0.2`）、极端换手扎堆（换手率分位 `> 0.85` 或 `< 0.15`）、20% 板块过度集中或单行业占比超限，报告自动标红警示（同时透传 `industry_pit_quality == "current_snapshot_approx"` 告警）；缺失对应输入列时显式标 `not_evaluated` 而非静默跳过。
4. **分组收益与衰减**：5/10 组等权收益与单调性（组 1 到组 N Spearman 相关），支持对比 1/5/10/20 日持有期衰减。
5. **个人资金 × 5 元最低佣金敏感性矩阵**：
   - 对每个 `(capital, top_k)` 组合估算单票平均调仓额 `trade_amt = capital / top_k`，明确分列**单边与双边（往返）摩擦口径**：
     - **单边有效佣金率**：`one_way_comm_rate = max(5.0, trade_amt * comm_rate) / trade_amt`（例如 `50,000 / 50 = 1,000` 元时为 `5 / 1000 = 0.50% = 50 bps`）；
     - **双边（一买一卖）有效佣金率**：`round_trip_comm_rate = 2 * one_way_comm_rate`（同例为 `10 / 1000 = 1.00% = 100 bps`）；
     - **单次完整换手总摩擦**：`round_trip_comm_rate + stamp_duty_rate (0.05%) + 2 * transfer_fee_rate (0.002%)`，以及**1 手价格超过 `max_single_weight × capital` 的候选股占比**（静态估算独立于实盘订单费用）。
   - 若某组合单次完整换手总摩擦超过毛超额的 50% 或高价股不可买比例 `> 20%`，报告中自动标红警示。

### 2.4 原生 Qlib 上游模板（`research/templates/`）

- `qlib_alpha158_lgb.yaml`：标准 Qlib Workflow 配置（`provider_uri` 指向已导出的 Qlib 数据目录，标签为开盘到开盘 `Ref($open, -(h+1)) / Ref($open, -1) - 1`，并明确写清避免 `Ref($close, 0)` 陷阱与按 `splits.py` 计算的安全 train/valid 日期；注明该表达式无法单独表达 `adjust.py` 中的提前退市清算、长停牌终止与 QA 就绪状态，训练前须以 `adjust.py` 标签状态与 `splits.py` 校验训练样本并记录差集）。
- `export_qlib_signals.py`：在独立 `.venv-qlib` 里运行，读取 Qlib Recorder 产出的 `pred.pkl`，转换代码（`SH600000 → XSHG:600000`）并写出符合 §2.1 契约的 `signals.parquet`。
- `README.md`：说明上游训练流程与中性化分工——默认在下游用 `validate_signals` 与 `neutralize_signals` 做验证和信号去偏（不侵入 Qlib 二进制目录）；若诊断显示原始模型收益高度依赖小盘/行业 beta（残差 IC 塌陷），再按文档指引在独立 Qlib 脚本中读取本地 `industry_map.parquet` 与 `circ_mv` 对训练 Label 做行业+市值中性化重训。

---

## 3. `portfolio/` 详细规格

### 3.1 规则化可交易 Top-K（`portfolio/builder.py`）

```python
class TopKConfig(BaseModel):
    top_k: int = 20
    hold_buffer_rank: int = 35             # 已持仓只要排名 <= 35 保留，降低无效换手
    max_single_weight: float = 0.10        # 单票权重上限
    max_industry_weight: float = 0.25      # 单行业权重上限（无行业数据时跳过并记警告）
    unknown_industry_policy: Literal["bucket", "exempt"] = "bucket"  # 未知行业默认归入 "UNKNOWN" 桶受上限约束
    min_circ_mv_cny: float | None = None   # 可选最小流通市值门槛（元），防范极端微盘暴露
    cash_buffer_weight: float = 0.02       # 现金缓冲
    weighting: Literal["equal", "score_tilted"] = "equal"
    min_rebalance_notional_cny: float = 1000.0  # 非清仓微调低于此金额跳过，省 5 元佣金
```

**确定性构建步骤**（并列分数按 `instrument_id` 字典序升序，打乱输入行序输出完全一致）：
1. **锁定不可交易持仓**：检查 `current_holdings` 中在决策日已知停牌的标的 → 强制保留当前股数（按参考价计算其占用权重 `locked_weight`），不参与卖出；**停牌锁仓同时占用 `top_k` 名额（可调仓空位 `remaining_slots = max(0, top_k - len(locked_holdings))`）并预扣其所属行业的累计权重额度**。若某行业仅锁仓本身已 `>= max_industry_weight`，禁止该行业新增任何仓位并记录 `industry_locked_over_cap` 告警；若 `locked_weight + cash_buffer_weight > 1.0`，置 `available_weight = 0.0` 并输出告警。
2. **筛选可交易候选**：仅保留 `in_tradable == True` 且有有效 `score` 和参考价的标的；若配置了 `min_circ_mv_cny`，对新买入候选剔除 `circ_mv_cny < min_circ_mv_cny` 或缺失市值的标的并记录 `skipped(instrument_id, reason="below_min_circ_mv")`；按 `score` 降序排名 `1..M`。
3. **个人资金 1 手可买性预筛**：对新买入候选，统一通过 `core/` 注入的 `lot_rules: LotRuleProvider` 获取板块最小买入股数 `buy_min`（主板/创业板/北交所 `100` 股、科创板 `200` 股，禁止硬编码），计算 `min_lot_value = buy_min * ref_price`。若 `min_lot_value > max_single_weight * total_equity`，跳过并记录 `skipped(instrument_id, reason="lot_exceeds_max_weight")`。
4. **应用换手缓冲带与行业上限**：
   - 以步骤 1 锁仓占用的各行业权重为初始值（缺失 `industry_l1` 按 `unknown_industry_policy` 归入 `"UNKNOWN"` 桶或豁免并记告警）；
   - 先保留当前持有、可交易、且 `rank <= hold_buffer_rank` 的旧仓（受剩余 `remaining_slots` 与剩余单行业额度约束）；
   - 再按排名依次补入新候选，直至达到 `top_k`（含锁仓名额）或无合格候选（受单行业累计权重 `<= max_industry_weight` 约束）。
5. **分配目标权重与循环重验**：可用权重 `available_weight = max(0.0, 1.0 - cash_buffer_weight - locked_weight)` 按 `weighting` 分配给可调仓入选标的，并截断至 `max_single_weight` 与行业剩余额度；截断余量按权重重分配后，**每轮必须循环重验单票与行业上限**（防止余量重分把同行业其他标的推破 `max_industry_weight`），无法合规分配的余量留作现金。
6. 输出不可变 `TargetPortfolio`（含每个标的的 `target_weight`、`locked_shares`、`rank`、`reason`、`warnings` 以及全部 `skipped_candidates` 明细）。

### 3.2 先卖后买持仓差额（`portfolio/position_diff.py`）

> **无循环依赖约束**：跨模块共享交易模型（`TargetPortfolio`、`TargetPosition`、`AccountSnapshot`、`Position`、`OrderIntent`、`FeeBreakdown`、`RuleDecision`）与 `LotRuleProvider` / `CostCalculator` Protocol 统一定义于 `src/qw/core/`（在拆出 Phase 2 子卡前先行冻结）。`portfolio/` **只依赖 `core/`，绝不导入 `backtest/`**；Phase 3 的 `backtest/engine.py` 实现这些 Protocol 并注入 `build_position_diff(...)`。

输入：`TargetPortfolio`、`AccountSnapshot`（真实 `cash`、每股 `total_shares` 与 `sellable_shares`）、执行时点参考价 `prices`、可选预估滑点 `slippage_bps: float = 0.0`（买单按 `price * (1 + slippage)` 估算支出、卖单按 `price * (1 - slippage)` 估算净回款，避免进入 Phase 3 含滑点撮合或实盘开盘跳空时触发 `RULE_CASH_INSUFFICIENT`）、以及注入的 `lot_rules: LotRuleProvider` 与 `cost_calc: CostCalculator`。

**核心逻辑**：
1. **生成卖单队列（优先）**：
   - 锁定持仓（停牌）不生成任何委托；
   - 目标清仓（不在 `TargetPortfolio` 中）→ `sell_qty = sellable_shares`（允许零股一次性清仓；若 `total_shares > sellable_shares` 说明部分受 T+1 限制，只卖 `sellable_shares` 并记录 `t1_locked_shares`）；
   - **目标部分减仓（非清仓）** → 差额金额 `>= min_rebalance_notional_cny` 才减仓，受 `sellable_shares` 限制，且**必须通过 `lot_rules` 按各板块真实卖出申报规则取整**（沪深主板/创业板按 `100` 股整数倍向下取整、科创板最低 `200` 股起 `1` 股递增、北交所最低 `100` 股起 `1` 股递增；仅当卖出股数等于 `sellable_shares` 构成全部清仓，或主板/创业板一次性卖完零股尾数 `sellable_shares % 100` 时允许零股）；取整后为 `0` 或金额低于 `min_rebalance_notional_cny` 则跳过，杜绝向交易所发送非法零股部分卖出单；
   - 逐笔按保守卖价（含可选 `slippage_bps`）调用费用模型精确计算预计净回款 `est_sell_proceeds = gross - est_fee`。
2. **计算可买现金池**：`buy_cash_pool = account.cash + sum(est_sell_proceeds) - total_equity * cash_buffer_weight`（实盘模式下或引擎先卖后买两阶段执行时，可配置 `allow_sell_proceeds_reuse=False` 仅使用账本已结算可用现金）。
3. **生成买单队列（按目标缺口降序、`instrument_id` 字典序破平）**：
   - 对每个需增持标的，按保守买价（含可选 `slippage_bps`）算理论买入股数，统一通过 `lot_rules` 按板块规则（主板/创业板 `100/100`、科创板 `200+1`、北交所 `100+1`）**向下取整**；
   - 差额金额 `< min_rebalance_notional_cny` 且已持有则跳过；
   - 精确计算含 **5 元最低佣金 + 过户费** 的总支出 `qty * est_buy_price + est_fee`；若超出剩余 `buy_cash_pool`，按板块买入步长向下递减股数直至不透支（不足最小 `buy_min` 股则跳过并记录 `insufficient_cash_for_min_lot`）。
4. 强断言：`sum(buy_notional_with_slippage + buy_fees) <= account.cash + sum(est_sell_proceeds)`。

### 3.3 可选轻量 CVXPY 优化器（`portfolio/optimizer.py`）

- 仅当配置 `builder_type: cvxpy` 且安装 `[optimize]` extra 时加载；
- 校验输入 `expected_return` 非空（仅有无量纲 `score` 时报错 `OPT_UNCALIBRATED_SCORE`，拒绝误用）；
- **求解前可行性快速早退**：校验锁仓权重和单票/行业上限总容量是否可能满足目标仓位（如锁仓行业已超限、或可调仓容量 `< 1 - cash_buffer_weight - locked_weight`），明显不可行时直接返回 `OPT_INFEASIBLE` 与冲突明细；
- 约束矩阵：纯多头、权重和 + 现金缓冲 = 1、单票与行业上限（扣除停牌锁仓占比）、双边换手上限、**可选流通市值暴露偏离约束**（组合加权标准化 `log(circ_mv_cny)` 相对参考基准或可交易池均值的上下界 `max_size_dev`；启用该约束但缺失有效 `circ_mv_cny` 时显式报错，不静默跳过）、**停牌持仓权重/股数等式锁定**；
- **求解后二次断言**：验证返回权重全为有限数值且满足全部硬约束容差（经 `position_diff` 离散取整后亦不得突破现金与单票/行业上限）；求解失败或不可行直接返回 `OptimizeResult(status="infeasible", conflicts=...)`，绝不静默返回等权或上期权重。

---

## 4. 核心测试用例（`tests/research/` & `tests/portfolio/`）

| 测试文件 | 必测场景与断言 |
|---|---|
| `test_signals_contract.py` | 缺列 / `NaN` / 重复键 / 非交易日 / 常量截面均被准确检出；`expected_return=3.5`（疑似 z-score）触发量纲告警；`neutralize_signals` 对纯“行业均值 + `log(circ_mv)`”合成信号命中近零残差保护（全截面精确 `0.0`、`zero_residual=True`，不因 `standardize=True` 放大机器噪声），对含独立噪声合成信号回归后残差行业均值为 0 且与 `log(circ_mv)` 相关性 `< 1e-10`，SVD 秩亏/自由度不足（`< min_residual_dof`）不静默返回原值，`current_snapshot_approx` 产出显式警告；`smooth_signals_ema` 手算递推精确匹配、缺日观测步递推与 `reset_gap_sessions` 行为一致，且篡改 `decision_date > T` 时 `<= T` 零漂移 |
| `test_purged_splits.py` | `h=20` 时，训练样本 `decision_date` 距 `valid_start` 仅 10 个交易日、`embargo_sessions` 差 1 天（off-by-one）、存在 `status=="unavailable"` / `NaT` 标签、或底层行情改写未重检导致 `data_generation` 过期 → 均必抛 `PIT_LABEL_NOT_MATURED`；经 `make_rolling_splits` 生成的切分全部通过校验 |
| `test_diagnostics_hac.py` | 完美同序截面 `RankIC == 1.0`、逆序 `-1.0`、常量截面与有效配对 `< 5` 截面为 `NaN`；构造强正自相关重叠序列，验证 `t_stat_hac < t_stat_naive`；构造高分股次日开盘一字涨停（及早盘 `09:30-10:00` 临停）场景，验证全样本 RankIC 虚高而可交易 RankIC 显著回落并触发警示，且低于涨停价 `0.01` 元（如 `10.99` vs `11.00`）与仅午后临停股**不被**误判为不可买；纯风格偏置信号验证残差全零且残差 RankIC 为 `NaN` 并标红，含噪偏置信号验证残差 IC 显著衰减且风格/板块暴露精确输出；验证 `50,000 CNY / 50 股`（单票 `1,000` 元）下 5 元最低佣金**单边**有效佣金率精确等于 `0.5%`（50 bps）、**双边**有效佣金率精确等于 `1.0%`（100 bps）并标红告警 |
| `test_topk_builder.py` | 20 万资金 + 单票上限 10% 时，`250 CNY` 股票经注入 `LotRuleProvider` 被跳过并顺延替补；配置 `min_circ_mv_cny` 时微盘候选被跳过并记录 `below_min_circ_mv`；停牌旧仓 `500` 股锁死不被卖出，同时占用 `top_k` 名额与对应行业额度（已有 `20%` 锁仓的行业最多再买 `5%`；锁仓已超限时禁止该行业新增）；截断余量重分配不二次击穿行业上限；缓冲带内旧仓不被无效换出；打乱输入行序输出完全一致 |
| `test_position_diff.py` | 先卖后买顺序；零股清仓允许卖 `137` 股；**非清仓部分减仓严格按 `100` 股整手向下取整**（不产生零股部分卖出单）；T+1 当日买入不可卖；资金 `10,004 CNY` 买 `10.00` 元股票因含 `5.00` 元最低佣金总价 `10,005 > 10,004`，自动降为 `900` 股不透支；传入 `slippage_bps` 后买单预留滑点缓冲不透支；科创板 `200+1`、北交所 `100+1` 经 `LotRuleProvider` 正确取整 |
| `test_cvxpy_optimizer.py` | 停牌持仓股数在最优解中严格不变且计入行业上限；启用 `max_size_dev` 时最优组合加权 `log(circ_mv)` 严格落在目标带内；求解后硬约束二次断言通过；故意设置矛盾硬约束（单票上限 `0.05` × 仅 10 只标的且要求满仓）→ 早退返回 `OPT_INFEASIBLE` 不静默降级 |

---

## 5. 任务卡拆分（Phase 2）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T2.1** | 实现 `research/signals.py`（契约校验 + 可选横截面行业/市值中性化 + 时序 EMA 平滑）与 `research/splits.py`（Purged/Embargo 校验）+ 测试 | 上游数据验收 | 与 T2.3 并行 |
| **T2.2** | 实现 `research/diagnostics.py`（IC/RankIC、HAC、剔除一字涨停/停牌的可交易 IC、行业/市值中性化残差 IC 与 Top-K 市值/换手率/板块/行业暴露诊断、分组、资金×5 元最低佣金敏感性）、CLI 与 `research/templates/`（原生 Qlib 配置、导出脚本与按需 Label 中性化指引）+ 测试 | T2.1 | 与 T2.4 并行 |
| **T2.3** | 实现 `portfolio/builder.py`（规则化可交易 Top-K：停牌锁仓、缓冲带、行业/单票上限、可选最小流通市值门槛、个人资金整手可买性）+ 测试 | 上游数据验收 | 与 T2.1 并行 |
| **T2.4** | 实现 `portfolio/position_diff.py`（先卖后买、精确费用防透支、整手/科创板/零股清仓）与 `portfolio/optimizer.py`（可选 CVXPY，含行业上限与可选市值暴露约束）+ CLI + 测试 | T2.3 | 与 T2.2 并行 |
