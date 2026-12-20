# P1 实施方案：因子研究、统计否决与组合初筛（M05–M08）

> 对应架构：`docs/quant-workspace.md` §1.3、§2.1、§3.3、§3.4、§5、§15.3（P1）、§16
> 前置条件：P0 已通过（M00 harness、M02 `DataPortalView`、M03 `UniverseSnapshot`、M04 `ReturnSpec`/`LabelPanel` 可用）。

## 0. 阶段目标、范围与出口门禁

### 0.1 目标
交付从价格窗口到截面因子（M05）、统计评价与无效因子否决（M06）、可解释因子合成（M07）、向量化 Top-K 组合构建与基准比较（M08）的完整研究闭环。回答首个研究问题：*在相同历史股票池、调仓日历、资金规模和成本假设下，量价因子组合能否比等权基准和单因子基线提供更稳定的样本外净超额收益？*

### 0.2 明确不做（Non-goals）
- 不训练机器学习预测模型（M12）、不估计协方差/Barra（M13–M14）、不求解约束优化（M15）。
- 不做逐笔撮合与 A 股 T+1/涨跌停/整手事件回放（M09–M11）。
- **筛选结果不作为投产依据**：M08 所有产物强制写入 `research_only=True` 与 `approval_status="not_for_trading"`；只有经过 M11 正式回测复验的目标组合才可成为模拟盘候选。
- **不用静态全段 OOS 筛选因子后再评价同一 OOS 组合**：因子入池与参数选择只允许在训练/验证期或滚动 Walk-forward 的历史窗口内完成。

### 0.3 阶段出口门禁
1. `factor`、`evaluate`、`blend`、`screen` 四模块在断网、无令牌、空目录下 `verify` 与 `test` 退出码均为 `0`。
2. 固定合成样本上的 RankIC（同序 `1`、逆序 `-1`、常量截面无定义）、双因子等权合成（`0.8` 与 `0.2` → `0.5`）、复制因子冗余识别、前两名等权各 `50%`、开盘隔夜/日内分段核算均可由独立脚本复算一致。
3. 至少演示一个“训练/验证集看似有效、但滚动样本外 HAC 置信区间跨 0 或扣费后净超额为负”的因子被 M06 自动否决（`verdict="rejected"`），且无法进入 M07 默认合成池。
4. M08 输出与同池等权、三个单因子基线及指定宽基的对照报告；Tier 3 E2E 显式使用小池参数（`top_k=5, min_candidates=5`），断言真实发生建仓、换仓与费用，参数扰动场景可复现。

## 1. 目录落位与依赖

| 包 / 目录 | 新增文件 | 职责 |
|---|---|---|
| `src/quant/domain/` | `factor.py`, `research.py`, `alpha.py`, `portfolio.py`, `lifecycle.py`, `split.py` | `FactorDefinition`、`FactorSnapshot`、`ResearchReport`、`AlphaScore`、`TargetPortfolio`、`SplitPlan`（唯一定义处）、统一生命周期枚举 |
| `src/quant/ports/` | `factor_backend.py`, `statistics.py` | `FactorBackend`（Qlib/Native 适配接口）、`ICalculator` 协议 |
| `src/quant/adapters/qlib/` | `provider.py`, `expressions.py`, `alpha158.py`, `processors.py`, `ic.py`, `research_backtest.py` | 所有 `qlib.*` 调用集中于此；实现 `DataPortalView → Qlib 只读缓存 → 原生求值器` |
| `src/quant/factors/` | `api.py`, `contracts.py`, `_dag.py`, `_pipeline.py`, `_transforms.py`, `_native_eval.py`, `_cache.py` | M05 因子清单校验、DAG、处理链、内置基线 pandas 独立核算器、缓存 |
| `src/quant/research/` | `api.py`, `contracts.py`, `_ic.py`, `_hac.py`, `_quantiles.py`, `_split.py`, `_walkforward.py`, `_multiple_testing.py`, `_veto.py`, `_blend.py`, `_redundancy.py`, `_screen.py`, `_segmented_nav.py` | M06–M08 私有实现 |
| `examples/` | `factor/`, `evaluate/`, `blend/`, `screen/` | 模块独立输入、配置、Fixture、期望值（均含参数扰动场景） |
| `tests/` | `modules/{factor,evaluate,blend,screen}/`, `contracts/{test_p1_chain.py,adapters/test_qlib_backend.py}`, `e2e/test_p1_research_baseline.py` | 单元/契约/PIT/Qlib 适配器契约/回归测试 |

**依赖 extra**：`uv sync --extra dev --extra qlib`（引入 `pyqlib`、`scikit-learn`、`statsmodels`、`scipy`）。注意 M07 的最小实现只依赖 `pandas`/`numpy`/`scikit-learn`，Qlib 仅用于 M05 表达式引擎与 M06 `calc_ic` 交叉核对，不作为 M07/M08 必需依赖。

---

## 2. M05 `factor`：从行情生成截面因子

### 2.1 契约（`factors/contracts.py` 与 `domain/factor.py`）

```yaml
# examples/factor/fixtures/momentum_12_1.yaml
factor:
  name: momentum_12_1
  version: 1.0.0
  role: alpha                       # alpha | risk
  hypothesis: 过去中期表现与未来截面收益正相关
  frequency: 1d
  universe: cn_equity_history_v1
  inputs: [market_bar.close, adjust_factor, trading_calendar]
  price_policy: total_return_as_of_v1
  backend: qlib
  expression: "Ref($close, 21) / Ref($close, 252) - 1"
  lookback_sessions: 253
  direction: positive               # positive | negative
  depends_on: []                    # 因子间依赖（DAG 无环校验）
  transforms:
    - {type: missing, policy: exclude_with_reason}
    - {type: winsorize, method: mad, n: 5}
    - {type: neutralize, exposures: []}     # 可选 ["industry_sw_l1", "log_float_mcap"]
    - {type: standardize, method: cross_sectional_rank}
```

```python
class FactorSnapshot(BaseModel):
    envelope: ArtifactEnvelope
    factor_id: str                    # f"{name}@{version}"
    role: Literal["alpha", "risk"]
    direction: Literal["positive", "negative"]
    definition_digest: str
    price_policy: str
    transform_pipeline_digest: str
    # 长表列：decision_time, instrument_id, factor_id, raw_value, value,
    #         sample_count, exclusion_reason, available_time
```

### 2.2 实现步骤（`factors/_pipeline.py`）
1. **清单校验与拓扑排序**：解析全部 `FactorDefinition`，检查 `depends_on` 无环（有环报 `FACTOR_DAG_CYCLE`，退出码 `2`）；检查 `inputs` 在 `DataPortalView` 可用范围内，缺失报 `FACTOR_INPUT_MISSING`。
2. **受限视图切片**：`DataPortal.view(snapshot_id, decision_time, visibility_policy)` 按决策截面逐日切片。Qlib 缓存键必须包含 `(snapshot_id, visibility_policy_digest, universe_id, price_policy, calendar_digest, qlib_version, handler_config_digest)`；缓存目录为可再生目录（仓库 `.quant_meta/cache/qlib/`），禁止把今天的最终修订值一次性铺到历史截面。**成本上界**：物化范围仅限当前股票池标的与所需暖启动窗口（`min_required_start = first_decision_date - max_lookback_sessions`），单快照单因子集只物化一次；T1.2 必须记录 5,000 标的 × 253 日窗口的物化耗时与磁盘占用，超过可用磁盘 50% 时拒绝启动并报 `CFG_CAPABILITY_MISSING`。
3. **Qlib 原生求值与 Native 交叉核对**：`adapters/qlib/expressions.py` 将 `$close` 绑定到已按 `price_policy` 处理的总回报价格视图，直接调用 `qlib.data.Expression` / `D.features` 求值；`Alpha158`/`Alpha360` 通过原生 loader 批量登记所选特征并冻结参数。内置 4 个量价基线另由 `factors/_native_eval.py` 用 pandas 独立求值并逐项对照（容差 `1e-10`），用于发现框架语义差异；`native` 不扩展为通用表达式引擎。
   > **Qlib `Ref` 陷阱（已核对 v0.9.7 源码）**：`Ref(feature, 0)` 在 Qlib 中返回 `series.iloc[0]`（载入窗口首日），**不是当日值**！当日值必须直接写 `$close`，回溯写 `Ref($close, N)`（`N >= 1`）。`verify` 必须包含 `Ref($close, 0)` 反例检测。
4. **处理链（严格按 YAML 声明顺序执行）**：
   - `missing`：`exclude_with_reason` 保留 `raw_value=None` 与原因码（如 `INSUFFICIENT_LOOKBACK`、`SUSPENDED_WINDOW`、`ZERO_DENOMINATOR`）；若选择 `fill_cross_sectional_median` 必须记录填充标记。
   - `winsorize(mad, n=5)`：逐截面计算中位数 $m$ 与 $\text{MAD}=\text{median}(|x-m|)$，缩尾边界 $[m - n\cdot 1.4826\cdot\text{MAD},\; m + n\cdot 1.4826\cdot\text{MAD}]$；截面有效数 `< 10` 或 `MAD == 0` 时跳过缩尾并记警告。
   - `neutralize`：以当期 PIT 行业哑变量（来自 `get_industry_membership`）与 `log(float_mcap)` 为自变量做横截面 OLS 取残差，保存调整前后暴露；风险中性化与组合约束分开记录。
   - `standardize` 与方向统一：`cross_sectional_rank` 先输出 $[0,1]$ 分位秩（平均秩处理并列），再按方向映射：`positive → rank`，`negative → 1 - rank`（**禁止对 `[0,1]` 秩直接乘 `-1`**，否则与正向因子中心不一致，缺失重归一时会系统性扭曲得分）；`zscore` 则 `positive → z`，`negative → -z`（均值为 0）。统一后所有因子中心一致、值越大预期收益越高。
5. **缓存与增量核对**：历史修订只重算受影响时间窗口，并与完整重算结果对照（容差 `1e-12`）。

### 2.3 内置基线因子与 Fixture（`examples/factor/`）
首批实现 4 个量价因子 + Alpha158 可选导入：
- `reversal_20`：`$close / Ref($close, 20) - 1`，`direction: negative`；
- `momentum_12_1`：`Ref($close, 21) / Ref($close, 252) - 1`，`direction: positive`，`lookback_sessions: 253`；
- `low_vol_20`：`Std($close / Ref($close, 1) - 1, 20)`，在总回报序列上计算，`direction: negative`；
- `liquidity_turnover_20`：`Mean($amount, 20)`（或换手率，按输入声明），`direction: negative`。

**验收用例**：
- **短窗口独立核算**：合成标的 `XSHG:600001` 最近两日总回报收盘从 `10.00` 变为 `11.00`，短周期动量 `$close / Ref($close, 1) - 1 = 0.10`；用纯 pandas 独立核算 20 日反转与 20 日低波动，与 Qlib 输出逐项对照（容差 `1e-10`），并核对首个有效日期（暖启动长度）。
- **同中心缺失重归一**：3 因子（2 负向、1 正向）均处于截面中位数 `rank=0.5` 时，标准化后均为 `0.5`；无论缺失正向还是负向因子，该标的等权合成分数均保持 `0.5`。
- **未来数据不变性**：修改 `decision_time` 之后的价格与复权因子，该决策时点的 `raw_value`、`value`、`available_time` 完全不变；直接请求未来截面数据报 `PIT_FUTURE_DATA_ACCESS`。
- **边界**：上市不足暖启动窗口 → `INSUFFICIENT_LOOKBACK`；分母为 0 → `ZERO_DENOMINATOR`；全截面常量 → 标准化输出全为 `0.5`（rank）并记 `CONSTANT_CROSS_SECTION` 警告。

---

## 3. M06 `evaluate`：因子评价、统计纪律与否决

### 3.1 接口与契约（`SplitPlan` 在 `domain/split.py`，其余在 `domain/research.py` / `research/contracts.py`）

```python
class SplitPlan(BaseModel):
    train_start: date
    train_end: date                   # 训练段决策日终点
    valid_start: date                 # 验证段决策日起点（与训练段之间留 embargo_sessions）
    valid_end: date                   # 验证段决策日终点；同时作为选择阶段的 fit_cutoff
    oos_start: date                   # 滚动样本外段起点（与验证段之间留 embargo_sessions）
    oos_end: date
    holdout_start: date
    holdout_end: date
    holdout_dataset_id: str           # 封存样本身份（同一族同一封存区间固定不变）
    embargo_sessions: int             # >= holding_sessions；前段训练标签最晚 exit_time 到后段起点之间的交易日间隔
    rolling_refit_sessions: int = 20

class MultipleTestingSpec(BaseModel):
    family_id: str                    # 预先登记的研究问题族
    method: Literal["holm", "bonferroni", "bh"] = "bh"
    alpha: float = 0.05
    registered_trials: int            # 含失败变体的总尝试次数

class VetoPolicy(BaseModel):
    min_oos_rank_ic: float = 0.02
    require_hac_ci_excludes_zero: bool = True
    max_adjusted_pvalue: float = 0.05
    min_yearly_positive_ratio: float = 0.6
    require_positive_net_excess: bool = True
    max_turnover_1side: float = 0.80  # 单次调仓单边换手上限（超过需复核容量）

class ResearchReport(BaseModel):
    envelope: ArtifactEnvelope
    factor_id: str
    split_plan_digest: str
    verdict: Literal["validated", "rejected", "inconclusive"]
    veto_reasons: list[str]
    coverage: dict[str, Any]
    ic_summary: dict[str, Any]        # mean, std, icir, hac_se, ci_low, ci_high, bandwidth, positive_ratio, n_periods
    quantile_summary: dict[str, Any]
    economic_summary: dict[str, Any]  # gross/net excess, turnover, cost, capacity, exit_days
    redundancy: dict[str, Any]
    holdout_accessed: bool = False    # 普通报告必须为 False
```

### 3.2 计算规范（`research/_ic.py`, `_hac.py`, `_quantiles.py`, `_veto.py`）
1. **配对样本**：按 `(decision_time, instrument_id)` 对齐 `FactorSnapshot.value` 与 `LabelPanel.gross_return / excess_return`，仅保留同一对有效样本；`LabelPanel.status != "available"` 的样本按覆盖率统计，不填 0。
2. **IC / RankIC**：
   - 每期截面 Pearson（IC）与 Spearman（RankIC，平均秩处理并列）；无并列同序横截面 `RankIC = 1.0`，逆序 `= -1.0`。
   - 截面有效样本 `< 5` 或任一变量方差为 `0` → 该期标记 `undefined`（`NaN` + 原因 `CONSTANT_CROSS_SECTION` / `INSUFFICIENT_SAMPLE`），不计入均值分母。
   - 可用 Qlib `calc_ic` 交叉核对，核对结果写入报告。
3. **稳定性与 HAC**：
   - `ICIR = mean(ic) / sample_std(ic)`，注明频率（日/周/月）及是否年化（默认报告未年化值，年化需显式乘 $\sqrt{252/h}$ 并标注）。
   - 默认使用 Newey–West HAC 标准误（statsmodels `OLS` + `cov_type='HAC'`），带宽 `L = max(holding_sessions, floor(4 * (n/100)**(2/9)))`，同时输出带宽敏感性（`L/2`, `L`, `2L`）与非重叠抽样/按交易日分块 bootstrap（块长 `>= holding_sessions`，固定种子 `1000` 次）置信区间。
4. **分组与衰减**：固定 `quantile_rank` 分组规则（5 组与 10 组，并列按稳定 ID），展示各组等权收益、顶减底单调性、持有期 `h ∈ {1, 5, 10, 20}` 衰减，以及中性化前后对比。
5. **经济价值**：纯多头顶组（如 Top 50 或前 20%）相对同池等权基准的毛/净超额、单边换手、显式费用（复用配置中的简化费率）、流动性容量与退出天数估算；顶组减底组仅作研究诊断，不冒充可交易收益。
6. **切分与样本外纪律（`_split.py`, `_walkforward.py`）**：
   - 按交易日整体切分横截面，训练样本进入拟合当且仅当 `label_available_time <= fit_cutoff` 且 `exit_time <= fit_cutoff`（与 M12 完全同一口径）。`embargo_sessions` 表达为前段训练标签最晚 `exit_time` 与后一段决策起点之间的交易日间隔，**禁止**使用 `train_end + embargo` 作为标签截断（那会把隔离区内的标签放进训练）。
   - **防止样本外选择偏差**：因子筛选分两步——① 在训练期 + 验证期（`<= valid_end`）内用 `VetoPolicy` 选出候选因子池、参数与组合构建方式；② 在滚动样本外段（OOS）执行严格因果的 Walk-forward：每个调仓日 `t` 只允许用 `label_available_time <= decision_time_t` 的历史窗口重新评估因子是否持续有效并更新权重，**禁止**用全段 OOS 结果回头筛选因子后再在同一 OOS 区间宣称组合增量。
   - 最终封存集（holdout）默认锁定，普通 `run` 不读取；仅当完整策略（含因子池、合成规则、组合构建器）冻结后，由 `config.yaml` 显式声明 `unlock_holdout: true` 执行一次性评估，写入 `holdout_access_log`（SQLite 表）。锁的键为 **`(family_id, holdout_dataset_id)`**——修改任何参数产生新的 `candidate_digest` 也不能二次解锁同一封存区间（`EVAL_HOLDOUT_REUSE_FORBIDDEN`）。
7. **多重检验**：按 `family_id` 汇总该族全部已尝试因子（含失败与未发布变体），计算原始 p 值与 Holm / Bonferroni / BH 校正后 `adjusted_pvalue`。
8. **自动否决规则（`_veto.py`）**：先在验证期执行入池否决，再在滚动 OOS 汇总结果上复核（不含 holdout），任一硬性条件不满足即输出 `verdict="rejected"` 与具体 `veto_reasons`：
   - `oos_rank_ic_mean < min_oos_rank_ic` → `LOW_OOS_RANK_IC`；
   - HAC 95% 置信区间包含 `0` → `HAC_CI_CROSSES_ZERO`；
   - BH/Holm 校正后 `adjusted_pvalue > max_adjusted_pvalue` → `MULTIPLE_TESTING_NOT_SIGNIFICANT`；
   - 分年度 RankIC 正值占比 `< min_yearly_positive_ratio` 或方向发生反转 → `UNSTABLE_SIGN`；
   - 扣费后纯多头净超额 `<= 0` → `NEGATIVE_NET_EXCESS`。
   只有通过全部检查且经人工审查记录审批的因子，生命周期才可从 `Draft` 迁移到 `Validated`。
9. **统一生命周期状态机（`domain/lifecycle.py`）**：
   因子、模型、策略共用同一枚举 `LifecycleState`：`Draft → Validated → Shadow → Paper → LimitedLive → Production`（模型进入生产推理前须处于 `Production`，不存在单独的 `Approved` 状态）；任意在用状态可因异常进入 `Suspended`，重新验收后回到 `Shadow`；`Retired` 只能由人工审批触发。每次迁移记录 `actor, reason, evidence_artifact_id, timestamp`；非法跳转（如 `Draft → Production`）抛 `LIFECYCLE_TRANSITION_FORBIDDEN`。

### 3.3 Fixture 与验收（`examples/evaluate/`）
- **确定性 RankIC**：5 只标的截面，因子 `[1,2,3,4,5]`，未来收益同序 `[0.01,0.02,0.03,0.04,0.05]` → `RankIC=1.0`；逆序 → `-1.0`；收益全为 `0.03` → `undefined`。
- **重叠标签 HAC**：构造 `h=5`、自相关显著的合成序列，验证 HAC 标准误大于独立同分布 t 检验标准误，且带宽敏感性表完整。
- **切分无泄漏**：验证训练集所有样本满足 `label_available_time <= fit_cutoff` 且 `exit_time <= valid_end - embargo_sessions` 对应交易日。
- **否决用例**：`noise_factor`（随机噪声，样本内 IC 偶发为正、OOS RankIC≈0 且扣费净超额<0）被否决，退出码 `0`（成功产出否决报告），`verdict="rejected"`。
- **封存集保护**：未冻结方案请求读取 holdout → 退出码 `2`；同一 `(family_id, holdout_dataset_id)` 改变参数后再次解锁 → 退出码 `1`，报 `EVAL_HOLDOUT_REUSE_FORBIDDEN`。

---

## 4. M07 `blend`：因子合成与冗余分析

### 4.1 契约（`research/contracts.py`）

```python
class BlendConfig(BaseModel):
    method: Literal["equal_weight", "rolling_ic", "shrunk_icir", "cluster_equal"] = "equal_weight"
    lookback_sessions: int = 120
    min_ic_observations: int = 40
    ic_half_life_sessions: int = 60
    shrinkage: float = 0.5            # 向等权收缩比例
    max_factor_weight: float = 0.50
    max_cluster_weight: float = 0.60
    min_valid_factors: int = 2
    missing_policy: Literal["renormalize_if_min_met_else_reject"] = "renormalize_if_min_met_else_reject"

class AlphaScore(BaseModel):
    envelope: ArtifactEnvelope
    model_version: str                # blend 配置摘要
    method: str
    # 长表列：decision_time, instrument_id, score, direction, components(JSON: factor_id->weight*value),
    #         weights(JSON), available_time, status, rejection_reason
```

### 4.2 计算步骤与边界（`research/_blend.py`, `_redundancy.py`）
1. **输入门禁**：仅接收生命周期为 `Validated`（或研究模式下显式列入白名单）的 `FactorSnapshot`；同一股票池、同一决策时点、同向标准化分数 $z_{i,k,t}$。
2. **冗余报告**：计算因子两两之间的原值相关、截面秩相关、IC 序列相关与组合收益相关；用 `scikit-learn` 层次聚类（距离 $1-|\rho_{\text{rank}}|$）或 PCA 识别冗余。若两因子截面秩相关 $|\rho| \ge 0.95$（如复制因子），在报告中标记 `redundant_cluster` 并给出保留建议。
3. **权重估计（严格 PIT）**：
   - `equal_weight`：$a_{k,t} = 1/K_t$；
   - `rolling_ic` / `shrunk_icir` / `cluster_equal`：只允许使用 `label_available_time <= decision_time` 的已成熟历史标签估计滚动 IC / ICIR；未成熟标签即使日期早于决策日也不得进入权重拟合；
   - `shrunk_icir`：$a^{\text{raw}}_k \propto \max(\text{ICIR}_k, 0)$，再按 `shrinkage` 向等权收缩，施加单因子与同簇集中度上限后投影回单纯形（$\sum a_k = 1, a_k \ge 0$）。
4. **缺失与重归一**：当期某标的缺失部分因子时，若有效因子数 `>= min_valid_factors`，在剩余因子上按原权重比例重归一；否则该标的 `score=None`，记录 `INSUFFICIENT_VALID_FACTORS`。有效因子总数不足时拒绝评分。
5. **单位区分**：`AlphaScore` 仅用于排序，不带收益率单位；若下游需要 `ExpectedReturn`，必须经 M12 校准，禁止直接混用。

### 4.3 Fixture 与验收（`examples/blend/`）
- **等权合成**：两列同向同尺度分数 `0.8` 与 `0.2`，等权合成 `score = 0.5`。
- **复制因子识别**：输入因子 A、B、C，其中 C 为 A 的精确复制；冗余报告识别 `(A, C)` 秩相关 `1.0` 并归入同簇。
- **未成熟标签拦截**：构造一个标签 `exit_time <= decision_time` 但 `label_available_time > decision_time`（行情尚未质检落库）的样本，验证其不参与 `rolling_ic` 权重计算。
- **缺失重归一**：3 因子权重 `[0.5, 0.3, 0.2]`，某标的缺第 3 因子 → 有效数 `2 >= 2`，重归一权重为 `[0.625, 0.375]`；缺 2 个因子 → 该标的拒绝评分。

---

## 5. M08 `screen`：组合构建、开盘分段核算与快速筛选

### 5.1 契约（`research/contracts.py` 与 `domain/portfolio.py`）

```python
class ScreenConfig(BaseModel):
    top_k: int = 50
    weighting: Literal["equal_weight", "score_weight"] = "equal_weight"
    tie_breaker: Literal["instrument_id_asc"] = "instrument_id_asc"
    max_single_weight: float = 0.05
    min_candidates: int = 50
    cash_policy: Literal["hold_cash_when_insufficient"] = "hold_cash_when_insufficient"
    rebalance_schedule: Literal["monthly_last_session", "weekly_last_session"] = "monthly_last_session"
    execution_assumption: Literal["next_open_auction", "next_open_continuous"] = "next_open_auction"
    initial_capital_cny: Decimal = Decimal("10000000")
    cost_bps_per_side: float = 15.0   # 筛选期简化显式费用；正式成本以 M09 为准
    benchmark_ids: list[str] = ["equal_weight_universe_v1", "index:000300.TR"]
    research_only: Literal[True] = True

class TargetPortfolio(BaseModel):
    envelope: ArtifactEnvelope
    decision_id: str
    strategy_version: str
    decision_time: AwareDatetime
    effective_from: AwareDatetime
    effective_to: AwareDatetime
    targets: list[dict[str, Any]]     # instrument_id, target_weight, reason
    cash_weight: float
    approval_status: Literal["not_for_trading", "research_validated", "approved_for_backtest"]

class ScreeningReport(BaseModel):
    envelope: ArtifactEnvelope
    target_series_artifact_id: str
    nav_series: dict[str, Any]
    segment_returns: dict[str, Any]   # overnight, intraday, fees
    turnover: dict[str, Any]
    benchmark_comparison: dict[str, Any]
    simplification_notes: list[str]
```

### 5.2 首个可替换实验（默认 `examples/screen/config.yaml`）
1. **股票池**：当期 `UniverseSnapshot.decision_candidates`，剔除已知 ST/风险警示、上市未满 250 个交易日及不满足 20 日流动性要求的标的。
2. **信号**：`reversal_20`（负向）、`momentum_12_1`（正向）、`low_vol_20`（负向）同向截面排名，M07 等权合成。
3. **选股与权重**：月末最后一个交易日收盘后决策，选前 `top_k`（默认 50）名等权（单票上限 `max_single_weight`）；并列按 `instrument_id` 升序；候选不足 `min_candidates` 时，按 `hold_cash_when_insufficient` 保留现金，不放宽过滤条件。
4. **非调仓日漂移**：非调仓日持仓股数不变，权重随价格自然漂移；现金不计复利（利率为 0 需显式声明），**禁止每日重新等权**。
5. **开盘调仓逐段核算（`_segmented_nav.py`）**：
   对调仓日 $t$（无外部现金流），严格按以下顺序消除费用与权重的循环依赖：
   - 调仓前隔夜段：原持仓 $w_{t-1,\text{close}}$ 获取 $r_{t,\text{overnight}} = P_{\text{TR},t,\text{open}}/P_{\text{TR},t-1,\text{close}} - 1$；
   - 以今开估值调仓前总资产 $A_{t,\text{open}} = A_{t-1,\text{close}}(1 + w_{t-1,\text{close}}^\top r_{t,\text{overnight}})$；
   - 用未扣费目标权重 $w^{\text{raw}}_{t,\text{open}+}$ 估算成交额 $\text{turnover\_cny}_t = A_{t,\text{open}} \sum_i |w^{\text{raw}}_{t,i} - w^{\text{drift}}_{t,i}|$，计算现金费用 $F_t = \text{turnover\_cny}_t \times \text{cost\_bps} / 10^4$；
   - 扣费后可投资资产 $A_{t,\text{open}} - F_t$，开盘后目标权重归一化为 $w_{t,\text{open}+} = w^{\text{raw}}_{t,\text{open}+} \cdot \frac{A_{t,\text{open}} - F_t}{A_{t,\text{open}}}$（现金权重同步扣减 $F_t / A_{t,\text{open}}$；如需精确匹配整手金额，最多再迭代 1 次并记录收敛误差）；
   - 日内段获取 $r_{t,\text{intraday}} = P_{\text{TR},t,\text{close}}/P_{\text{TR},t,\text{open}} - 1$（除权日 open/close 同乘数，新仓不含应收股息）；
   - 单日净值因子（费用从现金扣除后重新归一权重）：
     $$1 + r_t = (1 + w_{t-1,\text{close}}^\top r_{t,\text{overnight}} - f_t)\,(1 + w_{t,\text{open}+}^\top r_{t,\text{intraday}})$$
     其中 $f_t = F_t / A_{t-1,\text{close}}$。标签持有期主口径与调仓周期一致（月度调仓 `h=20`），若使用开盘到开盘标签比较，必须使用同一入口/出口窗口；**禁止将新目标平移一天后直接乘收盘到收盘收益**。
6. **基准对照**：同池等权基准（同调仓日、同费用）、每个单因子 Top-K 基线、指定宽基全收益指数（数据合格时）。
7. **可选 Qlib 横向比较**：若配置 `compare_qlib_topk: true`，通过 `adapters/qlib/research_backtest.py` 调用 `TopkDropoutStrategy` / `backtest_daily`，并在报告中显式列出时间偏移、成交价、换股约束与费用差异；纯 Top-K 与带保留机制的 Top-K 分列展示，不作为正式回测入口。

### 5.3 Fixture 与验收（`examples/screen/`）
- **Top-2 等权**：无其他限制、候选 5 只、分数前两名 `XSHG:600001`（`0.8`）与 `XSHE:000001`（`0.7`）→ 目标权重各 `0.50`，现金 `0.0`；若 `max_single_weight=0.40`，超出部分 `0.20` 转入现金（不隐式加仓第三名）。
- **隔夜/日内对照**：复用 M04 样本（昨收 `10`、今开 `10.5`、今收 `10.5`）：旧仓在开盘调仓前获得 `5%` 隔夜收益，新买入标的当日毛收益为 `0`；验证分段净值与 M04 `ReturnPanel` 一致。
- **候选不足与现金**：仅 1 只候选合格且 `top_k=2, min_candidates=2` → 不建仓，现金权重 `1.0`，记录 `INSUFFICIENT_CANDIDATES`。
- **不可交易标记拦截**：尝试将 M08 产物直接标记为 `approved_for_trading` → 配置校验拒绝（退出码 `2`），错误码 `SCREEN_RESEARCH_ONLY`。
- **基准差额核算**：在相同价格路径上独立用 pandas 计算基准净值与策略净值，差额与 `benchmark_comparison` 逐项一致。

---

## 6. 跨模块集成与端到端基线（`tests/contracts/` 与 `tests/e2e/`）

1. **M02+M03+M04 → M05**：用 P0 真实 `DataPortalView` 和 `UniverseSnapshot` 计算 4 个量价因子，验证 PIT 切片与退市标的处理。
2. **M05 → M06**：因子与未来标签配对，产出 `ResearchReport`；验证无效因子被否决。
3. **M06 → M07**：仅 `Validated` 因子进入等权/滚动 IC 合成，产出 `AlphaScore`。
4. **M07 → M08**：合成 `AlphaScore` 生成月末 `TargetPortfolio` 序列与 `ScreeningReport`。
5. **Tier 3 E2E**：在 20 只合成标的 × 约 360 交易日（自 2023-01 起）数据集上跑通 `source → snapshot → universe → returns → factor → evaluate → blend → screen`。E2E 配置必须显式覆盖为 `top_k=5, min_candidates=5, max_single_weight=0.20`（不沿用生产默认的 `top_k=50`），并断言：至少发生 3 次调仓、累计成交额 `> 0`、费用 `> 0`、期末持仓数 `== 5`，杜绝“全程空仓净值恒等”的假阳性。冻结首个研究基线产物摘要，供 P2 M11 双轨对照使用。

## 7. Agent 任务拆分（Handoff Task Cards）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T1.1** | 定义 M05–M08 领域模型（`FactorDefinition`/`FactorSnapshot`/`SplitPlan`/`ResearchReport`/`AlphaScore`/`TargetPortfolio`/统一 `LifecycleState`）与 `FactorBackend` 端口 | P0 | 否（先行冻结契约） |
| **T1.2** | 实现 `adapters/qlib`（Provider 桥接、Expression 求值、Alpha158 loader、按暖启动窗口物化与成本上界记录、缓存隔离）、`test_qlib_backend.py` 与 M05 `factor` 处理链（含 `1-rank` 方向映射与 `_native_eval.py` 交叉核对）、examples/tests | T1.1 | 与 T1.3 并行 |
| **T1.3** | 实现 M06 `evaluate`：先交付 M06-core（IC/RankIC、HAC、扣费净超额否决、`fit_cutoff` 切分与 Walk-forward OOS、按 `(family_id, holdout_dataset_id)` 锁定封存集、统一生命周期状态机），再交付高级诊断（分块 bootstrap、5/10 分组、PCA）、examples/tests | T1.1 | 与 T1.2 并行（用合成 FactorSnapshot 测试） |
| **T1.4** | 实现 M07 `blend`：等权/滚动 IC/收缩 ICIR/聚类合成、冗余报告、缺失重归一、examples/tests | T1.1 | 与 T1.2/T1.3 并行 |
| **T1.5** | 实现 M08 `screen`：Top-K/权重上限/现金政策、费用-权重顺序求解、隔夜+日内分段净值、基准对照、可选 Qlib TopkDropout 对照、examples/tests | T1.2, T1.3, T1.4 | 否 |
| **T1.6** | Tier 2 契约测试与 Tier 3 研究基线 E2E（小池参数覆盖 + 非空仓断言）、双跑确定性核对、阶段验收 | T1.5 | 否 |

## 8. 阶段完成检查清单

- [ ] 业务包 `factors`、`research` 未直接导入 `qlib`，全部 Qlib 调用位于 `adapters/qlib`。
- [ ] 所有表达式不含 `Ref(..., 0)`；负向分位秩使用 `1 - rank`，缺失重归一不产生方向性偏移。
- [ ] 修改未来价格、未来复权因子或未成熟标签可见时间，历史截面因子值与合成权重不变；训练标签满足 `label_available_time <= fit_cutoff`。
- [ ] 因子入池在验证期/Walk-forward 内完成，未用全段 OOS 回头筛选；同一 `(family_id, holdout_dataset_id)` 不可改参重复解锁。
- [ ] `noise_factor` 否决用例通过；`Validated` 状态不能绕过人工审批记录自动获得。
- [ ] M08 所有产物带 `research_only=True` / `approval_status="not_for_trading"`；E2E 显式覆盖小池参数并断言真实建仓与换仓。
- [ ] 4 个模块 `verify` / `test` 全部离线通过，`uv run lint-imports` 无违规。
