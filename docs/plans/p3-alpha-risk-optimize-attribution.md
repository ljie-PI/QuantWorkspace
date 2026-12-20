# P3 实施方案：Alpha 预测、风险估计、约束优化与绩效归因（M12–M16）

> 对应架构：`docs/quant-workspace.md` §1.3、§3.1–§3.4、§7、§8、§10、§11、§15.3（P3）、§16
> 前置条件：P1（因子/标签/基线组合）与 P2（规则/成本/账本/正式回测引擎）已通过。

## 0. 阶段目标、范围与出口门禁

### 0.1 目标
在统一的 PIT 数据、成熟标签和 P2 回测引擎之上，逐项交付可独立运行与独立否决的预测模型（M12）、协方差风险（M13）、Barra 结构化风险（M14）、CVXPY 约束优化（M15）和净值勾稽归因（M16）。每一项复杂能力都必须证明其相对简单基线的样本外增量，否则保留简单基线。

### 0.2 简单策略跳过路径（架构强制支持）
简单纯多头策略（如 M08 的“三因子等权 + 月末 Top 50 等权”）允许跳过 M12、M13/M14 与 M15：
```yaml
# 简单策略组合构建配置示例
strategy:
  signal_source: blend_alpha_score      # 直接使用 M07 AlphaScore，不经过 M12
  portfolio_builder: topk_equal_weight  # M08 排名权重构建器，不经过 M15
  risk_overlay: none                    # 或仅使用 M09 流动性/持仓上限；不启用 M13/M14
```
代码上通过 `portfolio_builder` 注册表（`topk_equal_weight` / `rule_based` / `convex_opt`）实现，下游 M11 回测、M16 交易/Brinson 归因、M20 OMS 只依赖 `TargetPortfolio` 接口，不强制要求 `ForecastSnapshot` 或 `RiskSnapshot` 存在。

### 0.3 明确不做（Non-goals）
- 不引入深度学习大模型、分布式训练或商业求解器（CVXPY + 开源求解器足够）。
- 不把 Newey–West 标准误当作预测协方差；不把未经校准的 z-score 当预期收益率送进均值-方差目标。
- 不自动放松硬约束（非负、杠杆、现金、可交易状态、数量合法性永不放松）。

### 0.4 阶段出口门禁
1. `forecast`、`risk`、`barra`、`optimize`、`attribute` 五模块在断网、无令牌、空目录下 `verify` 与 `test` 退出码均为 `0`。
2. M12 证明未成熟标签（`label_available_time > fit_cutoff`）无法进入拟合；校准后的 `ExpectedReturn` 带单位、期限与置信区间。
3. M13 两资产等权波动用例得到约 `1.414%`；M14 单因子方差用例得到 `0.0005`；M15 停牌 500 股保持不变、矛盾硬约束返回不可行；M16 `+40 +20 -10 = +50 bps` 勾稽通过。
4. 至少完成一次 A0（等权）→ A1（岭回归）→ A2（LightGBM）在 P2 引擎上的同口径样本外对照，给出“是否采用复杂模型”的明确结论。
5. 简单策略跳过路径 E2E 测试通过：从 M07 `AlphaScore` 经 M08 直达 M11/M16，无需构造虚拟 `ForecastSnapshot` 或 `RiskSnapshot`。

## 1. 目录落位与依赖

| 包 / 目录 | 新增文件 | 职责 |
|---|---|---|
| `src/quant/domain/` | `forecast.py`, `risk.py`, `optimization.py`, `attribution.py`（复用 P1 的 `split.py` 与 `lifecycle.py`） | 预测、风险快照、优化结果、归因报告领域模型 |
| `src/quant/ports/` | `forecast_model.py`, `risk_model.py`, `optimizer.py`, `attributor.py`, `calibrator.py` | 纯 Protocol 接口 |
| `src/quant/adapters/` | `qlib/{dataset,models,recorder,covariance,optimizers,analytics}.py`, `cvxpy/{problems,solvers}.py` | Qlib 与 CVXPY 框架调用隔离 |
| `src/quant/models/` | `api.py`, `contracts.py`, `_maturity.py`, `_purged_cv.py`, `_calibration.py`, `_registry.py`, `_inference.py` | M12 成熟标签过滤、时序切分、校准、模型注册与推理门禁 |
| `src/quant/risk/` | `api.py`, `contracts.py`, `_covariance.py`, `_horizon.py`, `_barra_descriptors.py`, `_barra_wls.py`, `_factor_cov.py`, `_specific.py`, `_validation.py` | M13–M14 协方差与 Barra 估计、偏差校准 |
| `src/quant/portfolio/` | `api.py`, `contracts.py`, `_builders.py`, `_topk.py`, `_rule_based.py`, `_convex.py`, `_constraints.py`, `_rounding.py`, `_degradation.py` | M15 组合构建器注册表（Top-K / 规则化权重 / 约束优化）、凸优化、取整复核、受控降级 |
| `src/quant/attribution/` | `api.py`, `contracts.py`, `_attr_trade.py`, `_attr_factor.py`, `_attr_risk.py`, `_attr_brinson.py`, `_attr_cost.py`, `_linking.py` | M16 多层归因与多期几何链接（独立业务包，不放在 `research`） |
| `examples/` | `forecast/`, `risk/`, `barra/`, `optimize/`, `attribute/` | 模块独立 Fixture 与期望表（均含参数扰动场景） |
| `tests/` | `modules/{forecast,risk,barra,optimize,attribute}/`, `contracts/{test_p3_chain.py,adapters/test_cvxpy_solvers.py}`, `e2e/{test_p3_model_ladder.py,test_simple_strategy_bypass.py}` | 测试、求解器适配器契约与跳过路径验证 |
| `docs/adr/` | `0005-p3-model-and-risk-selection.md` | 模型/风险模型样本外增量评审记录 |

**依赖 extra**：`uv sync --extra dev --extra qlib --extra optimize --extra backtest`（新增 `cvxpy`、`clarabel`、`osqp`、`ecos`、`scs`）。

---

## 2. M12 `forecast`：预测模型、成熟标签与校准

### 2.1 契约（`models/contracts.py` 与 `domain/forecast.py`）

```python
class TrainingTask(BaseModel):
    task_id: str
    feature_artifact_ids: list[str]         # M05 FactorSnapshot 列表
    label_artifact_id: str                  # M04 LabelPanel
    label_spec_id: str
    split_plan: SplitPlan                   # 复用 M06 的按日切分 + embargo
    fit_cutoff: AwareDatetime               # 训练数据截止时刻
    model_spec: dict[str, Any]              # {ladder: "A1"|"A2"|"A3", algo: "ridge"|"elasticnet"|"lgbm", params: {...}}
    target_type: Literal["excess_return", "raw_return", "rank"]
    random_seed: int = 42

class ModelArtifact(BaseModel):
    envelope: ArtifactEnvelope
    model_id: str
    ladder: str
    state: LifecycleState                   # 复用 P1 统一枚举：Draft/Validated/Shadow/Paper/LimitedLive/Production/Suspended/Retired
    feature_names_ordered: list[str]
    feature_versions: dict[str, str]
    processors: dict[str, Any]              # 缺失填充中位数、标准化参数（仅用训练窗拟合）
    label_spec_id: str
    train_window: tuple[date, date]
    fit_cutoff: AwareDatetime
    max_label_available_time_used: AwareDatetime
    hyperparameters: dict[str, Any]
    random_seed: int
    model_blob_uri: str
    calibrator: dict[str, Any] | None       # {type: "linear", a: float, b: float, horizon: int, fitted_until: datetime}
    validation_metrics: dict[str, Any]

class ForecastSnapshot(BaseModel):
    envelope: ArtifactEnvelope
    model_id: str
    output_kind: Literal["AlphaScore", "ExpectedReturn", "Probability"]
    horizon_sessions: int
    benchmark_id: str | None
    unit: Literal["score", "decimal_return", "probability"]
    # 长表列：decision_time, instrument_id, value, lower_bound, upper_bound, available_time

class ForecastModel(Protocol):
    def fit(self, task: TrainingTask) -> ModelArtifact: ...
    def predict(self, features: FactorSnapshot, artifact: ModelArtifact) -> ForecastSnapshot: ...
```

### 2.2 成熟标签与防泄漏（`models/_maturity.py`, `_purged_cv.py`）
1. **双重成熟过滤**：对 `T` 日收盘后生成、`T+1` 开盘入场、`T+1+h` 开盘退出的标签，样本进入拟合当且仅当：
   - `label_available_time <= fit_cutoff`；
   - `exit_time <= fit_cutoff`（对应行情已完成落库与质检）。
   仅按标签日期列截断而不检查 `label_available_time` 的实现视为缺陷；违反时抛 `PIT_LABEL_NOT_MATURED`。
2. **横截面分组切分**：Purged K-Fold 的折必须按交易日整体构造，同一交易日所有股票只能同时位于训练侧或验证侧；训练集与验证集之间设置 `embargo >= holding_sessions` 个交易日，剔除标签窗口与验证集重叠的训练样本。面板模型同样按时间切分，禁止按股票随机切分。
3. **预处理器拟合范围**：缺失值填充值、缩尾阈值、标准化均值/方差只能在当前训练窗内拟合，再应用到验证/OOS 截面；禁止用全样本统计量预处理。

### 2.3 模型阶梯与 Qlib 集成（`adapters/qlib/models.py`, `recorder.py`）
| 阶梯 | 实现 | 必须输出的诊断 |
|---|---|---|
| A0 | M07 等权 / 滚动 IC 加权分数 | 与 M07 同期对照表 |
| A1 | `sklearn.linear_model.Ridge` / `ElasticNet` | 系数、共线性（VIF）、截面 RankIC、净超额 |
| A2 | Qlib `LGBModel`（LightGBM） | 深度/叶子数/早停轮数、特征重要性、置换重要性、误差分层 |
| A3 | 排序目标（`lambdarank`）或分位数回归（`quantile`） | 分位数校准曲线、顶部组合换手与回撤 |
| A4 | 深度模型（预留接口，默认不启用） | 需独立 ADR 证明数据量与样本外增益 |

- 使用 Qlib `DatasetH` / `SignalRecord` / Workflow / Recorder 管理实验， Recorder 后端可配置本地文件或 MLflow；**Recorder 中断不得丢失本次输入、输出或失败状态**（M00 `manifest.json` 先行落盘）。
- 每个阶梯在相同快照、股票池、时钟和成本下与前一阶梯比较，除 IC 外必须输出 P2 引擎回测的净收益、换手、容量、最大回撤与风格暴露。

### 2.4 预测校准（`models/_calibration.py`）
- 标准化分数不天然是收益率。若 `output_kind="ExpectedReturn"`，必须在滚动训练窗内（仅用已成熟样本）拟合校准器：
  - 线性校准：`realized_excess_return = a + b * score`（最小二乘/Huber 稳健回归，保存 `a, b, n_samples, residual_std`）；
  - 分箱 / isotonic 校准：样本量充足时启用，保存分箱边界与单调性约束；
  - 区间预测：输出 `lower_bound` / `upper_bound`（如 10%/90% 分位数）。
- 预测期限必须与 M04 标签一致（如 `T+1 open → T+1+h open`）；若用收盘到收盘标签训练，产物标记 `research_proxy=True`，禁止直接与开盘成交回测净收益比较。

### 2.5 推理门禁（`models/_inference.py`）
`predict` 执行前逐项校验，任一失败抛结构化错误并阻断本次组合构建，**禁止自动回退到旧模型或旧目标**：
1. 模型状态与运行环境匹配：实盘推理须为 `Production`，模拟盘须为 `Paper` / `LimitedLive` / `Production`，影子运行须为 `Shadow` 及以上（研究模式可显式 `allow_shadow=true` 并打标）；
2. 输入特征名称、顺序与版本和 `ModelArtifact.feature_names_ordered` 完全一致；
3. 输入数据质量报告无 `blocker`，特征覆盖率 `>= min_feature_coverage`；
4. 决策时点合法，`features.available_time <= decision_time`；
5. 预测值范围、缺失率、横截面离散度在正常阈值内（全常量预测视为异常）。
   是否维持当前持仓由策略授权显式决定，不由模型层隐式决定。

### 2.6 Fixture 与验收（`examples/forecast/`）
- **未成熟标签拦截**：构造 `T+1+h` 为 `2024-03-10`、`label_available_time=2024-03-11 16:30` 的样本，`fit_cutoff=2024-03-10 18:00` → 该样本不得进入拟合，`max_label_available_time_used <= fit_cutoff`。
- **同日股票不跨折**：Purged K-Fold 任一折中，同一 `session_id` 不会同时出现在训练集与验证集。
- **线性校准**：`score ∈ {-2,-1,0,1,2}`，成熟收益 `= 0.01 + 0.02*score` → 校准参数 `a≈0.01, b≈0.02`，输出 `ExpectedReturn` 单位为小数收益。
- **推理失败**：打乱特征列顺序或传入状态不符的模型 → 拒绝预测并报 `FORECAST_FEATURE_MISMATCH` / `FORECAST_MODEL_STATE_INVALID`。

---

## 3. M13 `risk`：协方差估计与风险预算

### 3.1 契约（`risk/contracts.py` 与 `domain/risk.py`）

```python
class RiskSnapshot(BaseModel):
    envelope: ArtifactEnvelope
    model_id: str
    model_version: str
    decision_time: AwareDatetime
    horizon_sessions: int
    frequency: Literal["1d"]
    window_sessions: int
    units: Literal["decimal_return"] = "decimal_return"
    covariance_method: Literal["diagonal", "sample", "shrinkage_lw", "shrinkage_oas", "statistical_factor", "structured_barra"]
    factor_names: list[str]
    instrument_ids: list[str]
    factor_exposure_uri: str          # X: N × K（Parquet）
    factor_covariance_uri: str        # F: K × K（JSON/Parquet）
    specific_variance_uri: str        # Δ: N（对角线向量，禁止存满秩大矩阵浪费空间）
    industry_map_version: str | None
    quality_status: Literal["pass", "warning", "degraded"]
    diagnostics: dict[str, Any]       # 条件数、缺失率、收缩强度、特征值下界
```

### 3.2 估计阶梯与 Qlib 适配（`risk/_covariance.py`, `_horizon.py`, `adapters/qlib/covariance.py`）
- **R0 对角波动率**：`specific_variance = σ_i²`，`factor_covariance` 为空或仅含市场因子；作为首个可解释基线。
- **R1 样本协方差 + 收缩**：调用 Qlib `ShrinkCovEstimator`（Ledoit–Wolf / OAS）处理 `T < N` 或病态矩阵；适配器必须显式核对并记录：输入是价格还是收益率、`scale_return` 参数、是否去均值、缺失值处理、输出是否年化及单位，统一转换为小数日频方差。
- **R2 统计因子模型**：调用 Qlib `StructuredCovEstimator` 或 PCA / Factor Analysis，输出 `X, F, Δ`；验证 $\Sigma = X F X^\top + \Delta$ 半正定（最小特征值 `< -1e-10` 时报 `RISK_COV_NOT_PSD`）。
- **期限一致性**：日频协方差对应 1 日风险；预测 $h$ 日收益时，`horizon_sessions=h` 默认按独立同分布 $\Sigma_h = h \cdot \Sigma_1$（波动率 $\sqrt{h}$）缩放；若启用重叠窗口或多期协方差，必须单独版本化并在报告中说明。
- **退化策略**：估计失败或样本不足时，可在授权允许下降级到 R0/R1，产物 `quality_status="degraded"` 并记录 `degradation_reason`；禁止静默返回单位矩阵。

### 3.3 Fixture 与验收（`examples/risk/`）
- **两资产等权**：两只不相关资产，日波动率均为 `0.02`（2%），相关系数 `0`；等权组合（各 `0.5`）波动率：
  $$\sigma_p = \sqrt{0.5^2 \cdot 0.02^2 + 0.5^2 \cdot 0.02^2} = \frac{0.02}{\sqrt{2}} \approx 0.0141421356 \;(\approx 1.414\%)$$
- **PSD 与单位**：构造高相关矩阵验证收缩后最小特征值非负；验证日频与 $h=5$ 期限缩放（$\sqrt{5}$ 倍）正确。
- **样本不足**：`T=10, N=50` 未收缩样本协方差奇异 → 自动使用收缩估计并在 `diagnostics` 记录。

---

## 4. M14 `barra`：结构化基本面因子风险模型

### 4.1 模型结构与暴露构建（`risk/_barra_descriptors.py`）
$$r_{n,t} = \sum_k X_{n,k,t-1} f_{k,t} + u_{n,t}, \qquad \Sigma_t = X_t F_t X_t^\top + \Delta_t$$
- **因子集合**：
  1. 国家因子（全市场共同收益，截距列全 `1`）；
  2. 行业因子：申万/中信一级行业哑变量，行业归属必须来自 `DataPortalView` 的 PIT `industry_membership`，`industry_map_version` 写入 `RiskSnapshot`；
  3. 风格因子（版本化描述子公式）：`Size`（`ln(总市值)`）、`Beta`（对市场指数滚动回归斜率）、`Momentum`（剔除近月的累计对数收益）、`Residual Volatility`（残差波动 + 高低价差）、`Growth`、`BP`、`Liquidity`（月均换手对数）、`Leverage`、`Earnings Yield`；`Nonlinear Size` 按版本开关启用。
- **描述子处理**：先用当期可见数据对原始描述子去极值（MAD 或分位数），按显式政策处理缺失（仅风险暴露允许用行业中位数/先验填充，记录填充覆盖率；**不得将该填充值无标注用于 Alpha 训练**），最后以自由流通市值加权标准化（均值 0、市值加权标准差 1）。

### 4.2 估计步骤（`risk/_barra_wls.py`, `_factor_cov.py`, `_specific.py`）
1. **逐期横截面 WLS**：以 $\sqrt{\text{float\_mcap}}$ 为权重回归 $r_t = X_{t-1} f_t + u_t$；国家因子与行业哑变量完全共线，施加约束 $\sum_{j \in \text{ind}} w_j^{\text{cap}} f_j = 0$（通过增广拉格朗日或消除一个基准行业后变换实现，禁止直接 `lstsq` 产生任意规范解）。
2. **因子协方差 $F_t$**：对因子收益序列 $f_t$ 使用滚动窗口（默认 `252` 日）或指数加权（默认半衰期 `90` 日，版本化配置）。Newey–West 仅用于因子收益均值/暴露显著性检验，**不得**替代预测协方差 $F_t$。
3. **波动率状态调整**：用近期横截面收益离散度或因子实现波动相对长期均值的比值做缩放，参数需滚动样本外验证后启用（默认关闭）。
4. **特征值 / 偏差调整（Eigenfactor / Monte Carlo）**：默认关闭；启用时保存随机种子、抽样次数与校准结果。
5. **特异风险 $\Delta_t$**：用 WLS 残差 $u_{n,t}$ 的指数加权方差，按 `Size × 行业` 或流动性分组计算先验均值，对历史不足的标的（次新股、长期停牌）向组内先验收缩（如 $\hat{\delta}_n = w_n \delta_n^{\text{hist}} + (1-w_n)\delta_{\text{prior}}$），打标 `shrunk_to_prior=True`。

### 4.3 风险模型验收（`risk/_validation.py`）
- **偏差统计量**：对滚动样本外组合，计算 $B_t = r_{p,t} / \hat{\sigma}_{p,t-1}$，要求 $\text{Std}(B_t)$ 接近 `1`（报告全样本及按年度、行业、市值分组结果，偏离阈值如 `[0.8, 1.25]` 给出警告）。
- **突破率**：预测 5% / 95% 分位数的实际突破率接近名义水平。
- **风险可加总**：任意测试组合的预测总方差 $\sigma_p^2$ 必须等于因子风险 $x^\top F x$ 与特异风险 $d^\top \Delta d$ 之和，且各因子/特异 CCR 之和等于 $\sigma_p$（容差 `1e-10`）。
- **版本一致性**：同一期估计中，收益序列 `ReturnSpec`、期初暴露 $X_{t-1}$ 的行业版本 `industry_map_version`、因子协方差 $F_t$ 与特异方差 $\Delta_t$ 的输入快照 ID 必须一致且可追溯；混用不同快照或行业版本直接拒绝发布。
- **增量对照**：与 Qlib 统计风险基线（R1/R2）在相同组合上比较预测偏差与归因解释力。
- **失效降级**：回归病态、行业版本缺失或 PSD 校验失败时，拒绝发布或显式降级到 R0/R1（`quality_status="degraded"`）。

### 4.4 Fixture 与验收（`examples/barra/`）
- **单因子方差**：构造单因子模型，某标的因子暴露 `1.0`，因子共同波动率 `2%`（方差 `0.0004`），特异波动率 `1%`（方差 `0.0001`），无其他因子 → 总方差 $= 1^2 \times 0.02^2 + 0.01^2 = 0.0005$（总波动率 $\approx 2.236\%$）。
- **行业约束**：构造 3 个行业 + 国家因子的合成面板，验证 WLS 估计满足市值加权行业因子收益和为 `0`，且 $r_t \approx X_{t-1}f_t + u_t$ 残差正交。
- **PIT 行业变更**：标的在样本中途更换申万一级行业，变更生效日前仍用旧行业哑变量。

---

## 5. M15 `optimize`：联合约束组合优化

### 5.1 契约（`portfolio/contracts.py` 与 `domain/optimization.py`）

```python
class OptimizeTask(BaseModel):
    task_id: str
    forecast: ForecastSnapshot              # 必须是 ExpectedReturn；若只有 AlphaScore 须先经 M12 校准或拒绝
    risk: RiskSnapshot
    current_positions: dict[str, int]       # instrument_id -> shares
    current_prices: dict[str, Decimal]      # 同一估值时点原价
    account_nav_cny: Decimal
    cost_model: CostModelSnapshot           # M09
    mandate: InvestmentMandate              # 授权与降级阶梯
    market_status: dict[str, dict[str, Any]] # 每标的 is_suspended, can_buy, can_sell, sellable_qty, adv_cny, lot_rule
    risk_aversion: float = 5.0              # λ
    cost_weight: float = 1.0                # γ
    tracking_penalty: float = 0.0           # ρ

class OptimizeResult(BaseModel):
    envelope: ArtifactEnvelope
    status: Literal["optimal", "optimal_inaccurate", "infeasible", "solver_error", "rounding_failed"]
    target_portfolio: TargetPortfolio | None
    objective_value: float | None
    expected_return: float | None
    expected_volatility: float | None
    estimated_cost: float | None
    binding_constraints: list[str]
    conflicts: list[dict[str, Any]]         # 不可行时的冲突约束与最小松弛建议
    solver_info: dict[str, Any]             # solver, version, tolerances, iterations
    rounding: dict[str, Any]                # 取整前后权重偏差、现金残余、复核结果
    degradation_log: list[dict[str, Any]]   # 实际触发的降级步骤（未预先授权则不得自动执行）
```

### 5.2 优化目标与单位门禁（`portfolio/_convex.py`, `adapters/cvxpy/problems.py`）
$$\max_w \quad w^\top \alpha - \frac{\lambda}{2} w^\top \Sigma w - \gamma C(w - w_{\text{prev}}) - \rho \|w - w_{\text{prev}}\|_2^2$$
- **单位门禁**：`forecast.output_kind != "ExpectedReturn"` 或 `unit != "decimal_return"` 时，拒绝进入优化器（`OPT_ALPHA_NOT_CALIBRATED`），提示改用 Top-K 构建器或先运行 M12 校准。
- **风险构造**：$\Sigma = X F X^\top + \Delta$。在求解前用 NumPy 离线做 Cholesky 分解 $F = L L^\top$（若 $F$ 半正定奇异，先做特征值截断 $\max(\lambda, 10^{-12})$ 再分解），在 CVXPY 中写为 DCP 合规的因子形式：
  `risk_expr = cp.sum_squares(L.T @ (X.T @ w)) + cp.sum_squares(cp.multiply(np.sqrt(specific_var), w))`。
  **禁止使用 `cp.sqrtm`**（CVXPY 无此原子且矩阵平方根非 DCP），也**禁止遗漏特异风险对角项**；亦可用 `cp.quad_form(X.T @ w, cp.psd_wrap(F)) + cp.sum_squares(cp.multiply(np.sqrt(specific_var), w))`。跟踪误差约束同理写为 `risk_expr(w - w_b) <= TE**2`。
- **成本项 $C(\Delta w)$**：使用 M09 `CostModelSnapshot` 的凸分段线性近似（佣金最低收费在非线性整数下用分段线性保守估计，滑点/参与率线性化）；精确费用在取整后复核。

### 5.3 约束矩阵与不可交易持仓（`portfolio/_constraints.py`）
| 约束 | 实现 | 是否硬约束（永不自动放松） |
|---|---|---|
| 权重和与现金 | $\sum_i w_i + w_{\text{cash}} = 1 - r_{\text{fee\_reserve}}$，$w_{\text{cash}} \ge 0$。其中 $r_{\text{fee\_reserve}}$ 是 `Mandate` 预先声明的**固定费用预留率**（不依赖 $\Delta w$，避免与目标函数 $\gamma C(\Delta w)$ 循环重复计费）；目标项负责经济成本权衡，约束只负责现金可行性。取整后按 M09 精确费用复核可用现金 $\ge 0$，不足时从现金预留或缩减买入手数 | 是 |
| 纯多头 | $w_i \ge 0$ | 是 |
| 个股/行业/风格 | $w_{\min,i} \le w_i \le w_{\max,i}$；行业权重或 $(X^\top(w-w_b))_k$ 在授权带宽内（行业版本与 `RiskSnapshot` 一致） | 授权声明 |
| 换手 | $\sum_i |w_i - w_{\text{prev},i}| \le \tau$（显式声明双边/单边） | 授权声明（可在预声明阶梯内放宽） |
| 杠杆 | $\sum_i |w_i| \le L \le 1$ | 是 |
| 参与率 | $|\Delta q_i| \cdot p_i \le \rho \cdot ADV_{i,\text{PIT}}$ | 是 |
| 停牌持仓 | **数量约束** $q_i = q_{\text{prev},i}$（如已持有且停牌的 `500` 股保持不变）；未持有且不可买入标的 $w_i = 0$ | 是 |
| 涨停无法买入 | $\Delta q_i \le 0$（不得增加持仓）；跌停无法卖出 / T+1 可卖不足 | $\Delta q_i \ge -\text{可卖数量}$ | 是 |
| 数量取整 | 买入按 `buy_lot` 向下取整；卖出零股允许一次性清仓 | 是 |
| 目标有效窗口/价格漂移 | 按 `InvestmentMandate` 在求解前校验价格漂移，触发时按授权重算/跳过/照常执行 | 是 |

### 5.4 求解、取整与降级（`portfolio/_rounding.py`, `_degradation.py`）
1. **求解器优先级**：默认 `Clarabel`（SOCP/QP），备选 `OSQP` / `ECOS` / `SCS`；保存求解器版本、容差、迭代数与状态。
2. **不可行诊断**：`status="infeasible"` 时，通过逐组移除软约束或 IRIS/弹性变量分析输出 `conflicts`（冲突约束列表与最小松弛建议），退出码 `1`；**禁止返回等权组合或上一期目标而不标记**。
3. **受控降级**：只有 `InvestmentMandate.degradation_ladder` 预先声明的步骤（如：放宽行业主动暴露带宽 → 放宽软换手约束 → 仅执行风险强制卖出 → 维持当前持仓）才可自动执行，每步写入 `degradation_log`；非负、杠杆、现金、可交易状态、整手合法性永不放松。
4. **取整与复核**：连续权重 × 可用资产 / 原价 → 买入向下取整到手 → 卖出按可卖量与零股规则调整 → 现金残余留现金 → **重新检查**单票上限、行业/风格暴露、换手、参与率与现金；复核失败进入降级阶梯或报 `OPT_ROUNDING_FAILED`。
5. **Qlib 优化器基线**：`adapters/qlib/optimizers.py` 可用 `PortfolioOptimizer` / `EnhancedIndexingOptimizer` 作研究基线；注意后者失败重试可能移除换手约束并返回当前权重，外层必须重新校验全部约束并记录降级，不得直接当作生产结果。

### 5.5 Fixture 与验收（`examples/optimize/`）
- **停牌持仓**：标的 A 停牌且持有 `500` 股（权重 10%），标的 B/C 正常；优化后 A 数量严格为 `500` 股，不生成 A 的卖单。
- **涨停/可卖约束**：B 一字涨停（不可买）且当前持有 `200` 股 → 优化后 `<= 200` 股；C 当日买入 `300` 股可卖量为 `0` → 卖出量 `<= 0`。
- **矛盾硬约束**：要求 `sum(w)=1` 且单票上限 `1%`、候选池仅 `20` 只（最大总仓位 `20%`）→ 返回 `infeasible`，`conflicts` 指出权重和与单票上限矛盾，不输出虚假目标。
- **取整复核**：小资金（如 `10,000 CNY`）下验证买入手数、零股清仓与取整后现金非负。
- **未校准分数拒绝**：直接传入 M07 `AlphaScore` → 退出码 `2`，报 `OPT_ALPHA_NOT_CALIBRATED`。

### 5.6 规则化权重构建器（`portfolio/_rule_based.py`，架构 §10.1 三种构建器之一）
无需 `ExpectedReturn` 即可将 `AlphaScore` 与可选 `RiskSnapshot` 转为目标权重，支持三种显式规则：
1. `score_bin`：按分数降序分箱（如前 3 箱权重 `0.5 / 0.3 / 0.2`，箱内等权），单票与现金上限沿用 `Mandate`；
2. `inverse_vol`：候选池内按 $w_i \propto \text{score}_i^{+} / \hat{\sigma}_i$ 加权（`score` 先截面平移为非负或仅用候选集内排名），波动率来自 M13 R0/R1 或 PIT 20 日历史波动；
3. `risk_parity`：在候选池内用 CVXPY 求等风险贡献（ERC，复用 M13 `RiskSnapshot` 的 $\Sigma$），可叠加分数倾斜上限。
- **Fixture 与验收**：5 只标的分 2 箱（`[0.6, 0.4]`，箱内等权 → 权重 `[0.3, 0.3, 0.2, 0.2, 0]`）；2 资产波动率 `2%` 与 `4%` 时逆波权重为 `2/3` 与 `1/3`；参数扰动（改变分箱比例）结果可复现。

---

## 6. M16 `attribute`：多层绩效归因与研究反馈

### 6.1 契约（`attribution/contracts.py` 与 `domain/attribution.py`）

```python
class AttributionReport(BaseModel):
    envelope: ArtifactEnvelope
    account_id: str
    period: tuple[date, date]
    basis: Literal["actual_ledger", "backtest", "paper"]
    benchmark_id: str
    total_active_return_bps: float
    trade_attribution: dict[str, Any]     # 期初持仓收益 + 新成交收益 - 成本
    factor_attribution: dict[str, Any]    # {factor_name: contribution_bps}, specific_bps, cost_bps, cash_bps, residual_bps
    risk_attribution: dict[str, Any]      # {factor_name: {"mcr": float, "ccr": float}}, specific_ccr, total_vol
    brinson_attribution: dict[str, Any]   # allocation_bps, selection_bps, interaction_bps
    cost_attribution: dict[str, Any]      # commission, stamp_tax, transfer_fee, slippage, impact, unfilled_opportunity_cost
    linking_method: Literal["geometric", "carino", "menchero"]
    residual_threshold_bps: float
    status: Literal["reconciled", "residual_exceeded"]
```

### 6.2 计算公式与勾稽（`attribution/_attr_*.py`, `_linking.py`）
1. **输入统一**：实际账本持仓与成交、费用、公司行动、基准成分权重、同期 `RiskSnapshot`（期初暴露 $X_{t-1}$、因子收益 $f_t$、特异收益 $u_t$）。
2. **因子收益归因**：
   $$r_p - r_b = \sum_k (w_p - w_b)^\top X_{:,k} f_k + (w_p - w_b)^\top u + r_{\text{cash}} - c_{\text{cost}} + \epsilon$$
   逐项输出基点（`1 bp = 0.0001`）贡献；**风格 `+40` bps + 特异 `+20` bps + 成本 `-10` bps，无其他项时净超额必须为 `+50` bps**。
3. **风险归因（维度严格对齐）**：令主动权重向量 $d = w_p - w_b \in \mathbb{R}^N$，因子暴露向量 $x = X^\top d \in \mathbb{R}^K$（$X \in \mathbb{R}^{N \times K}$），组合波动 $\sigma_p = \sqrt{d^\top \Sigma d} = \sqrt{x^\top F x + d^\top \Delta d}$：
   - 因子边际与成分风险贡献：$\mathrm{MCR}_k = \frac{(F x)_k}{\sigma_p}$，$\mathrm{CCR}_k = x_k \mathrm{MCR}_k = \frac{x_k (F x)_k}{\sigma_p}$；
   - 特异成分风险贡献：$\mathrm{CCR}_{\text{specific}} = \frac{d^\top \Delta d}{\sigma_p} = \frac{\sum_i d_i^2 \Delta_i}{\sigma_p}$；
   - 可加总校验：$\sum_k \mathrm{CCR}_k + \mathrm{CCR}_{\text{specific}} = \frac{x^\top F x + d^\top \Delta d}{\sigma_p} = \sigma_p$。（禁止将 $K$ 维因子暴露 $x$ 与 $N \times N$ 资产协方差 $\Sigma$ 直接相乘。）
4. **Brinson 归因**：按同一 PIT 行业版本计算配置（Allocation）、选择（Selection）、交互（Interaction）；与结构化因子归因并列输出，二者差异记录为暴露口径差异，不强行平均。
5. **成本归因**：分列佣金、印花税、过户费、滑点、冲击与未成交机会成本（仅归因，不进优化目标）。
6. **多期链接与残差门禁**：多期收益采用几何链接（或 Carino/Menchero 对数链接，配置显式指定），禁止简单相加日贡献。每期计算 `residual_bps`，若 $|\text{residual\_bps}| > \text{residual\_threshold\_bps}$（默认 `5 bps`），`status="residual_exceeded"`，停止发布“已解释”结论并输出差异样本。
7. **反馈闭环**：成本偏差生成 `CostModelSnapshot` 新版本的校准建议；风险偏差生成新风险模型实验；因子归因生成新研究假设。所有反馈只追加新实验/新版本，**禁止回写历史快照**。

### 6.3 Fixture 与验收（`examples/attribute/`）
- **50 bps 勾稽**：构造主动暴露 × 因子收益合计 `+40 bps`、特异贡献 `+20 bps`、成本 `-10 bps`、现金与残差 `0` → `total_active_return_bps = 50.0`，`status="reconciled"`。
- **风险可加总**：3 资产 2 因子组合，验证 `sum(CCR) + CCR_specific ≈ sigma_p`（容差 `1e-10`）。
- **残差超标**：人为漏记一笔费用，残差超过 `5 bps` → `status="residual_exceeded"`，`verify` 预期失败用例命中。

---

## 7. 集成测试与简单策略跳过路径验证

1. **模型阶梯对照（`tests/e2e/test_p3_model_ladder.py`）**：在相同 P0 快照、股票池、P2 引擎与成本下运行 A0 → A1 → A2，输出净超额、IR、最大回撤、换手与暴露对照，结论写入 `docs/adr/0005-p3-model-and-risk-selection.md`。
2. **简单策略跳过路径（`tests/e2e/test_simple_strategy_bypass.py`）**：
   - 输入：M07 `AlphaScore`（未经 M12）；
   - 构建：`portfolio_builder="topk_equal_weight"`（未经 M13/M14/M15）；
   - 执行：M11 正式回放 + M16 交易/成本/Brinson 归因（不依赖 `RiskSnapshot` 的因子风险视图自动标记 `skipped`）；
   - 断言：全流程退出码 `0`，无任何“缺少 ForecastSnapshot/RiskSnapshot”的报错，也不生成占位用的伪模型产物。
3. **优化路径集成（`tests/contracts/test_p3_chain.py`）**：M12 `ExpectedReturn` + M13/M14 `RiskSnapshot` + M09 `CostModelSnapshot` + M10 `AccountSnapshot` → M15 `OptimizeResult` → M11 回放 → M16 因子/风险归因。

## 8. Agent 任务拆分（Handoff Task Cards）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T3.1** | 定义 M12–M16 领域模型与端口（`ForecastModel`/`RiskModel`/`PortfolioOptimizer`/`Attributor`）及构建器注册表 | P1, P2 | 否（先行冻结契约） |
| **T3.2** | 实现 M12 `forecast`：成熟标签过滤、Purged K-Fold、Ridge/LightGBM 适配、滚动线性校准、推理门禁、examples/tests | T3.1 | 与 T3.3/T3.4/T3.6 并行 |
| **T3.3** | 实现 M13 `risk`：R0/R1/R2 阶梯、Qlib 协方差适配、期限缩放、PSD 校验、examples/tests | T3.1 | 与 T3.2 并行 |
| **T3.4** | 实现 M14 `barra`：PIT 描述子、WLS 行业约束、因子协方差、特异收缩、偏差/突破率验证、examples/tests | T3.3（共享 RiskSnapshot） | 与 T3.2/T3.6 并行 |
| **T3.5** | 实现 M15 `optimize`：Cholesky + 特异风险 DCP 表达、固定费用预留约束、不可交易数量约束、不可行诊断、取整复核、受控降级，以及 Top-K / 规则化权重（`_rule_based.py`）/ 约束优化三种构建器、`test_cvxpy_solvers.py`、examples/tests | T3.2, T3.3 | 否 |
| **T3.6** | 实现 M16 `attribute`（独立 `attribution` 包）：交易/因子/风险（维度对齐的 MCR/CCR）/Brinson/成本归因、几何链接、残差门禁、examples/tests | T3.1（风险归因联调需 T3.3/T3.4） | 大部分可与 T3.2–T3.5 并行 |
| **T3.7** | 模型阶梯 E2E、简单策略跳过路径 E2E、ADR 0005 与阶段验收 | T3.2–T3.6 | 否 |

## 9. 阶段完成检查清单

- [ ] `models`、`risk`、`portfolio`、`attribution` 业务包未直接导入 `qlib` 或 `cvxpy`，框架调用全部位于 `adapters/`；`research` 不依赖 `portfolio`/`execution`。
- [ ] 训练集不包含 `label_available_time > fit_cutoff` 的样本；同一交易日股票不跨训练/验证折；模型与因子/策略共用统一 `LifecycleState`。
- [ ] 未校准 `AlphaScore` 无法进入 M15；优化失败不会静默返回等权或上期目标；CVXPY 风险项含 Cholesky 因子项与特异对角项，无 `cp.sqrtm`。
- [ ] 权重和约束使用固定费用预留，取整后按精确费用复核现金；停牌持仓数量在优化前后严格不变。
- [ ] 风险归因满足 $\sum_k \mathrm{CCR}_k + \mathrm{CCR}_{\text{specific}} = \sigma_p$；归因残差超阈值时停止“已解释”结论；简单策略跳过路径 E2E 通过。
- [ ] 5 个模块 `verify` / `test` 全部离线通过，`uv run lint-imports` 无违规。
