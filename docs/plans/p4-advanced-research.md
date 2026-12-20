# P4 实施方案：因子指数、因子择时与多策略资金配置（M17–M19）

> 对应架构：`docs/quant-workspace.md` §1.3、§3.1–§3.4、§9、§14、§15.3（P4）、§16
> 前置条件：P1–P3 基线稳定（需要 M07 `AlphaScore`、M13/M14 `RiskSnapshot`、M15 CVXPY 优化接口与 M11/M16 回测归因作为对照）。
> 注意：本阶段为**按需启用的独立高级研究模块**。单策略模拟盘无需等待本阶段，可从 M11 直接进入 [P5（M20–M21）](p5-oms-paper.md)。

## 0. 阶段目标、范围与出口门禁

### 0.1 目标
交付三个相互独立、可单独启用或关闭的研究与配置能力：
1. **M17 `factor-index`**：可复算的纯因子 / 纯多头 / Smart Beta 指数序列，用于因子比较、拥挤观察与择时输入；
2. **M18 `timing`**：作用于优化器因子预期收益或暴露带宽的因子择时（默认关闭），输出 `FactorTilts`；
3. **M19 `allocate`**：在账户层对多个策略 sleeve 分配资金与风险预算，支持满足原子条件的多策略内部净额（`AllocationPlan`）。

### 0.2 明确不做（Non-goals）
- 不在策略层互相修改 Alpha 分数；M18 不直接篡改 `AlphaScore`，M19 不替代各策略自己的组合构建器。
- 研究用多空纯因子组合（允许负权重）**禁止送单**，不得进入 M11 交易回放或 M20 OMS 的真实/模拟委托流。
- 不实现账户级跨策略联合大优化器（除非后续另立 ADR 证明必要）；Allocator 只输出额度、风险预算与净额指令。
- 不引入 `riskfolio-lib` 作为运行依赖（仅作口径参考）。

### 0.3 阶段出口门禁
1. `factor-index`、`timing`、`allocate` 三模块在断网、无令牌、空目录下 `verify` 与 `test` 退出码均为 `0`。
2. M17：起点 `1,000`、净收益 `1%` → 指数 `1,010`；研究多空组合送单被硬拦截；再平衡后实际暴露核验失败时标记异常并阻断下游择时更新。
3. M18：全部乘子为 `1` 时逐分位复现基线；净收益 `1.2%` 对 `1.1%` 的差为 `10` bps；未启用配置下 `FactorTilts` 严格为中性。
4. M19：同账户同标的买 `300`、卖 `200`，满足原子条件时对外仅买 `100` 且子账可复算；卖腿因可卖量不足被拒时，买腿不得单独成交。

## 1. 目录落位

| 包 / 目录 | 新增文件 | 职责 |
|---|---|---|
| `src/quant/domain/` | `factor_index.py`, `timing.py`, `allocation.py` | `FactorIndexSeries`、`FactorTilts`、`AllocationPlan`、净额指令领域模型 |
| `src/quant/ports/` | `factor_index.py`, `factor_timer.py`, `allocator.py`, `netting.py` | 纯 Protocol 接口 |
| `src/quant/portfolio/` | `_factor_index.py`, `_timing_signals.py`, `_timing_validate.py`, `_allocate.py`, `_allocate_cov.py`, `_netting.py`（统一在 `portfolio/api.py`/`contracts.py` 导出） | M17 指数构建、M18 择时信号与验证、M19 资金/风险预算分配与内部净额（M18 归 `portfolio`，避免 `research → portfolio` 反向依赖） |
| `examples/` | `factor-index/`, `timing/`, `allocate/` | 模块独立 Fixture 与期望表（均含参数扰动场景） |
| `tests/` | `modules/{factor_index,timing,allocate}/`, `contracts/test_p4_chain.py` | 单元/契约/安全拦截测试 |

**CLI 入口名映射**：`factor-index`（M17）、`timing`（M18）、`allocate`（M19）。注意 Python 包目录使用下划线 `tests/modules/factor_index/`。

---

## 2. M17 `factor-index`：可复算因子指数

### 2.1 契约（`portfolio/contracts.py` 与 `domain/factor_index.py`）

```python
class FactorIndexSpec(BaseModel):
    index_id: str
    version: str
    target_factor: str                      # 如 "value_bp" 或 "momentum_12_1"
    form: Literal["research_long_short", "long_only", "smart_beta"]
    exposure_matrix_source: Literal["M13", "M14"]
    neutralized_factors: list[str]          # 需压到 0 暴露的其他风格/行业因子
    zero_exposure_band: float = 0.05        # 严格 0 不可行时的事先声明带宽
    max_single_weight: float = 0.05         # long_only / smart_beta
    turnover_buffer: float = 0.10           # 再平衡缓冲带
    max_participation: float = 0.10
    rebalance_schedule: Literal["monthly_last_session", "quarterly"] = "monthly_last_session"
    base_value: float = 1000.0
    cost_model_id: str

class FactorIndexSeries(BaseModel):
    envelope: ArtifactEnvelope
    index_id: str
    spec_version: str
    form: str
    tradable: bool                          # research_long_short 恒为 False
    order_routing_allowed: Literal[False]   # 首期所有因子指数默认不直接送单，需独立策略审批
    base_value: float
    # 序列表：session_id, index_value, gross_return, net_return, turnover, fee_bps, status, anomaly_reason
    # 成分表：rebalance_date, instrument_id, weight, post_exposures(JSON), exposure_check_passed
```

### 2.2 构建算法（`portfolio/_factor_index.py`）
1. **研究多空纯因子组合**（`form="research_long_short"`，`tradable=False`）：
   $$\min_w w^\top \Sigma w \quad \text{s.t.} \quad w^\top X_{:,j} = 1,\quad w^\top X_{:,k} = 0 \;\; (k \ne j)$$
   其中 $\Sigma = X F X^\top + \Delta$ 来自 M13/M14 同期 `RiskSnapshot`。复用 M15 的 CVXPY 适配器求解（允许 $w_i < 0$）。
   **安全硬门禁**：该形态产物 `tradable=False`；若任何下游将其传入 `ParentOrderIntent` 生成或 `BacktestEngine` 交易回放，直接抛 `FACTOR_INDEX_NOT_TRADABLE`（退出码 `1` 或启动拒绝 `2`）。仅允许用 M16 的抽象收益核算接口计算指数收益。
2. **纯多头因子组合**（`form="long_only"`）：加入 $w_i \ge 0$、$\sum w_i = 1$、单票上限、流动性/参与率约束、换手缓冲带与现金约束，最大化目标因子暴露（或最小化跟踪误差）。
3. **严格零暴露不可行处理**：若因纯多头约束导致非目标因子无法精确压到 `0`，使用 `zero_exposure_band` 作为不等式约束 $|w^\top X_{:,k}| \le \text{band}$；求解后报告**实际暴露**与纯度损失，禁止隐藏。
4. **再平衡与事后核验**：
   - 按 `rebalance_schedule` 在调仓日收盘后计算目标权重，下一可交易窗口按原价与真实成本核算指数收益；
   - 非调仓日成分权重随价格漂移，指数点位按净收益复利推进：$I_t = I_{t-1}(1 + r_{t,\text{net}})$；
   - 每次再平衡事后核验目标暴露 $\approx 1$（或在带宽内）及其他因子暴露带宽；不合格则 `status="anomaly"` 并写入 `anomaly_reason`，**禁止更新下游 M18 择时信号**（沿用上一有效点位或标记缺失，由政策显式声明）。

### 2.3 Fixture 与验收（`examples/factor-index/`）
- **点位计算**：起点 `1000.0`，第一期扣费后净收益 `0.01`（`1%`）→ `index_value = 1010.0`。
- **纯因子暴露**：3 因子（目标 + 2 个中性化因子）、10 只标的合成 `X` 与 `F, Δ`，验证解满足 $w^\top X_j \approx 1$、其余 $\approx 0$，且组合方差在可行域内最小。
- **送单拦截**：将 `research_long_short` 指数成分转换为 `ParentOrderIntent` → 命中 `FACTOR_INDEX_NOT_TRADABLE`。
- **异常阻断择时**：注入一个再平衡后暴露超出带宽的样本，`exposure_check_passed=False`，下游 M18 拒绝消费该期信号。

---

## 3. M18 `timing`：因子择时信号与样本外验证

### 3.1 契约（`portfolio/contracts.py` 与 `domain/timing.py`）

```python
class TimingConfig(BaseModel):
    enabled: bool = False                   # 默认关闭
    target_factors: list[str]
    signals: list[dict[str, Any]]           # valuation_spread / factor_momentum / macro_regime / crowding_switch
    tilt_bounds: dict[str, tuple[float, float]]  # 如 {"value_bp": [0.5, 1.5]}
    max_monthly_change: float = 0.25        # 单次调仓乘子最大变化幅度
    rebalance_frequency: Literal["monthly"] = "monthly"
    macro_publish_lag_days: int = 15        # 宏观数据保守可见延迟（叠加 DataPortal PIT）
    neutral_on_breach: bool = True

class FactorTilts(BaseModel):
    envelope: ArtifactEnvelope
    config_digest: str
    decision_time: AwareDatetime
    enabled: bool
    # 长表列：decision_time, factor_name, signal_values(JSON), raw_multiplier, applied_multiplier,
    #         action_on_optimizer("expected_return_scale"|"exposure_band"), available_time, reason
```

### 3.2 信号定义与实现（`portfolio/_timing_signals.py`）
| 信号 | 计算方法 | PIT / 稳健性要求 |
|---|---|---|
| 估值价差 `valuation_spread` | 因子多头侧与空头侧 BP/EP 中位数之差的历史滚动分位（如 5 年窗口） | 与价值因子定义内生相关，报告中必须披露重叠暴露；财报数据走 M02 PIT 可见性 |
| 因子动量 `factor_momentum` | M17 因子指数过去 6–12 个月收益，剔除最近 1 个月 | 样本少，必须做窗口参数敏感性（6/9/12 月） |
| 宏观状态 `macro_regime` | 利率、信用利差、通胀、货币供应、市场波动状态 | `available_time >= publish_time + macro_publish_lag_days`；使用当时可见版本，禁止后期修订值回填 |
| 拥挤度 `crowding_switch` | 因子暴露离散度、成交占比、持仓重合度、换手分位 | 默认作为**风险开关**（降倾斜上限），不直接作为反向 Alpha |

### 3.3 作用方式与验证纪律（`portfolio/_timing_validate.py`）
1. **作用接口**：`FactorTilts` 仅输出优化器的因子预期收益缩放系数或因子暴露带宽调整量；**不直接修改 M07/M12 的 `AlphaScore`**。
2. **中性复现**：`enabled=false` 或全部 `applied_multiplier == 1.0` 时，下游组合权重、净值与基线逐项相等（容差 `1e-12`）。
3. **启用门禁**（全部满足才允许在 `config.yaml` 中开启，否则退出码 `2`）：
   - 月度调仓，`tilt_bounds` 与 `max_monthly_change` 已显式配置；
   - 滚动样本外扣费后净贡献 `> 0`，且优于**固定倾斜基线**（如固定 `1.2` 倍）；
   - 经 M06 多重检验校正（Holm/BH）后显著；
   - 独立归因报告已生成（M16）。
4. **失效回退**：连续观察期（默认 6 个月，配置显式登记）不达标时，乘子回到中性 `1.0`（`reason="neutral_on_underperformance"`）；**禁止自动更换参数重试**，重新启用必须新建版本并走人工审批。
5. **基点差核算**：同期对比中，择时组合净收益 `1.2%`（`0.012`）对基线净收益 `1.1%`（`0.011`），差值严格为 `+10` bps（`0.001`）。

### 3.4 Fixture 与验收（`examples/timing/`）
- **全 1 乘子复现基线**：对同一 M17 指数序列与基线组合，`multiplier=1.0` 时净值序列逐项一致。
- **10 bps 差值**：构造两期收益路径，验证 `0.012 - 0.011 = 0.001`（`10 bps`）。
- **宏观修订拦截**：某月宏观指标初值与修订值不同，`decision_time` 早于修订可见时间 → 只能读取初值。
- **自动调参禁止**：连续不达标触发中性回退后，检查代码路径无任何参数网格重搜行为，仅输出回退事件。

---

## 4. M19 `allocate`：多策略资金配置与原子内部净额

### 4.1 契约（`portfolio/contracts.py` 与 `domain/allocation.py`）

```python
class SleeveInput(BaseModel):
    strategy_id: str
    sleeve_account_view: str                # 子账标识
    target_portfolio_artifact_id: str       # 各策略自行构建的 TargetPortfolio
    expected_risk: float                    # 同期限预期波动率（与协方差对角线一致性校验）
    covariance_source: dict[str, Any]       # {"type": "look_through", "risk_artifact_id": "..."} 或 {"type": "nav_returns", "nav_series_artifact_id": "...", "window_sessions": 120}
    expected_return: float | None = None    # 已校准或 None（None 时仅用风险预算）
    capacity_cny: Decimal
    exit_days: float
    current_drawdown: float                 # 正数表示回撤幅度，如 0.08
    self_reported_confidence: float | None = None  # 仅记录，未经统一校准不参与比较

class AllocationPlan(BaseModel):
    envelope: ArtifactEnvelope
    account_id: str
    decision_time: AwareDatetime
    sleeves: list[dict[str, Any]]           # strategy_id, capital_quota_cny, risk_budget, min/max_weight, drawdown_tier, rationale
    account_checks: dict[str, Any]          # 合并后总敞口、现金、杠杆、集中度、行业暴露
    netting_instructions: list[dict[str, Any]]  # instrument_id, external_side, external_qty, legs[{strategy_id, side, qty}], atomic_reserved

class InternalNettingRequest(BaseModel):
    account_id: str
    snapshot_id: str                        # 同一决策/估值快照
    legs: list[dict[str, Any]]              # strategy_id, instrument_id, side, quantity
```

### 4.2 配置原则与求解（`portfolio/_allocate.py`）
1. **Sleeve 协方差估计（`portfolio/_allocate_cov.py`）**：标量 `expected_risk` 不足以估计相关性，必须按 `covariance_source` 计算 $S \times S$ 的 sleeve 协方差矩阵 $\Sigma_{\text{sleeve}}$（$S$ 为策略数）：
   - **穿透法（`look_through`，优先）**：用各 sleeve 当期持仓权重 $w^{(s)}$ 与同一决策时点的 M13/M14 `RiskSnapshot` 计算 $\text{Cov}(s, t) = (w^{(s)})^\top \Sigma_{\text{asset}} w^{(t)}$；
   - **净值收益法（`nav_returns`，无风险快照时的回退）**：用截至决策时点已发布的各 sleeve 日频净值收益序列（窗口默认 `120` 日、最少 `60` 个观测，缺失日对齐剔除）计算样本协方差并做 Ledoit–Wolf 收缩；观测不足报 `ALLOC_COV_INSUFFICIENT`，禁止假设相关系数为 0。
2. **风险预算为主、资金比例为辅**：默认采用等风险贡献（ERC）或预声明风险预算 $b_s$（$\sum b_s = 1$），用 CVXPY 求解各 sleeve 风险贡献 $\mathrm{RC}_s = w_s (\Sigma_{\text{sleeve}} w)_s / \sigma_{\text{acct}}$ 逼近 $b_s \sigma_{\text{acct}}$；高相关策略（相关系数 `> 0.8`）合并计算边际风险，避免重复放大同一敞口。
3. **容量与退出约束**：$K_s \le \text{capacity\_cny}_s$ 且 $K_s \le \text{exit\_capacity}_s$；资金总和不超过账户可用净资产。
4. **回撤降险阶梯**：当 `current_drawdown` 进入预登记区间（如 `[5%, 10%)` 降险 25%，`>= 10%` 降险 50%）时，按阶梯缩减该 sleeve 风险预算；恢复必须经人工确认事件解锁，不自动加仓。
5. **合并账户复核**：将各 sleeve 目标合并后，统一检查账户级总敞口、现金、杠杆（$\le 1$）、单票/行业集中度与可交易状态；不合格时按预声明顺序压缩最高风险/最低流动性 sleeve。
6. **置信度隔离**：`self_reported_confidence` 不参与跨策略权重计算，除非提供统一校准曲线版本。

### 4.3 内部净额与原子预留（`portfolio/_netting.py`）
1. **净额条件（缺一不可）**：
   - 同一 `account_id`、同一 `instrument_id`、方向相反；
   - 所有参与净额的腿基于**同一 `snapshot_id`** 同时通过 M09 预检（状态、整手、价格带）；
   - 资金与可卖量在账本（M10）中通过 `ports.UnitOfWork` 以单个原子事务完成预留（`CashReserved` / `PositionIntent` / `SellableReserved`，写入 `frozen_sellable_quantities`）。
2. **净额计算**：账户外部净委托数量 = `sum(buy_qty) - sum(sell_qty)`。例如同账户策略 S1 买 `300` 股、S2 卖 `200` 股 → 对外仅提交买入 `100` 股；内部子账分别记录 S1 `+300`、S2 `-200`（S2 实际交付 `200` 股给 S1，内部划转价格按同一成交价记账），子账持仓与盈亏可独立复算。
3. **一腿被拒的处理**：若 S2 卖腿因可卖量不足（如当日买入 T+1 未结转）未通过预检，**禁止仅让 S1 买腿按净额逻辑或单独成交**（防止策略间风险敞口错配与隐式杠杆）：
   - 该标的本次净额组整体标记 `netting_rejected`，不生成任何外部委托；
   - 输出结构化原因 `ALLOC_NETTING_LEG_REJECTED`，指明失败腿及原因；只有各策略授权显式声明“允许独立执行”时，才在不使用净额的前提下分别重新走完整风控与资金检查（默认关闭）。
4. **无净额机会**：同向委托不内部对冲，按各策略子单分别预留并汇总。

### 4.4 Fixture 与验收（`examples/allocate/`）
- **ERC 与回撤阶梯**：3 个 sleeve，波动率分别为 `10%`、`20%`、`20%`（后两者相关 `0.9`），验证等风险预算下低波 sleeve 获得更高资金额度，高相关 sleeve 合并计入边际风险；触发 `8%` 回撤的 sleeve 风险预算按阶梯下调。
- **300 买 / 200 卖净额**：S1 买 `300`、S2 卖 `200`，S2 可卖量充足且同快照通过预检 → 对外 `BUY 100`，子账 S1 `+300`、S2 `-200`，内部现金划转平衡。
- **卖腿可卖不足拦截**：S2 可卖量仅 `100`（需卖 `200`），卖腿被拒 → 对外委托数为 `0`，S1 的 `300` 股买单**不得**单独成交，报 `ALLOC_NETTING_LEG_REJECTED`。

---

## 5. 跨模块契约测试（`tests/contracts/test_p4_chain.py`）

1. M14 `RiskSnapshot` + M07 `AlphaScore` → M17 `FactorIndexSeries`（纯因子与纯多头两种形态）→ M18 `FactorTilts` → M15 `OptimizeResult` 对照基线。
2. 两个独立的 M08/M15 子组合 → M19 `AllocationPlan` → 净额指令（模拟 M10 预留接口）→ 验证账户级敞口与原子拒绝逻辑。
3. 全程验证：研究多空因子指数无法进入 M11/M20 委托流。

## 6. Agent 任务拆分（Handoff Task Cards）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T4.1** | 定义 M17–M19 领域模型与端口（`FactorIndexSeries`/`FactorTilts`/`AllocationPlan`/`InternalNettingRequest`） | P3 | 否（先行冻结契约） |
| **T4.2** | 实现 M17 `factor-index`：纯因子 QP、纯多头约束、暴露带宽与事后核验、送单硬拦截、examples/tests | T4.1 | 与 T4.3/T4.4 并行 |
| **T4.3** | 实现 M18 `timing`（位于 `portfolio`）：四类信号（宏观取自 `get_macro_series`）、PIT 宏观滞后、倾斜边界与步长、中性复现、失效回退与启用门禁、examples/tests | T4.1（联调需 T4.2） | 与 T4.2/T4.4 并行 |
| **T4.4** | 实现 M19 `allocate`：穿透/净值收益协方差估计（`_allocate_cov.py`）、ERC/风险预算 CVXPY、高相关合并、回撤阶梯、基于 `UnitOfWork` 的原子净额与一腿拒绝拦截、examples/tests | T4.1 | 与 T4.2/T4.3 并行 |
| **T4.5** | Tier 2 契约测试、可选模块独立启停验证与阶段验收 | T4.2–T4.4 | 否 |

## 7. 阶段完成检查清单

- [ ] M17 研究多空指数任何送单尝试均被拒绝；暴露核验异常会阻断 M18 信号更新。
- [ ] M18 位于 `portfolio` 包且默认关闭，全 `1` 乘子逐分位复现基线；不达标仅回退中性，不自动重搜参数。
- [ ] M19 协方差来自穿透持仓或 PIT 净值收益收缩估计；净额仅在“同快照 + 双腿预检通过 + `UnitOfWork` 原子预留”下发生；一腿被拒时另一腿绝不单独成交。
- [ ] 3 个模块 `verify` / `test` 全部离线通过，`uv run lint-imports` 无违规；未新增非必需第三方依赖。
