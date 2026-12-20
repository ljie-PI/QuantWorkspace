# P5 实施方案：订单管理系统（OMS）与连续模拟盘（M20–M21）

> 对应架构：`docs/quant-workspace.md` §1.3、§3.1–§3.4、§12、§15.2、§15.3（P5）、§16
> 前置条件：**仅需 P2 通过**（M08 冻结目标 → M11 回放验收 → 本阶段）。无需等待 P3（M12–M16）或 P4（M17–M19），简单单策略可直接沿此路径进入模拟盘；复杂策略在 P3 验收后复用同一入口。

## 0. 阶段目标、范围与出口门禁

### 0.1 目标
交付事务性订单状态机、父子单幂等、执行时点重估、可选时间切片、盘前/盘中/日终风控与 Kill Switch（M20），以及由实时/录像行情驱动、可断点重放、每日与 M11 回放核对成交偏差的连续模拟盘（M21）。验证“工程与执行一致性”，不把模拟盘稳定运行解释为收益保证。

### 0.2 明确不做（Non-goals）
- 不向任何真实券商柜台发送委托（属于 P6）；`PaperTradingVenue` 与真实通道在类型与配置上硬隔离。
- 在未验证分钟成交量分布与实时行情质量前，不启用 TWAP/VWAP/POV；首期仅交付限价单与简化时间切片，开盘集合竞价单独验证。
- Kill Switch 只暂停新开仓；已有持仓的强制处置由独立预案与授权决定，不在 Kill Switch 中隐式清仓。

### 0.3 阶段出口门禁
1. `oms`、`paper` 两模块在断网、无令牌、空目录下 `verify` 与 `test` 退出码均为 `0`。
2. 五个切片各受理一次；同一切片重试不重复下单；同一成交回报回放不重复记账。
3. 进程崩溃重启后重放事件日志，现金、持仓、可卖量与订单状态完全一致；注入一笔账实差额会触发报警并暂停相关交易。
4. 故障注入（断线、重复回报、乱序回报、延迟、部分成交、数据缺口）均有预期行为与审计记录。
5. 同一交易日回放样本上，M21 输出与 M11 回放的成交偏差报告（未成交原因、价格偏离、费用差）在预登记阈值内；超阈值时正确阻断“模拟盘稳定”结论。

## 1. 目录落位

| 包 / 目录 | 新增文件 | 职责 |
|---|---|---|
| `src/quant/domain/` | `oms.py`, `venue.py`, `risk_control.py`, `paper.py` | `ParentOrderIntent`/`ParentOrder`/`ChildOrder`、`VenueAck`/`VenueHealth`、订单状态机、场所事件、Kill Switch、日报模型 |
| `src/quant/ports/` | `execution_venue.py`, `order_manager.py`, `quote_feed.py`, `kill_switch.py` | `ExecutionVenue`、`OrderManager`、`QuoteFeed`、`RiskMonitor` 协议 |
| `src/quant/execution/` | `_position_diff.py`, `_oms_machine.py`, `_oms_store.py`, `_slicing.py`, `_recovery.py`, `_pretrade.py`, `_intraday.py`, `_kill_switch.py`, `_paper_runner.py`, `_deviation.py` | M20–M21 私有实现（公开接口仍只经 `api.py`/`contracts.py`） |
| `src/quant/adapters/` | `quotes/{recorded,tushare_rt,akshare_rt}.py`, `venue/simulated.py` | 录像/实时行情适配器；`PaperTradingVenue` 唯一落位于 `adapters/venue/simulated.py` |
| `examples/` | `oms/`, `paper/` | 模块独立输入、录像行情、独立对账单与期望表（含参数扰动场景） |
| `tests/` | `modules/{oms,paper}/`, `contracts/{test_p5_chain.py,adapters/test_simulated_venue.py}`, `e2e/test_m11_to_paper.py`, `e2e/test_paper_fault_injection.py` | 状态机、幂等、崩溃恢复、场所契约、故障注入与偏差对照测试 |
| `docs/runbooks/` | `paper-operations.md`, `kill-switch-and-recovery.md` | 模拟盘运行、日终对账、Kill Switch 与恢复手册 |

**事务性事件存储**：复用 P0/P2 的 SQLite（WAL，`synchronous=FULL`，单写者）。订单事件、账本事件与风控审计在同一数据库文件中通过单事务原子提交，确保“订单状态迁移 + 资金/持仓预留 + 账本记账”不会出现半提交状态。

---

## 2. M20 `oms`：订单流水线、状态机与恢复

### 2.1 契约（`execution/contracts.py` 与 `domain/oms.py`, `domain/venue.py`）

```python
class ParentOrderIntent(BaseModel):
    """父单级委托意图（对应架构 §12.1 OrderIntent 的父单部分；子单身份由 ChildOrder 持有）。"""
    account_id: str
    strategy_id: str
    decision_id: str
    parent_order_id: str
    instrument_id: str
    side: Literal["buy", "sell"]
    quantity: int
    order_type: Literal["limit", "market_sim"]
    limit_price: Decimal | None
    valid_from: AwareDatetime
    valid_until: AwareDatetime
    created_at: AwareDatetime
    rule_registry_id: str
    mandate_id: str
    parent_seq: int = 1
    idempotency_key: str                    # f"{strategy_id}:{decision_id}:{instrument_id}:{side}:{parent_seq}"

class ChildOrder(BaseModel):
    child_order_id: str
    parent_order_id: str
    child_seq: int
    idempotency_key: str                    # f"{parent_order_id}:{child_seq}"
    quantity: int                           # 切片数量不同不得共享幂等键
    limit_price: Decimal | None
    state: OrderState
    external_order_id: str | None = None
    filled_quantity: int = 0
    avg_fill_price: Decimal | None = None

class OrderState(str, Enum):
    CREATED = "CREATED"
    RISK_APPROVED = "RISK_APPROVED"
    SUBMITTED = "SUBMITTED"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    UNKNOWN = "UNKNOWN"
    NOT_FOUND_CONFIRMED = "NOT_FOUND_CONFIRMED"  # 外部查询确认柜台无此委托的审计终态
    ERROR = "ERROR"

class VenueAck(BaseModel):
    client_order_id: str
    accepted: bool
    external_order_id: str | None = None
    ack_at: AwareDatetime
    reason_code: str | None = None
    raw_ref: str | None = None              # 原始回报文件/消息引用

class VenueHealth(BaseModel):
    venue_id: str
    connected: bool
    terminal_version: str | None = None
    last_heartbeat_at: AwareDatetime | None = None
    latency_ms: int | None = None
    detail: str | None = None

class VenueEvent(BaseModel):
    event_id: str                           # 场所唯一事件/成交号
    external_order_id: str | None
    client_order_id: str                    # 对应 child idempotency_key
    event_type: Literal["ack", "partial_fill", "fill", "reject", "cancel_ack", "expire", "status_change"]
    occurred_at: AwareDatetime
    received_at: AwareDatetime
    fill_price: Decimal | None = None
    fill_quantity: int = 0
    fee: Decimal = Decimal("0")
    reason_code: str | None = None
    sequence_no: int | None = None          # 场所回报序号（用于乱序检测）

class ExecutionVenue(Protocol):
    venue_id: str
    def submit(self, order: ChildOrder) -> VenueAck: ...
    def cancel(self, child_order_id: str) -> None: ...
    def query_open_orders(self, account_id: str) -> list[dict[str, Any]]: ...
    def query_fills(self, account_id: str, session_id: str) -> list[VenueEvent]: ...
    def query_account(self, account_id: str) -> AccountSnapshot: ...
    def health(self) -> VenueHealth: ...
```

### 2.2 订单流水线与执行时点重估（`execution/_position_diff.py`, `_paper_runner.py`）
```text
TargetPortfolio（有效窗口内）
  → 执行时点重估：按当时可见价格计算账户总资产；读取同一估值时点的持仓、现金、可卖量
  → PositionDiff：目标权重 × 执行时资产 → 目标股数 → 整手取整 → 与当前持仓求差
  → ParentOrder / ParentOrderIntent（生成幂等键，SQLite 唯一约束去重）
  → PreTradeRiskCheck（M09 规则 + 授权 + 数据/模型批准状态 + 重复单检查）
  → OMS 状态机（CREATED → RISK_APPROVED）
  → ExecutionAlgorithm（限价单笔 或 简化时间切片，生成 child_seq）
  → ExecutionVenue.submit → VenueEvent → M10 Ledger → 日终 Reconciliation
```
- **禁止使用过期的决策时持仓快照**：即使 `TargetPortfolio` 在 T 日盘后生成，T+1 执行时也必须重新读取当时持仓、现金、可卖量与价格计算差额。
- **目标有效窗口与价格漂移**：当前时间不在 `[valid_from, valid_until)` 内，或执行价相对决策价偏离超过 `InvestmentMandate.price_drift_threshold` 时，严格按授权执行 `recompute` / `skip` / `proceed_as_is`，并把触发阈值、当时价格与采取动作写入订单审计事件。

### 2.3 状态机与幂等（`execution/_oms_machine.py`, `_oms_store.py`）
1. **合法迁移表**（代码中用显式字典声明，非法迁移抛 `OMS_INVALID_TRANSITION`）：
   - `CREATED → RISK_APPROVED | REJECTED`
   - `RISK_APPROVED → SUBMITTED | CANCELLED | EXPIRED`
   - `SUBMITTED → ACKNOWLEDGED | PARTIALLY_FILLED | FILLED | REJECTED | UNKNOWN | ERROR`
   - `ACKNOWLEDGED → PARTIALLY_FILLED | FILLED | CANCELLED | EXPIRED | UNKNOWN | ERROR`
   - `PARTIALLY_FILLED → FILLED | CANCELLED | REJECTED | EXPIRED | UNKNOWN`（允许部分成交后撤单/拒绝/过期，剩余数量释放预留）
   - 终态：`FILLED`、`CANCELLED`、`REJECTED`、`EXPIRED`、`NOT_FOUND_CONFIRMED`；`UNKNOWN` 仅允许经外部查询对账后迁移到 `ACKNOWLEDGED` / `FILLED` / `REJECTED` / `CANCELLED` / `NOT_FOUND_CONFIRMED`（须附查询证据引用）；终态后迟到事件写入 `oms_anomaly_audit`，不改变终态、不重复记账。
2. **父子单幂等**：
   - `parent_order_id` 与 `idempotency_key` 在 SQLite 建唯一索引；重复提交相同 `ParentOrderIntent` 返回已有父单。
   - 子单幂等键 `parent_order_id + child_seq`；每个 `child_seq` 对应唯一数量与限价，重试切片只返回已存在子单，不重复发单。
   - 成交去重：`fills` 表以 `(venue_id, external_fill_id)` 为主键，重复成交回报直接幂等返回，不重复调用账本 `FillEvent`。
3. **五切片验收场景**：父单 `1000` 股拆为 5 个 `200` 股子单（`child_seq=1..5`），每个子单只受理一次；对 `child_seq=3` 重试提交，场所仅收到 5 笔委托；对同一笔成交回放两次，账本只记一次。

### 2.4 执行算法（`execution/_slicing.py`）
| 算法 | 首期范围 | 参数与约束 |
|---|---|---|
| 限价单 | 支持 | 单笔或按参与率上限拆单；价格不超涨跌停与限价 |
| 简化时间切片 | 支持 | 固定时间窗（如 09:45–10:30）、等时间间隔或按剩余量均匀切片、尾盘未成交处理策略（`cancel` / `market_sim_close`） |
| TWAP / VWAP | 默认禁用 | 需配置经 M01/M02 验证的分钟成交量分布与实时量；否则启动报 `CFG_CAPABILITY_MISSING`（退出码 `2`） |
| POV | 默认禁用 | 需实时逐笔/分钟成交增量与参与率反馈 |
| 开盘集合竞价 | 单独验证 | 09:15–09:20 可申可撤、09:20–09:25 不可撤、09:25 撮合；不可撤时段禁止发撤单 |

所有子单继承父单授权并逐笔经过 M09 风控；切片参数进入回测/模拟盘配置。

### 2.5 崩溃恢复流程（`execution/_recovery.py`）
严格按以下顺序执行，未完成前禁止接受新委托：
1. 加载 M10 最新 `AccountSnapshot` 与增量 `LedgerEvent`，重放恢复内部账本；
2. 加载 SQLite 中所有非终态父单/子单及状态迁移日志；
3. 调用 `ExecutionVenue.query_open_orders` / `query_fills` / `query_account` 获取外部在途单、当日成交、持仓与资金；
4. 按 `external_order_id`、`client_order_id`（幂等键）、数量、价格、时间与成交序号逐项匹配；
5. 本地为 `SUBMITTED` 但外部查无此单且提交确认丢失的订单 → 标记 `UNKNOWN`，**禁止自动重发**；当外部查询明确返回“无此委托”时，写入查询证据并将该子单迁移到审计终态 `NOT_FOUND_CONFIRMED`（不再计入 M23 的 `unknown_order_count`）；仅当人工/策略授权记录存在时，才允许以新 `parent_seq` 或显式恢复指令补发；
6. 对账一致后跑一遍盘前风控，生成 `RecoveryReport` 才解除交易暂停。

### 2.6 三段风控与 Kill Switch（`execution/_pretrade.py`, `_intraday.py`, `_kill_switch.py`）
- **盘前**：数据新鲜度与质量状态、因子/模型批准状态、市场规则版本、可用资金、可卖量、单票/行业/风格集中度、价格合理性、重复订单、单笔/当日委托限额、参与率。
- **盘中**：实时仓位与敞口、成交价格偏离、订单拒绝率（如 5 分钟内 `> 30%`）、行情/回报心跳超时、价格异常跳变、单日损失超限、通道连接状态。
- **日终**：订单/成交/持仓/现金/费用对账、成本偏差、回撤、波动、风险归因、人工调整复核。
- **Kill Switch**：
  - 触发条件：无法解释的账本差异、数据质量 `blocker`、通道状态 `UNKNOWN`、单日损失超限、订单拒绝率异常、基准/市场异常；
  - 动作：持久化 `kill_switch_state(active=True, scope, reason, triggered_at)`，拒绝所有**新开仓**父单（`OMS_KILL_SWITCH_ACTIVE`）；减仓/平仓单是否放行由 `scope`（`account` / `strategy` / `instrument`）与授权显式配置；
  - 解除：必须提供人工确认记录（`operator, reason, ticket_id, resolved_at`），写入审计事件。

---

## 3. M21 `paper`：连续模拟盘与偏差监控

### 3.1 契约（`execution/contracts.py` 与 `domain/paper.py`）

```python
class PaperConfig(BaseModel):
    account_id: str
    strategy_ref: str                       # 冻结策略版本（绑定 strategy_version + artifact_id）
    run_purpose: Literal["replay_test", "continuous_paper"] = "replay_test"
    authorization_ref: str | None = None    # continuous_paper 必填：绑定 M11 报告 + Shadow 观察 + 人工审批记录
    quote_source: Literal["recorded", "tushare_rt", "akshare_rt", "broker_sub"]
    quote_stale_threshold_sec: int = 10
    heartbeat_timeout_sec: int = 30
    state_db_uri: str                       # SQLite WAL 路径
    eod_replay_engine: Literal["backtrader", "native"] | None = None  # None 时跟随 P2 ADR 0004 选定的唯一引擎
    max_price_deviation_bps: float = 30.0   # M11 vs M21 成交偏差阈值
    max_unfilled_rate_diff: float = 0.10
    max_fee_diff_bps: float = 5.0

class PaperDailyReport(BaseModel):
    envelope: ArtifactEnvelope
    session_id: str
    targets_uri: str
    orders_uri: str
    fills_uri: str
    positions_uri: str
    nav: float
    cash: Decimal
    costs: dict[str, Any]
    heartbeats: dict[str, Any]              # 行情延迟分布、断线次数、恢复耗时
    deviation_vs_m11: dict[str, Any]        # 未成交原因差、价格偏离 bps、费用差 bps
    reconciliation_status: Literal["matched", "discrepancy_halted"]
    anomalies: list[dict[str, Any]]
```

### 3.2 模拟撮合与连续运行（`execution/_paper_runner.py`, `adapters/venue/simulated.py`, `adapters/quotes/`）
**运行准入区分**：
- `run_purpose="replay_test"`：仅用于历史录像回放测试（离线 `verify`/`test` 与故障演练），使用临时账户，不要求实盘授权，产物标记 `replay_test`。
- `run_purpose="continuous_paper"`：连续模拟交易准入，启动前强制校验 `authorization_ref` 存在，且其绑定的 `strategy_version`、M11 回放报告、`mode=shadow` 观察报告（生命周期 `Shadow → Paper` 审批）与账户 `InvestmentMandate` 完全一致；缺失或不匹配报 `CFG_CAPABILITY_MISSING`（退出码 `2`）。

1. **行情驱动**：`QuoteFeed` 统一输出带 `event_time`（交易所时间）、`received_at`（本地接收时间）、`session_id` 的快照/成交行情。离线模式使用录制行情录像（`recorded`），实时模式使用 P0 ADR 0002 选定并在 P5 前完成联调的授权源。
2. **模拟成交**：`PaperTradingVenue` 复用 M09 `MarketRuleSet`、M09 `CostModelSnapshot`、M10 `Ledger` 与 M20 `OMS`：
   - 收到行情 → 更新最新价与当日累计量 → 对活动子单触发规则复核与保守撮合（限价交叉、停牌、一字板、参与率）；
   - 产生 `VenueEvent` → OMS 状态机 → M10 账本；
   - 行情时间戳滞后 `received_at - event_time > quote_stale_threshold_sec` 时标记陈旧行情，暂停依赖该行情的新开仓并报警。
3. **状态持久化**：每次状态迁移、成交、心跳异常、Kill Switch 均落 SQLite；任意交易日可通过“当日初始快照 + 行情录像 + 事件日志”完整重放，重启后现金、持仓、可卖量、净值与未成交委托完全一致。
4. **日终双轨偏差（`execution/_deviation.py`）**：每日收盘后，用同一日冻结目标、同一初始账户与同一行情区间跑 M11 回放，对比 M21 模拟盘：
   - 未成交订单及原因差异；
   - 同标的同方向成交均价偏离（bps）；
   - 费用差（bps）与成交量参与率差；
   - 任一指标超过 `PaperConfig` 阈值 → 日报标记 `deviation_exceeded`，暂停相关策略次日自动开仓，报告中**禁止**将“模拟盘稳定”表述为“回测可信”。

### 3.3 故障注入验收（`tests/e2e/test_paper_fault_injection.py`）
| 注入故障 | 预期系统行为 |
|---|---|
| 进程在 `SUBMITTED` 后崩溃并重启 | 恢复流程查询场所，确认订单状态，不重复提交，余额一致 |
| 同一成交回报重复推送 2 次 | 按 `external_fill_id` 去重，账本只记一次 |
| 乱序回报（先到 `fill` 后到 `ack`） | 按 `(external_order_id, sequence_no, event_type)` 缓冲重排或按成交优先合并状态，不触发非法迁移 |
| 延迟回报（回报晚于行情数秒/数分钟到达） | 以 `event_time` 与 `sequence_no` 归位审计，监控 `received_at - occurred_at` 延迟分布并报警；不重复使用最新价重算已发生成交，不触发非法状态回退 |
| 行情断流超过 `heartbeat_timeout_sec` | 触发报警与 Kill Switch（暂停新开仓），恢复后需对账通过 |
| 部分成交后撤单 | 已成交部分入账，剩余数量释放预留，状态 `PARTIALLY_FILLED → CANCELLED` |
| 注入一笔独立对账单差额（如现金差 `100 CNY`） | 日终对账 `discrepancy_halted`，触发报警并暂停相关账户/策略交易 |

---

## 4. 跨模块集成与 E2E

1. **M08/M11 → M20 → M21 直达路径（`tests/e2e/test_m11_to_paper.py`）**：
   - 取 P1 的 M08 `TargetPortfolio` 序列与 P2 的 M11 回放配置（不依赖 M12–M19 任何产物）；
   - 在录像行情上连续运行 5 个交易日（含 1 个调仓日、1 个停牌日、1 个除权日）；
   - 每日输出 `PaperDailyReport`，M11 与 M21 成交偏差在阈值内，重启重放余额一致。
2. **复杂策略兼容路径**：P3 的 M15 `TargetPortfolio` 与 M19 的净额指令进入 M20 时走完全相同的 `ParentOrderIntent` 与风控接口，验证接口无策略类型耦合。

## 5. Agent 任务拆分（Handoff Task Cards）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T5.1** | 定义 M20–M21 领域模型与端口（`ParentOrderIntent`/`ChildOrder`/`OrderState`/`VenueAck`/`VenueHealth`/`VenueEvent`/`ExecutionVenue`/`PaperDailyReport`） | P2 | 否（先行冻结契约） |
| **T5.2** | 实现 M20 OMS 核心：基于 `UnitOfWork` 的 SQLite 原子事件存储、父子单幂等、含 `NOT_FOUND_CONFIRMED` 的状态机、PositionDiff 执行时点重估、简化切片、examples/tests | T5.1 | 与 T5.3 并行 |
| **T5.3** | 实现风控与恢复：三段风控、Kill Switch、崩溃恢复与 UNKNOWN/NOT_FOUND_CONFIRMED 审计、`docs/runbooks/`、examples/tests | T5.1（联调需 T5.2） | 与 T5.2/T5.4 并行 |
| **T5.4** | 实现 M21 `paper`：录像行情适配器、`adapters/venue/simulated.py` 的 `PaperTradingVenue`、`test_simulated_venue.py`、回放测试与连续模拟盘准入校验、连续运行与重放、M11 日终偏差报告、examples/tests | T5.2 | 否 |
| **T5.5** | 故障注入 E2E（含延迟回报）、M11→M20→M21 直达路径 E2E 与阶段验收 | T5.2–T5.4 | 否 |

## 6. 阶段完成检查清单

- [ ] 订单事件、资金/可卖量预留与账本更新通过 `UnitOfWork` 在同一 SQLite WAL 事务内原子提交。
- [ ] 重试切片不重复下单，回放成交不重复记账；`UNKNOWN` 状态绝不自动重发，确认未提交后落 `NOT_FOUND_CONFIRMED` 审计终态。
- [ ] `PaperTradingVenue` 仅在 `adapters/venue/simulated.py` 实现；`continuous_paper` 强制绑定 M11 + Shadow 观察 + 审批授权。
- [ ] Kill Switch 仅按授权暂停新开仓，解除必须有人工审批记录。
- [ ] 模拟盘与回测共用 M09 规则、成本、M10 账本；每日输出 M11 vs M21 偏差报告，超阈值正确阻断。
- [ ] 2 个模块 `verify` / `test` 与故障注入 E2E 全部离线通过，`uv run lint-imports` 无违规。
