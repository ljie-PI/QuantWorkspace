# P6–P7 实施方案：真实交易通道接入与双通道容灾（M22–M23）

> 对应架构：`docs/quant-workspace.md` §1.3、§3.1–§3.4、§12.2、§13、§15.2、§15.3（P6、P7）、§16
> 前置条件：P5（M20 OMS + M21 模拟盘）已通过；券商账户权限、程序化交易报备、风险测评与通道授权已由人工完成（见 §4 合规门禁）。

## 0. 阶段目标、范围与出口门禁

### 0.1 目标
- **P6（M22 `broker`）**：先验证**单一**券商交易通道。采用**目标仓位文件跟随**模式（QMT 内置策略与 PTrade 共用同一套目标仓位包契约与回报对账流程），将其目标下发、状态查询、成交回报与快照恢复语义适配到 M20 `ExecutionVenue` 接口，确保下发超时查单不重复发单、断线恢复不丢单不重单、小资金账实一致。
- **P7（M23 `failover`）**：在业务确需且主备通道均具备完整查询/对账能力的前提下，验证执行通道切换。首期严格限定为**同一券商、同一资金账号的多通道**（如同一券商同一资金账号下同时开通的 QMT 内置策略通道 + PTrade 通道），保证主通道未隔离、账户快照不一致或存在未知委托时，**即使有人工批准也绝不向备通道发单**。

### 0.2 明确不做（Non-goals）
- **当前不实现的通道**：miniQMT / `xtquant`、掘金量化、券商原生 API（XTP / TORA / MATIC）及 FIX / 机构柜台不在本期实现范围内；`ExecutionVenue` 协议与 OMS 状态机保持通道无关，后续有需要再按需扩展。
- **QMT 首期不做盘中逐子单桥接或本地 RPC 代理**：首期采用目标仓位文件跟随以兼顾合规与工程简洁度；未来若确有盘中动态拆单/撤单重报需求，再另立 ADR 在 `qmt_builtin/` 下扩展。
- 不在券商托管沙箱（QMT / PTrade）内放置 Alpha 计算、因子库、组合优化或核心风控决策；托管端只运行薄目标跟随逻辑。
- **首期不做跨券商自动容灾切换**：不同券商的资金账号与持仓无法实时共享，跨券商备账户需要独立的预置资金/持仓调拨政策与另立 ADR，不属于本期范围；跨券商场景备端仅允许 `read_only_shadow`。
- P7 不追求“无人值守自动双活发单”；切换是**人工审批 + 账户级剩余差额执行**，备通道平时只接收信号/影子运行，不与主通道同时下单。
- 不在交易系统中实现银证转账、修改密码等非必要权限。

### 0.3 阶段出口门禁
- **P6 出口**：
  1. `broker` 模块在断网、无凭据、空目录下基于脱敏录像 `verify` 与 `test` 退出码为 `0`；
  2. 下发超时后通过快照查询确认已有委托或已受理目标包，不会再次发单；外部订单号、成交号与 `package_id`/备注映射完整；
  3. 券商仿真/测试环境全状态（部分成交、重复目标包/过期目标包拒绝、超时查单、断线重连）恢复不重复下单；小资金试运行与独立对账单逐笔一致，`VenueContractReport` 签字归档。
- **P7 出口**：
  1. `failover` 模块离线 `verify` 与 `test` 退出码为 `0`；
  2. 五类故障演练（主端崩溃、主端已成交未回报、重复目标文件、网络分区、主备同时在线）全部通过；
  3. 主通道未隔离、账户快照不一致或存在 `UNKNOWN` 委托时，人工批准也无法触发备通道下单。

## 1. 目录落位

| 包 / 目录 | 新增文件 | 职责 |
|---|---|---|
| `src/quant/domain/` | `broker.py`, `failover.py` | `TargetFilePackage`、`VenueCapabilities`、`VenueContractReport`、通道健康状态、`SwitchAuditRecord` |
| `src/quant/ports/` | `broker_channel.py`, `failover_manager.py` | 扩展 `ExecutionVenue` 的查询/隔离证明接口与切换管理器协议 |
| `src/quant/execution/` | `_channel_registry.py`, `_failover.py`, `_account_snapshot.py`, `_remaining_delta.py` | M22–M23 用例入口与私有逻辑 |
| `src/quant/adapters/broker/` | `_target_file.py`（共用目标包编解码与原子落盘）、`qmt_builtin/`（QMT 内置目标跟随，含客户端薄脚本模板）、`ptrade/`（PTrade 目标跟随，含沙箱薄脚本模板）、`replays/` | 券商适配器；每个通道子目录包含 `client.py`, `codec.py`, `mapping.py`, `capabilities.yaml`, `thin_script/` |
| `examples/` | `broker/`, `failover/` | 脱敏录像、目标包与快照样本、独立对账单与期望表 |
| `tests/` | `modules/{broker,failover}/`, `contracts/test_venue_adapter_contract.py`, `e2e/test_failover_drills.py` | 通道契约测试与容灾演练 |
| `docs/runbooks/` | `broker-onboarding.md`, `channel-failover.md`, `compliance-checklist.md` | 单通道上线、切换操作与合规检查手册 |
| `docs/adr/` | `0006-broker-channel-selection.md`, `0007-failover-policy.md` | 通道选型与容灾策略决议 |

**依赖 extra**：`uv sync --extra dev --extra broker`（通道隔离依赖，不污染核心包）。

---

## 2. M22 `broker`：单券商通道接入（P6）

### 2.1 通道类型与系统边界（统一目标仓位文件跟随）

| 通道 | 运行位置 | 适配器职责与限制 |
|---|---|---|
| **QMT 内置策略（目标仓位文件跟随）** | 本地 Windows QMT 客户端内置 Python | 读取本地共享目录的原子目标仓位包（`.json`/`.csv` + `.fin`）；零第三方依赖薄脚本校验版本/时效/哈希、按当时持仓先卖后买下单，并定时通过 `get_trade_detail_data` 导出全量委托、成交、资金、持仓与心跳快照（不依赖 `xtquant`） |
| **PTrade（目标仓位文件跟随）** | 券商云端沙箱 | 共用同一 `TargetFilePackage` 契约；传输带版本、时效与哈希的目标仓位文件/消息；云端薄策略校验后算差额先卖后买下单并导出成交/持仓对账；不含 Alpha、优化与核心风控 |

### 2.2 通道能力清单（`adapters/broker/<channel>/capabilities.yaml`）
每个适配器必须声明并由 `VenueContractReport` 实测验证：
```yaml
venue_id: qmt_builtin_xshg_xshe       # 或 ptrade_xshg_xshe
channel_type: qmt_builtin             # qmt_builtin | ptrade
execution_mode: target_file_follow    # 统一目标仓位文件跟随
terminal_version: "实测填写"          # 如 QMT / PTrade 实测版本
account_permissions: [equity_cash_buy, equity_cash_sell]
supported_order_types: [limit]
supports_client_idempotency_key: true # 目标包 package_id + 备注字段（须实测柜台透传长度）
supports_query_open_orders: true
supports_query_fills_by_day: true
supports_cancel: false                # 目标跟随模式下默认不在主系统逐子单撤单（端内按切片窗处理）
report_completeness: complete_with_snapshots  # 异步回调可能缺失，靠定时全量快照兜底
max_orders_per_day: null
automation_level: semi_auto_guarded   # 若无法提供完整回报或外部幂等键，必须降级为 manual_confirm
```

### 2.3 共用目标仓位包与原子交换契约（`adapters/broker/_target_file.py`）
QMT 内置策略与 PTrade 共用同一套上游目标包 Schema（`domain/broker.py` 定义 `TargetFilePackage`）：
```yaml
package_id: "strat_v1:20260706_001:1" # 批次级幂等键：{strategy_id}:{decision_id}:{target_seq}
account_id: "acc_prod_01"
strategy_id: "cn_multifactor_v1"
strategy_version: "1.0.0"
decision_id: "20260706_001"
target_date: "20260707"               # 执行交易日 session_id
valid_from: "2026-07-07T09:15:00+08:00"
valid_until: "2026-07-07T14:50:00+08:00"
execution_policy:
  order_type: limit
  sell_before_buy: true
  slice_count: 3                      # 端内简化时间切片参数（可选，默认 1）
  slice_interval_sec: 300
  price_drift_threshold_bps: 100.0
  price_drift_action: skip            # skip | proceed_as_is
positions:
  - {instrument_id: "XSHG:600000", target_weight: 0.05, limit_price_ref: "10.2500"}
cash_buffer_weight: 0.02
content_sha256: "<canonical payload sha256>"
```
1. **防重与防过期**：客户端薄策略启动或轮询到目标包后，先核验 `content_sha256`、`account_id`、`target_date` 与当前时间在 `[valid_from, valid_until)` 内，并对照本地已执行记录拒绝重复 `package_id`（对应演练 D3）。
2. **原子落盘**：本地文件交换一律先写同目录隐藏临时文件（`.tmp-<package_id>.json`），`flush` + `fsync` 后 `os.replace` 改名为正式文件，再原子写入同名 `.fin` 标志文件；读端仅在 `.fin` 就绪后读取。
3. **回报与对账**：主系统按外部成交号 `exec_id` 去重生成 M20 `VenueEvent` 并记入 M10 账本；任何端内跳过（停牌、涨跌停、价格漂移、可卖量不足）须写入执行回报摘要供日终偏差核对。

### 2.4 QMT 内置策略适配器（`adapters/broker/qmt_builtin/`）
1. **客户端轻量实现**：
   - QMT 通道通过本地共享目录与主系统交换文件，不依赖 `xtquant`；
   - QMT 客户端侧薄脚本（`thin_script/qmt_target_follower.py`）仅使用 QMT 内置 Python 标准库与原生策略 API（`passorder`、`get_trade_detail_data`、`run_time` 定时器、`order_callback`、`deal_callback`），在主线程定时处理指令，不通过后台线程调用非线程安全的 `ContextInfo`，也不监听本地网络端口。
2. **端内薄执行流程**：
   - `run_time` 定时（如每 1–5 秒）写心跳文件并扫描目标目录的新 `.fin` 目标包；
   - 校验 `package_id` 未执行、哈希一致且在有效窗内后，读取账户当前真实资金、持仓、可卖量与当日在途单，按最新价重算目标股数与整手差额；
   - 严格**先卖后买**（等待卖出成交/释放可用资金或按可用现金上限挂买单），按 `execution_policy` 发限价单并将 `package_id` 短摘要写入 `orderRemark`（长度与柜台透传能力须实测并记入 `capabilities.yaml`）；停牌/一字涨跌停跳过并记录原因。
3. **全量快照兜底与超时恢复**：
   - 定时（如每 5–10 秒及盘后）调用 `get_trade_detail_data` 原子导出 `account_snapshot.json`（资金/持仓）、`orders_snapshot.json`（当日委托）与 `fills_snapshot.json`（当日成交），**恢复与状态校准不单纯依赖 `order_callback`/`deal_callback` 流水**；
   - 主系统写入目标包后等待端内回执超时 → 该批次置 `UNKNOWN`，**绝不生成新 `package_id` 重复下发**；先查端内已执行记录与委托/成交快照，确认已受理则关联外部订单号恢复跟踪，确认未执行且柜台查无委托时落 `NOT_FOUND_CONFIRMED`，经人工/策略授权后才允许以新序号补发；
   - 心跳超时立即报警并触发 M20 Kill Switch 暂停新目标下发；客户端重启后须全量对账一致方可恢复。

### 2.5 PTrade 适配器（`adapters/broker/ptrade/`）
- 与 QMT 内置策略共用同一 `TargetFilePackage` 契约与校验规则（版本、时效、哈希、`package_id` 去重）。
- PTrade 云端薄脚本（`thin_script/ptrade_target_follower.py`，兼容平台 Python 版本与库白名单、禁止 `os` 等受限模块）在 `before_trading_start` 加载目标包，`handle_data` 按先卖后买计算差额下单，`after_trading_end` 导出当日委托、成交与持仓快照供主系统对账。
- 若平台无法提供完整成交回报、盘中查询或外部幂等键，`capabilities.yaml` 必须将 `automation_level` 降为 `manual_confirm`，每次目标下发需人工二次确认。

### 2.6 契约与验收（`examples/broker/`, `tests/contracts/test_venue_adapter_contract.py`）

```python
# src/quant/domain/broker.py
class VenueContractReport(BaseModel):
    envelope: ArtifactEnvelope
    venue_id: str
    channel_type: str
    terminal_version: str
    declared_capabilities: dict[str, Any]     # capabilities.yaml 内容
    verified_checks: list[dict[str, Any]]     # {check_id, status, evidence_uri, detail}
    state_mapping: dict[str, str]             # 外部状态码 -> OrderState
    known_limitations: list[str]
    recommended_automation_level: Literal["manual_confirm", "semi_auto_guarded", "auto_guarded"]
    passed: bool
```

- **脱敏录像输入**：`fixtures/broker_recorded/` 包含正常目标执行（先卖后买）、部分成交、重复成交回报、重复投递同 `package_id` 目标包、过期目标包拒绝、缺失增量回调流水、下发超时但柜台已有委托、断线重连八组序列与独立对账单（另含参数扰动场景）。
- **输出**：`VenueContractReport`（能力矩阵逐项实测结果、状态映射表、已知限制、降级建议）。
- **核心断言**：
  - 下发超时后从快照查到同 `package_id`/备注已有委托 → 绝不重发新目标包，实际发单批次仍为 `1`；
  - 重复投递同一 `package_id` 或过期目标包 → 薄执行端拒绝执行并回报；
  - 重复成交号只生成一个 `VenueEvent`，账本不重复记账；
  - 重启恢复后不依赖增量回调流水，仅靠全量委托/成交/持仓/资金快照即可重建状态并与独立对账单一致；
  - 离线通过不等于真实通道可用：在线仿真与小资金验收单独记录券商终端版本、备注字段透传实测结果、权限与对账摘要。

---

## 3. M23 `failover`：双通道容灾与切换（P7）

### 3.1 复杂性与安全模型
1. **主通道断线 ≠ 没有成交**：本地崩溃时券商可能已接受或成交订单，备端不知情。
2. **目标仓位 ≠ 订单状态**：QMT 内置策略与 PTrade 均为目标仓位跟随通道，端内会自行计算差异，若未先隔离主端并对齐一致快照，可能重复执行主端已完成的买入。
3. **账户视图延迟**：两通道对同一账户的持仓、现金、在途单与成交回报存在时间差，必须先取得一致快照。
4. **人工切换竞态**：切换过程中主通道恢复，可能导致双端同时发单。

### 3.2 契约（`execution/contracts.py` 与 `domain/failover.py`）

```python
class ChannelState(BaseModel):
    venue_id: str
    broker_id: str                        # 券商标识；首期要求主备相同
    cash_account_id: str                  # 资金账号；首期要求主备相同
    role: Literal["primary", "standby"]
    connectivity: Literal["online", "degraded", "offline"]
    isolation_proof: Literal["confirmed_stopped", "network_fenced", "unverified"]
    last_heartbeat_at: AwareDatetime | None
    unknown_order_count: int              # 仅统计 UNKNOWN；NOT_FOUND_CONFIRMED 不计入
    open_order_count: int
    mode: Literal["active", "read_only_shadow", "fenced"]

class AccountConsistencySnapshot(BaseModel):
    account_id: str
    captured_at: AwareDatetime
    broker_cash: Decimal
    broker_positions: dict[str, int]
    broker_open_orders: list[dict[str, Any]]
    today_fills: list[dict[str, Any]]
    local_ledger_matched: bool
    discrepancy_details: list[str]

class FailoverApproval(BaseModel):
    operator: str
    ticket_id: str
    reason: str
    approved_at: AwareDatetime
    max_allowed_delta_cny: Decimal         # 最大允许剩余差额敞口
    standby_venue_id: str

class SwitchAuditRecord(BaseModel):
    envelope: ArtifactEnvelope
    account_id: str
    from_venue: str
    to_venue: str
    decision: Literal["switched", "blocked"]
    block_reasons: list[str]               # CROSS_ACCOUNT_UNSUPPORTED / PRIMARY_NOT_ISOLATED / UNKNOWN_ORDERS_EXIST / SNAPSHOT_MISMATCH / DELTA_EXCEEDED
    approval: FailoverApproval | None
    consistency_snapshot_id: str | None
    remaining_delta_orders: list[dict[str, Any]]  # 账户级剩余差额（非旧 ParentOrderIntent 重放）
    primary_fenced_until_reconciled: bool
```

### 3.3 切换状态机（`execution/_failover.py`, `_account_snapshot.py`, `_remaining_delta.py`）
**常规运行**：主通道 `active` 执行；备通道 `read_only_shadow` 接收信号与账户快照但不执行任何委托。启用切换前，主备通道必须满足 `primary.broker_id == standby.broker_id` 且 `primary.cash_account_id == standby.cash_account_id`（同一券商同一资金账号），且均通过 M22 查询与对账契约测试。

**切换流程（严格串行，任一步失败即中止并保持备端只读）**：
```text
1. 触发切换申请 → 校验主备同券商同资金账号（跨券商/跨账号直接 blocked(CROSS_ACCOUNT_UNSUPPORTED)），
   且备通道在线、能力矩阵满足（支持查单/查成交/查持仓）
2. 隔离主通道：停止主通道 OMS 发单进程或网络 fencing，获取 isolation_proof；
   无法证明主通道已隔离/停机（如仅心跳超时但进程可能存活）→ 直接 blocked(PRIMARY_NOT_ISOLATED)
3. 冻结并查询主通道全部在途订单；检查是否存在 UNKNOWN 委托或提交超时未确认项；
   存在 UNKNOWN → blocked(UNKNOWN_ORDERS_EXIST)（NOT_FOUND_CONFIRMED 已有查询证据，不计入）
4. 获取主通道与券商柜台的最新成交、持仓、现金，生成 AccountConsistencySnapshot；
   本地账本与柜台不一致或主备视图无法在一致性时点对齐 → blocked(SNAPSHOT_MISMATCH)
5. 备通道读取同一账户快照；以“账户当前实际持仓 + 冻结在途单”对“当前有效目标组合”
   计算账户级剩余差额（Account-Level Remaining Delta），禁止直接重发旧 ParentOrderIntent 或旧目标文件
6. 剩余差额绝对金额 <= approval.max_allowed_delta_cny 且人工审批有效 → 备通道仅执行剩余差额
7. 切换后：主通道持久化标记 fenced，禁止自动恢复发单，直到再次完成全量对账并人工解除
```

**硬性拦截规则（优先于人工审批）**：
- 若 `isolation_proof == "unverified"`、`unknown_order_count > 0` 或 `local_ledger_matched == False`，即使传入合法 `FailoverApproval`，也必须返回 `decision="blocked"`，备通道保持 `read_only_shadow`，不生成任何委托。

### 3.4 恢复演练（`tests/e2e/test_failover_drills.py`）
| 演练场景 | 注入方式 | 必须验证的结果 |
|---|---|---|
| D1 主端崩溃（未发单） | 主进程退出，无在途单 | 隔离确认 + 快照一致 + 审批后，备端按剩余差额正常接管 |
| D2 主端已成交未回报 | 主端发出买单后崩溃，柜台已成交但本地未收到回报 | 通过柜台成交查询补齐账本，剩余差额扣除已成交部分，备端**不重复买入** |
| D3 重复目标文件 | 向备端重复投递相同目标文件/消息 | 版本与时效校验去重，不重复计算委托 |
| D4 网络分区 | 主端与主系统断连，但主端与柜台仍连通且隔离状态未知 | 即使人工批准也返回 `blocked(PRIMARY_NOT_ISOLATED)`，备端只读 |
| D5 主备同时在线 | 切换过程中主通道恢复心跳并尝试发单 | 主通道处于 `fenced` 状态拒绝发单；若 fencing 失效则阻断切换并报警 |

---

## 4. 合规、权限与审计（上线前人工核验清单）

1. 按券商与监管要求完成程序化交易报备、账户权限、风险测评与交易通道授权；在 `compliance-checklist.md` 留存证明编号与日期。
2. 策略版本、风控版本、账户、审批与切换记录全部写入不可变审计事件（M00/M20 SQLite + 归档哈希）。
3. 研究账号与生产账号凭据隔离；生产凭据独立保管，禁止在代码库、日志或研究 Notebook 中出现；关闭银证转账等非必要权限。
4. 不同券商的量化权限、接口频率限制，以及 PTrade / QMT 内置策略的数据交换与合规边界在接入前实测核验，记录于 `docs/adr/0006-broker-channel-selection.md`。

## 5. 跨模块契约测试

1. 任意新增 `ExecutionVenue` 实现必须跑通统一的 `tests/contracts/test_venue_adapter_contract.py`（正常受理、部分成交、拒绝、过期/重复目标包去重、超时查单、重复成交去重、断线恢复；`supports_cancel=true` 时补充撤单契约）。
2. M20 OMS + M22 单通道录像：验证从 `TargetPortfolio` 到委托/目标指令与回报的端到端状态一致性。
3. M23 + 双 M22 模拟实例：验证切换前后账户级持仓、现金与委托总量守恒，无双发、无漏发。

## 6. Agent 任务拆分（Handoff Task Cards）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T6.1** | 定义 M22–M23 领域模型与端口（`TargetFilePackage`/`VenueCapabilities`/`VenueContractReport`/`ChannelState`/`AccountConsistencySnapshot`/`SwitchAuditRecord`）、共用目标包原子编解码（`_target_file.py`）与统一通道契约测试套件 | P5 | 否（先行冻结契约） |
| **T6.2** | 实现 M22 QMT 内置目标跟随适配器（`adapters/broker/qmt_builtin/` + 零三方依赖薄脚本模板、原子 `.fin` 交换、先卖后买、`get_trade_detail_data` 全量快照兜底、超时查单与脱敏录像 examples/tests） | T6.1 | 与 T6.3 并行 |
| **T6.3** | 实现 M22 PTrade 目标跟随适配器（`adapters/broker/ptrade/` + 沙箱薄脚本模板、复用 `TargetFilePackage` 版本/时效/哈希校验、回报对账、自动化等级降级与脱敏录像 examples/tests） | T6.1 | 与 T6.2 并行 |
| **T7.1** | 实现 M23 `failover`：隔离证明校验、账户一致性快照、剩余差额计算（生成新版本目标包而非重放旧包）、人工审批与硬拦截、主端 fenced 持久化、examples/tests（仅当同券商同资金账号具备双通道时启用） | T6.2 或 T6.3（至少一个通道实现） | 否 |
| **T7.2** | 五类容灾故障演练 E2E、运维/切换/合规 Runbook、ADR 0006/0007 与阶段验收 | T7.1 | 否 |

## 7. 阶段完成检查清单

- [ ] QMT 内置策略与 PTrade 共用同一 `TargetFilePackage` 契约，具备版本、时效、`content_sha256` 与 `package_id` 去重校验。
- [ ] 本地目标包与快照导出采用“临时文件 + `fsync` + 原子改名 + `.fin` 收尾”，恢复不单纯依赖异步回调流水。
- [ ] 提交超时后先查单，确认无此委托落 `NOT_FOUND_CONFIRMED`，获授权前绝不重发。
- [ ] 首期切换严格限定同券商同资金账号；跨账号、主通道未隔离、存在 `UNKNOWN` 委托或账实不一致时，人工批准也无法切换下单。
- [ ] 切换仅执行账户级剩余差额，主通道切换后被持久隔离直至重新对账。
- [ ] `broker`、`failover` 模块离线 `verify` / `test` 与契约测试全部通过，`uv run lint-imports` 无违规。
