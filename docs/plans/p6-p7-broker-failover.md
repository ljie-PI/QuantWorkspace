# P6–P7 实施方案：真实交易通道接入与双通道容灾（M22–M23）

> 对应架构：`docs/quant-workspace.md` §1.3、§3.1–§3.4、§12.2、§13、§15.2、§15.3（P6、P7）、§16
> 前置条件：P5（M20 OMS + M21 模拟盘）已通过；券商账户权限、程序化交易报备、风险测评与通道授权已由人工完成（见 §4 合规门禁）。

## 0. 阶段目标、范围与出口门禁

### 0.1 目标
- **P6（M22 `broker`）**：先验证**单一**券商交易通道。将真实券商的委托、撤单、回报、查询与恢复语义适配到 M20 `ExecutionVenue` 接口，确保超时查单不重复发单、断线恢复不丢单不重单、小资金账实一致。
- **P7（M23 `failover`）**：在业务确需且主备通道均具备完整查询/对账能力的前提下，验证执行通道切换。首期严格限定为**同一券商、同一资金账号的多通道**（如掘金文件单主通道 + 同券商原生柜台备用通道），保证主通道未隔离、账户快照不一致或存在未知委托时，**即使有人工批准也绝不向备通道发单**。

### 0.2 明确不做（Non-goals）
- **miniQMT / xtquant 当前不可用**：禁止作为主系统接入目标，禁止实现 `xtquant` SDK 适配器或将其列入能力清单；`ExecutionVenue` 协议与 OMS 状态机不因此改变（QMT 客户端内置薄策略见 §2.1 边界说明）。
- 不在券商托管沙箱（PTrade / QMT）内放置 Alpha 计算、因子库、组合优化或核心风控决策；托管端只运行薄执行/目标跟随逻辑。
- **首期不做跨券商自动容灾切换**：不同券商的资金账号与持仓无法实时共享，跨券商备账户需要独立的预置资金/持仓调拨政策与另立 ADR，不属于本期范围；跨券商场景备端仅允许 `read_only_shadow`。
- P7 不追求“无人值守自动双活发单”；切换是**人工审批 + 账户级剩余差额执行**，备通道平时只接收信号/影子运行，不与主通道同时下单。
- 不在交易系统中实现银证转账、修改密码等非必要权限。

### 0.3 阶段出口门禁
- **P6 出口**：
  1. `broker` 模块在断网、无凭据、空目录下基于脱敏录像 `verify` 与 `test` 退出码为 `0`；
  2. 提交超时后通过查询确认已有委托，不会再次发单；外部订单号、成交号与客户端 `sid` 映射完整；
  3. 券商仿真/测试环境全状态（部分成交、撤单、拒绝、过期、断线重连）恢复不重复下单；小资金试运行与独立对账单逐笔一致，`VenueContractReport` 签字归档。
- **P7 出口**：
  1. `failover` 模块离线 `verify` 与 `test` 退出码为 `0`；
  2. 五类故障演练（主端崩溃、主端已成交未回报、重复目标文件、网络分区、主备同时在线）全部通过；
  3. 主通道未隔离、账户快照不一致或存在 `UNKNOWN` 委托时，人工批准也无法触发备通道下单。

## 1. 目录落位

| 包 / 目录 | 新增文件 | 职责 |
|---|---|---|
| `src/quant/domain/` | `broker.py`, `failover.py` | `VenueCapabilities`、`VenueContractReport`、通道健康状态、`SwitchAuditRecord` |
| `src/quant/ports/` | `broker_channel.py`, `failover_manager.py` | 扩展 `ExecutionVenue` 的查询/隔离证明接口与切换管理器协议 |
| `src/quant/execution/` | `_channel_registry.py`, `_failover.py`, `_account_snapshot.py`, `_remaining_delta.py` | M22–M23 用例入口与私有逻辑 |
| `src/quant/adapters/broker/` | `gm_file/`（掘金文件单）、`ptrade/`（PTrade）、`native/`（XTP/TORA/MATIC 预留）、`fix/`（预留）、`replays/` | 券商适配器；每个子目录包含 `client.py`, `codec.py`, `mapping.py`, `capabilities.yaml` |
| `examples/` | `broker/`, `failover/` | 脱敏录像、主备状态样本、独立对账单与期望表 |
| `tests/` | `modules/{broker,failover}/`, `contracts/test_venue_adapter_contract.py`, `e2e/test_failover_drills.py` | 通道契约测试与容灾演练 |
| `docs/runbooks/` | `broker-onboarding.md`, `channel-failover.md`, `compliance-checklist.md` | 单通道上线、切换操作与合规检查手册 |
| `docs/adr/` | `0006-broker-channel-selection.md`, `0007-failover-policy.md` | 通道选型与容灾策略决议 |

**依赖 extra**：`uv sync --extra dev --extra broker`（原生 C++ SDK 的 Python 绑定必须隔离在独立进程或 `adapters/broker/native/` 内，禁止污染核心包）。

---

## 2. M22 `broker`：单券商通道接入（P6）

### 2.1 通道类型与系统边界

| 通道 | 运行位置 | 适配器职责与限制 |
|---|---|---|
| 掘金量化（文件单，首个默认实现） | 本地 Windows 终端 + 主系统 | 主系统持有 OMS、账本与风控；通过本地共享目录的原子文件交换委托/撤单与回报 |
| PTrade | 券商云端沙箱 | 传输带版本与时效的目标仓位文件/消息；薄策略计算差异下单并导出成交；不含 Alpha 与风控决策 |
| QMT 内置策略（托管形态，按需评估） | QMT 客户端内置 Python | 策略代码运行在 QMT 客户端沙箱内，仅放薄执行逻辑，主系统通过文件/消息交换目标与回报；**主系统不安装、不导入 `xtquant` SDK**，与 miniQMT 极简模式严格区分 |
| 券商原生 API（XTP / TORA / MATIC） | 本地主系统直连柜台 | 需专业投资者等资质；按券商实现核对查询、撤单与恢复语义 |
| FIX / 机构柜台 | 机构专线或机房 | 机构级会话管理、序号恢复与执行报告适配 |

### 2.2 通道能力清单（`adapters/broker/<channel>/capabilities.yaml`）
每个适配器必须声明并由 `VenueContractReport` 实测验证：
```yaml
venue_id: gm_file_xshg_xshe
channel_type: gm_file
terminal_version: "3.x.x"             # 实测填写
account_permissions: [equity_cash_buy, equity_cash_sell]
supported_order_types: [limit]
supports_client_idempotency_key: true # sid
supports_query_open_orders: true
supports_query_fills_by_day: true
supports_cancel: true
report_completeness: complete_with_snapshots  # order_status_change 可能缺失，靠快照兜底
max_orders_per_day: null
automation_level: semi_auto_guarded   # 若无法提供完整回报或外部幂等键，必须降级为 manual_confirm
```

### 2.3 掘金文件单适配器（`adapters/broker/gm_file/`）
1. **写委托与撤单（原子落盘）**：
   - 委托文件 `*.order.csv`、撤单文件 `*.cancel_order.csv`；先将完整内容写入同目录隐藏临时文件（如 `.tmp-<sid>.csv`），`flush` + `fsync` 后 `os.replace` 原子改名为正式文件，最后写入同名 `.fin` 标志文件（同样先写临时再改名）。
   - 自定义 `sid` 使用 M20 子单幂等键（`{parent_order_id}:{child_seq}`，注意长度与字符合规，必要时做带摘要映射的短 ID 并持久化双向映射表）；终端外部订单号（`order_id`/`cl_ord_id`）与成交号（`exec_id`）写入 `broker_order_map` 表。
2. **读取回报与账户快照**：
   - 轮询/监听 `cash.csv`、`position.csv`、`order_status.csv`、`execution_report.csv`、`order_status_change.csv`、`func_response.csv`；
   - `execution_report.csv` 严格按成交号 `exec_id` 去重后生成 M20 `VenueEvent`；
   - `order_status_change.csv` 流水可能缺失或乱序：**恢复与状态校准不得只依赖该流水**，必须以 `order_status.csv` + 日内委托/成交/资金/持仓快照交叉确认；
   - 文件读取需处理终端写入半截的情况（等待 `.fin` 或校验文件大小连续两次稳定 + CSV 行完整）。
3. **超时与重试**：
   - `submit` 写入文件后等待确认超时 → 子单置 `UNKNOWN`，**绝不直接重写新 `sid` 发单**；
   - 先查询 `order_status.csv` / `func_response.csv` / 日内委托列表，按 `sid` 找到已有委托 → 关联外部订单号并恢复正常状态机，不重复发单；终端明确返回拒绝/未收到且查询无此单时，写入查询证据并迁移到 `NOT_FOUND_CONFIRMED`，经授权后才允许以新序号重试。
4. **断线与重启**：检测终端心跳与文件更新时间；重启后拉取日内全部委托、成交、`cash.csv`、`position.csv` 与 M10 账本对账，一致后方可恢复发单。

### 2.4 PTrade 适配器（`adapters/broker/ptrade/`）
- 主系统输出带 `strategy_version, target_date, valid_until, content_sha256` 的目标仓位文件/消息；PTrade 薄策略校验版本与时效（过期目标拒绝执行并回报）。
- 薄策略在平台内计算目标与当前持仓差异并下单，导出成交与持仓供主系统对账。
- 若平台无法提供完整成交回报或外部幂等键，`capabilities.yaml` 必须将 `automation_level` 降为 `manual_confirm`，每次目标下发需人工二次确认。

### 2.5 契约与验收（`examples/broker/`, `tests/contracts/test_venue_adapter_contract.py`）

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

- **脱敏录像输入**：`fixtures/gm_recorded/` 包含正常委托、部分成交、重复 `execution_report`、缺失 `order_status_change`、提交超时但已有 `sid`、断线重连六组文件序列与独立对账单（另含参数扰动场景）。
- **输出**：`VenueContractReport`（能力矩阵逐项实测结果、状态映射表、已知限制、降级建议）。
- **核心断言**：
  - 提交超时后查询到 `sid` 已存在 → 发单次数仍为 `1`；
  - 重复成交号只生成一个 `VenueEvent`，账本不重复记账；
  - 重启恢复后不依赖 `order_status_change` 也能重建全部在途单与持仓；
  - 离线通过不等于真实通道可用：在线仿真与小资金验收单独记录券商终端版本、权限与对账截图/文件摘要。

---

## 3. M23 `failover`：双通道容灾与切换（P7）

### 3.1 复杂性与安全模型
1. **主通道断线 ≠ 没有成交**：本地崩溃时券商可能已接受或成交订单，备端不知情。
2. **目标仓位 ≠ 订单状态**：PTrade 等目标跟随通道会自行计算差异，可能重复执行主端已完成的买入。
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
4. 不同券商的量化权限、接口频率限制与文件单/原生 API 能力在接入前实测核验，记录于 `docs/adr/0006-broker-channel-selection.md`。

## 5. 跨模块契约测试

1. 任意新增 `ExecutionVenue` 实现必须跑通统一的 `tests/contracts/test_venue_adapter_contract.py`（正常受理、部分成交、拒绝、撤单、超时查单、重复成交去重、断线恢复）。
2. M20 OMS + M22 单通道录像：验证从 `TargetPortfolio` 到真实文件单/回报的端到端状态一致性。
3. M23 + 双 M22 模拟实例：验证切换前后账户级持仓、现金与委托总量守恒，无双发、无漏发。

## 6. Agent 任务拆分（Handoff Task Cards）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T6.1** | 定义 M22–M23 领域模型与端口（`VenueCapabilities`/`VenueContractReport`/`ChannelState`/`AccountConsistencySnapshot`/`SwitchAuditRecord`）与统一通道契约测试套件 | P5 | 否（先行冻结契约） |
| **T6.2** | 实现 M22 掘金文件单适配器：原子 `.csv` + `.fin`、`sid` 映射、回报去重、快照兜底恢复、超时查单、脱敏录像 examples/tests | T6.1 | 与 T6.3 并行 |
| **T6.3** | 实现 M22 PTrade 适配器（目标文件版本/时效校验、薄策略回报对账、自动化等级降级）及原生 API 能力矩阵模板、examples/tests | T6.1 | 与 T6.2 并行 |
| **T7.1** | 实现 M23 `failover`：隔离证明校验、账户一致性快照、剩余差额计算、人工审批与硬拦截、主端 fenced 持久化、examples/tests | T6.2（至少一个真实通道实现） | 否 |
| **T7.2** | 五类容灾故障演练 E2E、运维/切换/合规 Runbook、ADR 0006/0007 与阶段验收 | T7.1 | 否 |

## 7. 阶段完成检查清单

- [ ] 未实现或引入任何 miniQMT / xtquant 依赖或适配器；QMT 内置策略仅作文档化的托管薄执行边界。
- [ ] 掘金文件单写入采用“临时文件 + 原子改名 + `.fin` 收尾”，恢复不单纯依赖 `order_status_change` 流水。
- [ ] 提交超时后先查单，确认无此委托落 `NOT_FOUND_CONFIRMED`，获授权前绝不重发。
- [ ] 首期切换严格限定同券商同资金账号；跨账号、主通道未隔离、存在 `UNKNOWN` 委托或账实不一致时，人工批准也无法切换下单。
- [ ] 切换仅执行账户级剩余差额，主通道切换后被持久隔离直至重新对账。
- [ ] `broker`、`failover` 模块离线 `verify` / `test` 与契约测试全部通过，`uv run lint-imports` 无违规。
