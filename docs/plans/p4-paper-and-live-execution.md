# Phase 4 实施方案：模拟盘与单券商半自动实盘执行（QMT 内置 / PTrade）

> 对应包：`src/qw/live/`
> 配套架构：[`docs/quant-workspace.md`](../quant-workspace.md) §7、[ADR-0005](../adr.md#adr-0005)

---

## 0. 阶段目标、边界与出口门禁

### 0.1 目标
1. 建立事务性 **SQLite（WAL）实盘状态库**（`state.py`），持久化 `package_id` 幂等防重记录、成交 `exec_id` 去重、实盘账本事件与 **Kill Switch** 状态。
2. 实现**盘前风控门禁**（`pretrade.py`）与 **Webhook 消息通知**（`notify.py`，微信/钉钉/飞书），跑通个人实盘“盘后预览 → 盘前确认/风控 → 下发目标包 → 盘后快照对账”半自动守护闭环。
3. 实现**连续模拟盘**（`paper.py`），复用 Phase 3 同一套 `rules`/`cost`/`ledger` + 实时行情快照（使用 **AKShare 实时价格快照**），每日自动输出 **回测 vs 模拟盘成交偏差日报**。**能力降级约束**：AKShare 不提供权威的盘前涨跌停价或停牌状态；在独立权威数据源实现前，模拟盘/盘前的涨跌停与停牌校验必须显式降级并走人工确认（`manual_confirm`），不得假装存在 QMT 行情馈送。
4. 实现统一 **`TargetFilePackage` 原子文件交换契约**（`target_package.py`）与两个单券商薄执行适配器（共用同一协议，实盘只启用单一活跃通道）：
   - **QMT 内置策略**（`brokers/qmt_builtin/` + 零第三方依赖客户端薄脚本，不引入 `xtquant`）；
   - **PTrade**（`brokers/ptrade/` + 沙箱薄脚本）。
5. 实现**基于券商全量快照的盘后对账与恢复**（`reconcile.py`），不单靠异步回调流水，账实不平立即告警并自动开启 Kill Switch。

### 0.2 明确不做（Non-goals）
- 不实现双券商自动容灾切换（原 M23）——单通道异常直接告警人工介入；
- 不实现盘中复杂拆单算法（TWAP/VWAP/POV）；
- 不实现 miniQMT/`xtquant`、掘金量化、原生柜台 API（XTP/TORA/MATIC）与 FIX；
- 不在 QMT / PTrade 客户端薄脚本中放置因子计算、Alpha 模型或组合优化；
- 不触碰银证转账等非交易权限。

### 0.3 出口门禁（全部满足才允许进入小资金实盘）
1. `uv run pytest tests/live` 全绿（离线脱敏录像，零外网与零真实券商凭据）；
2. 六类故障演练测试全通过：
   - 重复投递同一 `package_id` → 幂等拒绝，实际执行次数仍为 `1`；
   - 过期 `TargetFilePackage`（超过 `valid_until`）或篡改 `content_sha256` → 端内薄脚本拒绝执行；
   - 下发后等待回执超时 → 状态置 `UNKNOWN`，查全量委托快照发现已有委托后恢复跟踪，**绝不重发新包**；
   - 重复推送同一 `exec_id` 成交回报 → 账本仅记账一次；
   - 缺失增量回调流水 + 程序重启 → 仅靠全量 `account/orders/fills` 快照完整恢复状态；
   - 注入 `1.00 CNY` 现金差异或 `100` 股持仓差异 → 盘后对账报警并自动激活 Kill Switch，拦截下一次目标下发；
3. **模拟盘验收（上线前，客观数值阈值）**：连续运行至少 2 周（覆盖至少 2 次调仓），每日 `drift_report` 满足默认阈值（可在配置覆盖）：成交价相对回测开盘基准加权偏离 **`<= 30 bps`**、非预期未成交笔数占比 **`<= 5%`**、单日费用差 **`<= max(5.00 CNY, 10 bps × 当日成交额)`**；任何超阈项须有明确原因记录。
4. **实盘前置人工核验**：已在目标券商开通对应权限并完成程序化交易报备（如有要求），已用 100 股小单实测目标包下发、先卖后买、`orderRemark` 透传长度与全量快照导出。

---

## 1. 文件清单

```text
config/
  live_qmt.yaml                  # QMT 内置目标跟随示例配置（不含账户敏感信息）
  live_ptrade.yaml               # PTrade 目标跟随示例配置
src/qw/live/
  __init__.py
  state.py                       # SQLite(WAL)：packages、fills、ledger_events、kill_switch、audit_log
  pretrade.py                    # 盘前风控（数据新鲜度、Layer1/2 质检通过、Kill Switch、仓位/单票上限、价格漂移）
  target_package.py              # TargetFilePackage 模型、canonical sha256、临时文件+fsync+replace+.fin 原子交换
  reconcile.py                   # 全量快照拉取、exec_id 去重入账、现金/持仓逐项对账与 Kill Switch 触发
  paper.py                       # 模拟盘运行器（复用 backtest rules/ledger + AKShare 行情）与偏差日报
  notify.py                      # Webhook 告警与调仓预览推送（钉钉/飞书/企业微信/Server酱/Console）
  runner.py                      # prepare / emit / reconcile / paper-run 高层编排
  cli.py                         # qw live <prepare|emit|reconcile|paper-run|kill-switch>
  brokers/
    base.py                      # BrokerChannel Protocol 与 BrokerSnapshot 模型
    qmt_builtin/
      adapter.py                 # 主系统侧：写目标包、读心跳与 account/orders/fills 快照、超时查单
      capabilities.yaml          # 实测能力清单（终端版本、备注透传长度、自动化等级）
      qmt_target_follower.py     # QMT 客户端内置薄脚本（零第三方依赖：仅标准库 + passorder/get_trade_detail_data/run_time）
    ptrade/
      adapter.py                 # 主系统侧：共用 TargetFilePackage 编解码与对账适配
      capabilities.yaml
      ptrade_target_follower.py  # PTrade 云端沙箱薄脚本（遵守平台白名单）
tests/
  fixtures/live/                 # 脱敏目标包与券商快照录像（正常/部分成交/重复/过期/超时/差额）
  live/
    test_target_package_atomic.py
    test_state_and_kill_switch.py
    test_pretrade_and_reconcile.py
    test_qmt_and_ptrade_adapters.py
    test_paper_and_drift_report.py
```

---

## 2. 核心契约与安全机制

### 2.1 统一 `TargetFilePackage` 与原子交换（`target_package.py`）

```python
class ExecutionPolicy(BaseModel):
    order_type: Literal["limit"] = "limit"
    sell_before_buy: bool = True
    slice_count: int = 1                    # 个人日频默认 1；可选 2–3 次简单定时切片
    slice_interval_sec: int = 300
    price_drift_threshold_bps: Decimal = Decimal("100.00")
    price_drift_action: Literal["skip", "proceed_as_is"] = "skip"

class TargetPositionItem(BaseModel):
    instrument_id: str
    target_weight: Decimal                  # 固定小数位 Decimal，避免 float 精度/科学计数法导致跨端哈希失配
    ref_price: Decimal                      # 决策参考价（用于端内价格漂移护栏）
    locked_shares: int | None = None        # 停牌等锁定持仓提示

class TargetFilePackage(BaseModel):
    package_id: str                         # 逻辑唯一标识：{strategy_id}:{decision_date}:{seq}（禁止直接拼进 Windows 文件名）
    account_id: str
    strategy_id: str
    strategy_version: str
    signal_id: str
    target_date: date
    valid_from: AwareDatetime
    valid_until: AwareDatetime
    execution_policy: ExecutionPolicy
    positions: list[TargetPositionItem]
    cash_buffer_weight: Decimal = Decimal("0.02")
    content_sha256: str                     # 排除本字段后的 canonical JSON sha256
```

**Canonical JSON、安全落盘文件名与 `package_id` 短摘要规范（跨进程零歧义，QMT / PTrade / 主系统严格一致）**：
- **Canonical JSON**（计算 `content_sha256` 前）：UTF-8 无 BOM、`json.dumps(payload_without_sha256, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)`（显式禁止 `NaN`/`Infinity` 非标 JSON）；`Decimal` 统一按字段固定小数位格式化为字符串（价格 4 位如 `"10.2500"`、权重 6 位如 `"0.050000"`、bps 2 位如 `"100.00"`，消除 `0.1+0.2`、科学计数法 `1e-05`、`1` vs `1.0` 等跨端序列化差异）；`AwareDatetime` 统一输出 `+08:00` ISO-8601 字符串；`positions` 数组按 `instrument_id` 字典序升序排列后再序列化计算 `sha256`。读端验完 `.fin` 的 `sha256` 后，必须对**同一份已校验字节**解析并核验 `content_sha256`。
- **`package_id` 柜台备注短摘要（`remark_tag`）与 Windows 安全文件名**：
  - `pkg_short_id = sha256(package_id.encode("utf-8")).hexdigest()[:12]`；
  - 柜台备注 `remark_tag = "QW:" + pkg_short_id`（固定 15 字符纯 ASCII，小于 QMT C++ `order_remark` 24 字节上限）；在 SQLite `emitted_packages` 表建 `remark_tag UNIQUE` 约束防碰撞，碰撞立即报错拒发；
  - **落盘文件名禁止包含 `:`**（Windows NTFS 保留字符，否则在 QMT Windows 端直接触发 `WinError 123`）：目标包、回执文件统一使用安全短标识命名，如 `target_<target_date>_<pkg_short_id>.json`、`ack_<pkg_short_id>.json`。
- **Phase 4 开工前契约冻结**：在 Phase 3 完成后、拆出 `T4.1–T4.4` 子卡前，须结合真机实测结果：① 兼容扩展 `src/qw/core/atomic_package.py` 的 `FinProducer` 与 `write_atomic_with_fin` 支持 **`"ptrade_follower"`**（当前仓内仅允许 `"quant_live"` / `"qmt_follower"`，不扩展会拒收 PTrade 快照 `.fin`）；② 在 `src/qw/core/` 一次性冻结 `ack`、`heartbeat` 与 `account/orders/fills` 快照的完整 Pydantic Schema（含跨主系统与薄端的黄金 SHA-256 测试向量）。

**原子写入协议**（主系统写目标包与客户端写快照均严格遵守，共享中性核心 `qw.core.atomic_package` 定义的 `.fin` JSON Schema、`FinMarker`、sha256 校验与 `verify_fin_and_read_bytes` 语义）：
1. 序列化 canonical JSON 写入同目录隐藏文件 `.tmp-<name>.json`；
2. 执行 `f.flush()` + `os.fsync(f.fileno())`；
3. 调用 `os.replace(tmp_path, final_path)` 原子改名；
4. 同法原子写入同名 `<final_filename>.fin` JSON（字段：`schema_version`、`file`、`sha256`、`bytes`、`rows: null`、`exported_at`、`producer`、`terminal_version`）；
5. 读端只在检测到 `.fin` 且 `sha256` 校验一致时才受理。

### 2.2 SQLite（WAL）状态机、Write-Ahead 防重与 Kill Switch（`state.py`）

单机 SQLite（启用 `PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;`）维护四张核心表：
1. `emitted_packages(package_id PK, remark_tag UNIQUE, account_id, channel, target_date, status, payload_sha256, emitted_at, acked_at, note)`
   - **Write-Ahead 顺序（杜绝“文件已写但 DB 未提交”的重复发单窗口）**：合法状态迁移为 `PREPARED → EMITTING → EMITTED → ACKED → COMPLETED | PARTIAL | REJECTED | EXPIRED`。写目标文件前**必须先在 SQLite 事务提交 `EMITTING`**（锁定 `package_id`、`remark_tag` 与 `payload_sha256`），再原子写目标包与 `.fin`，最后更新为 `EMITTED`。
   - **崩溃与超时恢复**：重启发现 `EMITTING` 或等待回执超时，一律进入 `UNKNOWN`；恢复时先核验交换目录文件、回执与券商全量委托快照，查清前（即使跨日）持续拦截同账户新包下发，人工确无委托后才可标记 `NOT_FOUND_CONFIRMED`。
   - **重复 `package_id` 主键唯一约束**，同 ID 同哈希幂等返回，同 ID 异哈希报错 `LIVE_PACKAGE_TAMPERED`，绝不二次落盘。
2. `processed_fills(exec_id PK, package_id, order_id, instrument_id, side, qty, price, fee, fill_time)`
   - 按券商成交号 `exec_id` 唯一去重（保留同秒同价同量但不同 `exec_id` 的多笔真实分笔成交）；若收到相同 `exec_id` 但数量/价格/方向/标的与已入库记录不一致，立即阻断报错而非静默忽略；同一成交与本地 `ledger_events` 在**同一 SQLite 事务**内提交。
3. `ledger_events(event_id PK, event_type, occurred_at, payload_json)`
   - 复用 Phase 3 `backtest/ledger.py` 的事件格式，随时可从头重放重建账户状态。
4. `kill_switch(id PK, version, active, reason, triggered_at, cleared_at, cleared_by)`
   - **先持久化再通知**：触发故障时必须在 SQLite 原子提交 `active=1`（递增 `version`）后才发 Webhook 告警，通知投递失败绝不回滚 Kill Switch；
   - **乐观锁防误清**：人工执行 `qw live kill-switch --clear --expected-version <v> --reason "..."` 时校验 `version`，若期间并发触发了新故障则拒绝清除；
   - **文件系统哨兵联动（`HALT`）**：除 SQLite 表外，在主系统运行目录及本地/共享交换目录同步维护原子写入的 `HALT` 哨兵文件（文件存在或不可读即 fail-closed 拒单），支持 SQLite 被锁时人工直接 `touch HALT` 零秒停机，并允许本地 QMT / PTrade `synced_dir` 薄脚本零依赖检测同目录 `HALT` 停单（注：PTrade 云端隔离 `manual_upload` 沙箱无法跨网读本地 `HALT`，盘中仍需人工在券商端撤单，但主系统发包门禁仍被阻断）。

### 2.3 QMT 内置策略与 PTrade 薄脚本规范

#### QMT 内置策略（`brokers/qmt_builtin/qmt_target_follower.py`）
- **零第三方依赖 + 兼容旧版内置 Python（`>=3.6`）**：仅用 Python 标准库（`json`, `os`, `hashlib`, `datetime`, `decimal`）及原生策略 API（`init`/`handlebar`/`passorder`/`get_trade_detail_data`/`run_time`），不使用 3.10+ 语法；交换目录按旁路配置 `qmt_bridge_config.json`（或 `~/.quant_qmt_bridge.json`）→ 环境变量 → 顶部常量三级加载。
- **主线程安全与状态持久化**：所有文件扫描、下单与快照导出全部在 `run_time` 回调主线程内完成，**禁止**开后台线程调用 `ContextInfo`，不监听任何网络端口，不导入 `xtquant`；**严禁将已执行 `package_id` 集合或实盘状态存放在 `ContextInfo` 属性上**（QMT 盘中会深拷贝回滚 `ContextInfo`），必须持久化到本地状态文件与模块级对象。
- **端内执行步骤**：
  1. 定时写 `heartbeat.json`（含当前时间与账号状态），并检查交换目录是否存在 `HALT` 哨兵文件；
  2. 扫描目标目录新 `.fin` 文件 → 校验 `.fin` 后对同一份已校验字节核验 `content_sha256`、`account_id`、`target_date`、`[valid_from, valid_until)` 及本地已执行集合（拒绝重复或过期 `package_id`，原子写出安全命名的 `ack_<pkg_short_id>.json` + `.fin` 回报结果）；
  3. 用 `get_trade_detail_data` 读取当前真实资金（**明确映射 `m_dAvailable` 可用资金、`m_dFrozenCash` 冻结资金、`m_dBalance` 总资产、`m_dInstrumentValue`/`m_dStockValue` 市值，绝不把 `m_dBalance` 误当现金**）、持仓、可卖量与在途单，直接读取 QMT 原生实时行情（`get_full_tick` / `get_instrumentdetail`，停牌核查 `openInt` 状态）校验停牌、涨跌停与 `price_drift_threshold_bps`；
  4. **严格先卖后买**（支持简单分片），将 15 字符 `remark_tag` 写入 `orderRemark`（确保 `<= 24` 字节）；跳过停牌/一字板并写入执行摘要；
  5. 定时（如每 10 秒及 `15:10` 盘后）原子导出 `account_snapshot.json`、`orders_snapshot.json`、`fills_snapshot.json`（因 QMT `get_trade_detail_data` 仅保留当日缓存、跨日清空，盘后快照必须当日落盘；读取 `DEAL` 手续费时兼容新版 `m_dCommission` 与旧版拼写 `m_dComission`）。

#### PTrade（`brokers/ptrade/ptrade_target_follower.py`）
- 共用同一 `TargetFilePackage` JSON 结构、Canonical SHA-256、安全文件名（无冒号）与哈希/时效/`package_id` 校验规则；**注意代码格式转换**：PTrade 沪市后缀为 `.SS`（如 `600570.SS`），适配器边界负责与规范 `XSHG:600570` / `XSHE:000001` 双向映射；
- **云端沙箱传输机制（按券商权限二选一，写入 `capabilities.yaml`）**：
  1. `synced_dir`：券商 PTrade 客户端支持本地目录挂载/研究目录同步时，主系统直接原子写入同步目录并拉回导出快照；
  2. `manual_upload`（通用兜底）：云端沙箱完全隔离本地文件系统时，主系统将目标包 + `.fin` 输出到待上传目录并推送 Webhook 提醒，人工在盘前上传至 PTrade 研究目录、收盘后下载对账快照供 `qw live reconcile` 核对（此模式强制锁定 `automation_level: manual_confirm`）；
- 遵守平台库白名单，在 `before_trading_start` 加载并校验目标包，`handle_data` 先卖后买下单，`after_trading_end` 优先调用平台原生 `get_trades_file()`（含实盘 `trading_fee` 列）并结合账户/持仓查询原子导出规范对账快照（`.fin` `producer="ptrade_follower"`）；
- 若券商 PTrade 环境无法提供盘中实时查询或完整备注透传，`capabilities.yaml` 自动将 `automation_level` 锁定为 `manual_confirm`（每次发单必须人工加 `--confirm`）。

### 2.4 盘前风控、盘后对账与模拟盘偏差监控

- **盘前风控（`pretrade.py`）**：
  1. `kill_switch.active == False` 且未检测到 `HALT` 哨兵文件；
  2. 前一交易日数据复用 `qw.data.readiness` 校验证据就绪——必须通过市场 Layer 1 硬质检且 **`data_generation` 与 `policy_fingerprint` 与当前规范库一致**（且 Layer 2 快照核对无未处理严重告警）；
  3. 券商端心跳新鲜（若为本地 QMT 通道，心跳延迟 `< 60s`）；
  4. 目标仓位权重合法（单票 `<= max_single_weight`、现金缓冲 `>= min_cash_buffer`、权重和 `<= 1.0 + 1e-6`、无重复标的）；
  5. 若同账户存在任何 `EMITTING` 或 `UNKNOWN` 未决目标包（含跨日遗留），禁止再发新包；
  6. **每日发包配额上限**：检查当日已发包数 `< max_packages_per_day`（个人日频策略默认 `2`），防止外部定时任务配置错误循环重发。
- **盘后对账（`reconcile.py`）**：
  1. **快照一致性前置校验**：确认 `account_snapshot`、`orders_snapshot`、`fills_snapshot` 三类文件齐全且同 `account_id`、同 `trade_date`、`.fin` 校验通过，缺任一文件则阻断对账并告警；
  2. **部分成交 `exec_id` 去重与 5 元最低佣金母单归集**：
     - A 股单笔委托母单（`order_id`）拆为多笔部分成交（多个 `exec_id`）时，券商按母单合并收取一次 5 元最低佣金，绝不按每笔 `exec_id` 分别收 5 元；
     - 本地账本按 `exec_id` 去重入账时，**实盘费用以券商实收 `fee` 为准**（不逐笔 `exec_id` 套用 5 元最低佣金模型），费用合理性核验按 **`order_id` 聚合**后与 `cost.py` 比对；若 `capabilities.yaml` 标明该券商当日 `DEAL` 回报手续费为 `0` 或估费（夜间清算才出实费），须走 `order_id` 聚合估算并标记 `fee_pending_eod_settlement` 待次日盘前复核；
  3. **现金与持仓核对**：
     - 现金核对以券商总现金余额 **`available_cash + frozen_cash`**（严禁误用 QMT 总资产 `m_dBalance`）为准，同时校验盘后无挂单时 `frozen_cash == 0`、并将待到账应收分红与可用现金区分核对；现金容差 `<= 0.05 CNY`、每股持仓股数容差严格为 `0` 股；
  4. 任一项不平 → 写出差异明细报告、**先原子持久化触发 Kill Switch 与 `HALT` 哨兵**、再推送高优 Webhook 告警（告警投递失败不解除 Kill Switch）。
- **模拟盘与偏差日报（`paper.py`）**：
  - 模拟盘消费 **AKShare 实时价格快照**（带采样时间戳与新鲜度检查），复用 `backtest` 同一套规则/账本运行每日全流程；**降级与人工确认**：AKShare 不提供权威的盘前涨跌停价与停牌状态，在独立权威源实现前不得将模拟盘/盘前的涨跌停、停牌判断当作交易所权威状态，必须显式标记为降级并进入人工确认（`manual_confirm`），不得假装仍存在 QMT 行情馈送；
  - **跨日漏跑自动补结算**：在 SQLite 持久化 `last_settled_date`，若某日未运行、后续重启时按交易日历顺序逐日补齐中间交易日的 **T+1 结转与除权/分红/退市账本事件**（禁止跳过中间交易日导致分红漏记）；
  - **同初态偏差日报（`drift_report_<date>.md`）**：每日冻结开盘前同一份账户初态、目标与规则版本，收盘后加稳态延迟缓冲（如 `15:15` 后）用真实当日日线跑一遍 Phase 3 `backtest` 单日回放，按 `(package_id, instrument_id, side)` 对齐模拟盘与回放成交，输出成交额加权价格偏离 bps（当日零成交时显式标 `not_evaluated` 不除零）、非预期未成交占比与费用差，任一项超过 §0.3 预设阈值（价格 `> 30 bps`、非预期未成交 `> 5%`、费用差 `> max(5 CNY, 10 bps)`）即自动标红告警。

---

## 3. 核心测试用例（`tests/live/`）

| 测试文件 | 必测场景与断言 |
|---|---|
| `test_target_package_atomic.py` | canonical `content_sha256` 在固定 Decimal 权重/价格与 `allow_nan=False` 下稳定复现（含黄金向量）；篡改单票权重 1 bps 或注入 `NaN` → 校验失败拒收；落盘文件名与 `ack_<pkg_short_id>.json` 不含 Windows 非法字符 `:`；`FinProducer` 校验同时放行 `quant_live`/`qmt_follower`/`ptrade_follower`；未出现 `.fin` 前读端忽略半写文件 |
| `test_state_and_kill_switch.py` | Write-Ahead `PREPARED → EMITTING → EMITTED` 崩溃恢复（重启遇 `EMITTING` 转 `UNKNOWN` 不重发）；同一 `package_id` 二次 `emit` 幂等拦截、同 ID 异哈希报 `LIVE_PACKAGE_TAMPERED`；同一 `exec_id` 回放 3 次账本只记 1 次、同 `exec_id` 异价/异量阻断报错；同秒同价同量但不同 `exec_id` 保留全部成交；激活 Kill Switch 与 `HALT` 哨兵后 `pretrade` 强制拒绝发单，通知失败不回滚停机，带过时 `expected_version` 清除被拒、匹配最新 `version` 人工 `--clear` 后恢复 |
| `test_pretrade_and_reconcile.py` | 前日数据质检失败或 `data_generation`/`policy_fingerprint` 过期 / 心跳过期 / 存在跨日 `UNKNOWN` 包 / 超出 `max_packages_per_day` → 盘前风控阻断；缺失任一快照或跨账户/跨日快照 → 对账阻断；一笔母单拆为 3 笔部分成交 `exec_id` 仅按母单合并核算 1 次 5 元最低佣金不误报；正确以 `available_cash + frozen_cash`（非 `m_dBalance`）对账并测 `0.05` vs `0.06 CNY` 边界；注入 `1.00 CNY` 现金差或 `100` 股持仓差 → 对账失败并自动打开 Kill Switch |
| `test_qmt_and_ptrade_adapters.py` | 基于脱敏录像回放 6 类故障：正常先卖后买、部分成交、重复/过期 `package_id` 拒绝、下发超时后从 `orders_snapshot` 查到已有委托不重发、无增量回调下重启靠全量快照完整恢复；验证 QMT `m_dCommission`/`m_dComission` 兼容与非 `ContextInfo` 状态持久化；验证 PTrade `.SS`↔`XSHG` 代码双向映射与 `get_trades_file` 对账解析 |
| `test_paper_and_drift_report.py` | 连续 5 个合成交易日模拟盘重启重放余额逐分一致；跳过含除权日的中间交易日后重启自动按日历补齐 T+1 与分红入账；零成交日 `drift_report` 价偏标 `not_evaluated` 不除零；默认阈值 `30 bps` 下注入 `15 bps`/`30 bps` 偏离**不告警**、注入 `31 bps`（或将配置阈值覆盖为 `10 bps` 时注入 `15 bps`）准确计算偏差并触发阈值告警 |

---

## 4. 任务卡拆分（Phase 4）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T4.1** | 实现 `live/target_package.py`（统一目标包与原子 `.fin` 交换）与 `live/state.py`（SQLite WAL 事务表、幂等防重、Kill Switch）+ 单元测试 | Phase 3 | 与 T4.2 并行 |
| **T4.2** | 实现 `live/pretrade.py`、`live/reconcile.py` 与 `live/notify.py`（可插拔 Webhook + Console）+ 单元测试 | Phase 3 | 与 T4.1 并行 |
| **T4.3** | 实现 `live/paper.py`（模拟盘驱动与回测偏差日报）+ 端到端故障注入与重启重放测试 | T4.1, T4.2 | 与 T4.4 并行 |
| **T4.4** | 实现 `brokers/qmt_builtin/`（适配器 + 零第三方依赖客户端薄脚本）与 `brokers/ptrade/`（适配器 + 沙箱薄脚本）、`live/runner.py`、CLI 与脱敏录像全套测试 | T4.1, T4.2 | 与 T4.3 并行 |
