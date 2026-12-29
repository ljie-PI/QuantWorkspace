# Phase 4 实施方案：模拟盘与单券商半自动实盘执行（QMT 内置 / PTrade）

> 对应包：`src/qw/live/`
> 配套架构：[`docs/quant-workspace.md`](../quant-workspace.md) §7、[`docs/adr/0005-single-broker-target-file-live-execution.md`](../adr/0005-single-broker-target-file-live-execution.md)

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
    price_drift_threshold_bps: float = 100.0
    price_drift_action: Literal["skip", "proceed_as_is"] = "skip"

class TargetPositionItem(BaseModel):
    instrument_id: str
    target_weight: float
    ref_price: Decimal                      # 决策参考价（用于端内价格漂移护栏）
    locked_shares: int | None = None        # 停牌等锁定持仓提示

class TargetFilePackage(BaseModel):
    package_id: str                         # {strategy_id}:{decision_date}:{seq}
    account_id: str
    strategy_id: str
    strategy_version: str
    signal_id: str
    target_date: date
    valid_from: AwareDatetime
    valid_until: AwareDatetime
    execution_policy: ExecutionPolicy
    positions: list[TargetPositionItem]
    cash_buffer_weight: float = 0.02
    content_sha256: str                     # 排除本字段后的 canonical JSON sha256
```

**Canonical JSON 与 `package_id` 短摘要规范（跨进程零歧义，QMT / PTrade / 主系统严格一致）**：
- **Canonical JSON**（计算 `content_sha256` 前）：UTF-8 无 BOM、`json.dumps(payload_without_sha256, sort_keys=True, separators=(",", ":"), ensure_ascii=False)`；`Decimal` 统一格式化为固定 4 位小数字符串（如 `"10.2500"`）；`AwareDatetime` 统一输出 `+08:00` ISO-8601 字符串；`positions` 数组按 `instrument_id` 字典序升序排列后再序列化计算 `sha256`。
- **`package_id` 柜台备注短摘要（`remark_tag`）**：`"QW:" + sha256(package_id.encode("utf-8")).hexdigest()[:12]`（固定 15 字符纯 ASCII，兼容常见券商 16–32 字节备注长度上限）；在 SQLite `emitted_packages` 表建 `remark_tag UNIQUE` 约束防哈希碰撞，碰撞立即报错拒发。
- **Phase 4 开工前契约冻结**：在 Phase 3 完成后、拆出 `T4.1–T4.4` 子卡前，须结合真机实测结果在 `src/qw/core/` 一次性冻结 `ack`、`heartbeat` 与 `account/orders/fills` 快照的完整 Pydantic Schema。

**原子写入协议**（主系统写目标包与客户端写快照均严格遵守，共享中性核心 `qw.core.atomic_package` 定义的 `.fin` JSON Schema、`FinMarker`、sha256 校验与 `verify_fin_and_read_bytes` 语义；不再引用历史 p1 §2.5 的 QMT 行情导出实现）：
1. 序列化 canonical JSON 写入同目录隐藏文件 `.tmp-<name>.json`；
2. 执行 `f.flush()` + `os.fsync(f.fileno())`；
3. 调用 `os.replace(tmp_path, final_path)` 原子改名；
4. 同法原子写入同名 `<final_filename>.fin` JSON（字段：`schema_version`、`file`、`sha256`、`bytes`、`rows: null`、`exported_at`、`producer`、`terminal_version`）；
5. 读端只在检测到 `.fin` 且 `sha256` 校验一致时才受理。

### 2.2 SQLite（WAL）状态机与防重表（`state.py`）

单机 SQLite（启用 `PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;`）维护四张核心表：
1. `emitted_packages(package_id PK, target_date, status, payload_sha256, emitted_at, acked_at, note)`
   - 合法状态迁移：`PREPARED → EMITTED → ACKED → COMPLETED | PARTIAL | REJECTED | EXPIRED`，超时进入 `UNKNOWN`，查全量快照确无委托后人工标记 `NOT_FOUND_CONFIRMED`；
   - **重复 `package_id` 主键唯一约束**，任何重试绝不二次落盘。
2. `processed_fills(exec_id PK, package_id, order_id, instrument_id, side, qty, price, fee, fill_time)`
   - 按券商成交号 `exec_id` 唯一去重，同一成交与本地 `ledger_events` 在**同一 SQLite 事务**内提交。
3. `ledger_events(event_id PK, event_type, occurred_at, payload_json)`
   - 复用 Phase 3 `backtest/ledger.py` 的事件格式，随时可从头重放重建账户状态。
4. `kill_switch(id PK, active, reason, triggered_at, cleared_at, cleared_by)`
   - `active=1` 时，`pretrade.py` 强制拒绝一切 `emit` 操作，直到人工运行 `qw live kill-switch --clear --reason "..."`。

### 2.3 QMT 内置策略与 PTrade 薄脚本规范

#### QMT 内置策略（`brokers/qmt_builtin/qmt_target_follower.py`）
- **零第三方依赖 + 兼容旧版内置 Python（`>=3.6`）**：仅用 Python 标准库（`json`, `os`, `hashlib`, `datetime`）及原生策略 API（`init`/`handlebar`/`passorder`/`get_trade_detail_data`/`run_time`），不使用 3.10+ 语法；交换目录按旁路配置 `qmt_bridge_config.json`（或 `~/.quant_qmt_bridge.json`）→ 环境变量 → 顶部常量三级加载。
- **主线程安全**：所有文件扫描、下单与快照导出全部在 `run_time` 回调主线程内完成，**禁止**开后台线程调用 `ContextInfo`，不监听任何网络端口，不导入 `xtquant`。
- **端内执行步骤**：
  1. 定时写 `heartbeat.json`（含当前时间与账号状态）；
  2. 扫描目标目录新 `.fin` 文件 → 核验 `content_sha256`、`account_id`、`target_date`、`[valid_from, valid_until)` 及本地已执行集合（拒绝重复或过期 `package_id`，写 `ack_<package_id>.json` 回报结果）；
  3. 用 `get_trade_detail_data` 读取当前真实资金、持仓、可卖量与在途单，直接读取 QMT 原生实时行情（`get_full_tick` / `get_instrumentdetail`）校验停牌、涨跌停与 `price_drift_threshold_bps`（端内 `.fin`/目标包协议与 `qw.core.atomic_package` 一致；Phase 1 `qmt_exporter_script.py` 行情导出已移除，不再与之共享行情目录或导出工具）；
  4. **严格先卖后买**（支持简单分片），将 `package_id` 短摘要写入 `orderRemark`；跳过停牌/一字板并写入执行摘要；
  5. 定时（如每 10 秒及 15:10 盘后）原子导出 `account_snapshot.json`、`orders_snapshot.json`、`fills_snapshot.json`。

#### PTrade（`brokers/ptrade/ptrade_target_follower.py`）
- 共用同一 `TargetFilePackage` JSON 结构、Canonical SHA-256 与哈希/时效/`package_id` 校验规则；
- **云端沙箱传输机制（按券商权限二选一，写入 `capabilities.yaml`）**：
  1. `synced_dir`：券商 PTrade 客户端支持本地目录挂载/研究目录同步时，主系统直接原子写入同步目录并拉回导出快照；
  2. `manual_upload`（通用兜底）：云端沙箱完全隔离本地文件系统时，主系统将目标包 + `.fin` 输出到待上传目录并推送 Webhook 提醒，人工在盘前上传至 PTrade 研究目录、收盘后下载对账快照供 `qw live reconcile` 核对（此模式强制锁定 `automation_level: manual_confirm`）；
- 遵守平台库白名单，在 `before_trading_start` 加载并校验目标包，`handle_data` 先卖后买下单，`after_trading_end` 导出委托/成交/持仓对账文件；
- 若券商 PTrade 环境无法提供盘中实时查询或完整备注透传，`capabilities.yaml` 自动将 `automation_level` 锁定为 `manual_confirm`（每次发单必须人工加 `--confirm`）。

### 2.4 盘前风控、盘后对账与模拟盘偏差监控

- **盘前风控（`pretrade.py`）**：
  1. `kill_switch.active == False`；
  2. 前一交易日数据已通过 Phase 1 Layer 1 硬质检（且 Layer 2 快照核对无未处理严重告警）；
  3. 券商端心跳新鲜（若为本地 QMT 通道，心跳延迟 `< 60s`）；
  4. 目标仓位权重合法（单票 `<= max_single_weight`、现金缓冲 `>= min_cash_buffer`、权重和 `<= 1.0 + 1e-6`、无重复标的）；
  5. 若当日已有 `UNKNOWN` 未决目标包，禁止再发新包。
- **盘后对账（`reconcile.py`）**：
  1. 拉取全量 `fills_snapshot.json`，按 `exec_id` 去重写入本地 `ledger`；
  2. 对比 `account_snapshot.json` 与本地 `ledger.snapshot()` 的**现金**（容差 `<= 0.05 CNY`）及**每股持仓股数**（容差严格为 `0` 股）；
  3. 任一项不平 → 写出差异明细报告、推送高优告警、**自动触发 Kill Switch**。
- **模拟盘与偏差日报（`paper.py`）**：
  - 模拟盘消费 **AKShare 实时价格快照**，复用 `backtest` 同一套规则/账本运行每日全流程；**降级与人工确认**：AKShare 不提供权威的盘前涨跌停价与停牌状态，在独立权威源实现前不得将模拟盘/盘前的涨跌停、停牌判断当作交易所权威状态，必须显式标记为降级并进入人工确认（`manual_confirm`），不得假装仍存在 QMT 行情馈送；
  - 收盘后用真实当日日线跑一遍 Phase 3 `backtest` 单日回放，对比模拟盘成交，输出 `drift_report_<date>.md`（逐笔列出价格偏离 bps、因盘中波动导致的未成交差、费用差），任一项超过 §0.3 预设阈值（价格 `> 30 bps`、非预期未成交 `> 5%`、费用差 `> max(5 CNY, 10 bps)`）即自动标红告警。

---

## 3. 核心测试用例（`tests/live/`）

| 测试文件 | 必测场景与断言 |
|---|---|
| `test_target_package_atomic.py` | canonical `content_sha256` 稳定复现；篡改单票权重 1 bps → 校验失败拒收；未出现 `.fin` 前读端忽略半写文件 |
| `test_state_and_kill_switch.py` | 同一 `package_id` 二次 `emit` 必被幂等拦截；同一 `exec_id` 回放 3 次账本只记 1 次；激活 Kill Switch 后 `pretrade` 强制拒绝发单，人工 `--clear` 后恢复 |
| `test_pretrade_and_reconcile.py` | 前日数据质检失败 / 心跳过期 / 存在 `UNKNOWN` 包 → 盘前风控阻断；注入 `1.00 CNY` 现金差或 `100` 股持仓差 → 对账失败并自动打开 Kill Switch |
| `test_qmt_and_ptrade_adapters.py` | 基于脱敏录像回放 6 类故障：正常先卖后买、部分成交、重复/过期 `package_id` 拒绝、下发超时后从 `orders_snapshot` 查到已有委托不重发、无增量回调下重启靠全量快照完整恢复 |
| `test_paper_and_drift_report.py` | 连续 5 个合成交易日模拟盘重启重放余额逐分一致；注入 15 bps 成交价偏离 → `drift_report` 准确计算偏差并触发阈值告警 |

---

## 4. 任务卡拆分（Phase 4）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T4.1** | 实现 `live/target_package.py`（统一目标包与原子 `.fin` 交换）与 `live/state.py`（SQLite WAL 事务表、幂等防重、Kill Switch）+ 单元测试 | Phase 3 | 与 T4.2 并行 |
| **T4.2** | 实现 `live/pretrade.py`、`live/reconcile.py` 与 `live/notify.py`（可插拔 Webhook + Console）+ 单元测试 | Phase 3 | 与 T4.1 并行 |
| **T4.3** | 实现 `live/paper.py`（模拟盘驱动与回测偏差日报）+ 端到端故障注入与重启重放测试 | T4.1, T4.2 | 与 T4.4 并行 |
| **T4.4** | 实现 `brokers/qmt_builtin/`（适配器 + 零第三方依赖客户端薄脚本）与 `brokers/ptrade/`（适配器 + 沙箱薄脚本）、`live/runner.py`、CLI 与脱敏录像全套测试 | T4.1, T4.2 | 与 T4.3 并行 |
