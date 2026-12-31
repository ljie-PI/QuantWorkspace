# QuantWorkspace 分阶段实施方案

## 1. 阶段地图

| 阶段 | 进入条件 | 出口门禁 |
|---|---|---|
| [Phase 2：研究校验与组合构建](p2-research-validation-and-portfolio.md) · [#44](https://github.com/ljie-PI/QuantWorkspace/issues/44) | 核验[研究输入](#2-phase-2-研究输入核验) | 多日标签泄漏必拦截；HAC 与手算基准吻合；20 万资金整手可买性与停牌锁仓测试全过 |
| [Phase 3：A 股规则、账本与原生回测](p3-native-backtest-and-ledger.md) · [#45](https://github.com/ljie-PI/QuantWorkspace/issues/45) | Phase 2 通过 | 五个黄金场景精确到 `0.01 CNY`；未来扰动零漂移；无摩擦曲线与 Qlib 对齐 |
| [Phase 4：模拟盘与单券商实盘](p4-paper-and-live-execution.md) · [#46](https://github.com/ljie-PI/QuantWorkspace/issues/46) | Phase 3 通过；明确实盘通道 | 故障演练与模拟盘偏差验收通过；小资金实盘账实一致 |

## 2. Phase 2 研究输入核验

在使用真实数据作为研究输入前，随 [#44](https://github.com/ljie-PI/QuantWorkspace/issues/44) 核对并记录以下脱敏证据。可使用 [`scripts/validate_phase1.py`](../../scripts/validate_phase1.py) 的 `online --help` 获取隔离验证入口；离线 fixture、预演和代码合入不等于在线验收。

- **真实数据**：核实 Tushare 2,000 积分权限、行情 `probe`/`sync`/`update`、按股财报、市场质检及复权因子不混源。Layer 2 的 `DEGRADED` 不是对账通过。若存在已知财报漏抓，先按受影响报告期以 `--no-resume` 回补，再核实发布证据；另用 VIP 权限验证上一开市日至周末/周一的重叠、自然日财报 QA、水位不回退及每自然日 14 个首屏请求（不含分页）。缺权限时记录未完成。
- **独立 Qlib 读回**：核对未复权收盘价（`$close/$factor`）、涨跌幅、涨跌停、基准、YTD/单季/TTM、ROE 及重述前后；清单截止须与导出日历最后开市日一致，即使显式指定闭市日及零披露偏移也不得引入截止日之后的公告。参见 [ADR-0002](../adr/0002-qlib-upstream-file-decoupling.md) 和 [ADR-0006](../adr/0006-financial-pit-and-qlib-binary-bridge.md)。

## 3. 全局工程基线

- 依赖及工具配置以 [`pyproject.toml`](../../pyproject.toml) 为准；按阶段使用 `research` 和可选 `optimize` extra。核心包不引入 `pyqlib` 或 `backtrader`；Qlib 使用独立研究环境。
- 新 CLI 遵循 `qw <group> <cmd>`，并提供等价 Python 入口。后续业务 CLI 须在离线样本中端到端验收并生成 `run_meta.json`。
- 证券标识采用 `{EXCHANGE}:{CODE}`，并列按 `instrument_id` 字典序升序；交易日按 `Asia/Shanghai` 日历，时间戳带时区，生效区间采用 `[effective_from, effective_to)`。
- 账本与规则层用 `Decimal`；费用分项全精度计算后按 `ROUND_HALF_UP` 取至 `0.01 CNY`，佣金取 `max(min_commission, rounded_commission)`。
- 券商薄脚本按宿主要求兼容 Python `>=3.6`；核心 Python 版本及 Ruff/mypy 例外见项目配置。
- 凭据使用环境变量或未入库的本地 `.env`，不得进入日志与 fixture。默认测试不联网；`online` 用例仅显式运行。

```bash
uv sync --locked --extra dev
uv run --no-env-file pytest -m 'not online'
uv run ruff check src tests
uv run mypy src
```

## 4. Agent Handoff 执行规范

先读 [`AGENTS.md`](../../AGENTS.md)、[领域上下文](../../CONTEXT.md)、相关 [ADR](../adr/) 和对应阶段规格，再读 GitHub Issue 及评论。若规则或接口发生变化，同步更新领域上下文或阶段规格。

- 一张任务卡对应一个基于 `main` 的独立分支和 PR；PR 注明 `Closes #<issue_no>`。以 GitHub 原生 `blocked_by` 和规格中的依赖顺序为准。
- Phase 2–4 在派发并行任务前先在 `core/` 冻结所需的共享模型与 Protocol；有直接交付依赖的任务串行。每卡随实现交付类型注解、离线 fixture 和回归测试。
- 开盘撮合与交易约束见 [Phase 3 规格](p3-native-backtest-and-ledger.md)。五个手算场景的期望不能为适配实现而修改；如有差异，先核对公式并记录。

### 4.4 冻结错误码表（`src/qw/core/errors.py`）

复用 [`QuantError` 和已声明错误码](../../src/qw/core/errors.py)。下表仅列 Phase 2–4 待实现模块的用法：

| 错误码 | 触发条件 |
|---|---|
| `SIGNAL_CONTRACT_INVALID` / `PIT_LABEL_NOT_MATURED` | 信号契约无效 / 多日标签在训练截止时尚未成熟 |
| `OPT_UNCALIBRATED_SCORE` / `OPT_INFEASIBLE` | 缺少校准收益 / 优化不可行 |
| `RULE_NOT_FOUND` / `RULE_AMBIGUOUS` | 无法匹配或歧义匹配规则版本 |
| `RULE_SELLABLE_INSUFFICIENT` / `RULE_LOT_INVALID` / `RULE_CASH_INSUFFICIENT` | 违反 T+1 可卖量 / 整手规则 / 可用现金不足 |
| `REJECT_SUSPENDED` / `REJECT_LIMIT_UP_OPEN` / `REJECT_LIMIT_DOWN_OPEN` | 停牌 / 开盘一字涨停买单 / 开盘一字跌停卖单 |
| `LEDGER_ACCOUNTING_MISMATCH` | 账本恒等式差额超 `0.01 CNY` |
| `LIVE_KILL_SWITCH_ACTIVE` / `LIVE_PRETRADE_BLOCKED` | Kill Switch 激活 / 盘前风控拦截 |
| `LIVE_PACKAGE_DUPLICATE` / `LIVE_PACKAGE_EXPIRED` / `LIVE_PACKAGE_TAMPERED` | 目标包重复 / 过期 / 完整性校验失败 |
| `LIVE_RECONCILE_MISMATCH` / `LIVE_PACKAGE_UNKNOWN` | 账实不平 / 下发状态未知 |
