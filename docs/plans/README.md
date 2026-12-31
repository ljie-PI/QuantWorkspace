# QuantWorkspace 分阶段实施方案总览（v3.0 个人实盘精简版）

> 版本：v3.0 · 2026-12-28 · 配套架构设计：[`docs/quant-workspace.md`](../quant-workspace.md)（v3.0）
> 说明：本方案将原 v2.2 的 24 模块 / 8 阶段机构蓝图重构为 **5 模块 / 4 阶段** 的个人 A 股日频实盘方案，聚焦补足 Qlib 在数据、防泄漏检验、真实回测与单券商实盘上的核心短板。v2.2 完整历史保留于 git 提交 `e69f939`。

---

## 1. 阶段地图与交付顺序

Phase 1 的增量规范：[Phase 1.5：Qlib 日频缺口与财报 PIT 桥接](p1.5-qlib-daily-gaps-and-financial-pit.md) → [Phase 1.6：数据加固、就绪与只读可视化](p1.6-data-hardening-readiness-and-viz.md)（[任务树 #79](https://github.com/ljie-PI/QuantWorkspace/issues/79)）。Phase 1.5 实现是 Phase 1.6 的基线；Phase 1 在线收口及进入 Phase 2 以 [Phase 1.6 Exit Gates](p1.6-data-hardening-readiness-and-viz.md#exit-gates) 为准。

可执行验证步骤见 [Phase 1 验证指南](../phase1-validation.md)。

Phase 1.6 文档 PR 合入 `main` 后才实施；#79 记录 PR URL 与 merge/spec commit SHA，届时恢复 #80–#88 的 `ready-for-agent`，按原生 `blocked_by` 派发。波次只提供并行建议。

| 阶段文档 | 覆盖包 | 核心交付目标 | 进入条件 | 出口门禁（Gate） |
|---|---|---|---|---|
| [Phase 1：多源数据底座与 Qlib 导出](p1-data-and-qlib-bridge.md) | `core/`、`data/` | 工程骨架、Tushare(2,000 积分) + AKShare 适配器、权限探针、Parquet/DuckDB、三层质检、历史 PIT 股票池、本地复权与 `export-qlib` | 无（首个阶段） | 离线 Fixture 单元测试与质检拦截全绿；真实 2,000 积分探针跑通；小样本导出 Qlib 目录验证可读 |
| [Phase 1.6：数据加固、就绪与只读可视化](p1.6-data-hardening-readiness-and-viz.md) | `core/`、`data/`、可选 `viz/` | 按代次验证 Layer 1、加固与本机只读浏览 | Phase 1.5 实现基线 | [Phase 1.6 Exit Gates](p1.6-data-hardening-readiness-and-viz.md#exit-gates) |
| [Phase 2：研究防坑桥接与组合构建](p2-research-validation-and-portfolio.md) | `research/`、`portfolio/` | `signals.parquet` 契约、Purged+Embargo 切分校验、HAC 统计与 5 元最低佣金敏感性、原生 Qlib 模板、个人资金可交易 Top-K（+ 可选 CVXPY）、`position_diff` | [Phase 1.6 Exit Gates](p1.6-data-hardening-readiness-and-viz.md#exit-gates) 全部通过 | 多日标签泄漏必拦截；HAC 与手算基准吻合；20 万资金整手可买性与停牌锁仓测试全过 |
| [Phase 3：A 股规则、账本与原生回测](p3-native-backtest-and-ledger.md) | `backtest/` | 版本化 A 股规则库（含 2026-07-06 ST 5%→10%、科创板 200+1）、5 元最低佣金成本模型、未复权事件账本、无前视日 bar 撮合器、原生日频回测引擎、Qlib 双轨差异归因 | Phase 1–2 通过 | 5 场景黄金手工算例精确到 `0.01 CNY`；未来数据扰动零漂移；无摩擦模式与 Qlib 收益对齐 |
| [Phase 4：模拟盘与单券商实盘执行](p4-paper-and-live-execution.md) | `live/` | SQLite(WAL) 防重与 Kill Switch、盘前风控、模拟盘与回测偏差日报、统一 `TargetFilePackage`（QMT 内置 / PTrade 薄脚本）、盘后快照对账与 Webhook 告警 | Phase 3 通过；明确目标实盘券商通道 | 脱敏录像演练（超时查单、重复/过期包拒单、重复成交去重、账实不平 Kill Switch）全绿；模拟盘连续运行偏差可控；小资金实盘账实一致 |

```text
唯一线性主干（小步快跑，每阶段均可独立交付产生价值）：
Phase 1 (数据 + Qlib 导出) → Phase 2 (信号防坑 + 组合构建) → Phase 3 (原生 A 股回测 + 账本) → Phase 4 (模拟盘 + 单券商实盘)
```

---

## 2. 从 v2.2 到 v3.0 的关键裁剪对照

| 变更项 | v2.2 原设计 | v3.0 精简后 | 依据 ADR |
|---|---|---|---|
| 模块与阶段数 | 24 模块（`M00–M23`），8 阶段（`P0–P7`），六边形分层 + `import-linter` | 5 个业务包（`data`/`research`/`portfolio`/`backtest`/`live`）+ `core/`，4 阶段 | ADR-0001 |
| 运行脚手架 | 独立 `M00 harness` + `.quant_meta/registry.db` 内容寻址注册表 | 常规 `pytest` + 轻量 `run_meta.json` 日志 | ADR-0001 |
| Qlib 集成 | 核心包安装 `pyqlib`（锁 Python 3.12）+ 运行时动态物化 Qlib 缓存 | 核心包**零 `pyqlib` 依赖**（Python `>=3.12`）；通过 `export-qlib` 与 `signals.parquet` 单向解耦 | ADR-0002 |
| 多数据源质检 | 全市场每日强制双源逐字段阻断比对 | 单源 DuckDB 全市场硬质检 + 盘后 1 次 AKShare 快照轻对账 + 异常标的按需复核 | ADR-0003 |
| 正式回测引擎 | Backtrader + P2 Go/No-Go 决策门 + 双账本核对（GPL-3.0） | **直接移除 Backtrader**，写 ~500 行原生 A 股日频回测引擎 + 三道独立校验 | ADR-0004 |
| 高级研究与容灾 | 完整 Barra（M14）、因子指数/择时（M17–18）、多策略净额（M19）、双通道容灾（M23） | 全部移出当前路线图；聚焦单策略/单券商半自动目标跟随（QMT 内置 / PTrade） | ADR-0001, ADR-0005 |

---

## 3. 全局工程基线（Phase 1 建立，全阶段遵守）

### 3.1 Python 与依赖分组（`pyproject.toml`）

- **Python 版本**：`requires-python = ">=3.12"`（兼容本机 3.12 / 3.14；上游 Qlib 研究环境如需使用，另建独立 `.venv-qlib` 绑定 Python 3.12）。
- **包管理与构建**：`uv` + `hatchling`，`src/` 布局，Python 包/模块名为 **`qw`**，CLI 命令入口注册为 **`qw`**（`[project.scripts] qw = "qw.__main__:main"`），提交 `uv.lock`。

| 依赖组 | 包含依赖 | 首次引入阶段 |
|---|---|---|
| 核心（`dependencies`） | `pydantic>=2`、`pyyaml`、`numpy`、`pandas`、`pyarrow`、`duckdb`、`scipy`、`psutil` | Phase 1 |
| `dev` | `pytest`、`pytest-cov`、`ruff`、`mypy` | Phase 1 |
| `sources` | `tushare`、`akshare`（仅数据采集与在线集成测试使用，离线测试不导入外网） | Phase 1 |
| `viz` | `marimo`、`plotly`（可选本机只读可视化，核心 CLI/CI 不安装） | Phase 1.6 |
| `research` | `statsmodels`、`scikit-learn`、`lightgbm`（统计检验与可选离线建模） | Phase 2 |
| `optimize` | `cvxpy`、`clarabel`、`osqp`（可选轻量优化器） | Phase 2（按需） |

**代码质量工具基线（`T1.1` 写入 `pyproject.toml`，DoD 要求零报错）**：

```toml
[tool.ruff]
target-version = "py312"
line-length = 100

[tool.ruff.lint]
select = ["E", "F", "I", "UP", "B"]

[tool.ruff.lint.per-file-ignores]
# QMT / PTrade 客户端薄脚本需兼容券商内置旧版 Python（>=3.6），禁止 pyupgrade 自动升级为 3.10+ 语法
"src/qw/live/brokers/qmt_builtin/qmt_target_follower.py" = ["UP"]
"src/qw/live/brokers/ptrade/ptrade_target_follower.py" = ["UP"]

[tool.mypy]
python_version = "3.12"
disallow_untyped_defs = true
check_untyped_defs = true
warn_return_any = true
warn_unused_ignores = true

[[tool.mypy.overrides]]
module = ["tushare.*", "akshare.*", "duckdb.*", "pyarrow.*", "scipy.*", "statsmodels.*", "cvxpy.*", "psutil.*"]
ignore_missing_imports = true

[[tool.mypy.overrides]]
module = [
    "qw.live.brokers.qmt_builtin.qmt_target_follower",
    "qw.live.brokers.ptrade.ptrade_target_follower",
]
disallow_untyped_defs = false
check_untyped_defs = false
```

### 3.2 仓库目录约定

```text
/
├── CONTEXT.md
├── pyproject.toml
├── uv.lock
├── config/                      # 版本化配置（市场规则、数据源路由、策略参数模板；不含密钥）
│   ├── cn_market_rules.yaml
│   ├── sources.yaml
│   └── capabilities.yaml        # 由 qw data probe 生成（可按环境覆盖）
├── src/qw/
│   ├── __init__.py
│   ├── __main__.py
│   ├── core/
│   ├── data/
│   ├── research/
│   ├── portfolio/
│   ├── backtest/
│   ├── live/
│   └── viz/                     # 可选本地只读展示，不是核心业务包
├── tests/
│   ├── fixtures/                # 离线小型合成与脱敏录制数据（可零网络复跑）
│   ├── core/
│   ├── data/
│   ├── research/
│   ├── portfolio/
│   ├── backtest/
│   ├── live/
│   └── e2e/
├── docs/
│   ├── quant-workspace.md
│   ├── adr/
│   └── plans/
├── data_store/                  # 本地 Parquet + DuckDB 数据目录（.gitignore 排除）
└── runs/                        # 本地回测/模拟/实盘输出与 run_meta.json（.gitignore 排除）
```

### 3.3 统一 CLI 约定

所有核心流程均通过短命令 **`qw <group> <cmd>`**（`pyproject.toml` 注册 `[project.scripts] qw = "qw.__main__:main"`，同时兼容 `python -m qw`）及等价 Python 函数暴露：

```bash
# Phase 1: 数据
uv run qw data probe
uv run qw data sync --start 2016-01-01 --end 2026-12-28
uv run qw data update --date 2026-12-28
uv run qw data check --date 2026-12-28
uv run qw data export-qlib --output ./qlib_data/cn_pit

# Phase 2: 研究校验与组合
uv run qw research validate --signals signals.parquet --holding 20
uv run qw portfolio build --signals signals.parquet --date 2026-12-28 --capital 200000

# Phase 3: 原生 A 股回测
uv run qw backtest run --signals signals.parquet --config config/backtest_200k.yaml

# Phase 4: 模拟盘与实盘
uv run qw live prepare --date 2026-12-28 --signals signals.parquet
uv run qw live emit --date 2026-12-29 --confirm
uv run qw live reconcile --date 2026-12-29
uv run qw live paper-run --date 2026-12-29
```

### 3.4 统一数据精度、错误与安全约定

- **证券 ID**：`{EXCHANGE}:{CODE}`（`XSHG:600000`、`XSHE:000001`、`XBSE:430047`）；并列排序统一按 `instrument_id` 字典序升序打破平局。
- **时间**：交易日 `date`（`Asia/Shanghai`），时间戳使用带时区 ISO-8601；生效区间一律左闭右开 `[effective_from, effective_to)`。
- **金额与费用**：账本与规则层用 `Decimal`；费用按分项全精度计算后 `ROUND_HALF_UP` 至 `0.01 CNY`，佣金取 `max(min_commission, rounded_commission)`。
- **凭据安全**：`TUSHARE_TOKEN`、Webhook URL 及券商账户信息只从环境变量或本地未入库 `.env` 读取，严禁进入日志、测试 Fixture 或 Git。
- **离线可测性**：除显式标记 `@pytest.mark.online` 的在线探针/联调用例外，默认 `uv run pytest` 必须在无网络、无 token、临时目录下 100% 通过。

### 3.5 模块完成定义（Definition of Done）

每完成一个阶段或任务卡，必须满足：
- [ ] `uv run pytest` 离线测试全绿（包含正常、边界、失败、防未来函数用例）；
- [ ] `uv run ruff check src tests` 与 `uv run mypy src` 通过；
- [ ] 对应 CLI 命令在离线样本上可端到端跑通并写出 `run_meta.json`；
- [ ] 若实现中调整了接口或规则，同步更新 `CONTEXT.md` 或对应阶段文档。

Phase 1.6 的 library 基础卡 T1.6.1/T1.6.6 不要求独立 CLI 或 `run_meta.json`；只读 viz 两卡 T1.6.8/T1.6.9 禁止写 `run_meta.json`，以零写入与不打开 `qw.duckdb` 验收。见 [Phase 1.6 Task Cards](p1.6-data-hardening-readiness-and-viz.md#task-cards--execution-dag)。

---

## 4. Agent Handoff 执行规范

### 4.1 实施 Agent 启动阅读顺序

领取任务卡（或对应 GitHub Issue）的编码 Agent 必须按以下顺序加载上下文，**不要重新设计架构**：
1. `AGENTS.md`、`CONTEXT.md` 与 [GLOSSARY.md](../../GLOSSARY.md)（领域词汇、module 职责与 interface、核心不变量）；
2. `docs/adr/0001`–`0006`（含 Amendment；冲突时必须显式上报而非静默覆盖）；
3. 本文件 `docs/plans/README.md`（工程基线、CLI 约定、统一错误码与 DoD）；
4. 对应阶段实施方案（`docs/plans/p1`–`p4`）与 GitHub Issue 全文及评论。

### 4.2 分支、PR 与并行分发纪律

- **前置合并与分支策略**：所有代码实施任务卡均在文档重构 PR（#36）合入 `main` 后基于 `main` 开工；严格遵循 **1 任务卡 = 1 独立分支（如 `feat/t1-1-core-skeleton`）= 1 PR → 合入 `main`**，PR 描述中附 `Closes #<issue_no>`，禁止多个 Agent 在同一分支上直接提交。
- **基础契约任务卡必须先串行合入，再并行扇出**：
  - Phase 1 必须先完成并合并 **T1.1**（`pyproject.toml` + `src/qw/core/` 模型与错误码 + `src/qw/data/sources/base.py` `DataSource` Protocol 冻结），再并行分发 `T1.2` / `T1.3` / `T1.4` / `T1.5`，彻底消除并行分支间的源码契约依赖（历史 T1.7 QMT 行情采集任务已取消）；
  - Phase 2–4 在拆出子卡前，先以每阶段首卡（或在 `core/` 中）冻结跨模块共享模型与 Protocol，再并行扇出；存在明确产物依赖的卡改为串行（如 `T1.5` 依赖 `T1.4` 写入 `quality_log.parquet`），严格遵守各阶段任务卡表的 `依赖` 列与 GitHub 原生 `blocked-by` 依赖。
- **单卡自包含交付**：每张任务卡交付物必须同时包含实现代码、类型注解、离线 Fixture 与 `pytest` 用例；不接受“只写业务代码不写测试”或“测试依赖外网/token”。

### 4.3 环境变量约定

| 变量名 | 用途 | 离线测试要求 |
|---|---|---|
| `TUSHARE_TOKEN` | Tushare Pro 2,000 积分接口凭据（仅 `data probe/sync/update` 使用） | 离线测试禁止读取或依赖 |
| `QUANT_QMT_EXPORT_DIR` | 已不再参与行情采集（QMT 行情采集已移除；若存在会在加载运行时路径时告警并忽略）；仅作为 Phase 4 QMT 目标文件跟随后续配置的独立目录语义保留 | 离线迁移测试验证告警与忽略语义 |
| `QUANT_DATA_DIR` | 覆盖默认本地数据目录 `./data_store` | 离线测试使用 `tmp_path` |
| `QUANT_RUNS_DIR` | 覆盖默认运行输出目录 `./runs` | 离线测试使用 `tmp_path` |
| `QUANT_WEBHOOK_URL` | Phase 4 通知 Webhook 地址（微信/钉钉/飞书，缺省退回 Console） | 离线测试使用 mock / Console |

### 4.4 冻结错误码表（`src/qw/core/errors.py`）

`T1.1` 在 `core/errors.py` 中定义 `QuantError(code, message, details)`，各阶段统一复用以下错误码，避免并行实现命名冲突：

| 错误码 | 触发模块 | 含义 |
|---|---|---|
| `CFG_INVALID` | `core` | 配置文件缺失、Schema 校验失败或能力不支持 |
| `SOURCE_UNSUPPORTED` / `SOURCE_AUTH_FAILED` / `SOURCE_RATE_LIMITED` / `SOURCE_DATA_NOT_READY` | `data/sources` | 数据源不支持该接口 / 权限不足 / 限流重试耗尽 / 通用数据源协议层数据未就绪（保持冻结，供未来适配器与 fake-source 契约测试使用） |
| `DATA_ADJ_SOURCE_MIXED` | `data/store` | 同一标的 `adj_factor` 试图混写不同数据源 |
| `DATA_QUALITY_BLOCKER` / `DATA_SPOT_MISMATCH` | `data/quality` | Layer 1 硬质检阻断 / Layer 2 盘后快照超差 |
| `SIGNAL_CONTRACT_INVALID` | `research/signals` | `signals.parquet` 缺列、非交易日、重复键、含 `NaN`/`inf` 或量纲异常 |
| `PIT_LABEL_NOT_MATURED` | `research/splits` | 多日标签在训练截止日时尚未成熟（发生前视泄漏） |
| `OPT_UNCALIBRATED_SCORE` / `OPT_INFEASIBLE` | `portfolio/optimizer` | 缺少校准 `expected_return` / 凸优化不可行 |
| `RULE_NOT_FOUND` / `RULE_AMBIGUOUS` | `backtest/rules` | 无法匹配或歧义匹配市场规则版本 |
| `RULE_SELLABLE_INSUFFICIENT` / `RULE_LOT_INVALID` / `RULE_CASH_INSUFFICIENT` | `backtest/rules` | 违反 T+1 可卖量 / 整手规则 / 可用现金不足 |
| `REJECT_SUSPENDED` / `REJECT_LIMIT_UP_OPEN` / `REJECT_LIMIT_DOWN_OPEN` | `backtest/matcher` | 停牌 / 开盘一字涨停买单 / 开盘一字跌停卖单拒单 |
| `LEDGER_ACCOUNTING_MISMATCH` | `backtest/ledger` | 账本收盘会计恒等式超 `0.01 CNY` |
| `LIVE_KILL_SWITCH_ACTIVE` / `LIVE_PRETRADE_BLOCKED` | `live/pretrade` | Kill Switch 激活或盘前风控拦截 |
| `LIVE_PACKAGE_DUPLICATE` / `LIVE_PACKAGE_EXPIRED` / `LIVE_PACKAGE_TAMPERED` | `live/target_package` | 重复 `package_id` / 目标包过期 / `content_sha256` 校验失败 |
| `LIVE_RECONCILE_MISMATCH` / `LIVE_PACKAGE_UNKNOWN` | `live/reconcile` | 券商快照与本地账本不平 / 下发超时状态未知 |

### 4.5 编码 Agent 硬性禁止事项

1. **禁止**在核心 `pyproject.toml` 中引入 `pyqlib` 或 `backtrader`；
2. **禁止**将供应商前复权（`qfq`）或后复权（`hfq`）价作为主表入库，或跨数据源拼接同一标的 `adj_factor`；
3. **禁止**在开盘撮合中使用当日全天 `high`/`low`/`volume` 事后倒推一字板成交；
4. **禁止**为了跑通测试而修改 `p3-native-backtest-and-ledger.md` 中的 5 场景手工黄金期望值；若怀疑文档公式有误，必须停下核对并记录差异；
5. **禁止**吞掉异常后静默返回空表、等权组合、旧期目标或跳过对账；
6. **禁止**在默认 `uv run pytest` 中发起任何外网 HTTP 请求或在日志/Fixture 中泄露 `TUSHARE_TOKEN` / Webhook / 账户信息。
