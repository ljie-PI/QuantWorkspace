# QuantWorkspace 分阶段实施方案总览与全局工程契约

> 版本：v1.1 · 2026-12-21 · 配套架构设计：[`docs/quant-workspace.md`](../quant-workspace.md)（v2.2）
> 用途：将 M00–M23 按交付阶段拆分为可直接 handoff 给其他编码 Agent 实施的工程规格。每份阶段文档均自包含该阶段的目录落位、领域契约、算法步骤、Fixture 数值、失败用例、验收门禁和任务拆分。
> v1.1 修订：根据两轮设计评审修正业务 DAG 与跨包类型归属、RunManifest 血缘、扩展契约、数据源覆盖、开盘撮合前视、样本外选择偏差、Qlib `Ref(...,0)` 语义、风险归因与 CVXPY 表达、规则匹配与费用取整等问题。

## 1. 阶段地图与实施顺序

| 阶段文档 | 覆盖模块 | 对应架构演进 | 核心交付目标 | 进入条件 | 出口门禁（Gate） |
|---|---|---|---|---|---|
| [P0 数据与收益底座](p0-data-foundation.md) | M00 `harness`、M01 `source`、M02 `snapshot`、M03 `universe`、M04 `returns` | P0 | 可信原始归档、PIT 快照、历史股票池、复权与持有期标签；产出 P2 决策门离线样本 | 无（首个实施阶段） | 独立核算样本、修订回放、退市/长停牌终值、标签时钟全部通过；实时行情源选型与许可登记完成 |
| [P1 因子研究与组合筛选](p1-factor-research.md) | M05 `factor`、M06 `evaluate`、M07 `blend`、M08 `screen` | P1 | 完整因子研究、统计否决、冗余识别、等权/IC 加权合成、向量化 Top-K 筛选 | P0 通过 | 固定样本 IC/分组可独立核算；无效因子能被否决；筛选结果明确标记 `research_only` |
| [P2 日频交易回放](p2-daily-backtest.md) | **前置决策门**、M09 `rules`、M10 `ledger`、M11 `backtest` | P2 | 可运行的 A 股规则与成本库、事件溯源账本、逐笔勾稽的正式日频回测 | P0 通过（M05–M08 仅用于 M11 双轨对照，不阻塞规则/账本开发） | Backtrader go/no-go 决议落盘；五场景逐事件对账一致；双轨差异全部可解释 |
| [P3 预测、风险、优化与归因](p3-alpha-risk-optimize-attribution.md) | M12 `forecast`、M13 `risk`、M14 `barra`、M15 `optimize`、M16 `attribute` | P3 | 成熟标签训练、校准预测、协方差/Barra、CVXPY 约束优化、净值勾稽归因 | P1、P2 通过 | 各模块独立验收通过；相对简单基线的样本外增量与风险校准可诊断；简单策略跳过路径验证通过 |
| [P4 高级研究模块](p4-advanced-research.md) | M17 `factor-index`、M18 `timing`、M19 `allocate` | P4 | 可复算因子指数、默认关闭的因子择时、多策略资金分配与原子净额 | P1–P3 基线稳定后按需启用 | 独立研究验收通过；纯研究多空组合无法进入送单路径；净额一腿被拒时另一腿不单独成交 |
| [P5 OMS 与模拟盘](p5-oms-paper.md) | M20 `oms`、M21 `paper` | P5 | 事务性订单状态机、幂等切片、Kill Switch、连续模拟交易与回放偏差监控 | P2 通过即可直达（无需等待 P3/P4） | 重放/断线/重复/乱序/对账/Kill Switch 演练通过；M11 与 M21 成交偏差在阈值内 |
| [P6–P7 真实通道与容灾](p6-p7-broker-failover.md) | M22 `broker`、M23 `failover` | P6、P7 | 单一券商通道接入、超时查单不重发、主备隔离与账户级剩余差额切换 | P5 通过；券商权限与程序化交易报备完成 | P6：仿真全状态恢复不重复下单、小资金对账通过；P7：隔离/未知委托拦截与切换演练通过 |

### 1.1 两条合法推进路径

```text
完整研究路径：
P0 (M00–M04) → P1 (M05–M08) → P2 (决策门 + M09–M11) → P3 (M12–M16) → P5 (M20–M21) → P6 (M22) → P7 (M23)
                                      │                      └─ P4 (M17–M19，按需插入)
                                      └──────────────────────────→ P5 (M20–M21) → P6 → P7
简单单策略直达路径（跳过 M12/M14/M15 及整个 P4）：
P0 → P1 → P2 (M08 冻结目标 → M11 回放验收) → P5 (M20–M21) → P6 → P7
```

**硬性依赖约束**：
1. M00 `harness` 必须先于或与 M01 同批交付，后续所有模块禁止自写运行清单、diff 或退出码脚手架。
2. P2 正式开发 M11 前，必须先执行 P2 前置决策门（最小 M09 + M10 + Backtrader 五场景探针）。决策门失败则切换 `NativeBacktestEngine`，不得继续在 Backtrader 私有 API 上打补丁。
3. M12–M16 内部允许并行开发，但 M15 接入 `ExpectedReturn` 前必须验证 M12 校准器；只有 `AlphaScore` 时只能用 Top-K/规则化构建器。
4. M19 依赖 M15/M13 的优化与风险接口做容量/相关性核算，但不依赖 M17/M18；单策略路径完全跳过 M17–M19。
5. 任何阶段不得引用未发布产物或 `latest` 别名；跨阶段协作只通过不可变 `artifact_id` 与 `contracts.py` 类型。

## 2. 全局工程基线（P0 建立，全阶段遵守）

### 2.1 Python 与依赖管理

- **Python 版本固定为 3.12**：`pyproject.toml` 声明 `requires-python = ">=3.12,<3.13"`，仓库根目录提交 `.python-version`（内容 `3.12`）。本机系统 Python 为 3.14，而 `pyqlib` 官方 wheel 目前仅覆盖 Python 3.8–3.12；必须使用 `uv python install 3.12 && uv venv --python 3.12` 创建隔离环境。
- **包管理**：使用 `uv`（`uv sync --extra ...`、`uv lock`），提交 `uv.lock`。核心包保持最小依赖，重型框架全部放入 extras。
- **构建后端**：`hatchling`，采用 `src/` 布局，包名为 `quant`。

`pyproject.toml` 的依赖分组契约（各阶段只允许向对应 extra 添加锁定版本的依赖）：

| Extra | 包含依赖 | 首次引入阶段 |
|---|---|---|
| 核心（`dependencies`） | `pydantic>=2`、`pyyaml`、`numpy`、`pandas`、`pyarrow`、`duckdb`、`scipy` | P0 |
| `dev` | `pytest`、`pytest-cov`、`import-linter`、`ruff`、`mypy`、`hypothesis`、`time-machine` | P0 |
| `source` | `tushare`、`akshare`（仅适配器与在线集成测试使用，离线测试不导入） | P0 |
| `backtest` | `backtrader`、`empyrical-reloaded`（GPL-3.0 审查见 §2.4） | P0（探针）/ P2 |
| `qlib` | `pyqlib`、`lightgbm`、`scikit-learn`、`statsmodels`、`mlflow`（可选） | P1 |
| `optimize` | `cvxpy`、`clarabel`、`osqp`、`ecos`、`scs`、`riskfolio-lib`（仅口径参考） | P3 |
| `broker` | 券商文件单/原生 SDK 隔离依赖（按实际通道锁定） | P6 |

### 2.2 仓库目录与包可见性

```text
/
├── .python-version
├── pyproject.toml
├── uv.lock
├── .importlinter
├── src/quant/
│   ├── __init__.py
│   ├── __main__.py              # python -m quant 入口，转发到 cli
│   ├── domain/                  # 纯领域对象、经济量纲、业务规则；禁止第三方框架/SDK/DB 客户端
│   ├── ports/                   # 跨模块 Protocol 接口；只依赖 domain
│   ├── application/             # 用例编排、事务、审批、恢复；不复制计算公式
│   ├── cli/                     # argparse/typer 装配、run/inspect/verify/test 分发
│   ├── infrastructure/          # harness、Parquet/DuckDB、SQLite(WAL) 与共享事务上下文、时钟、哈希、原子发布
│   ├── adapters/                # tushare / akshare / qlib / backtrader / cvxpy / broker_*
│   ├── data/                    # M01–M04：只暴露 api.py、contracts.py
│   ├── factors/                 # M05：只暴露 api.py、contracts.py
│   ├── research/                # M06–M08：只暴露 api.py、contracts.py
│   ├── models/                  # M12：只暴露 api.py、contracts.py
│   ├── risk/                    # M13–M14：只暴露 api.py、contracts.py
│   ├── portfolio/               # M15、M17、M18、M19：只暴露 api.py、contracts.py
│   ├── attribution/             # M16：只暴露 api.py、contracts.py
│   ├── execution/               # M09、M11、M20–M23：只暴露 api.py、contracts.py
│   └── ledger/                  # M10：只暴露 api.py、contracts.py
├── examples/<module>/           # README.md / input.yaml / config.yaml / fixtures/ / expected/
├── tests/
│   ├── modules/<module>/        # 单元、契约、回放、PIT、回归测试
│   ├── contracts/               # 相邻模块真实产物契约测试、扩展契约与数据源适配器契约测试
│   └── e2e/                     # 同一小数据集全链路基线回放
├── docs/
│   ├── quant-workspace.md
│   ├── licenses.md              # 第三方组件许可证登记表
│   ├── adr/                     # 架构决策记录（如 0001-python312.md、P2 决策门记录）
│   ├── runbooks/                # 运维/恢复/切换手册（P5 起）
│   └── plans/                   # 本系列实施方案
├── .quant_meta/                 # 仓库级元数据 DB 与缓存索引（加入 .gitignore，不跨 worktree 共享）
└── runs/                        # 本地运行输出（加入 .gitignore，不入库）
```

### 2.3 import-linter 强制契约（`.importlinter`）

P0 必须在 CI 中启用以下契约，违反即构建失败：

1. **`domain` 纯净层**：`quant.domain` 禁止导入任何业务包、`adapters`、`infrastructure`、`application`、`cli`，禁止导入 `qlib`、`backtrader`、`tushare`、`akshare`、`duckdb`、`sqlite3`、`cvxpy`、`pandas`（仅允许标准库、`pydantic`、`numpy`、`datetime`、`decimal`；表格序列化在 infrastructure 完成）。**所有跨包传递的数据 Schema 一律定义在 `domain`**（包括 `CostModelSnapshot`、`SplitPlan`、`TargetPortfolio`、`FactorSnapshot`、`AlphaScore`、`ForecastSnapshot`、`RiskSnapshot`、`AccountSnapshot`、`FactorIndexSeries`、`FactorTilts`、`AllocationPlan`、`BacktestReport`、`AttributionReport`、`AuditEvent`），从源头消除因共享类型造成的循环依赖。
2. **`ports` 只依赖领域**：`quant.ports` 只允许导入 `quant.domain`。跨包服务接口（`DataPortalView`、`PriceProvider`、`LedgerStore`、`UnitOfWork`、`BacktestEngine`、`ExecutionVenue` 等）均定义在此。
3. **业务包封装**：每个业务包（`data`、`factors`、`research`、`models`、`risk`、`portfolio`、`attribution`、`execution`、`ledger`）对其他包只暴露 `api` 与 `contracts` 模块；禁止跨包导入私有子模块。
4. **适配器与基础设施隔离**：业务包禁止导入 `quant.adapters` 与 `quant.infrastructure`；框架调用（Qlib、Backtrader、CVXPY、供应商 SDK）只能出现在 `quant/adapters/<framework>/`。账本估值通过 `ports.PriceProvider` 注入价格，不导入 `data` 包；订单与账本同事务提交通过 `ports.UnitOfWork` 注入，由 `application` 在装配层绑定 `infrastructure` 的 SQLite 实现。
5. **业务 DAG（显式边列表，非线性分层）**：业务包之间默认互不依赖（仅依赖 `domain` + `ports`）；确需直接调用上游用例时，只允许以下有向边（`A → B` 表示 `A` 可导入 `B` 的 `api`/`contracts`）：
   - `factors → data`
   - `research → factors`
   - `models → factors`、`models → research`
   - `risk → data`
   - `portfolio → risk`、`portfolio → models`
   - `attribution → risk`、`attribution → ledger`
   - `execution → portfolio`、`execution → ledger`
   **禁止反向边**：`portfolio → execution`、`research → portfolio`、`research → execution`、`ledger → data`、`data → 任何业务包`。新增边必须在 `.importlinter` 登记并写 ADR 说明方向。

### 2.4 许可与合规红线

- **Backtrader（GPL-3.0）**：当前仅内部自用，不触发 copyleft；在 `adapters/backtrader` 外层保留 `BacktestEngine` 端口，确保可切换 `NativeBacktestEngine`。任何对外分发、随产品交付或 SaaS 化前必须走发布许可审查。
- **凭据**：Tushare token、券商账户与密码只从环境变量或本地未入库 secret 文件读取；日志、Fixture、`RawBatch` 元数据中必须脱敏。`.gitignore` 已排除 `.env*`。
- **交易权限隔离**：研究/离线环境永远使用 `SimulatedVenue` 或 `PaperTradingVenue`；真实下单权限仅在 P6 显式配置 `Prod` 环境且通过合规验收后开启。miniQMT / xtquant 当前不可用，禁止实现或引入对应适配器。

## 3. 全局领域与产物契约

### 3.1 标识、时间、单位与精度

| 项目 | 统一约定 |
|---|---|
| 稳定证券 ID | `instrument_id: str`，格式 `{EXCHANGE}:{CODE}`（如 `XSHG:600000`）；供应商代码映射带 `effective_from`/`effective_to`，换码不换 `instrument_id` |
| 时间戳 | 带时区 ISO-8601（`pydantic.AwareDatetime`），内部统一 UTC 存储，同时保留市场本地 `session_id`（`YYYYMMDD`，时区由 `MarketProfile.timezone` 决定；A 股 profile 为 `Asia/Shanghai`，夜盘不适用首期股票） |
| 日期区间 | 生效区间一律左闭右开 `[effective_from, effective_to)`；`effective_to=None` 表示开放区间 |
| 金额 | `Decimal`（领域层，精度 4 位小数用于单价、2 位用于 CNY 金额）或带 `currency: str` 的 `Money`；序列化为字符串避免浮点漂移 |
| 费用取整 | 制度性费用（佣金、印花税、过户费）按每笔成交/委托分项以全精度计算后 `ROUND_HALF_UP` 至 `0.01 CNY`（规则版本可覆盖）；最低佣金在费率佣金取整后比较 `max(min_commission, rounded_commission)`；分以下尾差记入 `fee_rounding_adjustment` 科目，禁止静默舍去导致对账不平 |
| 数量 | A 股股票用 `int`（单位 `share`），由 `InstrumentSpec.quantity_type` 与 `lot_rule` 驱动；通用资产用 `Decimal` + `unit: str`（如 `share`、`lot`），禁止在通用代码中写死百股整数倍 |
| 收益率/权重/波动率 | 一律小数（`0.05` 表示 5%），协方差矩阵单位为小数平方；禁止混用百分数 |
| 复权方向 | 信号视图默认后复权/全收益 `total_return_as_of_v1`（以决策时点可见的最新权益事件为基准）；撮合与账本永远使用未复权原价与真实股数 |
| 缺失值 | 领域层用 `None`/显式原因码；禁止用 `0` 填充缺失收益或标签 |
| 排序确定性 | 所有截面排序并列时按 `instrument_id` 字典序升序打破平局；所有 DataFrame 输出前按主键排序 |

### 3.2 市场、资产与授权扩展契约（§3.2 架构要求）

P0 在 `domain/profile.py` 与 `domain/mandate.py` 定义以下 Schema，并提供异时区、非百股单位的合成契约测试（`tests/contracts/test_extension_contract.py`）。P0–P2 只实现 A 股现金账户路径，但通用代码不得写死 `Asia/Shanghai` 或 100 股整数倍：

```python
class MarketProfile(BaseModel):
    profile_id: str                         # cn_equity_daily_v1
    markets: list[str]
    timezone: str                           # 如 Asia/Shanghai；契约测试用 America/New_York
    base_currency: str                      # CNY
    calendar_id: str
    sessions: dict[str, str]                # open_auction/continuous/close 等本地时刻

class InstrumentSpec(BaseModel):
    instrument_id: str
    exchange: str
    board: str
    asset_class: str                        # equity
    quote_currency: str
    settlement_currency: str
    quantity_type: Literal["int", "decimal"] = "int"
    unit: str = "share"
    tick_size: Decimal = Decimal("0.01")
    lot_rule: dict[str, Any]                # 如 {buy_min: 100, buy_step: 100}；契约测试用 step=3 或碎股
    valid_from: date
    valid_to: date | None = None

class AssetPolicy(BaseModel):
    policy_id: str
    valuation_method: Literal["last_close", "last_available"]
    settlement_lag_sessions: int            # A 股资金 T+1 可取
    sellable_lag_sessions: int              # A 股股票 T+1 可卖
    corporate_action_handler: str

class AccountPolicy(BaseModel):
    account_type: Literal["cash"] = "cash"
    allow_short: Literal[False] = False
    allow_margin: Literal[False] = False
    base_currency: str = "CNY"

class InvestmentMandate(BaseModel):
    mandate_id: str                         # cn_cash_long_only_v1
    universe_id: str
    benchmark_id: str
    allowed_sides: list[Literal["buy", "sell"]] = ["buy", "sell"]
    max_gross_exposure: float = 1.0
    max_net_exposure: float = 1.0
    max_leverage: float = 1.0
    max_single_weight: float = 0.05
    max_industry_active_weight: float | None = None
    max_turnover_1side: float | None = None
    max_participation: float = 0.10
    target_valid_sessions: int = 1
    price_drift_threshold_bps: float = 100.0
    price_drift_action: Literal["recompute", "skip", "proceed_as_is"] = "skip"
    degradation_ladder: list[str] = Field(default_factory=list)
    approval_ref: str | None = None
```

### 3.3 统一产物信封 `ArtifactEnvelope`

所有跨模块产物（Parquet 表配套 JSON 元数据或独立快照文件）必须包含以下字段：

```python
class ArtifactEnvelope(BaseModel):
    artifact_id: str                 # 内容寻址 ID：sha256(canonical_payload + config_digest)
    schema_version: str              # 如 "1.0.0"
    module: str                      # 如 "M02"
    run_id: str                      # ULID/UUID，强制复跑生成新 run_id
    parent_run_id: str | None = None
    created_at: AwareDatetime
    decision_time: AwareDatetime | None = None
    available_time: AwareDatetime | None = None
    mode: Literal["observed", "reconstructed_research", "simulation", "shadow", "paper", "live"]
    input_artifact_ids: list[str]
    config_digest: str               # canonical JSON 的 sha256
    git_commit: str
    dependency_lock_digest: str
    quality_status: Literal["pass", "warning", "blocked"]
    warnings: list[str] = Field(default_factory=list)
    content_sha256: str
```

### 3.4 结构化错误 `StructuredError` 与退出码

所有模块失败必须抛出或返回 `StructuredError`，写入 `checks.json` 与 `manifest.json`：

```python
class StructuredError(BaseModel):
    code: str                        # 见下方全局错误码表
    module: str
    message: str
    input_artifact_ids: list[str] = Field(default_factory=list)
    instrument_id: str | None = None
    account_id: str | None = None
    occurred_at: AwareDatetime | None = None
    retryable: bool = False
    action: Literal["abort", "skip_decision", "block_publish", "block_order", "hold_position", "require_manual"]
    details: dict[str, Any] = Field(default_factory=dict)
```

**全局错误码命名规范**：`{MODULE}_{CATEGORY}_{REASON}`。各阶段文档列出本模块错误码，通用码如下：

| 错误码 | 含义 | 退出码 |
|---|---|---|
| `CFG_SCHEMA_INVALID` / `CFG_UNKNOWN_FIELD` / `CFG_CAPABILITY_MISSING` | 配置校验失败、未声明字段、缺少必需能力 | 2 |
| `INP_HASH_MISMATCH` / `INP_SCHEMA_MISMATCH` / `INP_MISSING_REQUIRED` | 输入摘要不符、Schema 不符、必需输入缺失 | 2 |
| `PIT_FUTURE_DATA_ACCESS` / `PIT_LABEL_NOT_MATURED` | 查询时间晚于决策时点可见范围，或标签未成熟进入训练/权重估计 | 1（安全拦截视为预期失败用例时计通过） |
| `PIT_DATA_NOT_READY` | 决策时点当日必需行情/数据尚未完成落库与质检 | 1（按政策跳过该次调仓并报警） |
| `PIT_REVISION_CONFLICT` | 同业务键同版本号内容冲突（M01/M02 统一使用此码） | 1 |
| `QUALITY_BLOCKER_PRESENT` / `QUALITY_DUAL_SOURCE_MISMATCH` | 数据质量报告含未解决 `blocker` / 主备源超差 | 1 |
| `SOURCE_CAPABILITY_MISSING` / `SOURCE_DEGRADED_UNAPPROVED` | 数据源权限/覆盖不足，或未授权降级 | 2 / 1 |
| `RULE_REJECTED` / `RULE_LOT_INVALID` / `RULE_SELLABLE_INSUFFICIENT` | 委托违反市场规则/整手/可卖量 | 1（订单级拒绝为正常业务结果，模块级仅在校验失败时退出 1） |
| `LEDGER_RECONCILIATION_MISMATCH` | 账本与撮合器/外部对账单不一致 | 1 |
| `OPT_INFEASIBLE` / `OPT_SOLVER_FAILED` | 优化不可行 / 求解失败 | 1 |
| `VENUE_STATE_UNKNOWN` | 通道提交状态未知，禁止自动重发 | 1 |
| `OMS_INVALID_TRANSITION` / `OMS_KILL_SWITCH_ACTIVE` | 非法订单状态迁移 / Kill Switch 拦截新开仓 | 1 |
| `ALLOC_NETTING_LEG_REJECTED` | 净额组一腿预检失败，整组拦截 | 1 |
| `FAILOVER_BLOCKED` | 主通道未隔离、存在未知委托或快照不一致，禁止切换 | 1 |
| `VERIFY_EXPECTATION_MISMATCH` | `verify` 实际输出与 `expected/` 超差 | 1 |

**退出码语义（M00 统一实现）**：
- `0`：运行成功且全部检查通过；若是 `verify` 中的预期失败用例，实际命中指定错误码也计 `0`。
- `1`：运行期失败、安全门禁拦截、对账不平或实际值与 `expected/` 不一致。
- `2`：输入文件、配置、能力矩阵或环境不满足启动要求（启动前拒绝）。

## 4. M00 Harness 全局 CLI 契约

所有模块统一支持以下命令（`<module>` 为入口名，如 `source`、`snapshot`、`backtest`）：

```bash
python -m quant run <module> [--input examples/<module>/input.yaml] [--config examples/<module>/config.yaml] [--case basic] [--force]
python -m quant inspect <module> [--case basic]
python -m quant verify <module>
python -m quant test <module>
```

- `run`：加载并校验 `input.yaml` / `config.yaml`，计算输入摘要，执行真实用例逻辑，写入 `runs/<module>/<run_id>/`：
  ```text
  runs/<module>/<run_id>/
    manifest.json       # RunManifest（含输入/输出 sha256、环境、依赖锁、状态）
    inputs/             # 解析后的规范化配置与输入引用
    intermediate/       # 中间表（Parquet/CSV/JSON）
    artifacts/          # 最终产物（含 ArtifactEnvelope）
    checks.json         # 每项检查 {check_id, status, expected, actual, tolerance, diff}
    report.md           # 人读报告：计算依据、异常样本、质量警告、耗时与峰值内存
  ```
  提交采用两阶段写入：先写 `runs/<module>/.tmp-<run_id>/`，全部校验通过后原子 rename 为正式目录，并更新内容寻址索引（仓库内 `.quant_meta/registry.db`）。禁止覆盖已发布 `run_id`。
  **缓存键**：`(module, source_digest, dependency_lock_digest, config_digest, input_hashes)`，其中 `source_digest` 覆盖 `src/quant/` 源码树哈希，`dependency_lock_digest` 覆盖 `uv.lock` 与 Python 版本；任一变化即失效重算。命中缓存时 `manifest.json` 记录 `cache_hit: true`（计入 `RunManifest` 显式字段）。
- `inspect`：只读展示 `examples/<module>/README.md`、输入预览、字段单位、时间轴、公式与验收标准，不执行上游模块。
- `verify`：依次执行 `examples/<module>/expected/cases.yaml` 声明的正常、边界、失败、重试、未来数据（PIT）以及**参数扰动**用例（每个模块至少一个可修改配置场景，通过 `config_override` 验证参数变化对结果的影响符合预期），逐项对照独立期望值与容差，输出机器可读差异报告；任一非预期偏差返回 `1`。
- `test`：调用 `pytest tests/modules/<module>`，在空临时工作目录、断网（禁用 socket 外连）、无环境令牌下运行。

## 5. CI 三层测试与独立运行验收

1. **Tier 1 模块隔离测试**：每个模块在独立 job 中仅安装核心依赖 + 该模块声明的 extras，在临时空目录、无网络、无令牌、无数据库服务下执行 `verify` 与 `test`。
2. **Tier 2 相邻契约测试**（`tests/contracts/`）：用上游模块真实 `run` 产物替代固定样本，验证下游反序列化、单位、时间键对齐和 PIT 约束。例如 M02→M03、M04→M06、M08→M11、M11→M16、M11→M20。
3. **Tier 3 端到端基线回放**（`tests/e2e/`）：用同一套 ~20 只合成股票、~360 个交易日（自 2023-01 起，覆盖 253 日动量暖启动与 250 日上市门槛后仍有充足有效截面）的小数据集跑通当前已交付阶段的最长链路；同时验证批量 `run` 与逐日增量驱动在同一决策截面上的输出逐项相等。E2E 必须显式使用与小样本匹配的组合参数（如 `top_k=5, min_candidates=5`），并断言真实发生了建仓、换仓、费用与受限未成交，禁止“全程空仓导致净值恒等”的假阳性通过。
4. **数据源与框架适配器契约测试**（§2.2 架构要求）：新增数据源（Tushare/AKShare）、研究后端（Qlib）或求解器（CVXPY）时，除模块测试外还须单独运行 `tests/contracts/adapters/` 下的适配器契约测试；第三方组件许可证统一登记在 `docs/licenses.md`。

**性能记录要求**：文档与架构不设耗时/内存准入门槛（P2 决策门的“目标规模内存与耗时可接受”除外，需实测记录），但每次 `run` 必须在 `manifest.json` 记录 `wall_time_ms`、`peak_rss_mb`（用 `psutil` 采集，兼容 Linux 与 Windows；不支持的平台记 `null` 并注明原因）、标的数、交易日数与因子数，供后续优化对比。

## 6. Agent Handoff 执行规范

### 6.1 每个实施 Agent 的输入与产出

- **启动输入**：本文件 + 对应阶段文档 + `docs/quant-workspace.md` 相关章节。Agent 不需要重新设计架构，只需按阶段文档中的契约、目录、Fixture 和验收矩阵实现。
- **任务粒度**：阶段文档末尾给出任务卡（Task Card）拆分，标注了 `可并行` / `串行依赖`。单个 Agent 领取一张任务卡时，必须同时交付：领域/端口定义、适配器或领域逻辑、`api.py`/`contracts.py`、`examples/<module>/` 全套文件、`tests/modules/<module>/` 测试、通过的 `verify` 与 `test` 输出。
- **禁止事项**：
  - 禁止在业务包中直接调用 Qlib/Backtrader/Tushare/CVXPY。
  - 禁止用“读取整个 DataFrame 后再过滤日期”代替按 `available_time <= decision_time` 的数据库/快照层切片。
  - 禁止为了让测试通过而修改 `expected/` 独立核算值；若发现设计文档数值有误，必须停下来核对公式并记录差异，不得静默迎合实现。
  - 禁止吞掉异常后返回空表、等权组合或上一期目标而不写结构化错误与降级日志。

### 6.2 模块完成定义（Definition of Done）

- [ ] `uv run python -m quant verify <module>` 退出码为 `0`，覆盖正常、边界、失败、重试、未来数据与参数扰动六类用例。
- [ ] `uv run python -m quant test <module>` 全部通过，且无网络、无令牌、空工作目录可复跑。
- [ ] `uv run lint-imports` 通过，无跨层或跨包私有导入。
- [ ] 固定种子强制复跑（`--force`）两次，规范化业务数据载荷（排序后的 Parquet/CSV 表、JSON 业务字段）与 `content_sha256` 逐字节一致，浮点产物在声明容差内一致；信封中的 `run_id`、`parent_run_id`、`created_at`、`wall_time_ms`、`peak_rss_mb` 不参与逐字节比对。
- [ ] `examples/<module>/README.md` 写明字段单位、时间轴、公式、运行命令、失败码和验收标准。
- [ ] 修改了 `docs/quant-workspace.md` 或 `AGENTS.md` 已描述的行为时，同步更新对应文档。
