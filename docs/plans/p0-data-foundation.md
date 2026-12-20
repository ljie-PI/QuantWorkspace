# P0 实施方案：数据、PIT 快照、历史股票池与收益底座（M00–M04）

> 对应架构：`docs/quant-workspace.md` §1.3、§2.1、§2.2、§3.1–§3.4、§4、§15.3（P0）、§16
> 前置条件：无（仓库当前仅有文档）。本阶段同时建立全仓库 Python 3.12 工程骨架与 M00 `harness`。

## 0. 阶段目标、范围与出口门禁

### 0.1 目标
交付从供应商原始响应到可用于研究的 PIT 数据视图、历史股票池、复权收益与持有期标签的完整链路；所有模块可在无网络、无令牌、空工作目录下独立 `run` / `inspect` / `verify` / `test`。同时用小型离线样本验证 Backtrader 的事件时序，冻结 P2 前置决策门所需的五场景输入与预期账本。

### 0.2 明确不做（Non-goals）
- 不实现因子计算、组合构建或回测引擎（M05+）。
- 不接入实时行情流或真实交易（P5/P6）；仅完成轻量级实时行情源选型、权限与许可登记（`docs/adr/0002-realtime-quote-source.md`，实际接口联调与权限验证在 P5 前完成，不阻塞离线研究）。
- P0–P2 只实现 A 股现金账户路径，但按 §3.2 交付扩展契约 Schema 与异时区/非百股接口契约测试。
- 不要求完整覆盖 10 年 5000 只全市场数据；默认 E2E Fixture 为 20 只合成标的 × 约 360 个交易日（自 `2023-01-02` 起，保证首个决策日前已有 ≥253 个交易日暖启动与 250 日上市门槛历史），真实供应商仅做小规模录制与可选在线集成验证。

### 0.3 阶段出口门禁（全部满足才可进入 P1 / P2）
1. `harness`、`source`、`snapshot`、`universe`、`returns` 五个模块的 `verify` 与 `test` 在无网、无令牌、空目录下退出码均为 `0`。
2. 修订回放（利润 100→80）、指数调样（6/1 公告、6/15 生效）、后来退市标的、持有期退市与长期停牌终值、开盘调仓隔夜/日内分段收益、除息日新旧仓收益区分均有独立核算期望值并通过。
3. `tests/contracts/test_extension_contract.py`（异时区 `America/New_York` + 非百股 `step=3` 合成样本）与 `tests/contracts/adapters/test_source_adapters.py`（Tushare/AKShare 录制契约）通过；`docs/licenses.md` 建立。
4. `docs/adr/0003-p2-backtrader-spike-inputs.md` 落盘：P2 决策门五场景（T+1 结转、停牌持仓、一字涨跌停、整手取整、除权日权益）的离线数据与 Backtrader 原生事件时序探针结果已记录。
5. `docs/adr/0002-realtime-quote-source.md` 登记候选实时行情源（Tushare 实时/券商订阅等）、权限、延迟、历史深度与许可条款。

## 1. 工程初始化与目录落位

### 1.1 初始化命令（任务卡 T0.1 首先执行）
```bash
uv python install 3.12
uv python pin 3.12
uv init --package --name quant --python 3.12 .
# 按 docs/plans/README.md §2.1 配置 pyproject.toml、src/quant/ 骨架、.importlinter
# 在 .gitignore 末尾追加：runs/ 与 .quant_meta/
uv sync --extra dev
```

### 1.2 本阶段文件清单

| 包 / 目录 | 新增文件 | 职责 |
|---|---|---|
| `src/quant/domain/` | `time.py`, `instrument.py`, `money.py`, `artifact.py`, `errors.py`, `visibility.py`, `market_data.py`, `universe.py`, `returns.py`, `profile.py`, `mandate.py` | 纯领域类型、时间区间、PIT 可见性判定、复权与终值规则、扩展契约 Schema |
| `src/quant/ports/` | `source.py`, `snapshot.py`, `portal.py`, `universe.py`, `returns.py`, `unit_of_work.py`, `price_provider.py` | `SourceAdapter`、`SnapshotStore`、`DataPortal`、`UniverseBuilder`、`ReturnCalculator`、`UnitOfWork`、`PriceProvider` 协议 |
| `src/quant/infrastructure/` | `harness/`, `storage/parquet.py`, `storage/duckdb.py`, `storage/metadata_db.py`, `storage/transaction.py`, `hashing.py`, `clock.py` | M00 脚手架、原子发布、SQLite 元数据索引与共享事务上下文、DuckDB 只读视图 |
| `src/quant/adapters/` | `tushare/`, `akshare/`, `backtrader/probe.py` | 供应商录制/在线适配、Backtrader 事件时序探针 |
| `src/quant/data/` | `api.py`, `contracts.py`, `_source.py`, `_snapshot.py`, `_universe.py`, `_returns.py`, `_quality.py`, `_pit.py`, `_visibility_ledger.py`, `_readiness.py` | M01–M04 用例入口与私有实现 |
| `src/quant/cli/` | `main.py`, `commands.py` | `run` / `inspect` / `verify` / `test` 参数解析与依赖装配 |
| `examples/` | `harness/`, `source/`, `snapshot/`, `universe/`, `returns/` | 每个模块的 README、input/config YAML、fixtures、expected（含参数扰动场景） |
| `tests/` | `modules/{harness,source,snapshot,universe,returns}/`, `contracts/{test_p0_chain.py,test_extension_contract.py,adapters/test_source_adapters.py}` | 模块测试、相邻契约测试、扩展契约与数据源适配器契约测试 |
| `docs/` | `licenses.md`, `adr/0001-python312-and-deps.md`, `adr/0002-realtime-quote-source.md`, `adr/0003-p2-backtrader-spike-inputs.md` | 许可证登记与决策记录 |

---

## 2. M00 `harness`：统一运行脚手架

### 2.1 领域与接口契约（`infrastructure/harness/`）

```python
# src/quant/infrastructure/harness/models.py
class ExpectedTolerance(BaseModel):
    abs_tol: float = 0.0
    rel_tol: float = 0.0
    exact_columns: list[str] = Field(default_factory=list)   # 必须逐项相等的列（ID、日期、状态、错误码）
    float_columns: list[str] = Field(default_factory=list)

class ExpectedCase(BaseModel):
    case_id: str
    kind: Literal["normal", "boundary", "failure", "retry", "future_data"]
    input_override: dict[str, Any] = Field(default_factory=dict)
    config_override: dict[str, Any] = Field(default_factory=dict)
    expect_exit_code: Literal[0, 1, 2]
    expect_error_code: str | None = None
    expected_tables: dict[str, str] = Field(default_factory=dict)  # 产物名 -> expected/ 下 CSV/JSON 路径
    tolerances: dict[str, ExpectedTolerance] = Field(default_factory=dict)

class RunManifest(BaseModel):
    task: str
    module: str
    mode: str
    run_id: str
    parent_run_id: str | None
    cache_hit: bool = False
    snapshot_ids: list[str]
    source_versions: dict[str, str]
    data_quality_report: str | None = None        # report_id / artifact_id
    visibility_policy: str
    # 血缘字段（§3.4）：由模块按声明填写，未涉及的模块为 None
    universe: str | None = None                   # universe_id + version / artifact_id
    benchmark: str | None = None                  # benchmark_id + version / artifact_id
    calendar: str | None = None                   # calendar_id + version
    market_rules: str | None = None               # rule_registry_id / artifact_id
    costs: str | None = None                      # cost_model_id / artifact_id
    mandate: str | None = None                    # mandate_id / artifact_id
    factor_definitions: list[str] = Field(default_factory=list)
    transform_parameters: dict[str, Any] = Field(default_factory=dict)
    label_spec: str | None = None
    split_plan: str | None = None
    model: str | None = None
    calibration: str | None = None
    fit_cutoff: AwareDatetime | None = None
    solver: dict[str, Any] = Field(default_factory=dict)  # name, version, tolerances, status
    # 代码、环境与数值选项
    git_commit: str
    source_digest: str
    dependency_lock: dict[str, str]
    dependency_lock_digest: str
    python_version: str
    numerical_options: dict[str, Any]
    random_seeds: dict[str, int]
    input_hashes: dict[str, str]
    output_hashes: dict[str, str]
    checks: list[dict[str, Any]]
    warnings: list[str]
    status: Literal["succeeded", "failed", "rejected"]
    wall_time_ms: int
    peak_rss_mb: float | None = None              # psutil 采集；不支持的平台为 None
```

### 2.2 实现要点
1. **规范化哈希**：YAML/JSON 配置用 `json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)` 计算 `config_digest`；DataFrame 先按声明主键排序、统一时区与浮点格式（`%.10g`），再计算 `content_sha256`。禁止依赖内存地址或字典遍历顺序。
2. **原子提交**：`runs/<module>/.tmp-<run_id>/` 写入完毕后，校验所有产物可读且哈希匹配，调用 `os.replace` 同文件系统原子重命名为 `runs/<module>/<run_id>/`。元数据写入仓库内 `.quant_meta/registry.db`（可用 `QUANT_HOME` 覆盖，测试默认指向 `tmp_path`；禁止默认写 `~/.quant_meta`，避免跨 worktree 串缓存），表为 `runs(run_id PK, module, artifact_id, cache_key, path, status, created_at)`。
3. **缓存与强制复跑**：缓存键为 `(module, source_digest, dependency_lock_digest, config_digest, input_hashes)`；修改源码或升级依赖后缓存自动失效。命中已发布 `run_id` 时直接返回其路径并标记 `cache_hit: true`；`--force` 生成新 `run_id` 复跑，用于检测非确定性。
4. **表格 diff**：`verify` 按主键 outer join 实际表与期望表，分别报告 `missing_keys`、`unexpected_keys`、`value_mismatches`（含行键、列名、期望值、实际值、绝对差）；`exact_columns` 要求完全相等，`float_columns` 按 `abs(a-b) <= abs_tol + rel_tol*abs(b)` 判定。
5. **断网测试夹具**：`tests/conftest.py` 提供 `no_network` fixture（monkeypatch `socket.socket.connect` / `socket.create_connection` 抛错，白名单仅放行 `127.0.0.1`），供所有模块离线测试复用。

### 2.3 M00 验收用例
- 正常：`--case basic` 写出完整目录结构，`manifest.json` 含 `input_hashes`/`output_hashes`，退出码 `0`。
- 失败：故意篡改期望表一个数值，`verify` 退出码 `1`，`checks.json` 精确指出差异行键与列名。
- 重试：同一输入连续 `run` 两次，第二次命中缓存；`--force` 产生不同 `run_id` 且产物哈希一致。
- 配置错误：YAML 含未声明字段或类型错误，退出码 `2`，不创建正式运行目录。

---

## 3. M01 `source`：原始数据采集、归档与规范化

### 3.1 契约（`data/contracts.py`）

```python
class SourceRequest(BaseModel):
    dataset: Literal[
        "stock_basic", "trade_cal", "daily", "adj_factor", "daily_basic",
        "stk_limit", "suspend_d", "dividend", "index_weight", "index_daily",
        "industry_membership", "fundamental_fact", "macro_series",
        "capitalization", "reference_rate"
    ]
    instruments: list[str] = Field(default_factory=list)  # 空列表表示全市场（仅 stock_basic/trade_cal/industry）
    start: date
    end: date
    frequency: Literal["1d"] = "1d"
    cursor: str | None = None
    page_size: int | None = None                          # None 使用供应商默认页大小；Fixture 显式传 2 验证分页
    provider: Literal["tushare", "akshare", "recorded"]

class RawBatch(BaseModel):
    batch_id: str
    request_fingerprint: str                              # 不含 token 的请求规范化哈希
    source: str
    endpoint: str
    endpoint_version: str
    page_no: int
    received_at: AwareDatetime
    next_cursor: str | None
    payload_uri: str                                      # 原始 JSON/CSV 归档路径
    payload_sha256: str
    row_count: int

class FieldSourcePolicy(BaseModel):
    primary_source: str                                   # 如 tushare:daily
    backup_sources: list[str] = Field(default_factory=list)
    tolerance_abs: float = 0.0
    tolerance_rel: float = 0.0
    switch_policy: Literal["fail_on_mismatch", "backup_on_outage_with_record"] = "fail_on_mismatch"
    quality_grade: Literal["dual_verified", "single_source_verified", "estimated"]

class SourceCapabilities(BaseModel):
    provider: str
    dataset: str
    markets: list[str]
    frequency: str
    earliest_date: date | None
    permission_status: Literal["verified", "unverified", "denied"]
    quota_per_min: int | None
    time_precision: Literal["date", "minute", "second"]
    supports_revision_history: bool
    license_note: str
    field_policies: dict[str, FieldSourcePolicy] = Field(default_factory=dict)
    verified_at: AwareDatetime
    sdk_version: str

class SourceDegradationRecord(BaseModel):
    dataset: str
    field: str
    from_source: str
    to_source: str
    affected_instruments: list[str]
    affected_range: tuple[date, date]
    reason: str
    approved_by: str                                      # 无授权不得静默降级
```

### 3.2 处理流水线与实现步骤
```text
SourceRequest → SourceAdapter.fetch（重试/限流/分页游标）
  → 原始响应原样写入 staging（计算 payload_sha256，日志脱敏 token）
  → SchemaMapper（按 provider+endpoint+version 映射字段与单位）
  → 标注 received_at / 来源 / 请求指纹
  → 分页重叠按业务键 + 内容哈希去重（同键同值去重；同键不同值保留全部并标记 conflict）
  → 关键字段按 FieldSourcePolicy 做主/备源双源核对（超差报 QUALITY_DUAL_SOURCE_MISMATCH）
  → 主源不可用需切备源时，校验 switch_policy 并写入 SourceDegradationRecord
  → 生成 RawBatch + 规范化 staging 表 + SourceCapabilities
```

**供应商字段映射表（必须落在 `adapters/tushare/mappings.py` 与 `adapters/akshare/mappings.py`，版本化）**：

| 逻辑字段 | Tushare 来源与原始单位 | 规范化单位 / 转换 | AKShare 对照 |
|---|---|---|---|
| `instrument_id` | `ts_code`（如 `600000.SH`） | `XSHG:600000`（`.SH→XSHG`，`.SZ→XSHE`，`.BJ→XBSE`） | `symbol` + 交易所前缀规则 |
| `session_id` | `trade_date`（`YYYYMMDD`） | 按 `MarketProfile.timezone` 归属 `session_id` | `date` / `交易日` |
| `open/high/low/close` | `daily`：元 | CNY，保留 4 位小数 | 未复权日线：元 |
| `volume_shares` | `daily.vol`：**手** | `vol * 100` → `股`（int） | 注意接口单位为股或手，映射表显式声明 |
| `turnover_cny` | `daily.amount`：**千元** | `amount * 1000` → `CNY` | 成交额：元 |
| `adj_factor` | `adj_factor.adj_factor` | 无量纲浮点，基期以供应商为准并记录 | 复权因子接口对照 |
| `up_limit/down_limit` | `stk_limit.up_limit/down_limit` | CNY，原价 | 涨跌停价接口对照 |
| `is_suspended` | `suspend_d` 当日有记录且 `suspend_type='S'` | bool | 停复牌接口对照 |
| `float_mcap_cny` / `total_mcap_cny` / `turnover_rate` | `daily_basic.circ_mv` / `total_mv`（**万元**）/ `turnover_rate`（%） | `× 10,000` → CNY；`÷ 100` → 小数 | 市值与换手接口对照 |
| `industry_membership` | 申万/中信行业分类接口（按实际权限锁定端点版本） | PIT `[effective_from, effective_to)` + `industry_map_version` | 行业成分接口核对 |
| `index_close` / `index_tr_close` | `index_daily`（及全收益指数代码） | 指数点位（float） | 指数历史行情核对 |
| `macro_series` / `reference_rate` | 宏观/利率接口（记录发布日期与修订版本） | 小数或原始单位 + `unit` 字段，保守发布滞后 | 宏观数据接口核对 |

### 3.3 Fixture 与验收（`examples/source/`）
- **录制样本**：`fixtures/tushare_daily_page1.json`、`page2.json`，每页 2 条记录，第 2 页首条与第 1 页末条完全重叠：
  - 业务键 `(instrument_id, session_id)` 共 3 个：`XSHG:600000@2024-01-02`、`XSHG:600000@2024-01-03`、`XSHE:000001@2024-01-02`。
  - `raw/` 保留 4 条原始记录（含页号、payload 哈希、接收时间），规范化 `normalized_daily` 输出 3 条去重记录，并保留 `raw_record_count=4`、`unique_key_count=3`、`overlap_count=1`。
- **冲突样本**：`--case conflict` 中同业务键两条记录 `close` 分别为 `10.00` 与 `10.01`，不得静默覆盖；输出冲突表并返回结构化错误 `PIT_REVISION_CONFLICT`（离线归档保留 4 条，发布标记 `blocked`）。
- **双源核对与降级样本**：主备源 `close` 差异超过 `tolerance_abs` → 报 `QUALITY_DUAL_SOURCE_MISMATCH` 并阻断发布；主源断流且无审批记录切备源 → 报 `SOURCE_DEGRADED_UNAPPROVED`；有审批记录时输出 `SourceDegradationRecord`。
- **失败用例**：缺失必需列（`close`）、未知 `ts_code` 后缀、空响应断页（`next_cursor` 存在但 `row_count=0`）→ 阻断发布，退出码 `1`；错误 token 格式 → 退出码 `2`。
- **未来数据用例**：`request.end` 之后的记录即使混入响应，也打上 `session_id` 标记，由 M02 负责可见性拦截；M01 校验 `received_at` 不得伪造为历史时间。

---

## 4. M02 `snapshot`：数据版本、PIT 可见性与 DataPortal

### 4.1 契约（`data/contracts.py`）

```python
class TimeFields(BaseModel):
    event_time: AwareDatetime
    publish_time: AwareDatetime | None = None
    ingested_at: AwareDatetime
    available_time: AwareDatetime
    availability_basis: Literal["observed", "estimated"]
    availability_evidence: str | None = None
    effective_from: AwareDatetime
    effective_to: AwareDatetime | None = None
    revision_id: str
    supersedes: str | None = None

class VisibilityPolicy(BaseModel):
    mode: Literal["strict_replay", "reconstructed_research"]
    require_published_snapshot: bool = True   # strict_replay 下只选当时已质检发布的版本
    conservative_lag: timedelta = timedelta(hours=0)
    allow_estimated: bool = True

class DataSnapshot(BaseModel):
    envelope: ArtifactEnvelope
    snapshot_id: str
    partitions: list[dict[str, Any]]          # dataset, uri, sha256, row_count, min/max session_id
    quality_report_id: str
    published_at: AwareDatetime

class DataQualityReport(BaseModel):
    report_id: str
    checks: list[dict[str, Any]]              # gate, severity(blocker/warning/pass), rule_version, samples, decision
    blocker_count: int
    warning_count: int

class VisibilityLedgerEntry(BaseModel):
    """历史可见性账本：记录某版本在何时被系统实际接收、质检通过并发布。"""
    dataset: str
    business_key_hash: str
    revision_id: str
    received_at: AwareDatetime
    qc_passed_at: AwareDatetime
    published_at: AwareDatetime
    snapshot_id: str

class DataPortalView(Protocol):
    snapshot_id: str
    decision_time: AwareDatetime
    def get_bars(self, instruments: list[str], start: date, end: date) -> "DataFrame": ...
    def get_instrument_master(self) -> "DataFrame": ...
    def get_status(self, instruments: list[str], at: AwareDatetime) -> "DataFrame": ...
    def get_index_members(self, index_id: str, at: AwareDatetime) -> "DataFrame": ...
    def get_fundamentals(self, instruments: list[str], items: list[str], period: str | None = None) -> "DataFrame": ...
    def get_corporate_actions(self, instruments: list[str], ex_date_lte: date) -> "DataFrame": ...
    def get_industry_membership(self, instruments: list[str], taxonomy: str, at: AwareDatetime) -> "DataFrame": ...
    def get_capitalization(self, instruments: list[str], at: AwareDatetime) -> "DataFrame": ...
    def get_macro_series(self, series_ids: list[str], start: date, end: date) -> "DataFrame": ...
    def get_reference_rate(self, tenor: str, at: AwareDatetime) -> "DataFrame": ...
    def get_index_series(self, index_id: str, start: date, end: date, total_return: bool = True) -> "DataFrame": ...
    def assert_session_ready(self, session_id: str, required_datasets: list[str]) -> None: ...
```

### 4.2 PIT 查询算法（`data/_pit.py` + `infrastructure/storage/duckdb.py`）
`DataPortal.view(snapshot_id, decision_time, policy)` 返回不可变视图，每次查询严格按以下顺序在 DuckDB SQL 中执行，**禁止**把全量表拉进 pandas 再过滤：
1. 校验 `snapshot_id` 已原子发布且 `quality_report.blocker_count == 0`。**`strict_replay` 且 `require_published_snapshot=True` 时，必须联查历史可见性账本表 `visibility_ledger`**：只选择 `(business_key_hash, revision_id)` 满足 `received_at <= decision_time AND qc_passed_at <= decision_time AND published_at <= decision_time` 的版本；不能因为事后快照包含了更早的 `available_time` 就把它当作当时已经存在。
2. 过滤 `available_time <= decision_time`。若 `policy.allow_estimated=False`，额外过滤 `availability_basis == 'observed'`。
3. 对每个业务键（如 `(instrument_id, item, report_period)` 或 `(index_id, instrument_id, effective_from)`），在可见集合内按 `(publish_time, ingested_at, revision_id)` 排序取最新一条（`row_number() over (partition by ... order by ... desc) = 1`）。
4. 对状态/成分类数据应用 `[effective_from, effective_to)` 区间过滤；查询“已公告未生效变更”必须调用独立方法（如 `get_upcoming_index_changes`），不得混入当期成分。
5. 校验数据类型特定规则：
   - `market_bar`：`bar_end_time <= decision_time`（已结束的行情才能作为完整 bar）；
   - `fundamental_fact`：`available_time` 不得早于 `publish_time`；仅有公告日期（`publish_time` 精度为日）时，`estimated` 可用时间至少为该日 `15:00` 收盘后或次日盘前（按 `MarketProfile.timezone` 与政策显式指定，A 股默认次日 `08:30 Asia/Shanghai`）；
   - 派生数据：`available_time >= max(输入.available_time) + compute_lag`。
6. 历史重建（`reconstructed_research`）允许使用事后补录但 `available_time <= decision_time` 的版本，产物 `mode` 必须标记为 `reconstructed_research`，并在报告中输出 `estimated` 覆盖率。
7. **数据就绪断言（`_readiness.py`）**：盘后决策任务的 `decision_time` 必须取 `max(session_close, 当日必需数据集 qc_passed_at)`。调用 `assert_session_ready(session_id, required_datasets)` 时，若指定 `session_id` 的必需行情/状态数据尚未通过质检，抛 `PIT_DATA_NOT_READY`（`action="skip_decision"`），上层跳过该次调仓并报警，**禁止静默回退使用 T-1 数据做 T 日决策**。

### 4.3 Fixture 与验收（`examples/snapshot/`）
- **财报修订回放**：
  - 标的 `XSHG:600000`，`report_period=2023Q4`，科目 `net_profit`：初版 `100`（`revision_id=r1`，`publish_time=2024-03-01 18:00+08:00`，`available_time=2024-03-04 08:30+08:00`）；更正版 `80`（`revision_id=r2`，`supersedes=r1`，`publish_time=2024-04-10 19:00+08:00`，`available_time=2024-04-11 08:30+08:00`）。
  - `decision_time=2024-04-01` → 读到 `100`；`decision_time=2024-04-15` 在新快照读到 `80`；用**旧快照**在 `2024-04-15` 重放仍读到 `100`。
- **历史可见性账本拦截**：事后补录一条 `available_time=2024-01-03 16:30` 但 `ingested_at=2024-05-01`、`qc_passed_at=2024-05-01` 的记录；在 `strict_replay` 下以 `decision_time=2024-01-04` 查询必须拒绝/不可见，在 `reconstructed_research` 下可见且标记 `mode=reconstructed_research`。
- **指数调样**：
  - 样本 `csi300` 调入 `XSHE:000001`，`publish_time=2024-06-01 17:00+08:00`，`effective_from=2024-06-15 00:00+08:00`。
  - `decision_time=2024-06-05`：`get_index_members` 不含 `XSHE:000001`，`get_upcoming_index_changes` 可见该公告；`2024-06-17`（6/15 后首个交易日）`get_index_members` 包含该标的。
- **数据就绪断言**：`2024-01-02` 行情 `qc_passed_at=2024-01-02 16:30+08:00`，以 `decision_time=2024-01-02 15:30+08:00` 调用 `assert_session_ready("20240102", ["market_bar"])` → 抛 `PIT_DATA_NOT_READY`；改为 `16:30` 后通过。
- **提前读取拒绝**：请求 `available_time > decision_time` 的显式版本或 `bar_end_time > decision_time` 的 bar → 抛 `PIT_FUTURE_DATA_ACCESS`。
- **质量门禁**：`high < low`、重复业务键同版本不同值、日历断档 → 生成 `blocker`，`snapshot` 不发布，`run` 退出码 `1`；警告（如非关键字段单源）记为 `warning` 并随产物传播。

---

## 5. M03 `universe`：历史股票池与基准

### 5.1 契约（`data/contracts.py`）

```python
class UniversePolicy(BaseModel):
    universe_id: str                          # cn_equity_history_v1
    version: str
    markets: list[str] = ["XSHG", "XSHE", "XBSE"]
    boards: list[str] = ["main", "star", "chinext"]
    asset_classes: list[str] = ["equity"]
    min_listed_sessions: int = 250
    exclude_risk_warning: bool = True         # ST / *ST / 退市整理
    exclude_suspended: bool = True            # 决策当日停牌不可新入选（已持仓保留在 holdings 集合）
    min_avg_turnover_cny_20d: Decimal | None = None
    index_filter: str | None = None           # 如 csi300 成分约束（可选）
    rebalance_rule: Literal["monthly_last_session", "weekly_last_session", "daily"] = "monthly_last_session"

class UniverseSnapshot(BaseModel):
    envelope: ArtifactEnvelope
    universe_id: str
    policy_version: str
    decision_time: AwareDatetime
    research_sample: list[str]                # 当时可观察的全部证券
    decision_candidates: list[str]            # 当时可新选入的证券（有序）
    exclusion_reasons: dict[str, list[str]]   # instrument_id -> [NOT_LISTED_YET, LISTED_LT_250D, RISK_WARNING, SUSPENDED, LOW_LIQUIDITY, DELISTED]
    held_or_pending: list[str] = Field(default_factory=list)  # 即使被剔除也必须估值/风控/退出

class BenchmarkSnapshot(BaseModel):
    envelope: ArtifactEnvelope
    benchmark_id: str                         # equal_weight_universe_v1 / index:000300.TR
    kind: Literal["universe_equal_weight", "index_price", "index_total_return", "custom"]
    constituent_version: str | None
    rebalance_policy: str
    fee_policy: str
    return_convention: Literal["total_return", "price"]
```

### 5.2 实现步骤与边界
1. 在 `decision_time` 通过 `DataPortalView` 读取 `instrument_master`、`instrument_status`、`trading_status`、20 日成交额与指数成分。
2. **研究样本**：`list_date <= session_date` 且未在 `session_date` 之前完成摘牌（`delist_date is None or session_date <= delist_date`）的证券。
3. **决策候选**：在研究样本上依次应用：
   - `listed_sessions < min_listed_sessions` → `LISTED_LT_250D`（交易日数按该股上市后的市场交易日计数，停牌日也计入上市交易日数）；
   - 当时可见的风险警示状态（含 ST、*ST、退市整理期）→ `RISK_WARNING`；
   - 当日停牌 → `SUSPENDED`；
   - 过去 20 日平均成交额低于阈值（窗口不足 20 日按缺失政策处理）→ `LOW_LIQUIDITY`；
   - 指定指数历史成分外 → `NOT_IN_INDEX`。
4. **严禁前视**：不得使用次日是否可成交、未来是否退市、期末成分列表过滤当期候选。
5. **持仓与挂单**：`held_or_pending` 由调用方传入，即使已退市或调出股票池也必须保留在 `UniverseSnapshot` 中供账本估值与退出模块使用。

### 5.3 Fixture 与验收（`examples/universe/`）
合成 6 只标的覆盖关键分支：
| 标的 | 情形 | 2024-01-31 决策 | 2024-06-28 决策 |
|---|---|---|---|
| `XSHG:600001` | 正常主板，上市 3 年 | 入选 | 入选 |
| `XSHE:000002` | 2024-03-01 退市 | 入选 | 剔除（`DELISTED`），研究样本亦不含 |
| `XSHG:600003` | 2024-05-06 上市（次新） | 未上市 | 剔除（`LISTED_LT_250D`） |
| `XSHE:300004` | 2024-02-10 被实施 ST，2024-08-01 摘帽 | 入选 | 剔除（`RISK_WARNING`） |
| `XSHG:688005` | 2024-06 长期停牌 | 入选 | 剔除（`SUSPENDED`），若已持仓则进 `held_or_pending` |
| `XSHG:600006` | 原代码 `600007` 于 2024-04 换码 | 稳定 ID 不变 | 稳定 ID 不变，代码映射按生效区间解析 |

- **退市前可选**：在 `2024-02-29` 决策时 `XSHE:000002` 仍可入选，验证没有用未来退市信息过滤历史。
- **调样未生效不改变股票池**：配合 M02 的 6/1 公告、6/15 生效样本，`index_filter="csi300"` 时 6/5 不纳入新成分。
- **基准**：`equal_weight_universe_v1` 与策略共用调仓日历、资金与费用假设；指数基准无历史权重时拒绝生成指数增强基准（`UNIVERSE_BENCHMARK_UNAVAILABLE`）。

---

## 6. M04 `returns`：复权、时钟、持有期标签与终值政策

### 6.1 契约（`data/contracts.py`）

```python
class TerminalValuePolicy(BaseModel):
    delisting: Literal["last_close_of_delisting_period", "delisting_settlement_price"] = "last_close_of_delisting_period"
    long_suspension: Literal["last_available_valuation", "index_proxy_after_n_sessions"] = "last_available_valuation"
    long_suspension_threshold_sessions: int = 20
    missing_reliable_value: Literal["mark_unavailable"] = "mark_unavailable"

class ReturnSpec(BaseModel):
    spec_id: str                              # cn_equity_open_to_open_v1
    signal_cutoff: Literal["T_close"] = "T_close"
    decision_time: Literal["T_after_close_ready"] = "T_after_close_ready"  # 由 assert_session_ready 保证当日数据已质检
    order_window: Literal["T+1_open_auction", "T+1_continuous_open"] = "T+1_open_auction"
    earliest_fill_time: str = "09:25:00"      # Asia/Shanghai
    price_field: Literal["open", "close"] = "open"
    holding_sessions: int = 20                # 主评价期限与月度调仓一致（h >= 1）；1/5/10 用于衰减分析
    price_policy: Literal["total_return_as_of_v1"] = "total_return_as_of_v1"
    terminal_value: TerminalValuePolicy = Field(default_factory=TerminalValuePolicy)
    benchmark_id: str = "equal_weight_universe_v1"
    missing_policy: Literal["mark_unavailable_with_reason"] = "mark_unavailable_with_reason"

class ReturnPanel(BaseModel):
    envelope: ArtifactEnvelope
    spec_id: str
    # 长表列：session_id, instrument_id, prev_close, open, close, overnight_ret, intraday_ret, close_to_close_ret, tr_factor_version

class LabelPanel(BaseModel):
    envelope: ArtifactEnvelope
    spec_id: str
    # 长表列：decision_time, instrument_id, entry_time, exit_time, label_available_time,
    #         gross_return, benchmark_return, excess_return, status, unavailable_reason
```

### 6.2 计算公式与实现步骤
1. **总回报价格序列（PIT 复权）**：在每个决策时点 `T`，仅用 `available_time <= T` 的公司行动与复权因子构建全收益序列 $P^{TR}$。保存 `tr_factor_version`、复权方向与基准日。信号与标签使用同一 `ReturnSpec`，但标签计算器拥有独立的事后读取权限（可读取 `exit_time` 之后的行情），该事后视图**禁止**注入推理或训练特征管道。
2. **开盘到开盘标签**（持有 $h \ge 1$ 个交易日）：
   $$y_{i,t,h} = \frac{P^{TR}_{i,t+1+h,\text{open}}}{P^{TR}_{i,t+1,\text{open}}} - 1$$
   - `entry_time`：`t+1` 交易日开盘集合竞价成交时刻（`09:25 Asia/Shanghai`）；
   - `exit_time`：`t+1+h` 交易日开盘时刻；
   - `label_available_time`：`exit_time` 对应行情完成落库与质检通过的时间（不得直接用 `exit_time` 冒充落库时间）；
   - `excess_return = gross_return - benchmark_return`（同入口、同出口窗口）。
3. **分段收益核算**（供 M08/M11 对账）：
   - 旧仓隔夜收益：`overnight_ret = (P_raw(open_t) + D_t) / (P_raw(close_{t-1}) × (1 + B_t)) - 1`（等价于同一全收益因子下 `P_TR(open_t) / P_TR(close_{t-1}) - 1`，其中 `D_t` 为每股现金股息、`B_t` 为送转比例）；
   - 新仓日内收益：`intraday_ret = P_raw(close_t) / P_raw(open_t) - 1 = P_TR(close_t) / P_TR(open_t) - 1`（**同一除权日内 open 与 close 必须使用同一个全收益乘数**，新仓不享有 `D_t`）；
   - 新仓（开盘买入）当日不含隔夜段与应收股息；旧仓（登记日收盘持有）同时承担隔夜段与调仓后剩余部分的日内段。
4. **除权除息处理**：登记日收盘持有获得分红/送转资格；除权日按真实数量与应收权益调整全收益因子，禁止把复权涨幅与同一笔现金股息重复计入收益。
5. **终值政策**：
   - 持有期内退市：使用 `terminal_value.delisting` 指定价格计算退出全收益；若退市整理期最后交易日与 `exit_time` 不一致，按政策提前终止于该可交易终点并标记 `terminated_early=delisted`。
   - 长期停牌：超过 `long_suspension_threshold_sessions` 仍无成交，按 `last_available_valuation` 给出确定终值并标记 `valuation_stale=True`。
   - 缺少可靠终值：`status="unavailable"`，填写 `unavailable_reason`，计入覆盖率统计；**禁止删除样本或填 0**。

### 6.3 Fixture 与验收（`examples/returns/`）
- **隔夜/日内拆分**：标的 `XSHG:600001`，T-1 收盘 `10.00`（无权益事件），T 开盘 `10.50`，T 收盘 `10.50`：
  - T 开盘新买入仓位当日毛收益 = `10.50/10.50 - 1 = 0`；
  - T-1 收盘持有的旧仓隔夜收益 = `10.50/10.00 - 1 = 0.05`（`5%`），日内收益 `0`；
  - 若 T 开盘全仓持有至收盘，总收益 = `(1+0.05)*(1+0) - 1 = 0.05`。
- **现金分红全收益与新旧仓区分**：登记日收盘 `10.00`，每股派现 `0.50`，除权日开盘 `9.50`、收盘 `10.00`：
  - 登记日持有的**旧仓**：隔夜收益 `(9.50+0.50)/10.00 - 1 = 0%`，日内收益 `10.00/9.50 - 1 = +5.2632%`，全日净收益 `(10.00+0.50)/10.00 - 1 = +5%`；
  - 除权日开盘买入的**新仓**（无分红权）：隔夜收益 `0`（不计入），日内收益 `10.00/9.50 - 1 = +5.2632%`；
  - 账本只记旧仓现金股息 `0.50×登记日股数`，不重复计复权涨幅。
- **标签成熟时钟**：`T=2024-01-02`，`h=5`，入场 `2024-01-03 09:25`，退出 `2024-01-10 09:25`；若退出日行情于 `2024-01-10 16:30` 质检通过，则 `label_available_time=2024-01-10 16:30+08:00`；任何 `fit_cutoff < 该时刻` 的训练请求使用该标签必须被拒绝。
- **退市与长停牌**：各 1 例固定样本，验证确定终值与 `unavailable`（缺摘牌结算价且政策要求结算价时）分支。
- **未来扰动测试**：修改 T 日之后的权益事件或价格，T 日构建的信号复权序列与历史标签定义版本不发生变化。

---

## 7. P2 前置决策门准备：Backtrader 事件时序探针与五场景离线样本

> 目的：P0 只负责**验证事件时序可行性并冻结输入**，不实现正式 M09/M10/M11。探针代码放在 `src/quant/adapters/backtrader/probe.py`，结论写入 `docs/adr/0003-p2-backtrader-spike-inputs.md`。

### 7.1 探针验证项（Backtrader 1.9.x 实测）
1. **订单成交时点**：验证 `cerebro` 默认 `Broker` 在 `next()` 中提交订单后，是在下一次 `next()` 前还是 `open` 成交；确认 `notify_order` 的 `Completed` 回调相对当根 bar 的先后关系。
2. **外部账本核对点**：验证能否在每次 `order.executed` 触发时同步更新外部账本，并在 `next()` 结束比对 Backtrader `broker.getcash()` / `broker.getposition()` 与外部 `AccountSnapshot`。
3. **私有 API 触碰清单**：记录为支持“盘前规则拦截、一字板不成交、T+1 可卖量、按原价记账+公司行动”需要子类化或修改的 Backtrader 类与方法（如 `BrokerBase`、`CommInfoBase`、`Sizer`、`Strategy._notify_order` 等），统计改动点数量与是否依赖私有属性（单下划线/双下划线成员）。

### 7.2 冻结的五场景离线样本（`examples/backtest/fixtures/p2_gate/`）
统一初始资金 `100,000 CNY`，无印花税/过户费简化费率（佣金万 3，最低 5 元）供探针独立核算：

| 场景 | 输入序列（标的 `XSHG:600001`，除标注外） | 预期事件与账本结果 |
|---|---|---|
| S1 T+1 结转 | T 开盘 `10.00` 买入 `1000` 股；T 盘中尝试卖出 `1000` 股；T+1 开盘卖出 `1000` 股 | T 买入成交后 `today_bought=1000`、`sellable=0`；T 卖出被拒（`RULE_SELLABLE_INSUFFICIENT`）；T+1 `DayEnd`/盘前结转为 `sellable=1000` 后卖出成功 |
| S2 停牌持仓 | T 持有 `500` 股；T+1 `suspend_d` 停牌（无 bar 或 `is_suspended=True`），目标权重调为 0 | 停牌日买卖均拒单；持仓保持 `500` 股；估值沿用政策价格；复牌后才允许卖出 |
| S3 一字涨跌停 | T+1 开盘=`11.00`（昨收 `10.00`，涨停价 `11.00`）挂买单；另一标的 `XSHE:000001` 开盘=`9.00`（跌停价）挂卖单；另设盘中开板对照组 | 开盘价等于涨停价时，不得因下午开板（全天 `low < high`）而追溯按开盘价成交；集合竞价/开盘成交不得使用全天高低点与成交量前视判定 |
| S4 整手取整 | 可用资金 `10,050 CNY`，信号目标 `XSHG:600001` 价格 `10.00`，费用最低 5 元 | `PositionDiff` 先将理论可买 `1005` 股向下取整为 `1000` 股（100 的整数倍），再提交委托并通过现金检查：成交金额 `10,000`，费用 `5`，余款 `45`；零股卖出允许一次性清仓 |
| S5 除权日权益 | T 收盘持有 `1000` 股，收盘价 `10.00`；T+1 除权：每股派现 `0.50`、10 送 2（送转 `200` 股），除权参考价 `(10.00-0.50)/1.2 = 7.9167` | 登记日资格确认；T+1 持仓变 `1200` 股（送转股可卖日由 M09 规则版本显式给出，Fixture 按 T+1 到账可卖/T+2 可卖各验一例），应收股息 `500 CNY` 在到账日计入现金；净值不因除权跳空而虚假亏损；账本与 Backtrader `order.executed` 逐事件一致 |

## 8. 跨模块契约测试（`tests/contracts/`）

1. **P0 链路（`test_p0_chain.py`）**：M01 真实 `run` 输出 → M02 发布 `DataSnapshot` → M03 生成 `UniverseSnapshot` → M04 生成 `ReturnPanel` 与 `LabelPanel`；批量模式与逐日增量模式对同一决策日 `2024-03-29` 的输出逐项相等。
2. **扩展契约（`test_extension_contract.py`）**：用合成 `America/New_York` 时区、`quantity_type="decimal"`、`lot_rule={"buy_min": 1, "buy_step": 3}` 的标的验证通用时间归属、数量与取整接口没有写死 A 股假设（只测接口契约，不要求实现美股日历/交收）。
3. **数据源适配器契约（`adapters/test_source_adapters.py`）**：Tushare 与 AKShare 录制响应经各自适配器转换后，字段单位、`instrument_id`、`session_id` 与错误映射一致。

## 9. Agent 任务拆分（Handoff Task Cards）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T0.1** | 初始化 uv + Python 3.12 工程、`pyproject.toml`、`.importlinter`（按 README §2.3 显式 DAG）、domain 基础类型与扩展契约 Schema（`MarketProfile`/`InstrumentSpec`/`AssetPolicy`/`AccountPolicy`/`InvestmentMandate`）+ `test_extension_contract.py` | 无 | 否（最先执行） |
| **T0.2** | 实现 M00 `harness`：CLI 四命令、canonical 哈希、原子发布、仓库内 `.quant_meta/registry.db`、含血缘字段与 `cache_hit` 的 `RunManifest`、含 `source_digest`/`dependency_lock_digest` 的缓存键、`psutil` 内存采集、expected diff、断网 fixture、`docs/licenses.md` | T0.1 | 否（阻塞业务模块验收） |
| **T0.3** | 实现 M01 `source`：录制适配器、Tushare/AKShare 全字段映射（含 `daily_basic`/行业/指数/宏观）、分页去重、主备源核对与降级记录、`SourceCapabilities`、`test_source_adapters.py`、examples/tests | T0.2 | 与 T0.4 并行（先约定 TimeFields） |
| **T0.4** | 实现 M02 `snapshot`：Parquet staging、DuckDB PIT 查询、修订链、历史可见性账本（`visibility_ledger`）、数据就绪断言（`assert_session_ready`）、质量门禁、扩展后的 `DataPortalView`、examples/tests | T0.2 | 与 T0.3 并行 |
| **T0.5** | 实现 M03 `universe` 与基准快照、六标的 Fixture、examples/tests | T0.4 | 与 T0.6 并行 |
| **T0.6** | 实现 M04 `returns`：全收益序列（同日 open/close 同乘数）、开盘到开盘标签、终值政策、新旧仓分段收益、examples/tests | T0.4 | 与 T0.5 并行 |
| **T0.7** | Backtrader 时序探针、五场景离线样本冻结、ADR 0001/0002/0003、360 日合成 E2E 数据集、Tier 2 契约测试与阶段验收 | T0.3–T0.6 | 探针部分可在 T0.1 后提前启动 |

## 10. 阶段完成检查清单

- [ ] `.python-version` 为 `3.12`，`uv.lock` 已提交，`uv run lint-imports` 通过。
- [ ] `runs/` 与 `.quant_meta/` 已加入 `.gitignore`；日志与归档中无任何供应商 token。
- [ ] 5 个模块均具备 `examples/<module>/{README.md,input.yaml,config.yaml,fixtures/,expected/}`（含参数扰动场景）与 `tests/modules/<module>/`。
- [ ] `test_extension_contract.py` 与 `test_source_adapters.py` 通过，`docs/licenses.md` 已登记首期依赖许可。
- [ ] 所有模块 `verify` / `test` 在断网、无令牌、空目录下退出码为 `0`。
- [ ] `docs/adr/0002-realtime-quote-source.md` 与 `docs/adr/0003-p2-backtrader-spike-inputs.md` 已落盘。
