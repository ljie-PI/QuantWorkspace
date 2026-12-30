# Phase 1 实施方案：多源数据底座、PIT 股票池、本地复权与 Qlib 导出

> 对应包：`src/qw/core/`、`src/qw/data/`
> 配套架构：[`docs/quant-workspace.md`](../quant-workspace.md) §3、[`docs/adr/0003-multi-source-data-and-adjustment-policy.md`](../adr/0003-multi-source-data-and-adjustment-policy.md)
>
> **历史文档 / 取代说明（2026-12-29）**：QMT 行情采集（`qmt_export`、`qmt_exporter_script.py`、`test_qmt_export.py`、T1.7 任务及 T1.6 中的 QMT 验收）已显式**取消/取代**（见 ADR-0003 Amendment）。当前内建采集源为 **Tushare + AKShare**；下文保留原设计作决策历史，涉及 QMT 行情采集的段落已标注为取消，不再作为实施/交接指令。共享 `.fin` 原子契约已迁移至中性核心 `qw.core.atomic_package`，测试在 `tests/core/test_atomic_package.py`。Phase 4 QMT 目标文件实盘设计仍保留（ADR-0005）。

---

## 0. 阶段目标、边界与出口门禁

### 0.1 目标
1. 建立干净的 Python 项目骨架（`pyproject.toml`、`core/`、`config/`、`tests/`）。
2. 实现可插拔的 `DataSource` 协议及首批适配器：**Tushare Pro（2,000 积分专项优化）** 与 **AKShare**。（原计划中的 QMT 内置行情导出 `qmt_export` 已取消/取代，见顶部说明。）
3. 提供权限探针（`qw data probe`），实测当前 token/网络与 Tushare/AKShare 接口可用性并生成 `config/capabilities.yaml`（原 QMT 导出目录探针已取消）。
4. 建立 **Parquet 原始/规范分层归档 + DuckDB 统一查询视图**，确保**只存未复权原价 + `adj_factor` + `dividend` 明细**，绝不存供应商（含 AKShare）算好的前复权价。
5. 实现三层实用数据质检（DuckDB 全市场硬质检、默认 AKShare 的盘后全市场快照轻对账、异常标的按需精准复核）。（原“优先 QMT”路由已取消。）
6. 实现历史 **PIT 股票池**（含退市股、`namechange` 重建历史 ST 区间、双重停牌判定、次新与 ADV 过滤、行业映射）与**本地 PIT 后复权/持有期标签**。
7. 实现 `qw data export-qlib`，一键导出干净数据供上游独立 Qlib 环境使用。

### 0.2 明确不做（Non-goals）
- 不在本阶段实现因子计算引擎、模型训练或 Qlib 运行时调用；
- 不对全市场 5,000 只股历史接口做每日全量双源爬虫拉取（避免 AKShare 限流与误报）；
- 本阶段不接入分钟线/逐笔行情（先以日频完整闭环为准）；基础财报接口预留 schema，二期再按需批量同步。

### 0.3 出口门禁（全部满足才进入 Phase 2）

> Phase 1.6 补正：以下保留历史验收背景，进入 Phase 2 以 [Phase 1.6 Exit Gates](p1.6-data-hardening-readiness-and-viz.md#exit-gates) 为准。

1. `uv run pytest tests/data` 在无网络、无 token 下 100% 通过（使用录制 Fixture 与合成数据）；
2. 质检拦截测试通过：单位错乱（手/股、千元/元）、OHLC 倒挂、当日股票覆盖骤降、主备收盘价超 1 分钱、复权因子跨源混拼均能稳定拦截报错；
3. PIT 测试通过：已退市股票在退市前仍入选历史股票池；历史上曾 ST 后摘帽的股票只在 ST 区间内被剔除；篡改 `T` 日之后的复权因子或价格不改变 `T` 日的 PIT 后复权序列；
4. 在线与真机验收（人工执行）：① 用真实 2,000 积分 token 跑通 `qw data probe`、增量拉取最近 10 个交易日全市场数据、跑通 `qw data check` 与 `qw data export-qlib`（含 API 权限不足时的降级/跳过告警确认）；② **已取消/取代**：原“在本地真实 QMT 终端运行 `qmt_exporter_script.py` 并核验 `qmt_meta.json` 与 `qmt_export.py` `.fin`/`sha256`”验收不再执行，相关脚本与适配器已删除；共享 `.fin` 契约由 `qw.core.atomic_package` 单测覆盖。

---

## 1. 文件清单与依赖

```text
pyproject.toml
.gitignore                       # 追加 data_store/、runs/、.env*、qlib_data/
config/
  sources.yaml                   # 数据集主/备源路由与容差配置
  capabilities.yaml              # probe 生成的实测权限清单（附默认模板）
src/qw/
  __init__.py
  __main__.py                    # CLI 主入口
  core/
    models.py                    # InstrumentId、BarRecord、DividendEvent、QualityReport 等
    config.py                    # YAML 配置加载与校验
    calendar.py                  # A 股交易日历查询（前/后 N 个交易日、区间交易日）
    errors.py                    # QuantError 与结构化错误码
    run_log.py                   # 轻量 run_meta.json 记录器
    atomic_package.py            # （后续迁移）共享 .fin 原子包契约，供 Phase 4 复用
  data/
    sources/
      base.py                    # DataSource Protocol 与标准化返回契约
      tushare.py                 # Tushare Pro（按 trade_date 批量拉取、限流退避、断点续传）
      # [已删除/取消] qmt_export.py 与 qmt_exporter_script.py：QMT 行情采集已移除（见顶部取代说明）
      akshare.py                 # AKShare（盘后快照校验、行业/指数补充、模拟盘行情与个股复核）
      probe.py                   # Tushare/AKShare 权限探针
    store.py                     # Parquet 分区读写 + DuckDB 视图管理 + 幂等去重合并
    sync.py                      # 历史全量回填（断点续传）与每日增量更新编排
    quality.py                   # Layer 1 硬质检 + Layer 2 快照对账 + Layer 3 异常复核
    universe.py                  # 历史 PIT 股票池构建（退市/ST/停牌/次新/ADV/行业）
    adjust.py                    # 本地 PIT 后复权全收益序列 + 开盘到开盘持有期标签
    qlib_export.py               # 单向导出 Qlib 数据目录
    cli.py                       # qw data <probe|sync|update|check|export-qlib>
tests/
  fixtures/
    core/trade_cal.parquet       # 20 个交易日合成日历（供 T1.1 离线单测）
    data/                        # 脱敏 Tushare/AKShare 样本（含重叠、退市、ST 改名、除权分红）
  core/
    test_core_contracts.py
    test_atomic_package.py       # （取代原 test_qmt_export.py 的 .fin 契约测试）
  data/
    test_sources_and_mapping.py
    # test_qmt_export.py 已删除/取消：QMT 行情采集已移除
    test_store_and_merge.py
    test_quality.py
    test_universe_pit.py
    test_adjust_and_labels.py
    test_qlib_export.py
```

---

## 2. 核心契约与数据表设计

### 2.0 `core/` 冻结领域契约（T1.1 精确落地，下游只引用不自造）

#### 1. 证券 ID、板块枚举与推导规则（`core/models.py`）
- **`InstrumentId`**：定义为 Pydantic 校验类型别名 `InstrumentId = Annotated[str, AfterValidator(normalize_instrument_id)]`，规范格式 `^(XSHG|XSHE|XBSE):[0-9]{6}$`；提供 `normalize_instrument_id(raw: str) -> str`（支持 `600000.SH` / `SH600000` / `sh600000` / `XSHG:600000` 等标准互转）与 `to_qlib_symbol(instrument_id: str) -> tuple[str, str]`（返回 `(大写清单名, 小写目录名)`，如 `("SH600000", "sh600000")`）。
- **`Board = Literal["main", "chinext", "star", "bse"]`** 与 `derive_board(exchange: str, symbol: str, tushare_market: str | None = None) -> Board`：
  1. 已知 `tushare_market` 映射表：`{"主板": "main", "中小板": "main", "创业板": "chinext", "科创板": "star", "北交所": "bse"}`；**未列出的标签（如 Tushare `market="CDR"` 或 `None`/空串）不视为冲突，按下方代码区间推导**；
  2. 严格按 `(MIC, 6 位 ASCII 数字代码)` 的闭区间分类，Tushare 板块推导与 AKShare 股票代码映射共用此规则：
     - `XBSE`：保留 `43`/`83`/`87`/`88`/`92` 段 → `"bse"`；
     - `XSHG`：保留 `688`/`689` 段（含科创板 CDR，如 `689009.SH`）→ `"star"`；保留 `600`/`601`/`603`/`605` 段 → `"main"`；
     - `XSHE`：`300000–309799` → `"chinext"`；`309800–309999` 是创业板存托凭证，不接纳；保留 `000`/`001`/`002`/`003` 段，新增 `004000–004999` → `"main"`；
     - 深市边界参考[《深圳证券交易所证券代码区间表（2026年3月修订）》](https://www.szse.cn/www/marketServices/technicalservice/doc/P020260306733846760075.pdf)和[深证上〔2021〕339 号](https://www.szse.cn/disclosure/notice/general/t20210331_585343.html)；既有兼容段仍按本项目约定，不把交易所区间表的所有品种纳入。
  3. 当已知 `tushare_market` 映射结果与代码推导矛盾、代码不在对应交易所的准入区间或格式不合法时 → 抛 `QuantError(code="CFG_INVALID")`，禁止用 `market` 补作准入；`normalize_instrument_id` 仅校验通用格式，仍支持 `XSHG:000300` 等指数。
  4. **B 股过滤（`sources/tushare.py`）**：`fetch_stock_basic()` 必须请求 `curr_type` 字段，在调用 `derive_board` 前**先过滤排除 `curr_type != "CNY"` 及 B 股前缀 `900`/`200`**（记录跳过数量），避免少量 B 股导致整表抛 `CFG_INVALID`；`probe` 时同步确认实际样本是否含 B 股。

#### 2. 核心 Pydantic v2 模型（`core/models.py`）

```python
Exchange = Literal["XSHG", "XSHE", "XBSE"]
Board = Literal["main", "chinext", "star", "bse"]
AvailabilityBasis = Literal["observed", "estimated"]
QualityLayer = Literal["layer1", "layer2", "layer3"]
QualityStatus = Literal["pass", "warning", "blocked"]
InstrumentId = Annotated[str, AfterValidator(normalize_instrument_id)]

class BarRecord(BaseModel):
    trade_date: date
    instrument_id: InstrumentId
    open: float                         # 未复权原价，CNY
    high: float
    low: float
    close: float
    pre_close: float | None = None
    volume_shares: int                  # 股
    turnover_cny: float                 # 元
    source: str                         # "tushare" | "akshare" | ...（原 qmt_export 已取消）

class DividendEvent(BaseModel):
    instrument_id: InstrumentId
    end_date: date | None = None        # 分红年度/报告期（配合 ex_date 区分中报/年报分红）
    ann_date: date | None = None
    record_date: date | None = None
    ex_date: date                       # 除权除息日（必填）
    pay_date: date | None = None        # 现金派息到账日（缺失时账本回退 ex_date）
    div_listdate: date | None = None    # 红股/送转股上市可卖日（Phase 3 账本优先据此结转可卖量）
    cash_div_per_share: Decimal         # 每股税前现金股息（CNY/股）
    bonus_ratio: Decimal                # 每股送转总比例 = 送股 + 转增（如 10送2转3 → Decimal("0.5")）
    source: str

class QualityCheckItem(BaseModel):
    check_id: str
    layer: QualityLayer
    severity: Literal["blocker", "warning", "pass"]
    message: str
    affected_count: int = 0
    sample_uri: str | None = None

class QualityReport(BaseModel):
    trade_date: date
    layer: QualityLayer
    status: QualityStatus
    checked_at: AwareDatetime           # 真实系统质检完成时间
    available_at: AwareDatetime         # 有效可用时间（见 §3.1 observed/estimated 规则）
    availability_basis: AvailabilityBasis
    checks: list[QualityCheckItem]
    blocker_count: int
    warning_count: int

class QualityLogRecord(BaseModel):
    trade_date: date
    layer: QualityLayer
    status: QualityStatus
    blocker_count: int
    warning_count: int
    checked_at: AwareDatetime
    available_at: AwareDatetime
    availability_basis: AvailabilityBasis
    report_uri: str | None = None

class EndpointCapability(BaseModel):
    status: Literal["verified", "denied", "unavailable", "untested"] = "untested"
    rate_limit_per_min: int | None = None
    verified_at: AwareDatetime | None = None
    note: str = ""

class ProviderCapabilities(BaseModel):
    provider: str
    sdk_version: str | None = None
    datasets: dict[str, EndpointCapability] = Field(default_factory=dict)

class CapabilitiesManifest(BaseModel):
    updated_at: AwareDatetime | None = None
    providers: dict[str, ProviderCapabilities] = Field(default_factory=dict)

class RunMeta(BaseModel):
    run_id: str
    command: str
    started_at: AwareDatetime
    finished_at: AwareDatetime
    wall_time_ms: int
    peak_rss_mb: float | None = None    # 通过 psutil 跨平台采集（Windows peak_wset / fallback rss）
    status: Literal["success", "failed", "blocked"]
    params: dict[str, Any] = Field(default_factory=dict)
    error_code: str | None = None
    artifacts: list[str] = Field(default_factory=list)
```

#### 3. 分红字段口径（`T1.2` 采集与 `T1.4`/`T1.5`/Phase 3 统一遵守）
- **`cash_div_per_share`**：**每股税前现金股息（CNY/股）**。
  - Tushare `dividend` 接口：**严格过滤 `div_proc == '实施'` 且 `ex_date` 非空**（排除未实施的“预案/股东大会通过”行，防止重复记账），取 `cash_div_tax`（本身已是每股税前元），并同步保留 `end_date`（分红年度）与 `div_listdate`（红股上市可卖日）；
  - **分页与去重策略**：Tushare `dividend` 单次返回上限 2,000 行，必须按时间片或 `limit=2000, offset=0, 2000, ...` 循环分页直至 `len(page) < limit`，按业务键 `(instrument_id, end_date, ex_date)` 跨页去重（离线单测以 `page_size=2`、相邻页重叠 1 条验证去重）；
  - AKShare 对应分红接口若给的是“每 10 股派 X 元”，必须在 `sources/akshare.py` 边界除以 `10` 转为每股税前元。
- **`bonus_ratio`**：**每股送股与转增合并总比例**。
  - Tushare 取 `stk_div`（若为空则取 `coalesce(stk_bo_rate, 0) + coalesce(stk_co_rate, 0)`，如 10 送 2 转 3 存 `0.5`）；
  - AKShare 若按“每 10 股送/转”返回，同样在边界合并后除以 `10`。
- **红利税处理**：`dividend.parquet` 始终存税前股息（保证与除权参考价和复权因子严格闭合）；Phase 3 账本提供可配参数 `dividend_tax_rate`（默认 `0.0` 税前口径，首期不做逐笔持股天数阶梯扣税）。

#### 4. `TradingCalendar` 独立构造契约（`core/calendar.py`）
不依赖 `data/store.py`，提供纯内存构造与 Parquet 加载两种方式：
```python
class TradingCalendar:
    def __init__(self, trading_dates: Sequence[date]) -> None: ...   # 去重升序校验
    @classmethod
    def from_parquet(cls, path: Path) -> "TradingCalendar": ...      # 读取 is_open == True 行
    def is_open(self, d: date) -> bool: ...
    def shift(self, d: date, n: int) -> date: ...                    # 偏移 n 个交易日，越界抛 QuantError(code="CFG_INVALID")
    def range(self, start: date, end: date) -> list[date]: ...
```
`T1.1` 自带 20 个交易日（跨周末与节假日）的离线样本 `tests/fixtures/core/trade_cal.parquet` 完成自测。

#### 5. `config/capabilities.yaml` 默认模板（`T1.1` 落盘，`T1.2` `probe` 覆盖更新）
```yaml
updated_at: null
providers:
  tushare:
    sdk_version: null
    datasets:
      trade_cal: {status: untested}
      stock_basic: {status: untested}
      namechange: {status: untested}
      daily: {status: untested}
      adj_factor: {status: untested}
      daily_basic: {status: untested}
      stk_limit: {status: untested}
      suspend: {status: untested}
      dividend: {status: untested}
      index_daily: {status: untested}
      industry_map: {status: untested}
  akshare:
    sdk_version: null
    datasets:
      trade_cal: {status: untested}
      daily: {status: untested}
      dividend: {status: untested}
      index_daily: {status: untested}
      industry_map: {status: untested}
      market_spot: {status: untested}
```

> 注：模板中的 `qmt_export` provider 已随 QMT 行情采集移除而删除（历史设计不再保留）。

### 2.1 `DataSource` 统一协议（`data/sources/base.py`）

所有数据源适配器在边界完成字段重命名、代码规范化（`XSHG:600000`）与单位统一（**元 / 股 / 小数**），向上层只返回规范 DataFrame + 原始载荷元数据：

```python
class DataSource(Protocol):
    name: str  # e.g. "tushare" | "akshare" | ...（原 qmt_export 已取消）

    def probe(self) -> dict[str, EndpointCapability]: ...
    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame: ...
    def fetch_stock_basic(self) -> pd.DataFrame: ...                  # 必含 L/D/P 三类状态与 board 列
    def fetch_namechange(self) -> pd.DataFrame: ...                   # 重建历史 ST 区间
    def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame: ...
    def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame: ...
    def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame: ...
    def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame: ...
    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame: ...
    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame: ...
    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame: ...
    def fetch_industry_map(self) -> pd.DataFrame: ...
    def fetch_market_spot_snapshot(self) -> pd.DataFrame: ...         # AKShare 全市场快照
```

不支持的接口统一抛出 `QuantError(code="SOURCE_UNSUPPORTED", ...)`，由路由层按 `config/sources.yaml` 自动处理，禁止静默返回空表。

### 2.2 本地 Parquet 分区与规范表 Schema（`data_store/`）

```text
data_store/
├── raw/{provider}/{dataset}/...        # 原始响应按日期/批次归档，绝不相互覆盖
├── canonical/
│   ├── trade_cal.parquet               # exchange, trade_date, is_open
│   ├── stock_basic.parquet             # instrument_id, symbol, exchange, board (按 §2.0 区间校验), list_status, list_date, delist_date
│   ├── namechange.parquet              # instrument_id, name, start_date, end_date, is_st
│   ├── daily/year=YYYY/part.parquet    # trade_date, instrument_id, open, high, low, close, pre_close, volume_shares, turnover_cny, source
│   ├── adj_factor/year=YYYY/part.parquet # trade_date, instrument_id, adj_factor, source  (单标的全历史禁混源!)
│   ├── daily_basic/year=YYYY/part.parquet # trade_date, instrument_id, turnover_rate, circ_mv_cny, total_mv_cny, pe_ttm, pb, source
│   ├── stk_limit/year=YYYY/part.parquet   # trade_date, instrument_id, up_limit, down_limit, source
│   ├── suspend/year=YYYY/part.parquet     # trade_date, instrument_id, suspend_type, source
│   ├── dividend.parquet                # instrument_id, end_date, ann_date, record_date, ex_date, pay_date, div_listdate, cash_div_per_share, bonus_ratio, source
│   ├── index_daily.parquet             # trade_date, index_id, open, high, low, close, source
│   ├── industry_map.parquet            # instrument_id, industry_l1, effective_from, effective_to, pit_quality, source
│   ├── quality_log.parquet             # trade_date, layer, status, blocker_count, warning_count, checked_at, available_at, availability_basis, report_uri
│   └── revisions_log.parquet           # logged_at, dataset, instrument_id, trade_date, field, old_value, new_value, source
└── qw.duckdb                           # DuckDB 视图与同步断点表 sync_checkpoints
```

股票基础表验收：按 `stock_basic(L/D/P)` 合并并过滤 B 股，检查 `XSHE:302132` 只出现一次且 `board=chinext`、`XSHE:004000` 属于主板、旧 `689/920` 兼容；`XSHE:309800` 等非准入代码必须阻断整批，不能写入部分基础表。AKShare 裸码和同一标的的带后缀码应一致。核对 `capabilities.yaml` 的 `stock_basic` 端点状态和实际规范表，不能仅凭 `probe` 退出 0 认定通过。

限定历史身份审计（详见[验证手册](../phase1-validation.md#限定范围t600018sh-原行隔离与-600018-现代身份)）：精确 D/D 原码 `T600018.SH` 仅存独立审计，不生成证券身份；默认和旧审计目录仍严格。显式现代验证目录只接受 2006-10-26 起的现行 `600018`，按端点的实际日期轴排除旧记录并留证，行业只夹紧经确认的跨界现行区间，`T00018.SH` 只隔离于批准的行业/分红端点；需要的窗口或前驱跨下界时阻断。预热行情、交易日历及逐股财报前驱单列，质量证据绑定现代 scope，不改原质量阈值或 Manifest v1.1。

### 2.3 Tushare 2,000 积分 + AKShare 路由配置（`config/sources.yaml`，历史 QMT 路由已取代）

> **已取代（2026-12-29）**：原 `qmt_export` 路由与 `qmt_export:` 配置块已移除（见顶部说明）；以下为当前 Tushare + AKShare 路由配置。旧 YAML 顶层 `qmt_export:` 块会被显式 warning 忽略，旧路由命名 `qmt_export` 会在配置加载时以 `CFG_INVALID` 拒绝。
> 约定：`fallback` 只填可实际拉取的 `DataSource` 名称（`tushare`/`akshare`）；缺行后的下游推导策略单独放在 `missing_policy`，Phase 1 `sync.py` 遇到所有源均不可用时仅记 `warning` 日志并跳过（不调用 Phase 3 的 `rules.py`，不因 `missing_policy` 报 `SOURCE_UNSUPPORTED`），并在 Layer 1 质检中以 warning 暴露该跳过状态。

```yaml
datasets:
  trade_cal:     {primary: tushare, fallback: [akshare]}
  stock_basic:   {primary: tushare, fallback: []}         # 退市股依赖 Tushare L/D/P
  namechange:    {primary: tushare, fallback: []}         # 历史 ST 区间依赖 Tushare
  daily:         {primary: tushare, fallback: [akshare], daily_verify: [akshare]}
  adj_factor:    {primary: tushare, fallback: [], forbid_cross_source_mix: true}
  daily_basic:   {primary: tushare, fallback: []}
  stk_limit:     {primary: tushare, fallback: [], missing_policy: derive_in_backtest}
  suspend:       {primary: tushare, fallback: [], missing_policy: infer_missing_bar}
  dividend:      {primary: tushare, fallback: [akshare]}
  index_daily:   {primary: tushare, fallback: [akshare]}
  industry_map:  {primary: tushare, fallback: [akshare]}  # 2000 积分若申万历史无权限则自动切 AKShare 并打标

tushare:
  max_calls_per_min: 180          # 保守限流，遇频控自动指数退避
  retry_times: 3
  batch_mode: by_trade_date       # 强制按交易日批量拉取

quality:
  spot_close_abs_tol_cny: 0.01
  spot_turnover_rel_tol: 0.001
  spot_turnover_abs_tol_cny: 1000.0
  coverage_drop_threshold: 0.05
  adj_ratio_rel_tol: 0.005
```

### 2.4 多源合并铁律（`data/store.py`）

1. **写入幂等**：同 `(instrument_id, trade_date)` 同主源重复同步时，若值完全相等则去重；若主源自身出现修订差异，记录到 `revisions_log` 并保留最新有效值。
2. **备源补缺不覆盖**：主源缺失某日或某只股票时，允许备源（如 `akshare`）写入缺失行，但 `source` 明确记录真实来源并写降级日志；**绝不覆盖主源已有行**。
3. **复权因子禁混**：`adj_factor` 写入前检查同一 `instrument_id` 是否已存在不同 `source` 的历史记录，若冲突直接抛 `DATA_ADJ_SOURCE_MIXED` 拒绝写入。

### 2.5 QMT 内置数据导出与 `qmt_export` 适配器（已取代/取消 - 历史设计记录）

> **已取代/取消（2026-12-29）**：QMT 行情采集已移除。`src/qw/data/sources/qmt_exporter_script.py`、`src/qw/data/sources/qmt_export.py` 与 `tests/data/test_qmt_export.py` 均已删除；`QmtExportConfig`、`qmt_export` 路由与 `QUANT_QMT_EXPORT_DIR` 行情配置均已移除。本节仅保留历史决策背景，**不再作为实施或 Agent 交接指令**。共享 `.fin` 原子契约现位于 `src/qw/core/atomic_package.py`（`FinMarker`、`verify_fin_and_read_bytes`、`atomic_write_bytes` / `write_atomic_with_fin`），契约测试见 `tests/core/test_atomic_package.py`；Phase 4 QMT/PTrade 目标文件实盘设计见 ADR-0005 与 p4。

> 边界约束（历史）：严格遵循 ADR-0005，**不安装、不导入 `xtquant` / miniQMT**，仅使用 QMT 客户端内置 Python 标准库与原生 `ContextInfo` 策略 API；导出数据仅限本人本机自用。

#### 共用 `.fin` 原子标志文件契约（Phase 4 `TargetFilePackage`/快照统一共用；已迁入 `qw.core.atomic_package`）
> 历史说明：Phase 1 `qmt_export` 已移除；下方 `producer="qmt_exporter"` 示例仅为**读端验证旧包**保留，新写入仅允许 `qmt_follower` / `quant_live`，见 [ADR-0003 Amendment](../adr/0003-multi-source-data-and-adjustment-policy.md#amendment-2026-12-29-qmt-market-data-ingestion-removed) 与 [Phase 1.6](p1.6-data-hardening-readiness-and-viz.md) #10。

先写 `.tmp-<name>` → `f.flush(); os.fsync(f.fileno())` → `os.replace()` 改名为目标文件 → 同法原子写出同名 `<target_filename>.fin`（UTF-8 JSON）：
```json
{
  "schema_version": "1.0",
  "file": "qmt_daily_20260706.csv",
  "sha256": "<hex sha256 of target file raw bytes>",
  "bytes": 123456,
  "rows": 5120,
  "exported_at": "2026-07-06T15:05:02+08:00",
  "producer": "qmt_exporter",
  "terminal_version": "unknown"
}
```
（CSV 文件填实际数据行数 `rows`，JSON 目标包/快照文件 `rows` 填 `null`；此示例为历史读端兼容，不是写入模板。）

#### 客户端薄导出脚本运行契约（历史：`src/qw/data/sources/qmt_exporter_script.py`，已删除/取消）
> **已删除/取消**：以下为历史脚本设计记录，不再存在该文件，请勿在交接中要求创建或运行。

- **最低 Python 兼容基线：`>=3.6` 纯标准库**（券商 QMT 内置解释器常为 3.6–3.8：严禁使用 `X | Y`、`list[str]`、`:=`、`match`、`from __future__ import annotations`；`pyproject.toml` 已不再包含该脚本的 `ruff`/`mypy` 豁免，仅保留 Phase 4 follower 脚本豁免）。
- **QMT 策略入口签名**：提供标准 `init(ContextInfo)`（在其中调用 `ContextInfo.run_time(...)` 注册盘前/盘后/可选盘中定时器）与空实现 `handlebar(ContextInfo)`（全部工作在 `run_time` 主线程回调内完成，禁止后台线程操作 `ContextInfo`）。
- **`EXPORT_DIR` 与配置加载优先级**（因为 Windows 券商快捷方式启动的 QMT 往往继承不到 Shell 环境变量）：
  1. 旁路配置文件：优先读脚本同目录 `qmt_bridge_config.json`，次之读 `os.path.expanduser("~/.quant_qmt_bridge.json")`（示例：`{"export_dir": "D:/QuantBridge/qmt", "sectors": ["沪深A股"], "volume_unit": "lot", "enable_intraday_tick": false}`）；
  2. 回退 `os.environ.get("QUANT_QMT_EXPORT_DIR")`；
  3. 兜底脚本顶部常量 `DEFAULT_EXPORT_DIR`（粘贴到 QMT IDE 时可直改）。
- **默认板块范围**：`sectors` 默认 `["沪深A股"]`（与默认排除北交所策略口径一致；若真机需含北交所，在 `qmt_bridge_config.json` 中追加 `"北证A股"` 并核验终端板块名）。
- **三类导出文件 + `qmt_meta.json`**（全部按上述 `.fin` 协议原子落盘）：
  1. **盘前合约与涨跌停（08:55 执行）**：
     - 遍历 `sectors` 调 `ContextInfo.get_stock_list_in_sector` + `ContextInfo.get_instrumentdetail(code)` 导出 `qmt_preopen_<YYYYMMDD>.csv` + `.fin`；
     - 列：`qmt_code, trade_date, pre_close, up_limit, down_limit, instrument_status, is_suspended`。
  2. **盘后当日未复权日线（15:05 执行，支持显式 `start_time`/`end_time`/`count` 历史回补函数）**：
     - 调用 `ContextInfo.get_market_data_ex(['open','high','low','close','volume','amount','preClose'], codes, period='1d', dividend_type='none')`（**必须传 `dividend_type='none'` 强制取未复权原价**），拼合当日 `up_limit/down_limit/is_suspended` 导出 `qmt_daily_<YYYYMMDD>.csv` + `.fin`；
     - 列：`qmt_code, trade_date, open, high, low, close, pre_close, volume, amount, up_limit, down_limit, is_suspended`。
  3. **盘中/模拟盘实时快照（可选定时，默认关闭，开启后交易时段每 60 秒或 09:25 执行）**：
     - 调用 `ContextInfo.get_full_tick(codes)` 导出 `qmt_tick_snapshot.csv` + `.fin`；
     - 列：`qmt_code, ts, last_price, open, high, low, pre_close, volume, amount, bid1, ask1, stock_status`。
  4. **元信息文件 `qmt_meta.json`**：记录 `python_version`（`sys.version`）、`terminal_version`、`sectors_used`、`volume_unit`、`last_heartbeat_at`。

#### 主系统读取适配器（历史：`src/qw/data/sources/qmt_export.py`，已删除/取消）
> **已删除/取消**：适配器类、`QmtMeta` 与相关探针/能力清单均已移除，以下仅作历史记录。

实现 `DataSource` Protocol：
- **`probe()`**：检查 `QUANT_QMT_EXPORT_DIR` 是否存在、`qmt_meta.json` 心跳状态、最新 `qmt_daily_*.fin` 与 `qmt_preopen_*.fin` 是否完整；目录未配置或无文件时返回 `status="unavailable"`（不崩溃，上层平滑回退 AKShare）。
- **原子读取与防篡改**：必须先校验同名 `.fin` 文件存在且 CSV 文件 `sha256` 与 `.fin` 内记录一致，未出现 `.fin` 的半写文件直接忽略，校验失败抛 `DATA_QUALITY_BLOCKER`。
- **代码与单位规范化**：`600000.SH → XSHG:600000`、`000001.SZ → XSHE:000001`、`430047.BJ → XBSE:430047`；按 `volume_unit` 将 `volume` 转为 `volume_shares`（`lot` 则 `×100`、`share` 则 `×1`），并在读取时自检有效成交行的 `amount / volume_shares ∈ [low*0.99, high*1.01]`，一旦发现终端单位配置错误立即报错提醒修改 `volume_unit`！
- **支持的数据集**：`fetch_daily_by_date`、`fetch_stk_limit_by_date`、`fetch_suspend_by_date`、`fetch_market_spot_snapshot`（优先读当日 `qmt_daily_<T>.csv`，盘中读 `qmt_tick_snapshot.csv`）；不支持的接口（如 `fetch_adj_factor_by_date`、`fetch_namechange`、`fetch_stock_basic` 历史退市全集）显式抛出 `QuantError(code="SOURCE_UNSUPPORTED")`。

---

## 3. 三层质检、PIT 股票池、复权与 Qlib 导出规范

### 3.1 三层质检（`data/quality.py`）

> Phase 1.6 补正：下表保留历史层级说明；`sync` / `update` 自动 Layer 1 的候选日、同代次同政策复用与恢复以 [Phase 1.6 §2.3](p1.6-data-hardening-readiness-and-viz.md#23-layer-123落盘与自动联动q1q4q5q6q7) 为准。

| 层级 | 执行时机 | 检查项 | 失败处理 |
|---|---|---|---|
| **Layer 1：单源全市场质检** | 每次 `sync`/`update` 后自动运行 | OHLC、量额及单位、股票数相对前 5 交易日均值跌幅、主键、交易日历及复权因子与除权参考价 | `BLOCK` 阻断就绪/导出；`WARN` 保留证据但不单独阻断 |
| **Layer 2：盘后快照轻对账** | 每日 15:30 后 `qw data check --date <T>` | （QMT 来源已取消）按配置 `daily_verify`（默认 **AKShare 1 次全市场批量快照**）比对 Tushare 当日未复权 `close`（容差 `<= 0.01 CNY`）与 `turnover_cny`（`<= 0.1%` 或 `<= 1,000 CNY`）；源级不可用可回退，`DATA_QUALITY_BLOCKER` 不静默回退 | 差异行超阈值则告警并输出 `diff_report.csv`；盘前实盘风控据此决策 |
| **Layer 3：异常标的按需复核** | 历史回填或触发异常跳变（单日后复权收益 `|r| > 25%` 且非无涨跌幅新股/北交所） | 仅针对异常标的调备源复核原价与相邻日复权比值 `adj[t]/adj[t-1]` | 生成人工复核报告 |

**市场 Layer 1 分层政策（v3）**：

- 除权日 `t` 取最近有效成交日 `s` 的真实收盘 `C_s` 与同日因子 `F_s`，不填造窗口前驱。停牌间隔每个因子相对 `F_s` 的偏差不得超过 0.1%，中间开市日不得缺因子或漏检事件。按规范 `ex_date` 及分红主键聚合当天已实施事件。`R_f=F_t/F_s`、`R_px=C_s/pre_close[t]` 矛盾（相对差超过 0.1%，且不能由分位取整解释）即阻断，即使 `R_f` 恰好接近理论式 `R_std=C_s*(1+bonus)/(C_s-cash)`；参考价已明显调整而因子未调整且相互矛盾时也阻断。标准 0.5% 容差不变；只有当日存在已实施事件、两比值相对差不超过 0.1%、且 `R_f` 不低于 1（数值误差除外）、不超过带容差的理论比值，才允许非标准告警 `non_standard_ex_dividend`。若事件含送转且两比值各自距 1 不超过 0.1%，则以 `no_ex_right_adjustment` 记录；纯现金显著派息若两比值均未调整仍阻断，保留理论参考价按分舍入确实不动的规则。无事件常规日同时要求 `|R_f-1|` 和两比值相对差均不超过 0.1%。
- 均价在 `[0.99*low, 1.01*high]` 内才通常通过。结构缺失/非法、负量额、单零、不合规 OHLC、10/100/1000 倍单位异常阻断；仅结构合法且有明确停牌记录才接受双零。只有 XBSE 的偏离在真实有效涨跌停价内才可给 `block_trade_avg_price_deviation` 告警；`down_limit <= 0`、`up_limit >= 99999.0`、缺失/非法价带和价带外均价均不获豁免。
- `quality_reports` 按问题保留 `severity`、`rule`、原因和数值证据，同日可同时有 `WARN` 和 `BLOCK`。两类告警都不是公司公告或大宗交易的独立证据。

**质检结果落库与 `available_at` 规则（写入 `canonical/quality_log.parquet`）**：
每次运行 Layer 1/2/3 均写入 `QualityLogRecord`：
- `checked_at`：真实系统质检完成时刻（带时区 UTC/Asia/Shanghai）；
- `available_at` 与 `availability_basis`：
  - **当日实盘增量**（`checked_at` 本地日期 `== trade_date`）：`available_at = max(checked_at, trade_date 15:00:00+08:00)`，`availability_basis = "observed"`；
  - **历史批量回填**（`checked_at` 本地日期 `> trade_date`）：`available_at = trade_date 16:30:00+08:00`（保守盘后可用时点），`availability_basis = "estimated"`。
  - 若 `status == "blocked"`，当日行情不得标记为可用，下游标签与盘前风控必须拦截。

### 3.2 历史 PIT 股票池（`data/universe.py`）

对任意决策交易日 `T`，`build_universe(trade_date=T, policy=...)` 输出所有在市标的的明细表（`instrument_id, in_research, in_tradable, exclude_reasons`）：
- **`in_research=True`**：`list_date <= T` 且（`delist_date is None` 或 `delist_date > T`）。确保历史退市股在退市前正常参与研究。
- **`in_tradable=True`**（在 `in_research=True` 基础上排除以下任一项，并记录具体 `exclude_reasons`）：
  1. **当时 ST / `*ST`**：由 `namechange` 中 `start_date <= T < end_date`（`end_date` 为空表示持续至今）且名称含 `ST`/`退` 判定；
  2. **停牌**：`suspend` 当日记录停牌，或 `daily` 当日无成交记录（`volume_shares == 0` 或缺行）；
  3. **次新股**：截至 `T` 日累计上市交易日数 `< min_listed_sessions`（默认可配，如 `250` 或 `60`）；
  4. **流动性不足**：过去 `20` 个有成交交易日的平均成交额 `ADV_20 < min_adv_cny`（如 `20,000,000 CNY`，参数可配）；
  5. **板块过滤**：如策略首期配置排除北交所（`exclude_boards: [bse]`，可配）。

### 3.3 本地 PIT 后复权与标签（`data/adjust.py`）

- **后复权价格**：`tr_price(t) = raw_price(t) * adj_factor(t)`（仅读取 `trade_date <= decision_date` 的记录，确保未来分红不影响历史序列）。
- **开盘到开盘持有期标签**（`holding_sessions = h >= 1`）：
  - `entry_date = calendar.shift(decision_date, +1)`；
  - `exit_date = calendar.shift(decision_date, +1 + h)`；
  - `gross_return = tr_open(exit_date) / tr_open(entry_date) - 1`；
  - `label_available_time` 与 `availability_basis`：从 `canonical/quality_log.parquet` 查询 `exit_date` 对应的 `layer="layer1"` 且 `status in ("pass", "warning")` 记录的 `available_at`（若 `exit_date` 无通过记录或为 `blocked`，则该标签 `status="unavailable"`、`unavailable_reason="exit_date_not_qa_passed"`）；
  - 若持有期内标的退市：取退市整理期最后交易日收盘价（标记 `status="delisted_early"`）；若退出日长期停牌（连续 `>= 20` 日无成交）：按最后可得价估值并标记 `status="stale_suspended"`；无可靠终值标记 `status="unavailable"`（**禁止填 0 或静默删除**）。

### 3.4 Qlib 单向导出（`data/qlib_export.py`）

`qw data export-qlib --output <dir> --start ... --end ...` 导出标准 Qlib 数据结构（兼容 `qlib.init(provider_uri=<dir>)`）：
- **代码前缀与目录大小写映射（严格遵循 Qlib 惯例）**：
  - `XSHG:600000` → `instruments/*.txt` 写**大写** `SH600000`，`features/` 子目录名用**小写** `sh600000/`；
  - `XSHE:000001` → `instruments/*.txt` 写**大写** `SZ000001`，`features/` 子目录名用**小写** `sz000001/`；
  - `XBSE:430047` → `instruments/*.txt` 写**大写** `BJ430047`，`features/` 子目录名用**小写** `bj430047/`。
- `calendars/day.txt`：A 股真实交易日历；
- `instruments/all.txt` 与 `instruments/cn_tradable.txt`：全历史（含退市）与按规则过滤后的股票起止区间（Tab 分隔：`SH600000\t2016-01-04\t2026-12-28`）；
- `features/<symbol_lower>/*.day.bin`（float32 小端，前 4 字节为日历起始索引）：导出 `open, high, low, close`（均乘 `adj_factor` 的后复权价）、`volume`（后复权等效量 `volume_shares / adj_factor` 保证量价乘积等于真实成交额）、`factor`（即 `adj_factor`，使 Qlib `price / factor` 精确还原未复权原价）、`vwap`（`turnover_cny / volume_shares * adj_factor`）、`turn`（换手率小数）、`circ_mv`（流通市值元）；
- 同时写一份 `export_manifest.json`（记录导出时间、快照日期范围、标的数量、字段口径说明）。

---

## 4. 离线 Fixture 与核心测试用例（`tests/data/`）

| 测试文件 | 必测场景与断言 |
|---|---|
| `test_sources_and_mapping.py` | Tushare 单位换算（手→股 `×100`、千元→元 `×1000`、万元→元 `×10000`、换手率 `%→小数`）；AKShare 字段与前缀映射；分页重叠去重；2,000 积分某接口报无权限时 `probe` 准确标为 `denied` 不崩溃 |
| ~~`test_qmt_export.py`~~（已删除/取消） | 原 QMT 行情导出脚本/适配器测试已删除；共享 `.fin` 契约测试迁移至 `tests/core/test_atomic_package.py`：Schema、缺 `.fin` 忽略半写文件、非法 JSON/Schema、文件不匹配、目标缺失、字节数不匹配、sha256 篡改与原子临时文件清理；同步/质检的多源契约改由 fake providers 覆盖 |
| `test_store_and_merge.py` | 重复同步幂等；主源缺行由备源补齐且 `source='akshare'`；主源已有行不被备源覆盖；同一标的混写不同 `source` 的 `adj_factor` 必抛 `DATA_ADJ_SOURCE_MIXED` |
| `test_quality.py` | 故意把 Tushare `vol` 少乘 100 → Layer 1 均价检查立即拦截；故意少写一半股票 → 覆盖骤降拦截；AKShare 快照与 Tushare 收盘价差 `0.02 CNY` → Layer 2 告警；复权比值 `adj[t]/adj[t-1]` 在不同基期（乘以常数 10）下仍判为一致 |
| `test_universe_pit.py` | 某股 2024-06 退市，在 2024-01 仍 `in_research=True`；某股 2023-05~2024-04 曾改名 `*ST 某股`，仅该区间被标 ST 剔除、前后均正常入选；停牌日（无论 `suspend` 有记录还是 `daily` 缺行）均不可选 |
| `test_adjust_and_labels.py` | 除权派现 0.50、旧仓隔夜与新仓日内收益手算核对；修改 `T` 日后的价格和分红不影响 `T` 日 PIT 后复权值；持有期内退市股得到确定终值而非被删或填 0 |
| `test_qlib_export.py` | 对 5 只合成股票导出 Qlib 目录，用纯 NumPy 读回 `.day.bin` 验证起始日历索引、`close / factor == raw_close`（误差 `< 1e-5`）、以及 `instruments/all.txt` 包含已退市股票 |

---

## 5. 任务卡拆分（Phase 1）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T1.1** | 初始化 `pyproject.toml`（含 `[project.scripts] qw = "qw.__main__:main"`、`psutil` 与 `ruff`/`mypy` 严格度基线）、`uv.lock`、`.gitignore`、`config/sources.yaml`、`config/capabilities.yaml` 默认模板、`src/qw/core/`（§2.0 全部冻结模型/`derive_board`/`TradingCalendar`/冻结错误码/`psutil` `RunMeta`）、**`src/qw/data/sources/base.py`（冻结 `DataSource` Protocol，消除并行源码依赖）** 与 CLI 骨架（**须先串行合入 `main`**） | 无 | 否 |
| **T1.2** | 基于已冻结的 `DataSource` Protocol 实现 `sources/tushare.py`（按 `trade_date` 批量、限流退避、单位换算、过滤 B 股与 `board` 推导、分红 2,000 行分页+仅取 `div_proc=='实施'` 税前 `cash_div_tax` 与 `stk_div`）、`sources/akshare.py`（快照+行业/指数+分红 `÷10` 换算+复核）与 `sources/probe.py` + 离线测试 | T1.1 | 与 T1.3 / T1.4 并行 |
| ~~**T1.7**~~ | **已取消/取代**：原 QMT 内置数据导出模块（`sources/qmt_exporter_script.py`、`sources/qmt_export.py`、`test_qmt_export.py`）已随 QMT 行情采集移除而删除；共享 `.fin` 原子契约改由 `qw.core.atomic_package` 提供并由 `tests/core/test_atomic_package.py` 覆盖。Phase 4 QMT 目标文件跟随不在本任务范围。 | — | 已取消 |
| **T1.3** | 基于已冻结的 `DataSource` Protocol 实现 `data/store.py`（Parquet 分区存储、DuckDB 视图、断点表、`quality_log.parquet` 与 `revisions_log.parquet` 读写、禁混复权因子校验）与 `data/sync.py`（回填与每日增量）+ 测试 | T1.1 | 与 T1.2 / T1.4 并行 |
| **T1.4** | 实现 `data/quality.py`（Layer 1 硬质检 + Layer 2 盘后快照轻对账〔按配置 `daily_verify`，默认 `akshare`；原 `qmt_export` 优先已取消〕+ Layer 3 异常复核，并将 `checked_at`/`available_at`/`availability_basis` 写入 `quality_log.parquet`）+ 测试 | T1.2, T1.3 | 与 T1.5 并行 |
| **T1.5** | 实现 `data/universe.py`（退市/ST/停牌/次新/ADV/行业）与 `data/adjust.py`（本地 PIT 后复权与持有期标签，从 `quality_log.parquet` 读取 `available_at` 作为 `label_available_time`）+ 测试 | T1.3, T1.4 | 串行于 T1.4 之后 |
| **T1.6** | 实现 `data/qlib_export.py`（大写 `instruments` / 小写 `features/` 目录）与 `qw data` 完整 CLI（Tushare/AKShare 探针与校验接入；原 `qmt_export` 探针/校验接入已取消）；补充小样本端到端测试；用真实 2,000 积分 token 执行在线验收（原 QMT 导出目录验收已取消） | T1.4, T1.5 | 否 |
