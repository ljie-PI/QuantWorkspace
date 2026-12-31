# QuantWorkspace

面向**个人 A 股日频实盘**的轻量量化数据、真实回测与交易执行配套系统，用于**补足 Qlib 在个人实盘链路上的关键短板**，而非重造一整套研究框架。

## 当前状态

**Phase 1 已完成**：Tushare + AKShare 多源数据底座、时点一致（PIT）的股票池与复权、三层质检、财报 PIT、零 `pyqlib` 依赖的 Qlib 导出，以及轻量只读可视化。**Phase 2–4 是后续规划**，分别覆盖研究验证与组合构建、原生回测与事件账本、模拟盘与单券商实盘。

QuantWorkspace 的规范数据是唯一真相源；Qlib 在独立环境中读取导出快照，用于因子研究与模型训练。

```text
Tushare + AKShare → 规范 Parquet / DuckDB
                      ├─ qw data export-qlib → 独立 Qlib 研究环境
                      └─ qw viz data         → 本地只读数据浏览器
```

使用入口：[安装](#安装) · [Phase 1 日常流程](#phase-1-日常流程) · [隔离验证](#phase-1-隔离验证)

## 安装

需要 **Python 3.12 或更高版本**和 [uv](https://docs.astral.sh/uv/getting-started/installation/)。以下命令均从仓库根目录运行。

```bash
# 核心：本地数据处理、质检和导出均不依赖 pyqlib
uv sync --locked
# 在线采集 + 只读可视化 + 开发检查
uv sync --locked --extra sources --extra viz --extra dev
```

按需选择 `--extra sources`（Tushare、AKShare）、`--extra viz`（Marimo、Plotly）和 `--extra dev`（pytest、Ruff、mypy）。

## 凭据与数据目录

从运行 `qw` 的目录将 [`.env.example`](.env.example) 复制为 `.env`，只填写 `TUSHARE_TOKEN`；也可设置同名进程环境变量，非空环境变量优先。不要提交实际凭据。只有请求 Tushare 数据时才会读取凭据；请求通过 TLS 1.2+ 直连 `https://api.tushare.pro/`，不使用环境代理。

财报默认按实际接口权限自动适配，不读取积分数：`income_vip` 探测成功时（通常为 5,000 积分 VIP），历史按报告期批量拉取，默认日更按公告日批量拉取；接口无权限或不支持时（通常为 2,000 积分），改为按股票拉取，默认日更跳过财报，需显式指定 `--datasets financial_pit`。行业数据没有 Tushare 申万权限时走配置的 AKShare 回退并标记来源。

数据目录优先级为 `--data-dir` > `QUANT_DATA_DIR` > `./data_store`。`probe` 不读写数据仓，默认将能力报告写到 `config/capabilities.yaml`。

```text
data_store/
├── raw/          # 按来源归档的 Parquet
├── canonical/    # 合并后的规范 Parquet（含质检记录）
└── qw.duckdb     # 规范表视图与同步断点
runs/             # 命令运行记录和质检产物
qlib_data/        # 本文示例的 Qlib 导出目录，由 --output 指定
```

`qw data` 的运行记录目录可用 `--runs-dir` 或 `QUANT_RUNS_DIR` 覆盖。若改了数据目录，同步、质检、导出和可视化应指向同一个数据仓。

## Phase 1 日常流程

### 1. 探测数据源

```bash
uv run --no-env-file --extra sources qw data probe
```

查看 `config/capabilities.yaml` 中各来源、各数据集的能力和财报模式。需要另存报告时用 `--output`。

### 2. 回填历史数据并按日更新

下面用沪深 300（`XSHG:000300`）作基准，浦发银行（`XSHG:600000`）作逐股财报示例。按需调整历史范围；日更日期应为已收盘的交易日。

```bash
# 首次回填：交易日历、股票元数据、日行情、复权因子、基准等
uv run --no-env-file --extra sources qw data sync \
  --start 2026-09-01 --end 2026-12-29 --index-ids XSHG:000300

# 财报历史需单独指定；这段日期是报告期范围
uv run --no-env-file --extra sources qw data sync \
  --start 2024-12-31 --end 2026-12-30 --datasets financial_pit --instruments XSHG:600000

# 收盘后更新行情和基准；VIP 模式下默认也更新财报
uv run --no-env-file --extra sources qw data update \
  --date 2026-12-30 --index-ids XSHG:000300

# 逐股模式下按需更新财报
uv run --no-env-file --extra sources qw data update \
  --date 2026-12-30 --datasets financial_pit --instruments XSHG:600000
```

`--instruments` 仅用于财报逐股模式；不传时使用规范 `stock_basic` 中的标的（含退市股）。`--datasets` 可只同步指定数据集；显式选 `index_daily` 时必须同时给出 `--index-ids`。历史同步默认续跑已中断的任务，用 `--no-resume` 重拉已完成断点；日更可加 `--refresh-metadata` 刷新交易日历、股票基础信息、名称变更和行业映射。

### 3. 质检

同步和更新默认运行相关的 Layer 1 检查。可手动重检，或在当日收盘后运行完整行情质检：

```bash
uv run --no-env-file --extra sources qw data check \
  --date 2026-12-30 --scope market --layer all --sources-config config/sources.yaml
uv run --no-env-file qw data check --date 2026-12-30 --scope financial_pit --layer 1
```

`--scope` 可选 `market`（默认）、`financial_pit` 或 `all`；`--layer` 可选 `all`（默认）、`1`、`2`、`3`，财报只运行 Layer 1。Layer 1 检查规范数据的完整性和一致性；Layer 2 用当日全市场收盘快照（默认 AKShare）核对收盘价和成交额；Layer 3 对异常波动按需查验备用源。

Layer 2 快照不可用、日期不匹配或覆盖不足时会告警，不等于对账通过；历史回填可用 `--layer 1` 重检，不要把实时快照当作历史快照。遇到质检阻断或对账差异（退出码 `2`），应先排查再导出。

### 4. 导出并在独立 Qlib 环境读回

```bash
uv run --no-env-file qw data export-qlib \
  --start 2026-12-01 --end 2026-12-30 --output ./qlib_data \
  --sources-config config/sources.yaml --ann-date-shift-sessions 1
```

默认同时导出日频与可用的财报 PIT 数据，并要求相应的 Layer 1 质量证据；缺失或过期时按 CLI 提示重检。日频选股需要历史预热数据，建议像示例一样让回填早于导出起点。`--ann-date-shift-sessions` 默认 `1`，通常在公告后的下一开市交易日生效。只需日频时可加 `--skip-financial`，会清除目标快照中旧的 `financial/`。

产物包括 `calendars/day.txt`、`instruments/{all,cn_tradable,benchmarks}.txt`、`features/` 下的日频 `.day.bin`，以及有可导出财报时 `financial/` 下的 `.data` / `.index`。在 `export_manifest.json` 中确认 `financial_exported` 为 `true` 后，可用独立的 Python 3.12 环境读取浦发银行的日频和财报：

```bash
uv run --no-project --no-env-file --isolated --python 3.12 --with pyqlib python -c '
from pathlib import Path
import qlib
from qlib.data import D

qlib.init(provider_uri=str(Path("qlib_data").resolve()), region="cn",
          expression_cache=None, dataset_cache=None)
print(D.features(["SH600000"], ["$close / $factor", "P($$roe_wa_q)"]).tail())
print(D.features(["SH000300"], ["$close", "$change"]).tail())
'
```

### 5. 浏览本地数据

```bash
uv run --no-env-file --extra viz qw viz data --data-dir ./data_store --port 2718
```

应用只监听本机 `127.0.0.1`，只读规范 Parquet，不拉取数据、不写回数据仓。加 `--headless` 可禁止自动打开浏览器。四个视图：

| 视图 | 查看内容 |
|---|---|
| 个股概览 | 日行情、复权走势与个股状态 |
| 财报 PIT | 截至指定日期可见的财报、公告和修订 |
| 行业截面 | 指定日期的行业归属、行业汇总与个股下钻 |
| 数据健康巡检 | 覆盖和停牌、基准指数、质检热图与修订日志 |

## Phase 1 隔离验证

使用 [`scripts/validate_phase1.py`](scripts/validate_phase1.py) 串联检查。`offline` 不读 `.env` 或 Token，首次运行前需安装或缓存 `dev`、`viz` 依赖。`online --dry-run` 只打印计划、不读凭据或创建目录；实际 `online` 需要 Tushare 凭据，日期须为已收盘的开市日（当日需等到北京时间 15:30 后）。

```bash
uv run --no-project --no-env-file python scripts/validate_phase1.py offline
uv run --no-project --no-env-file python scripts/validate_phase1.py online \
  --dry-run --date 2026-12-30 --output-dir ./phase1-validation
uv run --no-project --no-env-file python scripts/validate_phase1.py online \
  --date 2026-12-30 --output-dir ./phase1-validation
uv run --no-project --no-env-file python scripts/validate_phase1.py viz \
  --data-dir ./phase1-validation/data_store --port 2718
```

在线验证默认把数据、运行记录、导出和能力报告留在独立的临时目录，不写正式目录。`--output-dir` 必须是不重叠的空目录或尚不存在的路径；不传时可用结果中打印的路径打开 `viz`。即使 Layer 2 降级，脚本仍会验证严格的 Qlib 导出，并分别报告快照对账是否通过。独立 Qlib 的读回命令也会随结果打印。

## 开发与离线自检

安装上面的开发依赖后运行：

```bash
uv run pytest -q -m 'not online'
uv run ruff check src tests
uv run mypy src
uv lock --offline --check
```

## 文档导航

- 领域上下文与核心不变量：[`CONTEXT.md`](CONTEXT.md)
- 领域词汇：[`GLOSSARY.md`](GLOSSARY.md)
- 系统架构设计（v3.0 个人实盘精简版）：[`docs/quant-workspace.md`](docs/quant-workspace.md)
- 架构决策记录（ADR）：[`docs/adr.md`](docs/adr.md)
- [后续实施方案总览](docs/plans/README.md)：[Phase 2 研究验证与组合构建](docs/plans/p2-research-validation-and-portfolio.md) · [Phase 3 原生回测与事件账本](docs/plans/p3-native-backtest-and-ledger.md) · [Phase 4 模拟盘与单券商实盘](docs/plans/p4-paper-and-live-execution.md)
