# Phase 1 验证手册

在仓库根执行，需安装 `uv`；项目要求 Python 3.12+。脚本本身只用标准库。命令示例使用 Bash（也可用 Git Bash）。

## 离线：lint、类型、回归测试和可选基准

```bash
uv sync --locked --extra dev --extra viz
uv run --offline --no-project --no-env-file python scripts/validate_phase1.py --help
uv run --offline --no-project --no-env-file python scripts/validate_phase1.py offline
uv run --offline --no-project --no-env-file python scripts/validate_phase1.py offline --benchmark
```

预装锁定依赖后，离线模式不加载 `.env`、不给子进程传递 `TUSHARE_TOKEN`，并排除 `online` 测试。依次跑 `ruff check src tests`、`mypy src`、`pytest -m 'not online'`、readiness 六条 E2E、带 `viz` 的 `pytest tests/viz -rs`、显式 spawn/stress 测试。失败会标出原命令和退出码，并继续收集其余检查结果。`--benchmark` 调用 `tests/viz/bench_phase16.py` 的真实入口；报告包含三组各 20 次原始计时、p95、环境和 fixture，三组须各 `<1s`。它不代替 Windows wheel、双进程及人工 UI 验收。

## 真源：Tushare 2,000 积分 + AKShare

先用无 token 的 dry-run 核对区间、路由配置和全部命令（示例日期仅用于预览）。

```bash
uv run --offline --no-project --no-env-file python scripts/validate_phase1.py online \
  --start 2026-03-19 --date 2026-03-23 \
  --financial-start 2023-01-01 --financial-end 2025-12-31 \
  --instruments XSHG:600000 --dry-run
```

真源在**当天确认开市且北京时间 15:30 后**运行，等两家数据实际到齐。AKShare Layer 2 使用当前快照，部分行没有上游日期时会填当天；不能拿它来验历史或闭市日。实跑不带 `--date` 就取上海当天；`--start` 选最近数个已开市日作为历史窗口起点。脚本将历史终点设为目标前一自然日，由 `qw` 依日历只拉开市日：例如周一验证时自动覆盖周末日历且不漏掉上一个开市日。节假日即使是工作日也不要实跑。

```bash
uv sync --locked --extra sources
read -r -s -p 'Tushare Pro token: ' TUSHARE_TOKEN; printf '\n'
export TUSHARE_TOKEN

# 将 MARKET_START 设置为实际历史窗口的首个开市日，例如 MARKET_START=2026-03-19。
uv run --offline --no-project --no-env-file python scripts/validate_phase1.py online \
  --start "$MARKET_START" --instruments XSHG:600000
unset TUSHARE_TOKEN
```

凭据变量是 **`TUSHARE_TOKEN`**，不要放进命令参数、日志或 Git；脚本不读取/执行 `.env`（仓库按 `.env*` 忽略它）。外层 `--offline --no-project` 只运行标准库入口；**不限制真源子命令的网络**。真源总是使用新建临时目录或 `--output-dir /path/to/new-validation-dir`（父目录须已存在、目标不能存在）。脚本覆盖子进程的 `QUANT_DATA_DIR`、`QUANT_RUNS_DIR`，并显式传存储、运行日志和导出路径；不要把新目录放进正式数据树。dry-run 不解析凭据、不创建目录、不启动 `uv` 或 `qw` 子进程。

流程是 `probe → 历史 sync → 当日 update → financial_pit sync → market check(all) → financial_pit check(1) → export-qlib`。市场 sync/update 均带 `--index-ids XSHG:000300`；财报 Layer 1 用与统一导出相同的目标截止日。产物保留：`capabilities.yaml`、`data_store/canonical`（含 `quality_log.parquet`）、`data_store/quality_reports`（触发时）、`runs/*/run_meta.json`、`qlib_data`（成功导出时）。真源第一处失败即停止：`0` 为正常或告警，`2` 为质量阻断或对账差异，`1` 为执行/参数错误。`0` **不等于**对账通过：打开探针核实 `verified/denied/unavailable`，确认 Layer 2 正常取到 AKShare，并抽查 `adj_factor`/财报没有跨源混写。不要用 `--skip-quality` 或 `--allow-unverified` 绕过门禁。

财报 `--financial-start`/`--financial-end` 是**报告期**而非公告期，默认目标年前第 3 年的 1 月 1 日至目标日；`--instruments` 可传多个标的，默认 `XSHG:600000`。仓库 `config/sources.yaml` 使用 `tushare.financial_batch_mode: auto`：以 `income_vip(limit=1)` 探权限，拒绝或不支持才退回 2,000 积分逐股；默认市场 update 在逐股模式下跳过财报，所以另跑显式财报 sync。需要固定逐股或另验 VIP 时，用 `--sources-config /path/to/sources.yaml` 指向仓库配置的副本，把该字段设为 `by_symbol` 或 `vip`。VIP 需要相应端点权限（计划以 5,000 积分为典型），不按 `--instruments` 限流，周期 sync 还会按实现从起始年再前推两个会计年；请预估真实请求量。脚本不证明完整 VIP 出口闸：另按 [Phase 1.5 §6](plans/p1.5-qlib-daily-gaps-and-financial-pit.md#6-既有规范库安全修复与回填maintainer-runbook) 做漏抓回补，并按 [Phase 1.6](plans/p1.6-data-hardening-readiness-and-viz.md#exit-gates) 验周末重叠、自然日财报 QA、水位和首屏调用矩阵。

## 只读可视化

用真源结果打印的 `QUANT_DATA_DIR`，或显式传路径（优先于环境变量）：

```bash
export QUANT_DATA_DIR=/path/to/validation-dir/data_store
uv run --offline --no-project --no-env-file python scripts/validate_phase1.py viz \
  --data-dir "$QUANT_DATA_DIR" --port 2718
uv run --extra viz qw viz data --data-dir "$QUANT_DATA_DIR" --port 2718
uv run --extra viz marimo run src/qw/viz/data_app.py --host 127.0.0.1 --port 2718 \
  -- --data-dir "$QUANT_DATA_DIR"
```

三条启动命令任选其一；访问 **http://127.0.0.1:2718**，`Ctrl+C` 停止。`qw viz data` 和脚本支持 `--headless`。只读视图读取规范 Parquet，不打开生产 DuckDB 或创建运行日志。若做规格要求的源码编辑器验收，可把直接命令的 `marimo run` 改为 `marimo edit`。

| 视图 | 核查重点 |
| --- | --- |
| 个股透视 | 用 `XSHG:600000`（或本次标的）切换原价/复权，核对量额、停牌与缺 bar 区别、涨跌停及实际开市日横轴；默认最多 120 个已覆盖开市日。 |
| 财报 PIT | 用本次采集的标的切换截止日；对照公告日、下一开市日生效、YTD/单季/TTM、重述版本和默认截止是否被实际行情日期限制。 |
| 行业截面 | 核对行业归属及降级/未分类标签、聚合覆盖和钻取分页、盘中涨跌停触及与停牌排除、最新已生效 ROE 不被旧期重述覆盖。 |
| 数据健康巡检 | 对照日度和基准覆盖、质检三层状态/告警、修订前后值及排序；缺表或缺证据应显示相应空态，不当作已通过。 |

## 独立 pyqlib 读回

不要给 QuantWorkspace 安装 `pyqlib`。用真源输出的独立命令，或在 Bash 设置实际 `QLIB_DIR` 后执行：

```bash
QLIB_DIR=/path/to/validation-dir/qlib_data
uv run --no-project --no-env-file --python 3.12 --with pyqlib python -i -c \
  "import sys, qlib; from qlib.data import D; qlib.init(provider_uri=sys.argv[1], region='cn')" \
  "$QLIB_DIR"
```

在该 Python 会话中，按需替换股票为本次采集的 Qlib 代码：

```python
import json
from pathlib import Path

root = Path(sys.argv[1])
manifest = json.loads((root / "export_manifest.json").read_text(encoding="utf-8"))
days = (root / "calendars/day.txt").read_text(encoding="utf-8").splitlines()
assert manifest["schema_version"] == "1.1"
assert days[-1] == manifest["end_date"] and len(days) == manifest["calendar_days"]
assert "SH000300" in manifest["benchmarks"] and manifest["financial_exported"]
print(D.features(["SH600000"], ["$close / $factor", "$change",
                               "$up_limit / $factor", "$down_limit / $factor"],
                 start_time=days[0], end_time=days[-1]))
print(D.features(["SH000300"], ["$close", "$factor", "$change"],
                 start_time=days[0], end_time=days[-1]))
print(D.features(["SH600000"], ["P($$net_profit_attr_ytd_q)", "P($$net_profit_attr_sq_q)",
                               "P($$net_profit_attr_ttm_q)", "P($$roe_wa_q)"],
                 start_time=days[0], end_time=days[-1]))
```

与规范表逐日核对原价、日收益（含除权）、原始涨跌停、指数收益和 PIT 值；特意选覆盖公告日前、公告日、生效日及重述生效日的历史窗口比较，短窗口只能做读回冒烟。完整闸还需在同一隔离数据上单独验证闭市 `--end`、`--ann-date-shift-sessions 0` 不纳入闭市公告，检查实际 `manifest.end_date` 和最后开市日相符；不要把本脚本默认 shift=1 的结果当作该边界证据。
