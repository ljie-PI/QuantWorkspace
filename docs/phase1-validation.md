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

首次设置：`cp .env.example .env`（已有 `.env` 就不要覆盖），到 [Tushare Pro 官网](https://tushare.pro/) 的个人主页复制 token，在 `.env` 中替换 `TUSHARE_TOKEN=your_tushare_token_here` 的等号右侧。**绝不提交 `.env`**，也不要把 token 放进命令参数或日志。

```bash
uv sync --locked --extra sources
read -r -p '历史市场回补起始日 (YYYY-MM-DD，建议最近数日): ' MARKET_START
uv run --offline --no-project --no-env-file python scripts/validate_phase1.py online \
  --start "$MARKET_START" --instruments XSHG:600000
```

非空进程环境 `TUSHARE_TOKEN` 优先于 `.env`；要改用文件可先运行 `unset TUSHARE_TOKEN`。脚本的 `online` 模式只读仓库根 `.env` 的 `TUSHARE_TOKEN`，支持单行值、单双引号、空行、注释和 `export`，不执行或展开文件内容，不加载其他键，也不修改当前 shell。直接运行 `uv run --no-env-file --extra sources qw data …` 时，默认 Tushare 适配器只在真正需要凭据时回退读取**当前目录**的 `.env`，不会向上找。空值、模板占位符和无效写法不会用于认证；直接 `qw data probe` 仍会写能力清单，Tushare 拒绝的原因见其探针记录。

`--no-env-file` 禁止 **uv** 批量加载 dotenv（包括 `UV_ENV_FILE` 指定的文件）；不禁用脚本或 Tushare 在真源路径中对单个变量的读取。外层 `--offline --no-project` 只运行标准库入口；**不限制真源子命令的网络**。真源总是使用新建临时目录或 `--output-dir /path/to/new-validation-dir`（父目录须已存在、目标不能存在）。脚本覆盖子进程的 `QUANT_DATA_DIR`、`QUANT_RUNS_DIR`，并显式传存储、运行日志和导出路径；不要把新目录放进正式数据树。dry-run 和离线模式不读 `.env`；dry-run 也不创建目录或启动 `uv` / `qw` 子进程。

Tushare 认证只走其[官方 HTTPS JSON API](https://tushare.pro/document/1?doc_id=130) `POST https://api.tushare.pro/`，不使用锁定 SDK 的明文默认地址。客户端校验证书与主机名，拒绝所有 HTTP 重定向，也不使用环境代理。质检和能力记录只保留安全的异常分类及服务端错误码，不回显服务端的原始错误文本。若证书或 HTTPS 连接失败，不要改用明文或禁用校验。

AKShare `sources` 依赖要求 `>=1.20.98,<1.21`。新浪交易日历（`calendar_trade_date_hist_sina`）只在返回的首末开市日之间展开自然日，区间外不视为闭市。个股历史核验使用东财 `stock_zh_a_hist_em` 的不复权日 K，成交量由手转股、成交额仍为元，不填造昨收。指数先取新浪 `index_zh_daily_sina` 并在本地裁切；仅明确的传输或端点故障允许已映射的 `XSHG:000300` 尝试一次东财 `index_zh_daily_em`。新 K 线请求每端点最多一次 GET，传输总时限 10 秒，不跟随重定向；东财明确限流或主动断连后，同一适配器不再发东财个股或指数 K 线请求。空表、缺段或坏数据不会触发指数降级。指数探针只试新浪；个股和指数样本为空不会标为 `verified`。Layer 2 盘后快照与 Tushare → AKShare 主备不变。

流程是 `probe → 历史 sync → 当日 update → financial_pit sync → market check(all) → financial_pit check(1) → export-qlib`。市场 sync/update 均带 `--index-ids XSHG:000300`；财报 Layer 1 用与统一导出相同的目标截止日。产物保留：`capabilities.yaml`、`data_store/canonical`（含 `quality_log.parquet`）、`data_store/quality_reports`（触发时）、`runs/*/run_meta.json`、`qlib_data`（成功导出时）。真源第一处失败即停止：`0` 为正常或告警，`2` 为质量阻断或对账差异，`1` 为执行/参数错误。`0` **不等于**对账通过：打开探针核实 `verified/denied/unavailable`，确认 Layer 2 正常取到 AKShare，并抽查 `adj_factor`/财报没有跨源混写。不要用 `--skip-quality` 或 `--allow-unverified` 绕过门禁。

市场 Layer 1 使用 [`market-layer1-v3` 分层政策](plans/p1-data-and-qlib-bridge.md#31-三层质检dataqualitypy)，旧市场指纹必须重检（不影响财报指纹）。查看 `quality_reports/layer1_anomalies_YYYYMMDD.csv` 的逐行 `severity`、`rule` 和 `reason`；同日出现两类严重度仍以 `BLOCK` 阻断。已实施送转但因子与昨收共同显示未调整时，符合容差和稀释区间的行显示为 `non_standard_ex_dividend`（`reason=no_ex_right_adjustment`）。该规则和 `block_trade_avg_price_deviation` 都是自动告警，不证明实际公告或大宗成交。离线重检请先复制已有验证数据到新的隔离目录，再用 `qw data check --layer 1 --date YYYY-MM-DD --data-dir /path/to/copy/data_store --runs-dir /path/to/copy/runs`，不要改写原快照或误跑 Layer 2。

财报 `--financial-start`/`--financial-end` 是**报告期**而非公告期，默认目标年前第 3 年的 1 月 1 日至目标日；`--instruments` 可传多个标的，默认 `XSHG:600000`。仓库 `config/sources.yaml` 使用 `tushare.financial_batch_mode: auto`：以 `income_vip(limit=1)` 探权限，拒绝或不支持才退回 2,000 积分逐股；默认市场 update 在逐股模式下跳过财报，所以另跑显式财报 sync。需要固定逐股或另验 VIP 时，用 `--sources-config /path/to/sources.yaml` 指向仓库配置的副本，把该字段设为 `by_symbol` 或 `vip`。VIP 需要相应端点权限（计划以 5,000 积分为典型），不按 `--instruments` 限流，周期 sync 还会按实现从起始年再前推两个会计年；请预估真实请求量。脚本不证明完整 VIP 出口闸：另按 [Phase 1.5 §6](plans/p1.5-qlib-daily-gaps-and-financial-pit.md#6-既有规范库安全修复与回填maintainer-runbook) 做漏抓回补，并按 [Phase 1.6](plans/p1.6-data-hardening-readiness-and-viz.md#exit-gates) 验周末重叠、自然日财报 QA、水位和首屏调用矩阵。

### 限定范围：`T600018.SH` 原行隔离与 600018 现代身份

仅在现代限定模式下，Tushare [`namechange`](https://tushare.pro/document/2?doc_id=100) 的精确原码 `X19363.SH`（万联证券，未在 A 股上市）留证隔离，不产生规范曾用名或股票池身份。审计记录实际 `ann_date`、生效/结束日期和原始分页偏移，不以生效日代替公告日，缺失公告日期或归档失败均阻断。分页用过滤前的原始页判定末页，不能因一条隔离行退早。其它未知码仍以 `CFG_INVALID` 停止整批，CLI 给出总数、有限样例及 `stock_identity_audit/rejections/` 的证据路径；侧车只留有界分组和安全原码，不保存完整响应。

Tushare `stk_limit` 与 `dividend` 在规范化前排除已确认的 `900xxx.SH`、`200xxx.SZ` 和精确 `201872.SZ`（招港 B），不扩大到其它 `20x` 或错误交易所。现代范围的审计将这些股票范围排除与 `X19363.SH`、旧身份隔离分别记录；默认运行保留未知码严格校验。独立指数端点不使用股票排除规则。

只有获批的运行才加 `--audit-t600018`，并指定**全新**验证目录。历史市场范围必须覆盖目标日前最近 10 个开市日（实际 Tushare 日历不足即阻断）及目标日盘后；财报计划范围固定为 `XSHG:600000` 的 `2023-01-01` 至目标日。例如 2026-12-30 开市日盘后：

```bash
env -u TUSHARE_TOKEN -u UV_ENV_FILE uv run --offline --no-project --no-env-file \
  python scripts/validate_phase1.py online --audit-t600018 \
  --start 2026-12-16 --date 2026-12-30 --instruments XSHG:600000 \
  --output-dir /tmp/qw-phase1-20261230-identity-new
```

应用先在新的 `data_store` 创建 `phase1-stock-identity-scope.json`。仅隔离 Tushare `stock_basic` **请求和响应都为 D、精确 `ts_code=T600018.SH`** 的供应商原行；`stock_identity_audit/*.json` 保留请求/响应状态、返回的身份与日期字段、调用批次及累计统计，写入失败即阻断。`passed` 仅指局部解析通过，**不是入库**；未处理行可从 `fetched` 和各类结果的差额识别。相同原行重复抓取仍留证，冲突阻断，不采用首行优先。`T00018.SH`、其他 T 代码、L/P 上的 T、坏板块和未知标的仍拒绝，默认运行不做此隔离。

旧“上港集箱”最后交易日是 2006-09-25（[换股实施公告](https://static.cninfo.com.cn/finalpage/2006-09-22/18374067.PDF)、[交割公告](https://static.cninfo.com.cn/finalpage/2006-10-18/18466637.PDF)），现行“上港集团”新证券于 2006-10-26 上市（[上市公告](https://paper.cnstock.com/html/2006-10/24/content_49198892.htm)）。未以推测的摘牌日期作为机器边界；不剥 `T`，不视为更名，也不能据此把历史裸码归给现行标的。`2023-01-01` 只是财报样本起点。

不加 `--warmup-start` 时仍是只审计、不能出包的模式。获批现代运行加 `--warmup-start 2026-09-11`（对应上例 12 月窗口），使用**全新**目录：实际从该日补行情/因子等全市场数据，取得首个验收日所需的上市日历、前 5 个开市日、ADV 与有效价格前驱；财报实际从 2022-01-01 为 `XSHG:600000` 补报告期前驱，验收仍自 2023-01-01 起、至目标日，只走普通逐股（`income_vip` 实测 40203）。不要把预热并入验收起点，也不要用只有 11 日的日历判断上市会话。

现代运行要求 `600018.SH` 正常 L 行匹配上港集团与 **2006-10-26** 上市。该起点为本次政策的包含下界，不是对旧历史的身份声明。按交易日、有效区间、除权/报告期排除旧记录；只在已确认的现股行业 `in_date=20000719` 且整个区间跨起点时夹紧并留原行；`T00018.SH` 只在确证的行业/分红端点隔离，不映射，仍拒绝未批准别名、身份冲突或必需的旧前驱。旧 QA 的 policy fingerprint 不能用于新 scope，仍按当前政策运行 Layer 1/2/3。限定信息在 `phase1-stock-identity-scope.json`、`stock_identity_audit/` 与成功时的 Manifest v1.1 附加字段 `identity_scope`；没有 Manifest 就没有通过。

限定运行的东财 push2 遇 429 或连接主动断开即保存 `eastmoney-push2-stop.json`；同一目录下后续同类调用不再请求。禁用 `--allow-unverified`、`--skip-financial`、`--skip-quality` 或删除作用域文件；源不可用告警不等于快照对账通过。

## 只读可视化

用真源结果打印的 `QUANT_DATA_DIR`，或显式传路径（优先于环境变量）：

```bash
export QUANT_DATA_DIR=/path/to/validation-dir/data_store
uv run --offline --no-project --no-env-file python scripts/validate_phase1.py viz \
  --data-dir "$QUANT_DATA_DIR" --port 2718
uv run --no-env-file --extra viz qw viz data --data-dir "$QUANT_DATA_DIR" --port 2718
uv run --no-env-file --extra viz marimo run src/qw/viz/data_app.py --host 127.0.0.1 --port 2718 \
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
