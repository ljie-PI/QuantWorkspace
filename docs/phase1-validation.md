# Phase 1 验证指南

在仓库根目录运行下列命令。验证脚本只编排现有 `qw` CLI；不修改源配置，不使用正式数据目录写入验证产物。

## 依赖与凭据

需要 `uv` 和 Python 3.12+。先准备离线验证依赖；只有实际在线取数才需要 `sources`：

```bash
uv sync --locked --extra dev --extra viz
# 仅在准备实际在线验证时安装下面的可选依赖：
uv sync --locked --extra dev --extra viz --extra sources
```

实际在线验证前，将 [`.env.example`](../.env.example) 复制为仓库根目录的 `.env` 并填写
`TUSHARE_TOKEN`。也可在进程环境中设置同名变量；非空环境变量优先，不能使用占位值。
不要提交实际凭据。离线检查、预演和可视化无需 token。

## 离线验证

```bash
uv run --no-project --no-env-file python scripts/validate_phase1.py offline
uv run --no-project --no-env-file python scripts/validate_phase1.py offline --benchmark
```

依次运行 Ruff、mypy、排除 `online` 标记的 pytest、六个 readiness 端到端用例、viz
测试（含跳过原因）以及单独的 spawn/stress 并发测试。`--benchmark` 追加 Phase 1.6
固定夹具的本地性能基准。子进程禁用 dotenv 和依赖网络访问，且移除
`TUSHARE_TOKEN`、`UV_ENV_FILE`、`QW_RUN_ONLINE_TESTS`。

## 在线验证

```bash
uv run --no-project --no-env-file python scripts/validate_phase1.py online \
  --start 2026-12-16 --date 2026-12-30 --dry-run
uv run --no-project --no-env-file python scripts/validate_phase1.py online \
  --output-dir /tmp/qw-phase1-example
```

预演只打印路径和完整命令，不读取 `.env`、不要求 token、不联网、不创建产物。实际执行时：

1. 在**上海时间 15:30 后的开市日**运行，`--date` 默认上海当天；节假日或盘前不要用默认值。
   手动指定已收盘的历史开市日可核查历史链路，但当前快照不能当成历史盘后快照。
   `--start` 默认目标日前 14 个自然日，历史同步到目标日前一天，窗口须含开市日。
2. 依次探测权限、同步历史行情及沪深 300 基准、更新目标日盘后行情、同步财报 PIT、
   检查市场 Layer 1/2/3 和财报 Layer 1，最后执行严格 Qlib 导出。
   财报窗口默认从目标日前 730 个自然日到目标日；可用 `--financial-start`、
   `--financial-end` 和 `--instruments` 覆盖。逐股模式默认 `XSHG:600000`；
   VIP 模式遵循 CLI 的报告期批量取数，不按 `--instruments` 缩小范围。
3. 不指定 `--output-dir` 时使用全新临时目录；手动指定的目录必须不存在或为空，且不能与
   默认或环境变量指定的正式目录重叠。执行后保留 `data_store/`、`runs/`、`qlib_data/`
   和 `capabilities.yaml`，失败时也保留已生成的产物；命令会打印各路径和后续检查入口。

| 退出码 | 含义 |
|---|---|
| `0` | 执行成功（可含告警）；导出清单必须确认 `financial_exported: true`。 |
| `2` | CLI 报告质量阻断或对账差异；立即停止，不运行尚未开始的步骤。 |
| `1` | 执行失败或验证未完成，包括缺少凭据、目录不安全、只导出了市场数据。 |

`DEGRADED` 表示 Layer 2 **盘后快照未完成对账**，例如源不可用、日期不匹配或覆盖率低于
85%。它不是对账通过；若其余检查及财报导出均成功，仍可退出 `0`。检查市场 QA 的 CLI
输出、`data_store/quality_reports/` 和 `runs/` 中的运行记录，避免把降级结果当成完整收口。

## 只读可视化

```bash
uv run --no-project --no-env-file python scripts/validate_phase1.py viz \
  --data-dir /tmp/qw-phase1-example/data_store --port 2718
uv run --no-env-file --extra viz marimo run src/qw/viz/data_app.py \
  --host 127.0.0.1 --port 2718 -- --data-dir /tmp/qw-phase1-example/data_store
```

用浏览器打开 `http://127.0.0.1:2718`。省略 `--data-dir` 时取 `QUANT_DATA_DIR`，再回退到
仓库的 `data_store/`。四个视图的核查重点：

- **个股透视**：对照原始/复权价格、复权因子、成交和停复牌日期。
- **财报 PIT**：核对公告日、有效日和修订记录，确认截止日不偷看后续披露；区分未核实的早期回退。
- **行业截面**：核对分类日期、成分与收益口径，以及仅使用已生效的可核实 ROE。
- **数据健康巡检**：检查数据覆盖及缺口、基准在库情况、质量记录与复权因子修订。

## 独立 Qlib 读回

使用脚本末尾打印的完整只读命令，或在独立 Python 3.12 环境读取本地导出。不要向核心项目安装
`pyqlib`，也不要运行 Qlib 下载器。下例使用默认财报标的；逐股取数改标的时相应更换 Qlib 代码：

```bash
uv run --no-project --no-env-file --isolated --python 3.12 --with pyqlib python -c '
import sys, qlib
from qlib.data import D
qlib.init(provider_uri=sys.argv[1], region="cn", expression_cache=None, dataset_cache=None)
calendar = D.calendar()
print(calendar[0], calendar[-1])
print(D.features(["SH600000"], ["$close / $factor", "$change", "$up_limit", "P($$roe_wa_q)"]).tail())
print(D.features(["SH000300"], ["$close", "$change"]).tail())
' /tmp/qw-phase1-example/qlib_data
```

核对交易日历范围、未复权收盘价、涨跌幅、涨停价及基准数据；财报列应在有效日前不可见，
有效日和后续修订后按 PIT 口径变化。窗口内的停牌、无适用涨跌停或尚未生效记录可为空。
