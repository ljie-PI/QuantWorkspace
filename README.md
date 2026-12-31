# QuantWorkspace

面向**个人 A 股日频实盘**的轻量量化数据、真实回测与交易执行配套系统，用于**补足 Qlib 在个人实盘链路上的关键短板**，而非重造一整套研究框架。

## 核心定位

Qlib 擅长因子表达式（Alpha158/360）与 ML 模型训练，但在个人 A 股实盘中存在五个明显缺口：
1. **A 股历史数据与 PIT 质量**：官方数据断更，缺少退市股、历史 ST 区间、准确停牌与未复权分红明细；
2. **多日持有期标签泄漏与统计虚高**：易在训练切分边界泄漏多日标签，重叠样本普通 t 值虚高；
3. **回测偏理想化**：用复权价与理想权重模拟，忽略个人资金强敏感的 **100 股整手可买性、5 元最低佣金、T+1、一字板、停牌锁仓与真实分红入账**；
4. **组合构建缺少硬约束**：优化器失败可能静默放松约束，停牌持仓处理不安全；
5. **无实盘执行与对账闭环**：停在 `pred.pkl`，无法对接券商通道与账实核对。

QuantWorkspace 与 Qlib 采用**上游单向文件契约解耦**：

```text
[QuantWorkspace data/] Tushare(2000积分) + AKShare → Parquet/DuckDB (唯一真相源)
        │
        ├── qw data export-qlib ──▶ [独立 Qlib 研究环境：因子 / 模型训练]
        │                                             │
        │                                  输出标准 signals.parquet
        ▼                                             ▼
[QuantWorkspace research/ + portfolio/ + backtest/]
  统计防坑校验 → 个人资金可交易组合构建 → 原生 A 股日频回测 & 事件账本
        │
        │  同一套 rules + ledger + position_diff
        ▼
[QuantWorkspace live/]
  盘前风控 → 统一 TargetFilePackage → 单券商通道 (QMT 内置 / PTrade) → 盘后对账 & 告警
```

## Tushare 凭据

从运行 `qw` 的目录将 [`.env.example`](.env.example) 复制为 `.env`，只填写 `TUSHARE_TOKEN`；也可设置同名进程环境变量，非空环境变量优先。不要提交实际凭据。只有请求 Tushare 数据时才会读取凭据；请求通过 TLS 1.2+ 直连 `https://api.tushare.pro/`，不使用环境代理。

## Phase 1 验证

```bash
uv run --no-project --no-env-file python scripts/validate_phase1.py --help
```

[Phase 1 验证指南](https://github.com/ljie-PI/QuantWorkspace/blob/987a4272674eca15dc2b22380f5172398688aef2/docs/phase1-validation.md)涵盖离线测试、隔离的在线验证与预演、只读可视化和独立 Qlib 读回。

## 文档导航

- 领域词汇与核心不变量：[`CONTEXT.md`](CONTEXT.md)
- 系统架构设计（v3.0 个人实盘精简版）：[`docs/quant-workspace.md`](docs/quant-workspace.md)
- 架构决策记录（ADR）：[`docs/adr.md`](docs/adr.md)
- 分阶段实施方案（Phase 1–4）：[`docs/plans/README.md`](docs/plans/README.md)
  - [Phase 1：多源数据底座与 Qlib 单向导出](https://github.com/ljie-PI/QuantWorkspace/blob/987a4272674eca15dc2b22380f5172398688aef2/docs/plans/p1-data-and-qlib-bridge.md)
  - [Phase 2：Qlib 上游桥接、统计防坑与组合构建](docs/plans/p2-research-validation-and-portfolio.md)
  - [Phase 3：A 股规则库、事件账本与原生日频回测](docs/plans/p3-native-backtest-and-ledger.md)
  - [Phase 4：模拟盘与单券商目标文件实盘执行](docs/plans/p4-paper-and-live-execution.md)

## 当前状态

Phase 1 已提供数据采集、质检、Qlib 导出和只读可视化入口；进入 Phase 2 前仍须满足
[Phase 1.6 出口门禁](https://github.com/ljie-PI/QuantWorkspace/blob/987a4272674eca15dc2b22380f5172398688aef2/docs/plans/p1.6-data-hardening-readiness-and-viz.md#exit-gates)。
