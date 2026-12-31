# QuantWorkspace Domain Context

QuantWorkspace 面向个人 A 股日频实盘：现金账户、纯多头、无杠杆，以周/月调仓为主。使用[共同术语](GLOSSARY.md)；变更若与[架构决策](docs/adr/)冲突，必须显式提出。

## 1. 系统边界

独立 Qlib 研究环境读取已发布数据，通过 `signals.parquet` 向下游交付信号。待实现的边界与验收见[架构设计](docs/quant-workspace.md)及[阶段规格](docs/plans/README.md)：

| 阶段 | 职责边界 |
|---|---|
| Phase 2 | 信号契约、Purged/Embargo 与 HAC 诊断、个人资金可交易 Top-K 及持仓差额 |
| Phase 3 | 版本化 A 股规则、原生日频撮合、未复权事件账本及双轨归因 |
| Phase 4 | 模拟盘、盘前风控、单券商目标包、盘后对账及 Kill Switch |

## 2. 领域词汇表（Glossary）

- **日频 PIT**：在交易日 `T` 只看截至 `T` 可见的行情、估值、股票池与行业分类。交易窗口按交易日历而非自然日计算。
- **财报 PIT**：区分报告期、实际公告日和首次可见日；同一报告期的更正仅从其有效可见日开始使用。研究端约束见 [ADR-0006](docs/adr/0006-financial-pit-and-qlib-binary-bridge.md)。
- **未复权原价 / PIT 后复权全收益价**：前者用于撮合、整手、费用和账本估值；后者只用于因子及标签等研究计算。

## 3. 不可妥协的工程不变量

1. **禁止未来数据泄漏**：`T` 日决策只看当时已知的数据；多日标签训练满足 `label_available_time <= fit_cutoff`；开盘撮合不使用当日全天 `high`、`low` 或 `volume`。
2. **账本会计恒等式**：收盘 `NAV == cash + dividend_receivables + Σ(shares × raw_close)`；费用按 `ROUND_HALF_UP` 精确到 `0.01 CNY`；现金股息不得与复权涨幅重复入账。
3. **回测与实盘同源**：共享 A 股规则、成本模型、事件账本和 `position_diff`，不重复实现交易语义。
4. **幂等与安全失败**：目标按 `package_id` 防重，成交按 `exec_id` 去重。结果未知时置 `UNKNOWN`，查清前不重发；异常时显式阻断，不复用过期目标或静默放宽组合约束。
