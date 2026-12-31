# QuantWorkspace

面向个人 A 股日频研究、回测与实盘的 Qlib 配套项目。Qlib 在独立环境训练并输出 `signals.parquet`；后续阶段将据此校验研究结果、构建组合，并把同一套 A 股规则与账本用于回测、模拟盘和单券商实盘。

## 开发

在仓库根目录使用 `uv` 和 Python 3.12+：

```bash
uv sync --locked --extra dev
uv run qw --help
```

离线检查与贡献约定见[实施方案总览](docs/plans/README.md)。需要接入数据源时，凭据只放在进程环境或未纳入版本控制的本地 `.env`；变量参考 [`.env.example`](.env.example)。

## 文档

- [领域上下文](CONTEXT.md) · [术语表](GLOSSARY.md) · [架构设计](docs/quant-workspace.md) · [架构决策](docs/adr/)
- [Phase 2：研究校验与组合构建](docs/plans/p2-research-validation-and-portfolio.md)
- [Phase 3：A 股规则、事件账本与原生日频回测](docs/plans/p3-native-backtest-and-ledger.md)
- [Phase 4：模拟盘与单券商半自动实盘执行](docs/plans/p4-paper-and-live-execution.md)
