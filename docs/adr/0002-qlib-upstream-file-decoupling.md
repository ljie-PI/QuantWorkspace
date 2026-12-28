# ADR-0002: Qlib 作为独立上游研究环境，通过文件契约解耦

- 状态：已采纳（2026-12-28）

## 背景

v2.2 设计通过 `adapters/qlib` 在运行时把本地 DuckDB/Parquet PIT 视图动态物化为 Qlib 二进制缓存，再在同进程调用 `pyqlib` 表达式引擎、模型、协方差与分析接口。这带来三个显著问题：
1. 核心交易仓库被迫因 `pyqlib` wheel 限制锁死 Python 3.12（`>=3.12,<3.13`）；
2. 运行时为 5,000 只股票 × 暖启动窗口反复物化 Qlib 缓存带来可观磁盘与耗时开销，且需额外防御 Qlib `Ref($close, 0)` 等内部语义陷阱；
3. 与 Qlib 在研究/建模层高度重合，包壳胶水代码投入大但对实盘无直接增益。

## 决策

1. **核心包 `quant` 不安装、不导入 `pyqlib`**，Python 版本要求放宽为 `>=3.12`（兼容 3.12/3.13/3.14）。
2. Qlib 作为**独立的外部上游研究环境**（如独立 `.venv-qlib` 使用 Python 3.12）：
   - 下游到上游：`quant data export-qlib` 将经过质检与 PIT 整理的本地数据一键导出到 Qlib 数据目录；
   - 上游到下游：Qlib（或任何自定义 Polars/LightGBM 研究脚本）训练并推理后，只需输出一份标准 `signals.parquet`（`decision_date, instrument_id, score, model_version, signal_id`）。
3. 本仓库 `research/` 模块仅提供三类补齐 Qlib 研究短板的轻量工具：信号契约校验、多日标签 Purged+Embargo 切分校验、HAC 稳健统计与 5 元最低佣金资金敏感性诊断，外加可直接套用的原生 Qlib 配置模板。

## 影响

- **正面**：彻底消除 Qlib 运行时耦合、缓存物化负担和 Python 版本锁死；未来随时可将研究端平滑替换为纯 Polars/LightGBM 而无需改动回测与实盘代码。
- **权衡**：运行 Qlib 实验与运行下游回测/实盘是两个解耦步骤（通过文件衔接），可由单条批处理/调度脚本串联。
