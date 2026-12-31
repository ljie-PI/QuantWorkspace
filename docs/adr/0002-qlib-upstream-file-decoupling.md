# ADR-0002: Qlib 作为独立上游研究环境，通过文件契约解耦

Qlib 或其他独立研究环境读取已发布数据，在核心包外训练并推理，只通过 `signals.parquet` 向组合、回测与实盘交付信号。核心包 `qw` 不安装、不导入 `pyqlib`，避免由 Qlib wheel 限制主系统 Python 版本，也避免运行时重复物化缓存。

Phase 2 只提供原生 Qlib 模板以及信号契约校验、Purged/Embargo、HAC 和资金敏感性诊断，不重写因子或训练引擎。研究端可以替换而无需修改下游。
