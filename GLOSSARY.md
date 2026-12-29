# QuantWorkspace

个人 A 股日频研究、回测与实盘的共同语言。日频 PIT 与财报 PIT 的时间轴定义见 [领域上下文](CONTEXT.md#2-领域词汇表glossary)。

## Language

**Data Readiness（数据就绪）**：
数据在通过 **Quality Evidence** 检验后，能否安全交付给下游导出与消费的状态。
_Avoid_: QA status, sync done

**Quality Evidence（质量证据）**：
针对特定数据范围、日期、质检规则及 **Canonical Generation** 的质检结论。
_Avoid_: QA row, status string

**Canonical Generation（规范写入代次）**：
区分 **Quality Evidence** 所针对的规范数据版本的标识。实际内容变更会使受影响的旧版本证据失效；无法确认数据版本时可保守撤销就绪。
_Avoid_: batch id, watermark, timestamp
