# ADR-0006: 财报 PIT 单源禁混、保守披露偏移、总额优先口径与零 `pyqlib` 依赖二进制桥接

- 状态：已采纳（2026-12-29）
- 关联：承接 [ADR-0002](0002-qlib-upstream-file-decoupling.md)（核心包零 `pyqlib` 依赖）与 [ADR-0003](0003-multi-source-data-and-adjustment-policy.md)（原价/复权分离与单源禁混）

## 背景

将本地 A 股数据导出给独立上游 Qlib 环境用于基本面/价量联合研究时，存在四类极易引发静默失真或前视泄漏的架构陷阱：
1. Qlib 官方 `dump_pit.py` 依赖 `pyqlib` 运行时，直接调用会违背 ADR-0002 的零依赖解耦原则；
2. Qlib 原生 PIT 查询边界为 `date <= cur_time`（公告日当天即视为可见），但 A 股财报大量在交易日盘后/晚间披露且常见数据源仅提供日期粒度，直接写原始公告日会导致 1 日盘内前视泄漏；
3. 免费快照型数据源（如 AKShare 东财报表接口）只保留最新重述后的覆盖值而缺失历史修订版，若作为备源补入本地规范库会破坏修订史并造成重述泄漏；
4. Qlib 磁盘 `.day.bin` 存储的是后复权价格（`$close = raw_close × adj_factor`），若在财报 PIT 中直接用未复权每股指标（EPS/BPS）除以 `$close` 会产生 `adj_factor` 倍量纲错配，且 A 股利润表/现金流量表为年初至今累计（YTD），直接滚动平均会把一季报与年报混算。

## 决策

1. **零 `pyqlib` 依赖直写 Qlib `financial/` 二进制格式**：
   - 在本仓库内使用纯标准库与 NumPy 原子写出 Qlib 原生 20 字节定长小端记录（`<IIdI`：`date`、`period`、`value`、`_next` 同报告期修订链表字节偏移）与 `<I` 索引文件，全部统一以季报 `_q` 四槽格式存储（含 Q4 年报，不重复写 `_a`），并与日频 `features/` 共享同一导出截止日 `as_of <= resolved_end`；统一 `export_qlib` 与独立 `export_qlib_financial` 共享同一 `scope="financial_pit"` Layer 1 质检门禁实现（默认 `require_qa_passed=True`，空/不可导出记录跳过门禁并清理残留 `financial/`，门禁失败不触碰已有输出），低层 `prepare_qlib_financial_export` / `write_qlib_financial_export` 仅作不加门禁的准备与落盘接缝。
2. **`financial_pit` 严格单源禁混（Tushare 唯一主源）与自适应批量模式**：
   - `financial_pit` 路由固定 `primary: tushare`、`fallback: []`、`forbid_cross_source_mix: true`，拒绝 AKShare/QMT 混入无修订史的数据；
   - Tushare 适配器内置 `financial_batch_mode`（默认 `auto`）：有 5,000 积分 `*_vip` 权限时自动走按报告期/公告日全市场批量拉取，2,000 积分时自动降级为按 `stock_basic`（含退市股）逐股断点续传，且非 VIP 模式下不阻塞每日默认增量更新；
   - 默认以标准季末报告期（`03-31 / 06-30 / 09-30 / 12-31`）为基线并在规范层保留 `report_type` 字段；2026-12-29 用真实 2,000 积分 Tushare 样本（`600518.SH`/`002450.SZ` 等）完成预检并锁定修订解析规则（取代早期草案的 `update_flag=0` 取 `f_ann_date`、`update_flag=1` 取 `ann_date` 规则）：三大表全部查询并保留 `report_type ∈ {"1","4","5"}`（`5` 为调整前原报表保留原始披露值，`4` 为调整合并报表含追溯调整中间版本），规范主键碰撞优先级固定 `report_type="4" > "1" > "5"`（跨批次合并同样禁止低优先级覆盖高优先级且不得污染修订日志）；
   - 保守披露日规则：`report_type ∈ {"1","4"}` 取 `max(ann_date, f_ann_date)`（单侧缺失取另一非空值，两侧缺失剔除告警），`report_type == "5"` 取 `ann_date`（缺失回退 `f_ann_date`）；实测 `f_ann_date` 与 `ann_date` 无固定大小关系（`600518.SH 20201231`/`002450.SZ 20181231` 存在 `f_ann_date > ann_date`，`600518.SH 20061231` 存在 `f_ann_date < ann_date` 的历史重述），因此草案规则会把事后重述值反向泄漏到原披露日之前；
   - 实测 `fina_indicator` 响应无 `report_type`/`f_ann_date`/`update_flag` 列（若未来或模拟数据提供 `update_flag` 则按 0/1 解析并纳入业务键保留 0/1 修订），固定 `report_type="1"`、缺列时 `update_flag=0`、披露日取 `ann_date`；同 `(instrument_id, report_period_end, ann_date, update_flag)` 重复行优先保留 6 个映射指标中非空有限值最多的一行（确定性平局打破）；
   - 2,000 积分单次返回硬上限 100 行且相邻页边界可能重叠：全部四表在 VIP 批量与逐股模式均按 `limit=100, offset=0,100,...` 分页并做跨页重叠去重与重复页保护；缺失披露日、披露日早于报告期末日的脏行一律剔除并统计告警，严禁伪造公告日；
   - 质检日志通过 `scope`（`"market"` / `"financial_pit"`）隔离行情与财报 Layer 1 状态，避免同一交易日两类质检在 `latest_only` 查询中互相覆盖。
3. **保守披露偏移（默认 `ann_date_shift_sessions = 1`）**：
   - 贯彻“宁可延期、绝不前视泄漏”原则：写入 Qlib `.data` 的 `effective_date` 默认将交易日公告沿交易日历顺延 1 个开市交易日（非交易日公告顺延至下一个开市交易日）；偏移量作为显式可配参数并固化进 `export_manifest.json`。
4. **总额/比率优先与严苛 PIT 状态机派生单季/TTM**：
   - 规范层为每个财报指标强制标注 `metric_kind`（`flow_ytd` / `stock_point` / `ratio` / `per_share_raw`），首期核心指标全部采用总额（元）与无量纲小数比率，配合日频导出的未复权真实市值 `$total_mv`/`$circ_mv` 计算估值，天然免疫复权因子与拆股影响；若未来显式引入 `per_share_raw`，强制 `*_raw` 命名后缀并在 manifest 中标注需与 `$close / $factor` 配对使用；
   - 对 `flow_ytd` 指标，导出器按 `effective_date` 分批原子推进严苛 PIT 可见状态机（先合并应用同一 `effective_date` 的全部原始更新，再统一重算受影响报告期，确保每个派生输出键单日最多写一条），自动派生单季（`*_sq_q`）与 4 季滚动 TTM（`*_ttm_q`，`Q4=ytd(Y,4)`、`Q1..Q3=ytd(Y,q)+ytd(Y-1,4)-ytd(Y-1,q)`）；前季重述自动在对应新 `effective_date` 向链表追加重算修订，缺项跳过绝不插值。

## 考虑过的备选方案

- **在独立 `.venv-qlib` 子进程中调用官方 `scripts/dump_pit.py`**：增加跨环境路径耦合、CSV 中转与额外维护成本，且 `dump_pit.py` 读 CSV 时将值截断为 `float32` 再写入 `float64`、也缺乏 A 股 YTD 单季/TTM 状态机与 `+1` 交易日偏移。
- **使用 `ann_date` 原样写入 Qlib `date`**：无法防范盘后/晚间公告对当日收盘决策的 1 日前视泄漏，且无精确分钟级发布时间戳时无法自动区分盘前与盘后公告。
- **以 AKShare 东财报表作为 Tushare 2,000 积分的免费替代/备源**：缺乏历史修订版本，会把事后重述值泄漏到首次披露窗口，违背 PIT 核心不变量。
- **在 Qlib 表达式层用 `P(Mean($$field_q, 4))` 临时拼算单季与 TTM**：A 股利润表/现金流量表为年初至今累计，跨季直接平均或滞后相减会受 Q1 重置、缺失报告期与前季重述错位污染。

## 影响

- **正面**：核心包保持零 `pyqlib` 依赖；单次 `qw data export-qlib` 产出的 `features/` 与 `financial/` 严格同属同一 `as_of <= resolved_end` 无泄漏快照，与 Qlib 原生 `P($$...)` 表达式引擎无缝衔接。
- **权衡**：2,000 积分全历史首次财报回填需按标的逐股拉取（依赖断点续传分批完成）；默认 `+1` 交易日偏移会使盘前已发布的少数公告晚 1 个交易日进入特征（换取零盘内前视泄漏的硬保障）；若 Qlib 未来变更 PIT 二进制头/结构体布局，需同步调整本仓库的二进制写出器。
