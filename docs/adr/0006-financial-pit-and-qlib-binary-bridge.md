# ADR-0006: 财报 PIT 单源禁混、保守披露偏移、总额优先口径与零 `pyqlib` 依赖二进制桥接

- 状态：已采纳（2026-12-29）；Phase 1.6 修订见文末 Amendment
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
   - **端点输入能力矩阵与 `f_ann_date` 安全查询**：以单一声明式能力表驱动全部财报获取路径。`income`/`income_vip` 与 `cashflow`/`cashflow_vip` 支持 `ann_date`、`f_ann_date`、`period` 与 `report_type ∈ {"1","4","5"}`；`balancesheet`/`balancesheet_vip` 支持 `ann_date`、`period` 与 `report_type ∈ {"1","4","5"}`，但**禁止发送未文档化的 `f_ann_date` 输入**；`fina_indicator`/`fina_indicator_vip` 仅支持 `ann_date`、`period`，不发送 `report_type` 与 `f_ann_date`。按公告日全市场增量始终执行受支持的 `ann_date` 查询，仅对 `income`/`cashflow` 的 `report_type ∈ {"1","4"}`（披露日规则使用 `max(ann_date, f_ann_date)` 的两类）追加 `f_ann_date=D` 查询，`report_type=5`、`balancesheet`、`fina_indicator` 不追加；本地保持 `ann_raw == D || f_ann_raw == D` 过滤、确定性规范化去重与 `4>1>5` 碰撞优先级。绝不回退无过滤全市场扫描，也绝不静默吞掉不支持参数错误后继续分页。`by_symbol` 全历史行为不变并天然捕获 `f_ann`-only 修订。`balancesheet` 的 `f_ann`-only 历史重述只能通过显式周期 `sync` 或 `by_symbol` 刷新安全修复（禁止假装日频可过滤）。请求代价上，单自然日 VIP 增量固定为 14 个端点首屏请求（income 5 + cashflow 5 + balancesheet 3 + fina_indicator 1，分页另计），多日重叠更新按所需自然日线性有界增长；
   - **公告水位与强制重叠完整性不变量**：VIP 每日增量 `update(T)` 必须拉取两个日期集合的并集（去重后升序确定性处理）：（1）水位之后未覆盖自然日 `(vip_ann_watermark, T]`（无水位时为空集，由重叠区间承担冷启动覆盖）；（2）`[previous_open_session_strictly_before_T, T]` 完整自然日闭区间（含首尾）。重叠区间内日期强制 `resume=False` 绕过既有已完成 `ann:*` 断点，防止周五晚间/周末迟到公告被水位或旧断点掩盖；仅重叠区间外真正新增的未覆盖自然日可复用可恢复断点。既有 raw 归档继续使用唯一批次 ID，不覆盖旧批次。前一开市交易日严格取自规范 `trade_cal`；缺失时经既有 `trade_cal` 路由做 45 个自然日 lookback 刷新后重查，仍缺失则 fail-closed 抛 `CFG_INVALID`，禁止工作日/自然日猜测。水位仅在全部必需自然日成功后推进到 `T`，任一必需日失败则不推进；`T < watermark` 仍执行必需重叠刷新但绝不回退水位。闭市日显式仅更新 `financial_pit` 仍允许且保持 `is_trading_day=False`（可推进水位，但下一开市日仍强制重拉上一开市交易日）。修复既有库漏抓时使用 `qw data sync --datasets financial_pit --no-resume` 按受影响报告期范围刷新（`by_symbol` 可加 `--instruments <instrument_id>`），具体命令见 `docs/plans/p1.5-qlib-daily-gaps-and-financial-pit.md` §6；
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
- **权衡**：2,000 积分全历史首次财报回填需按标的逐股拉取（依赖断点续传分批完成）；VIP 每日增量固定消耗 14 个端点首屏请求且强制重拉上一开市交易日至目标的重叠自然日，长周末/节假日请求数随闭市自然日数线性增加（以有界请求换零泄漏完整性）；`income`/`cashflow` 追加 `f_ann_date` 仅覆盖 rt 1/4 以控制请求量；`balancesheet` 上游不支持 `f_ann_date` 过滤，其历史 `f_ann`-only 重述需通过周期/`by_symbol` 刷新修复；默认 `+1` 交易日偏移会使盘前已发布的少数公告晚 1 个交易日进入特征（换取零盘内前视泄漏的硬保障）；若 Qlib 未来变更 PIT 二进制头/结构体布局，需同步调整本仓库的二进制写出器。

## Amendment (2026-12-29): Generation-bound Data Readiness

> 本节修订上文相关决策；详细契约见 [Phase 1.6](../plans/p1.6-data-hardening-readiness-and-viz.md)，领域定义见 [GLOSSARY.md](../../GLOSSARY.md)。

- **冷重开**：构造不绑定财报、登记及质量日志全表 view；按需绑定/校验。普通具日期界的财报读取按真实期末跨标准分区查找、排除空期末；QA/准备按各自坏行及日期范围检查参与文件。启用的门禁在锁内先做全库预检；跳过的财报门禁不查或创建规范代次登记，统一市场门禁失败仍不改输出，空独立财报只沿原契约清理 `financial/`，不清理输出根。
- **批次诊断**：每次公开 fetch 的所有页和端点为一批；只比较有效且属于请求的行，按冲突规范键字典序报首项、值去重升序。同一脏公告跨查询支路按行次计，双缺/坏公告先计 `missing_ann_date`；整批计数与告警先于冲突错误。详见 Phase 1.6 §1。

- **默认联动**：市场候选按 `now_fn` 的上海自然日限顶，不用请求末日。只选实际执行 `daily` 的开市日（含零行与 resumed）、非日历市场写入推进的日期、日历推进且已有市场数据/证据的日期，以及显式非日频市场步骤（含显式 `trade_cal`，不含隐式日历刷新）resumed/unchanged 时请求范围内不晚于上海今日、已有市场规范数据/证据且缺当前代次及政策有效证据的日期。空库仅同步日历不做市场 QA；真实日频空响应仍阻断，零行不伪造写入。本次推进的非未来受影响目标可超出原请求；重试范围外未覆盖的日期显式 `qw data check --date <d>`，未来日期到该日才检查。财报执行或推进时，以请求末日和上海今日的较早者为自动检查截止（闭市显式仅财报仍检）；闭市默认/混合提前返回不自动检。候选本次推进或缺同代次、同政策的最新精确日 `pass`/`warning` 才重检；双数据范围先落盘再聚合阻断，`--skip-quality` 不跳过代次推进。
- **局部市场代次**：市场 Layer 1 只依赖 `daily`、`adj_factor`、`dividend`、`trade_cal` 四张规范表，窗口为当日、相邻上一已知开市日及近 5 日覆盖；日历全缺时才回退前观测日，无跨停牌扇出。`daily` / `adj_factor` 变更推进当日及覆盖窗口内有数据或证据的后续目标；`dividend` 只推进旧/新 `ex_date`；`trade_cal` 推进有效变更日、紧邻开市日和覆盖窗口实际受影响的日期。`daily_basic`、`index_daily`、`stk_limit`、`suspend` 保留当日推进、零扇出；checkpoint 诊断不推进；`stock_basic`、`namechange`、`industry_map` 不推进。证据不证明全部导出输入未变。
- **市场 Layer 1 v2**：`market-layer1-v2:` 指纹使旧 v1 证据在严格导出中失效，财报指纹不变。均价硬界 `[0.5 × low, 2 × high]` 外阻断，超出 OHLC 软界（±1%）告警；除权只比较双方有有效成交的相邻开市日，价格与因子矛盾阻断、自洽的非标准跃迁告警、无前序记 `transition_not_compared`。基准缺开市日时不计算跨缺口单日收益。
- **质量证据**：财报按全范围推进；实际数据替换前记录代次，以 Parquet 为权威；验证及规范发布按 store 序列化。Layer 1 证据同时绑定代次和硬规则 `policy_fingerprint`（市场为版本和有效硬阈值摘要，不含 advisory 设置；财报为硬规则版本）。市场 CLI/Python 导出省略来源配置绑定同一内置默认政策，显式配置绑定其政策。每个启用的导出门禁在 workflow latch 内先独立预检全库登记表。质量日志已有任意非 NULL 代次（包括 `0`）却缺失、不可读或损坏登记表，无条件 `DATA_QUALITY_BLOCKER`，即使所请求日无证据；不得重置为 `0`。坏登记表始终阻断；仅在尚无非 NULL 代次证据且表缺失时按新库/legacy 的 `G=0` 起步，不另设哨兵文件。任一身份缺失或不符、或公告窗口覆盖不足为 `stale`；包括新库/legacy 在内，默认导出拒绝 `missing` / `stale`，只有显式 `--allow-unverified` 可告警放行；`blocked` 和非法证据不可绕过。最新记录胜出，时间平局按持久追加序号；导出门禁失败不改已有输出。
- **财报截止日与证据覆盖**：统一快照以 Manifest v1.1 `end_date`（输出日历最后开市日）作为唯一财报 `as_of_date`，包括显式闭市 `--end` 且披露偏移为零的情形。独立财报导出保留显式自然日截止。两者都只选不晚于实际截止日的最新财报证据；若证据早于截止日，未检区间必须无新公告，且无空公告日且报告期末为空或不晚于截止日的行。显式跳过及无可导出财报时仍不走财报门禁，并按原契约清理残留。
- **采集防线**：VIP 水位只允许不存在或合法已完成的 ISO 自然日；损坏时停止而非重建。公告增量先解析并统计脏公告日，再应用原 `ann_raw == D || f_ann_raw == D` 请求归属条件（公告可见日仍取规范化日期）。同一响应批次内、同一规范键及同 `report_type` 的不同有限指标值属于冲突，不再按顺序或数值择胜；`fina_indicator` 仅在无此冲突时保留原有限列完整性择优。跨批次优先级与合法更正合并规则不变。
