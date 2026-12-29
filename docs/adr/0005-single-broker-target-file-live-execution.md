# ADR-0005: 收敛为单券商半自动目标仓位文件跟随（QMT 内置 / PTrade）

- 状态：已采纳（2026-12-28）；2026-12-29 说明：Phase 1 QMT 行情采集已移除，但本 ADR 的 QMT/PTrade 目标文件实盘跟随设计保持不变；`.fin` 原子标志契约改由中性核心 `qw.core.atomic_package` 提供
- 承接：PR #35（`2ca9b88`）关于 QMT 内置策略与 PTrade 统一目标仓位文件跟随的通道收敛结论

## 背景

个人 A 股日频（周/月调仓为主）实盘的核心风险是：**重单/漏单、过期目标误执行、账实不平、数据异常时盲目下单**。v2.2 设计中的多通道自动容灾切换（M23）与盘中复杂拆单算法（TWAP/VWAP/POV）对个人账户反而增加复杂度与竞态双发风险；而 PR #35 已经将券商通道收敛为 **QMT 内置策略** 与 **PTrade** 共用同一套 `TargetFilePackage` 目标跟随契约。

## 决策

1. **统一单通道目标仓位文件跟随**：
   - 主系统输出不可变 `TargetFilePackage`（含 `package_id`、`account_id`、`strategy_version`、`target_date`、`valid_from`/`valid_until`、`execution_policy`、`positions`、`cash_buffer_weight`、`content_sha256`），本地文件交换采用“临时文件 + `fsync` + `os.replace` + `.fin`”原子落盘；`.fin` 的 `FinMarker` Schema、sha256 校验与 `verify_fin_and_read_bytes` 语义由 `qw.core.atomic_package` 统一提供（不再引用历史 p1 §2.5 的 QMT 行情导出实现）。
   - 首期仅规划 **QMT 内置策略**（零第三方依赖薄脚本，仅用标准库 + `passorder`/`get_trade_detail_data`/`run_time`，不引入 `xtquant`）与 **PTrade**（沙箱薄脚本）两个通道，实盘启用其中**单一活跃通道**；miniQMT/`xtquant`、掘金、原生柜台 API、FIX 均不在本期范围。
2. **个人实盘半自动守护工作流**：
   - 盘后自动拉数 → 质检 → 加载信号 → 生成目标仓位与预计调仓明细 → 推送消息通知（微信/钉钉/飞书 Webhook）；
   - 支持 `manual_confirm`（人工确认后写目标包，个人初期默认）与 `auto_guarded`（盘前风控全通过后自动写目标包）；
   - 盘中/盘后以券商端导出的全量委托/成交/持仓/资金快照为兜底（不单靠异步回调流水），按 `exec_id` 去重记入本地账本并自动对账；超差或心跳/质检失败立即告警并触发 SQLite Kill Switch。
3. **砍掉双券商自动容灾（M23）与复杂拆单算法**：
   - 日频调仓遇单通道异常直接告警并人工介入，避免双端竞态重复下单。

## 影响

- **正面**：执行层简单透明、极难出现双发重单，且主系统与券商客户端职责清晰（Alpha/风控/账本全在主系统，券商端只跑极薄的目标跟随脚本）。
- **权衡**：目标跟随模式下不在主系统做毫秒级逐子单动态撤补，完全匹配个人日频/周频多因子策略需求。
