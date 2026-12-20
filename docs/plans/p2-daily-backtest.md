# P2 实施方案：市场规则、事件账本与日频正式回放（决策门 + M09–M11）

> 对应架构：`docs/quant-workspace.md` §1.3、§2.1（P2 前置决策门）、§3.1–§3.4、§6、§15.1、§15.3（P2）、§16
> 前置条件：P0 已通过（P0 已冻结 `examples/backtest/fixtures/p2_gate/` 五场景样本与 Backtrader 时序探针结论）。M08 仅用于双轨差异对照，不阻塞 M09/M10 开发。

## 0. 阶段目标、范围与出口门禁

### 0.1 目标
交付可版本化的 A 股市场规则与成本模型（M09）、事务性事件溯源账本（M10）和逐笔勾稽的日频事件回测引擎（M11），作为后续所有复杂模型、风险模型和优化器的**唯一共同对照组**。P3 之后所有“相对基线的增量”结论均建立在本阶段选定的回测引擎上。

### 0.2 明确不做（Non-goals）
- 不还原逐笔盘口排队、开板顺序或高频撮合；仅实现保守日 bar 撮合，需要分钟/盘口精度的配置在启动前拒绝。
- **不维护双套回测引擎**：P2 决策门二选一（`BacktraderEngine` 或 `NativeBacktestEngine`），未选中的引擎不实现、不平行维护；独立交叉验证由 pandas 独立核算样本与 M08 向量化对照承担。
- 不支持融券卖出、杠杆、衍生品保证金或多币种交收；启动时遇到此类授权直接报 `CFG_CAPABILITY_MISSING`（退出码 `2`）。
- 不接入实时行情或真实券商通道（P5/P6）。

### 0.3 阶段出口门禁
1. **P2 前置决策门已决议**：`docs/adr/0004-p2-backtrader-go-no-go.md` 记录五场景逐事件对账结果、私有 API 改动清单与计数、目标规模内存/耗时实测，明确唯一正式引擎。
2. `rules`、`ledger`、`backtest` 三模块在断网、无令牌、空目录下 `verify` 与 `test` 退出码均为 `0`。
3. 主板风险警示股票在 `2026-07-06` 前后分别得到 `5%` 与 `10%` 限幅；普通主板 2026-07-06 规则切换、创业板/科创板/北交所规则、科创板 `200` 股起报与零股卖出规则通过。
4. 现金 `10,000`、以 `10` 买 `100` 股、费用 `5` → 余款 `8,995`、当日可卖量 `0`、次日可卖量 `100` 的账本用例通过；部分可卖截断与卖单冻结防重复卖出通过。
5. **无前视验收**：修改当日 09:25 之后的行情（下午高低点与成交量），不得改变开盘阶段已确认的订单、成交和账户状态。
6. 停牌持仓保持股数、未买入标的不贡献持仓收益、逐笔成交还原净值；M11 与 M08 向量化结果的差异按逐项叠加开关法分解，`unexplained_residual == 0`；输出同池等权、三个单因子与三因子组合的**五策略同引擎对照表**。

## 1. 目录落位

| 包 / 目录 | 新增文件 | 职责 |
|---|---|---|
| `src/quant/domain/` | `rules.py`, `cost.py`, `orders.py`, `ledger.py`, `backtest.py`（复用 `mandate.py`） | 规则、成本、委托、账本事件、回测任务/报告 |
| `src/quant/ports/` | `rule_engine.py`, `ledger_store.py`, `backtest_engine.py`, `matcher.py` | `MarketRuleSet`、`LedgerStore`、`BacktestEngine`、`ExecutionMatcher` 协议 |
| `src/quant/execution/` | `api.py`, `contracts.py`, `_rule_registry.py`, `_rule_checks.py`, `_cost_model.py`, `_daily_matcher.py`, `_engine_native.py`（仅 No-Go 时实现）, `_reconcile.py`, `_report.py`, `_five_strategy_table.py` | M09 与 M11 用例入口及私有实现 |
| `src/quant/ledger/` | `api.py`, `contracts.py`, `_event_store.py`, `_reducer.py`, `_corporate_action.py`, `_rollforward.py` | M10 事件存储、状态归约、权益事件、日终结转（估值经 `ports.PriceProvider` 注入） |
| `src/quant/adapters/backtrader/` | `engine.py`, `broker.py`, `data_feed.py`, `comminfo.py`, `sizer.py`, `strategy.py`（仅 Go 时实现） | Backtrader 适配层（唯一允许依赖 `backtrader` 的包） |
| `examples/` | `rules/`, `ledger/`, `backtest/` | 独立输入、配置、Fixture、期望值（含参数扰动场景） |
| `tests/` | `modules/{rules,ledger,backtest}/`, `contracts/test_p2_chain.py`, `e2e/{test_p2_backtest_baseline.py,test_open_fill_no_lookahead.py}` | 单元/契约/PIT/无前视/双轨对照测试 |
| `docs/adr/` | `0004-p2-backtrader-go-no-go.md` | 回测引擎选型决议 |

**依赖 extra**：`uv sync --extra dev --extra backtest`（`backtrader`、`empyrical-reloaded`）。

---

## 2. P2 前置决策门：Backtrader Go / No-Go（先于 M11 正式开发执行）

### 2.1 执行步骤（任务卡 T2.0）
1. 用 P0 交付的 `examples/backtest/fixtures/p2_gate/`（S1 T+1 结转、S2 停牌持仓、S3 一字涨跌停、S4 整手取整、S5 除权日权益）搭建最小探针：最小 M09 规则检查函数 + 最小 M10 事件账本归约器 + 自定义 Backtrader `Broker`/`CommInfoBase`/`Sizer`/`DataFeed`。
2. 对五个场景逐事件记录：仿真时钟、`Order` 状态迁移、`order.executed`（价格/数量/费用）、Backtrader 内部现金与持仓、外部账本 `AccountSnapshot`。
3. 统计为满足 A 股语义所需的 Backtrader 私有 API 改动清单：逐项记录文件、类、方法、是否访问私有属性（`_` 开头）、改动行数与原因，全部限制在 `src/quant/adapters/backtrader/`。
4. 在目标规模代理样本（如 500 只标的 × 250 个交易日，或记录实际可用最大样本规模）上实测 `wall_time_ms` 与 `peak_rss_mb`。

### 2.2 Go / No-Go 判定标准（写入 `docs/adr/0004-p2-backtrader-go-no-go.md`）
| 判定项 | Go（继续使用 Backtrader） | No-Go（切换 NativeBacktestEngine） |
|---|---|---|
| 五场景逐事件对账 | 系统账本与 `order.executed`、现金、持仓 100% 一致，无无法消除的时序错配 | 任一事件无法在不污染领域层的前提下对齐 |
| 私有 API 侵入度 | 改动集中在 `adapters/backtrader`，不修改 site-packages 源码，不依赖不稳定的私有回调顺序 | 需 monkey-patch Backtrader 核心循环、重写 `Cerebro` 或大量访问私有成员 |
| 撮合可控性 | 提交前 + 撮合一律可调用 `MarketRuleSet`，可在成交前拦截一字板/停牌 | `notify_order` 成为唯一拦截点，无法阻止违规成交进入内部现金/持仓 |
| 资源消耗 | 实测内存与耗时在团队可接受范围内并记录基线 | 内存/耗时超出可接受范围且无配置级优化手段 |
| 许可与维护 | 仅内部自用，GPL-3.0 风险可控，上游维护状态已记录 | 出现对外分发需求或关键 bug 无法修复 |

**决议执行（二选一，不双轨维护）**：
- 若判定 **Go**：实现 `adapters/backtrader/`，`_daily_matcher.py` 作为共享撮合组件注入自定义 Broker；`execution/_engine_native.py` 仅保留端口转发或删除，P5 日终回放默认使用 `backtrader`。
- 若判定 **No-Go**：冻结 `adapters/backtrader/`，在 `execution/_engine_native.py` 实现同一 `BacktestEngine` 协议的 `NativeBacktestEngine`（事件循环复用 M09/M10 与 `_daily_matcher.py`），P5 日终回放默认使用 `native`。
后续所有模块只依赖 `BacktestEngine` 端口，不感知底层引擎选型。

---

## 3. M09 `rules`：市场规则库与成本模型

### 3.1 契约（`execution/contracts.py` 与 `domain/rules.py`, `domain/cost.py`）

```yaml
# examples/rules/fixtures/cn_market_rules.yaml
# 匹配语义：risk_warning 为布尔精确匹配（缺省 false），匹配优先级 = 精确字段数最多 + 生效区间最具体；仍并列才报 AMBIGUOUS
rules:
  - id: cn_mainboard_regular_pre_20260706
    exchange: XSHG
    board: main
    asset: equity
    risk_warning: false
    effective_from: "2020-01-01T00:00:00+08:00"
    effective_to: "2026-07-06T00:00:00+08:00"
    source_reference: "SSE Trading Rules (pre-2026 revision)"
    price_limit:
      type: percentage_of_reference_close
      pct: 0.10
      exceptions: [first_five_sessions_after_ipo, relisting_first_session]
    price_limit_reference: previous_close_adjusted
    buy_lot: {min: 100, step: 100}
    sell_lot: {min: 1, step: 1, odd_lot_clearance_below_min: true}
    t_plus_sellable: 1
    bonus_share_sellable_lag_sessions: 1     # 送转股到账后可卖日（按登记/到账规则实测核验）
    auction_schedule: {open_submit: "09:15", open_match: "09:25", open_no_cancel_from: "09:20", continuous_start: "09:30", close: "15:00"}
    fees: {commission_bps: 3.0, min_commission_cny: "5.00", stamp_tax_sell_bps: 5.0, transfer_fee_bps: 0.1, rounding: "ROUND_HALF_UP_0.01_PER_FILL"}

  - id: cn_mainboard_regular_post_20260706
    exchange: XSHG
    board: main
    asset: equity
    risk_warning: false
    effective_from: "2026-07-06T00:00:00+08:00"
    effective_to: null
    source_reference: "SSE 2026-04-24 revision / SZSE 深证上〔2026〕551 号"
    price_limit: {type: percentage_of_reference_close, pct: 0.10, exceptions: [first_five_sessions_after_ipo, relisting_first_session]}
    price_limit_reference: previous_close_adjusted
    buy_lot: {min: 100, step: 100}
    sell_lot: {min: 1, step: 1, odd_lot_clearance_below_min: true}
    t_plus_sellable: 1
    bonus_share_sellable_lag_sessions: 1
    auction_schedule: {open_submit: "09:15", open_match: "09:25", open_no_cancel_from: "09:20", continuous_start: "09:30", close: "15:00"}
    after_hours_fixed_price: {enabled: true, start: "15:05", end: "15:30", applies_to: [all_a_shares, etf]}  # 首期回测默认不使用盘后定价成交
    fees: {commission_bps: 3.0, min_commission_cny: "5.00", stamp_tax_sell_bps: 5.0, transfer_fee_bps: 0.1, rounding: "ROUND_HALF_UP_0.01_PER_FILL"}

  - id: cn_mainboard_risk_warning_pre_20260706
    exchange: XSHG
    board: main
    asset: equity
    risk_warning: true
    effective_from: "2020-01-01T00:00:00+08:00"
    effective_to: "2026-07-06T00:00:00+08:00"
    source_reference: "SSE 2026-04-24 revision notice (c_20260424_10816474)"
    price_limit: {type: percentage_of_reference_close, pct: 0.05}
    buy_lot: {min: 100, step: 100}
    sell_lot: {min: 1, step: 1, odd_lot_clearance_below_min: true}
    t_plus_sellable: 1

  - id: cn_mainboard_risk_warning_post_20260706
    exchange: XSHG
    board: main
    asset: equity
    risk_warning: true
    effective_from: "2026-07-06T00:00:00+08:00"
    effective_to: null
    source_reference: "SSE 2026-04-24 / SZSE 深证上〔2026〕551 号"
    price_limit: {type: percentage_of_reference_close, pct: 0.10}
    buy_lot: {min: 100, step: 100}
    sell_lot: {min: 1, step: 1, odd_lot_clearance_below_min: true}
    t_plus_sellable: 1

  - id: cn_star_market_v1
    exchange: XSHG
    board: star
    asset: equity
    risk_warning: false               # 科创板风险警示股票涨跌幅仍为 20%，另配 risk_warning: true 同限幅条目
    effective_from: "2019-07-22T00:00:00+08:00"
    effective_to: null
    source_reference: "SSE STAR Market Trading Rules / CSRC 投教：申报>=200股，超过按1股递增；余额<200股一次性卖出"
    price_limit: {type: percentage_of_reference_close, pct: 0.20, exceptions: [first_five_sessions_after_ipo]}
    buy_lot: {min: 200, step: 1}
    sell_lot: {min: 200, step: 1, odd_lot_clearance_below_min: true}
    t_plus_sellable: 1

  - id: cn_chinext_v1
    exchange: XSHE
    board: chinext
    asset: equity
    risk_warning: false               # 创业板 ST/*ST 涨跌幅仍为 20%
    effective_from: "2020-08-24T00:00:00+08:00"
    effective_to: null
    source_reference: "SZSE ChiNext Trading Rules"
    price_limit: {type: percentage_of_reference_close, pct: 0.20, exceptions: [first_five_sessions_after_ipo]}
    buy_lot: {min: 100, step: 100}
    sell_lot: {min: 1, step: 1, odd_lot_clearance_below_min: true}
    t_plus_sellable: 1

  - id: cn_bse_v1
    exchange: XBSE
    board: main
    asset: equity
    risk_warning: false
    effective_from: "2021-11-15T00:00:00+08:00"
    effective_to: null
    source_reference: "BSE Trading Rules"
    price_limit: {type: percentage_of_reference_close, pct: 0.30, exceptions: [ipo_first_session]}
    buy_lot: {min: 100, step: 1}      # 北交所 100 股起报，按 1 股递增（以交易所最新规则核验）
    sell_lot: {min: 1, step: 1, odd_lot_clearance_below_min: true}
    t_plus_sellable: 1
```

```python
class OrderRequest(BaseModel):
    order_id: str
    account_id: str
    instrument_id: str
    side: Literal["buy", "sell"]
    order_type: Literal["limit", "market_sim"]
    quantity: int
    limit_price: Decimal | None
    submitted_at: AwareDatetime
    session_phase: Literal["pre_open", "open_auction", "open_no_cancel", "continuous", "closed"]
    rule_context: dict[str, Any]       # board, is_risk_warning, listed_sessions, is_relisting

class RuleDecision(BaseModel):
    order_id: str
    status: Literal["accepted", "adjusted", "rejected"]
    reason_code: str | None            # RULE_SUSPENDED, RULE_LIMIT_UP_LOCKED, RULE_SELLABLE_INSUFFICIENT, RULE_LOT_INVALID...
    rule_id: str
    original_quantity: int
    adjusted_quantity: int | None      # 如卖出超出可卖量时截断到合法数量
    adjusted_price: Decimal | None     # 限价超出涨跌停时的处理（默认拒绝，不隐式改价）
    message: str

class CostModelSnapshot(BaseModel):
    envelope: ArtifactEnvelope
    cost_model_id: str                # cn_equity_cost_v1
    fee_schedule_id: str
    slippage_model: dict[str, Any]    # {type: "fixed_bps", bps: 5} 或按板块/流动性分档表
    impact_model: dict[str, Any]      # {type: "participation_cap", max_participation: 0.10, adv_window: 20}
    fallback_policy: dict[str, Any]   # 缺 ADV/波动率时的保守值或标记不可交易
```

### 3.2 规则匹配与固定检查顺序（`execution/_rule_registry.py`, `_rule_checks.py`）
1. **规则选择**：按 `(exchange, board, asset, risk_warning, session_date ∈ [effective_from, effective_to))` 匹配规则。`risk_warning` 缺省为 `false`（布尔精确匹配，不作为通配符）；若存在多条候选，按「精确匹配字段数最多 → `effective_from` 最晚」取优先级最高者，仍并列才报 `RULE_REGISTRY_AMBIGUOUS`；无匹配报 `RULE_NOT_FOUND`（退出码 `2`）。回测按交易日选择规则，禁止用当前规则覆盖历史。
2. **委托生成前置约定**：`PositionDiff` 在生成 `OrderRequest` **之前**先按 `buy_lot` 对买入目标股数向下取整；M09 对买入数量违规一律拒绝，不隐式改单。因此现金检查基于**取整后的委托数量**（S4 的 `10,050` 元先取整为 `1,000` 股，金额 `10,000 + 5 = 10,005 <= 10,050`，不会因未取整的 `1,005` 股被误拒）。
3. **固定检查顺序**（短路返回首个失败原因，全部检查纯函数、无副作用）：
   1. **权限与状态**：账户/策略是否有该市场交易权限；证券是否停牌（`is_suspended`）→ `RULE_SUSPENDED`；未知状态 → `RULE_STATUS_UNKNOWN`（拒绝）。
   2. **价格与限价**：买入限价 `> up_limit` 或卖出限价 `< down_limit` → `RULE_PRICE_OUT_OF_BAND`；集合竞价锁单判定由撮合器基于**竞价时点可见信息**执行（禁止用全天 `high/low` 判定开盘锁单）。
   3. **数量单位**：买入按 `buy_lot`（主板 `100` 起、`100` 递增；科创板 `200` 起、`1` 递增）→ 违规报 `RULE_LOT_INVALID`；卖出单笔低于 `sell_lot.min` 时，仅当满足 `odd_lot_clearance_below_min`（清仓或科创板持仓余额 `< 200` 股一次性卖出）才接受，否则报 `RULE_LOT_INVALID`。
   4. **可卖量与现金**：卖出数量 `> sellable_quantity` 时，**默认截断超出部分、保留合法数量**（`status="adjusted"`，`adjusted_quantity=sellable_quantity`，记 `RULE_SELLABLE_INSUFFICIENT`；若可卖量为 `0` 则 `rejected`）；仅当配置 `sellable_shortfall: "reject_all"` 时才整单拒绝。买入成交金额 + 预估费用 `> available_cash` → `RULE_INSUFFICIENT_CASH`。
   5. **单笔/累计限额**：单笔股数/金额上限、当日同标的累计委托上限 → `RULE_ORDER_SIZE_LIMIT`。
   6. **参与率与风控**：委托金额相对当时可见 `ADV_20` 的比例超过 `max_participation` → `RULE_PARTICIPATION_CAP`；触及授权集中度/敞口限制 → `RULE_MANDATE_BREACH`。
4. **限价舍入**：涨跌停价按 `previous_close_adjusted` 计算后 `ROUND_HALF_UP` 到 `0.01 CNY`（A 股最小变价），舍入规则写入 `MarketRuleSet`。

### 3.3 成本模型（`execution/_cost_model.py`）
- **制度性费用与取整**：按每笔成交分项以全精度计算，再按 `ROUND_HALF_UP` 取整到 `0.01 CNY`（以规则版本 `fees.rounding` 为准）：
  - `commission = max(min_commission, round_half_up(notional * commission_bps / 1e4, 0.01))`（买卖双向）；
  - `stamp_tax = round_half_up(notional * stamp_tax_sell_bps / 1e4, 0.01)`（仅卖出，按生效日期读取税率）；
  - `transfer_fee = round_half_up(notional * transfer_fee_bps / 1e4, 0.01)`（按规则版本适用交易所）；
  - 全精度合计与分项取整合计之差记入 `fee_rounding_adjustment`，确保分项之和与账本 `FeeCharged` 逐分一致。
- **滑点**：固定 bps 或按板块 × 流动性分档表；买入成交价 `raw_price * (1 + slippage_bps/1e4)`，卖出 `raw_price * (1 - slippage_bps/1e4)`，且成交价不得突破对应撮合阶段允许的价格范围与委托限价（超出则按边界截断或拒绝，政策显式声明）。
- **冲击与参与率**：首期采用参与率上限 `|fill_qty| <= max_participation * ADV_20_shares`（ADV 必须来自 `DataPortalView` 当时可见窗口）；二期平方根冲击模型保留接口但默认关闭。
- **缺失处理**：缺 ADV 或波动率时按 `fallback_policy` 取保守值并打 `warning`；无保守值时该标的当期标记不可交易（`COST_ADV_UNAVAILABLE`）。
- **输出**：`CostBreakdown` 分列 `commission, stamp_tax, transfer_fee, fee_rounding_adjustment, slippage, impact, total_explicit, total_estimated`，分项合计与账本 `FeeCharged` 完全一致。

### 3.4 Fixture 与验收（`examples/rules/`）
- **规则变更**：同一主板风险警示标的 `XSHG:600010`，昨收 `10.00`：`2026-07-03`（周五）买入限价 `10.51` → 拒绝（涨停 `10.50`，`pct=0.05`）；`2026-07-06`（周一）买入限价 `10.60` → 接受（涨停 `11.00`，`pct=0.10`）；普通主板标的同日验证 `after_hours_fixed_price` 生效前后版本切换。
- **板块覆盖**：创业板 `XSHE:300004`（含 ST 状态）涨跌幅均为 `20%`；北交所 `XBSE:920001` 涨跌幅 `30%`；退市整理期标的按单独规则条目校验。
- **科创板数量**：`XSHG:688001` 买入 `199` 股 → `RULE_LOT_INVALID`；买入 `200` 股、`201` 股 → 接受；持有 `201` 股时卖出 `50` 股 → `RULE_LOT_INVALID`，一次性卖出 `201` 股 → 接受；持仓因送转剩 `199` 股时一次性卖出 `199` 股 → 接受。
- **部分可卖截断**：持有 `300` 股（可卖 `100` 股、`today_bought=200`），委托卖出 `300` 股 → `adjusted_quantity=100`，剩余 `200` 股保留。
- **费用取整**：成交金额 `12,345.67 CNY`、佣金万 `2.5` → 全精度 `3.0864` → 取整 `3.09`，触发最低 `5.00` 时记 `5.00`；过户费 `0.1 bps` 产生分以下金额时验证 `ROUND_HALF_UP` 与 `fee_rounding_adjustment` 对账为 `0`。
- **成本版本差异**：同一笔 `100,000 CNY` 卖出委托，在 `cost_v1`（佣金万 3 最低 5 + 印花税万 5）与 `cost_v2`（佣金万 2 + 滑点从 5bps 调为 10bps）下输出费用明细差异表，差额可由公式精确解释。

---

## 4. M10 `ledger`：事件溯源账本

### 4.1 契约（`ledger/contracts.py` 与 `domain/ledger.py`）

```python
class LedgerEvent(BaseModel):
    event_id: str                     # 全局唯一幂等键（如 fill_id / action_id+account_id）
    account_id: str
    event_type: Literal[
        "CashDeposited", "CashWithdrawn", "OrderAccepted", "CashReserved", "CashReleased",
        "PositionIntent", "SellableReserved", "SellableReleased",
        "FillEvent", "DividendReceivable", "DividendCredited", "ShareAdjusted",
        "RightsIssue", "FeeAdjusted", "DayEndSellableRollForward", "ValuationMarked", "AdjustmentEvent"
    ]
    occurred_at: AwareDatetime        # 业务发生时间
    effective_at: AwareDatetime       # 账务生效时间
    instrument_id: str | None = None
    quantity_delta: int = 0           # 正增负减
    sellable_delta: int = 0
    frozen_sellable_delta: int = 0    # 卖单/PositionIntent 冻结的可卖量（防止跨策略重复卖出）
    today_bought_delta: int = 0
    cash_delta: Decimal = Decimal("0")
    frozen_cash_delta: Decimal = Decimal("0")
    receivable_delta: Decimal = Decimal("0")
    amount: Decimal = Decimal("0")
    currency: str = "CNY"
    price: Decimal | None = None
    fees: dict[str, Decimal] = Field(default_factory=dict)
    source_ref: str                   # 成交号、公司行动事件 ID 或审批单号
    approval_ref: str | None = None   # AdjustmentEvent 必须提供
    before_summary: dict[str, Any] = Field(default_factory=dict)  # {cash_available, cash_frozen, position_qty, sellable_qty, frozen_sellable_qty}
    after_summary: dict[str, Any] = Field(default_factory=dict)   # 同上，提交前由归约器自动填充
    payload: dict[str, Any] = Field(default_factory=dict)

class AccountSnapshot(BaseModel):
    account_id: str
    as_of: AwareDatetime
    cash_available: Decimal
    cash_frozen: Decimal
    cash_withdrawable: Decimal
    positions: dict[str, int]         # instrument_id -> total_quantity
    sellable_quantities: dict[str, int]         # 未冻结的可卖量
    frozen_sellable_quantities: dict[str, int]  # 已被在途卖单/净额预留的可卖量
    today_bought: dict[str, int]
    receivables: dict[str, Decimal]
    cost_basis: dict[str, Decimal]
    market_value: Decimal
    nav: Decimal
    realized_pnl: Decimal
    unrealized_pnl: Decimal
    last_event_id: str
    event_count: int
```

### 4.2 存储与事务（`infrastructure/storage/metadata_db.py` + `ledger/_event_store.py`）
1. **SQLite WAL 单写者**：表结构：
   - `ledger_events(event_id TEXT PRIMARY KEY, account_id TEXT, seq INTEGER, occurred_at TEXT, effective_at TEXT, event_type TEXT, payload_json TEXT, payload_sha256 TEXT, UNIQUE(account_id, seq))`；
   - `account_snapshots(account_id TEXT, as_of TEXT, snapshot_json TEXT, last_event_id TEXT, PRIMARY KEY(account_id, as_of))`；
   - 开启 `PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;`。
2. **原子追加与归约**：每个事件在单个 `BEGIN IMMEDIATE` 事务内完成：校验 `event_id` 幂等（已存在且哈希相同则直接返回当前状态；已存在但哈希不同报 `LEDGER_DUPLICATE_EVENT_CONFLICT`）→ 校验前置余额/持仓/可卖量非负（当前一律禁止透支/卖空/超卖）→ 填充 `before_summary`/`after_summary` → 追加事件 → 更新内存归约器并持久化最新快照 → `COMMIT`。崩溃后可从最近快照 + 后续事件重放重建，结果逐分一致。
3. **共享事务上下文（`ports.UnitOfWork`）**：P5 要求订单状态迁移、资金/可卖量预留与账本更新在同一 SQLite 事务中原子提交。`application` 装配层注入 `infrastructure/storage/transaction.py` 实现的 `UnitOfWork`；`ledger` 与 `execution` 只依赖 `ports.UnitOfWork`，互不直接导入对方私有模块，也不导入 `infrastructure`。
4. **红冲与调整**：禁止 `UPDATE`/`DELETE` 已提交事件；纠错只能通过反向事件或带 `approval_ref` 的 `AdjustmentEvent`（无审批号报 `LEDGER_APPROVAL_REQUIRED`）。

### 4.3 核心业务规则（`ledger/_reducer.py`, `_corporate_action.py`, `_rollforward.py`）
- **冻结与成交**：
  - `OrderAccepted` + `CashReserved`（买单）：冻结预估金额 + 预估费用（`cash_available -= est`, `cash_frozen += est`）。
  - `OrderAccepted` + `PositionIntent` + `SellableReserved`（卖单/多策略净额预留）：`sellable_quantities -= qty`, `frozen_sellable_quantities += qty`，确保同一可卖量不会被其他策略或后续委托重复卖出；拒单/撤单时以 `SellableReleased` 释放。
  - `FillEvent`（买入）：`cash_frozen -= actual_cost + fee`，差额退回 `cash_available`；`positions += qty`，`today_bought += qty`，**`sellable` 不变**；按移动加权（默认）或先进先出（配置显式指定）更新 `cost_basis`（含买入费用）。
  - `FillEvent`（卖出）：`cash_available += proceeds - fee`，`positions -= qty`，`frozen_sellable_quantities -= qty`（未预留场景同步减 `sellable_quantities`）；实现盈亏 = `(price - cost_basis) * qty - fee`。
- **公司行动**：
  - 登记日收盘持有资格快照 → 除权日生成 `DividendReceivable`（应收现金）与 `ShareAdjusted`（送转/拆并股数量调整，成本基准按除权政策摊薄，可卖日按 M09 `bonus_share_sellable_lag_sessions` 结转）；
  - 到账日 `DividendCredited`：`receivable -= amt`, `cash_available += amt`（或 `cash_withdrawable` 按交收规则）；
  - 配股：记录配股资格、缴款冻结与到账，禁止与送转混同；
  - **防重复计算**：账本只按真实股数与现金事件记账，估值使用未复权原价；禁止把后复权价格乘原始股数计净值。
- **日终结转（`DayEndSellableRollForward`）**：按交易日历推进到下一交易日时，`sellable += today_bought`（扣除当日已卖与冻结），`today_bought = 0`；同时刷新 `cash_withdrawable`（A 股卖出资金 T 日可用、T+1 可取）。
- **估值（`ValuationMarked`）**：通过 `ports.PriceProvider` 获取当时可见未复权原价（由 `application` 绑定 `DataPortalView`，`ledger` 不导入 `data` 包）；停牌股使用 `ReturnSpec` 终值/最后可得估值政策并打标。

### 4.4 Fixture 与验收（`examples/ledger/`）
- **基础买卖与 T+1**：初始 `CashDeposited 10,000`；T 日以 `10` 买入 `100` 股、费用 `5` → `cash_available=8,995`、`positions=100`、`sellable=0`、`today_bought=100`；T 日卖出 `1` 股报 `LEDGER_SELLABLE_INSUFFICIENT`；T+1 结转后 `sellable=100`，卖出 `100` 股成功。
- **卖单预留防重**：持有 `300` 股（均可卖），策略 A 卖单预留 `200` 股 → `sellable=100, frozen_sellable=200`；策略 B 再卖 `200` 股 → 被截断/拒绝，最多只能卖 `100` 股；撤单释放后恢复。
- **事件重放一致性**：同一事件序列从头重放与从快照增量重放得到完全相同的 `AccountSnapshot`，且每条事件 `before/after_summary` 连续衔接。
- **重复与乱序**：重复提交相同 `event_id` 不重复记账；`AdjustmentEvent` 缺少 `approval_ref` 被拒绝；卖出导致持仓为负被拒绝。
- **分红送转**：1000 股、每股派现 `0.50`、10 送 2 → 持仓 `1200` 股、应收 `500`、到账后现金增加 `500`。

---

## 5. M11 `backtest`：正式事件回放与双轨对照

### 5.1 接口与契约（`ports/backtest_engine.py`, `execution/contracts.py`）

```python
class BacktestTask(BaseModel):
    task_id: str
    strategy_ref: str                       # 已注册策略入口或冻结策略版本
    target_series_artifact_id: str          # 冻结 TargetPortfolio 序列的 artifact_id 引用（不内嵌大列表）
    snapshot_id: str
    universe_id: str
    calendar_id: str
    rule_registry_id: str
    cost_model: CostModelSnapshot
    initial_account: dict[str, Any]         # account_id, initial_cash_cny
    mandate: InvestmentMandate
    mode: Literal["backtest", "shadow"] = "backtest"  # shadow：只产决策与假设成交，不送单、不计入正式净值审批
    execution_config: dict[str, Any]        # auction_participation | continuous_open, max_participation；引擎由装配层按 ADR 0004 注入

class BacktestEngine(Protocol):
    def run(self, task: BacktestTask) -> BacktestReport: ...

class BacktestReport(BaseModel):
    envelope: ArtifactEnvelope
    engine_name: str                        # backtrader / native
    decisions_uri: str
    orders_uri: str
    fills_uri: str
    ledger_uri: str
    nav_series_uri: str
    cost_breakdown: dict[str, Any]
    reconciliation: dict[str, Any]          # 逐事件对账结果，mismatch_count 必须为 0
    pit_checks: dict[str, Any]
    comparison: dict[str, Any]              # 与 M08 向量化结果差异分解
    metrics: dict[str, Any]                 # total_return, annual_return, sharpe, max_drawdown, calmar...
```

### 5.2 事件循环与仿真时钟（`execution/_engine_native.py` 与 `adapters/backtrader/engine.py`）
每个交易日严格按以下顺序推进（`SimulationClock`）：
```text
1. 盘前刷新：刷新交易日历、持仓可卖量（T+1 结转）、在途订单、账户资金与当日规则版本
2. 可见切片：DataPortal.view(snapshot_id, decision_time=当日决策时点, policy)
3. 决策读取：仅在调仓日读取已冻结 TargetPortfolio；非调仓日持仓随价格漂移
4. 组合转换：PositionDiff（目标权重 × 当时估值资产 → 目标股数 → 买入整手向下取整 → 差额委托）
5. 盘前风控：M09 MarketRuleSet.check（权限/状态 → 价格/限价 → 数量单位 → 可卖量/现金 → 限额 → 参与率）
6. 竞价/开盘撮合：若 auction_participation，在 09:15–09:25 集合竞价申报时段内提交合规订单（09:20–09:25 不可撤单）参与 09:25 撮合；否则 09:30 连续竞价成交，禁用开盘价
7. 盘中/收盘撮合与成交回报：FillEvent / Reject / Expire → M10 Ledger 原子记账
8. 日终估值与对账：账本快照 vs 引擎内部现金/持仓逐事件核对，不一致立即终止（LEDGER_RECONCILIATION_MISMATCH）
9. 盘后决策（若当日为调仓信号日）：先调用 assert_session_ready(T, required_datasets) 确认 T 日行情已质检落库（未就绪则跳过本次调仓并报警），再生成下一期 TargetPortfolio
```
**`mode="shadow"` 运行语义（架构 §5.2）**：与 `backtest` 共用同一事件循环与规则检查，但产物 `mode="shadow"`，仅输出每期决策、假设委托/成交与虚拟账本对照，不修改正式账户、不作为可交易授权凭证；用于因子/模型/策略生命周期中的 `Shadow` 观察期。

### 5.3 无前视保守日 bar 撮合器（`execution/_daily_matcher.py`）
**核心原则：严格分离「委托生成时可见信息」「撮合时点市场事件」「收盘后才能确认的全天行情」**。日线不含盘中路径与集合竞价逐笔队列，因此撮合器按以下保守规则执行，并在报告中标记 `approximation="daily_bar_conservative"`：
- **集合竞价 / 开盘成交（09:25）**：
  - 只允许使用竞价时点已知信息（昨收、当日适用涨跌停价、停牌状态、委托限价、竞价阶段可见的参考价/匹配量——若数据集提供）。
  - **禁止用全天 `high/low/volume` 判定开盘成交**：若 `open == up_limit`，无法从日线确认 09:25 竞价有对手方卖单，保守处理为**开盘买入不成交**（即使下午开板 `low < high`，也**不得**追溯按 `open` 成交）；同理 `open == down_limit` 时开盘卖出不成交。
  - 若 `open != up_limit`（买单）或 `open != down_limit`（卖单），且委托限价覆盖 `open`（含滑点），允许按开盘价成交。
  - 注意上交所交易规则第 4.1.2 条：集合竞价不能产生开盘价时，开盘价由连续竞价产生；当日 `open` 来自连续竞价时，只有 `continuous_open` 模式才允许按开盘价成交，`auction_participation` 模式记未成交。
  - 开盘成交量参与率上限使用 **PIT ADV** 的保守比例（如 `<= max_participation * ADV_20_shares * open_auction_share`，默认 `open_auction_share=0.10`），**禁止使用当日 `bar.volume_shares`**；有真实集合竞价成交量字段时才允许用竞价成交量。
- **连续竞价日内成交（EOD 日频近似）**：对 09:30 后提交的订单，在明确的「日内单一路径假设」（默认保守路径：先开→低→高→收或按订单方向取不利路径，配置显式声明）下，若限价落在当日 `[low, high]` 可达范围内则允许成交，成交量受 `max_participation * bar.volume_shares` 约束。**不能仅因 `high == limit_up` 就拒绝盘中买入**（盘中可能开板）。该近似只用于日内订单，不回溯修改开盘阶段结果。
- **无前视验收测试（`test_open_fill_no_lookahead.py`）**：固定 09:25 开盘价与昨收，任意篡改当日 `high/low/close/volume` 或次日行情，开盘阶段已确认的订单状态、成交价格/数量、现金与持仓必须完全不变。
- **停牌**：`is_suspended=True` 或当日无成交 bar → 买卖均拒绝，持仓股数与估值按 M10 政策保持。
- **目标有效窗口与价格漂移**：执行时点价格偏离决策价超过 `InvestmentMandate.price_drift_threshold` 时，按授权执行 `recompute` / `skip` / `proceed_as_is`，并记录事件。

### 5.4 Backtrader 适配器约束（`adapters/backtrader/`）
1. `Strategy.next()` 只读取当前已结束 bar；盘前/竞价订单通过自定义 `Broker` 提交队列处理。
2. **双重风控**：提交前调用 M09 `MarketRuleSet.check`；自定义 `Broker` / 撮合扩展点在成交前再次调用同一规则接口。`notify_order` 只负责把 Backtrader 通知映射为领域事件并触发外部账本核对，**不作为唯一成交前拦截器**。
3. 所有 A 股特有逻辑（T+1、一字板、整手、公司行动）通过组合 M09/M10 服务实现，禁止在策略子类中散落补丁。
4. 逐事件比对 `order.executed`、Backtrader `getcash()`/`getposition()` 与 M10 `AccountSnapshot`；任何差异立即抛出 `LEDGER_RECONCILIATION_MISMATCH` 并终止回测。

### 5.5 回测报告与 M08 双轨差异归因（`execution/_report.py`, `_reconcile.py`）
`BacktestReport` 输出以下 Parquet 表与汇总 JSON：
- `decisions`：每次决策的 `decision_time, snapshot_id, universe_id, visible_max_time, target_artifact_id, pit_status`；
- `orders`：委托、规则版本、风控结果、拒绝/调整原因、状态迁移；
- `fills`：`fill_id, order_id, instrument_id, fill_time, price, quantity, fees_json, slippage_bps, participation_rate, matcher_source`；
- `ledger`：每日现金（可用/冻结/可取）、持仓、可卖量、应收权益、费用、市值、净值；
- `nav_series` / `returns` / `drawdown`：日净值、收益率、回撤序列与最大回撤区间；指标用 `empyrical-reloaded` 计算（无风险利率显式配置，默认 `0.0`）；
- `cost_breakdown`：佣金、印花税、过户费、滑点、未成交机会成本（仅归因展示）；
- `reconciliation`：逐事件对账计数、差异明细（必须为空）、期末现金/持仓核对；
- `pit_checks`：是否读取未来 bar、未成熟标签、错误规则版本（任一发生即失败）；
- `comparison`：与 M08 `ScreeningReport` 对比，采用**逐项叠加开关法（stepwise toggle）**将净值/收益差额分解为可加和的边际贡献：以 M08 向量化近似为基准状态 $S_0$，按固定顺序每次只开启一个差异源得到 $S_1, \dots, S_7$，第 $k$ 项贡献 $= \text{NAV}(S_k) - \text{NAV}(S_{k-1})$，并同时输出反向顺序的 Shapley 均值作为交互项敏感性参考：
  1. `signal_vs_fill_timing`（信号时点/成交时点）；
  2. `limit_and_suspension`（涨跌停与停牌未成交）；
  3. `t_plus_1_sellable`（T+1 可卖限制）；
  4. `cash_and_lot_rounding`（现金残余与整手取整）；
  5. `fees_and_slippage`（真实费用模型与滑点差）；
  6. `corporate_action`（复权/公司行动口径）；
  7. `benchmark_basis`（基准口径）；
  8. `unexplained_residual = NAV(M11) - NAV(S_7)`（因 $S_7$ 已开启全部真实约束，必须等于 `0` 或在浮点容差 `1e-8` 内；超过阈值视为回测缺陷，退出码 `1`）。

### 5.6 Fixture 与验收（`examples/backtest/`）
- **P2 五场景全集**：S1–S5 逐事件对账通过；另增**非一字开板对照**（盘中触及涨停但存在对手方，日内限价买单可按限价成交，与开盘竞价锁单区分）与**连续竞价开盘延迟**（09:30 后提交订单不能以开盘价成交）。
- **开盘无前视**：`test_open_fill_no_lookahead.py` 篡改 09:25 之后的 `high/low/close/volume`，开盘成交与账户状态完全不变；`open == up_limit` 且下午开板的样本，开盘竞价买单不成交。
- **停牌与未成交**：持仓股停牌期间股数不变；未买入的标的即使后续大涨也不贡献持仓收益。
- **逐笔还原净值**：用 `fills` + `ledger` 手工逐笔复算期末现金、持仓市值与净值，与 `BacktestReport` 一致（容差 `1e-8`）。
- **双轨对照**：对 P1 冻结的同一 `TargetPortfolio` 序列跑 M11，输出与 M08 的差异分解表，`unexplained_residual == 0`。
- **PIT 与规则版本**：篡改行情 `available_time` 为未来时间 → 回测终止报 `PIT_FUTURE_DATA_ACCESS`；跨 `2026-07-06` 回测自动切换 ST 限幅与普通主板版本。
- **`mode="shadow"`**：影子运行产出完整决策与假设成交记录，`mode="shadow"` 写入信封，不触碰正式账户余额。
- **五策略同引擎对照表（`_five_strategy_table.py`）**：对同池等权、20 日反转、12–1 动量、20 日低波、三因子等权五个策略，使用同一快照、股票池、调仓日历、初始资金与 M09 成本跑 M11，输出对照表：`| 策略 | 样本外净超额 | IR | 最大回撤 | 换手 | 成本 | 未成交率 |`，并按分年度与成本敏感性（0.5×/1×/2×）拆分。

---

## 6. 跨模块集成与 E2E（`tests/contracts/test_p2_chain.py`, `tests/e2e/test_p2_backtest_baseline.py`）

1. M09 + M10 独立契约：模拟成交事件流驱动账本，费用分项（含取整尾差）与 `CostModelSnapshot` 一致。
2. M08 真实产物 → M11：用 P1 的 `target_series_artifact_id` 替换固定样本，验证目标反序列化、生效窗口与授权检查。
3. M02/M03/M04 → M11：使用真实 `DataSnapshot` 与 `UniverseSnapshot` 驱动完整日频回放，复用 P1 的非空仓小池参数，确保有真实成交、费用与受限未成交。
4. 全 E2E 仅运行 ADR 0004 选定的唯一引擎，并用 pandas 独立核算脚本验证五场景与五策略对照表数值。

## 7. Agent 任务拆分（Handoff Task Cards）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T2.0** | **P2 前置决策门**：最小 M09+M10 原型 + Backtrader 五场景探针 + 私有 API 清单 + 资源实测 + ADR 0004 决议 | P0 | 否（阻塞 M11 引擎实现） |
| **T2.1** | 实现 M09 `rules`：YAML 注册表（主板前后版本/创业板/科创板/北交所/退市整理期）、特异性匹配、固定检查顺序（先取整后现金、T+1 默认截断）、分项取整成本模型 `CostModelSnapshot`、examples/tests | P0 | 与 T2.2 并行 |
| **T2.2** | 实现 M10 `ledger`：SQLite WAL 事件存储、`UnitOfWork` 接入、原子归约器、`PositionIntent` 与冻结可卖量、`before/after_summary`、T+1 结转、公司行动、`PriceProvider` 估值、重放核对、examples/tests | P0 | 与 T2.1 并行 |
| **T2.3** | 实现共享撮合与报告层：无前视 `_daily_matcher.py`（竞价/日内分离）、逐事件对账、empyrical 指标、逐项叠加开关差异分解 | T2.0, T2.1, T2.2 | 否 |
| **T2.4** | 实现 M11 唯一正式引擎（按 T2.0 决议二选一）、`mode=shadow`、BacktestReport、五策略同引擎对照表、examples/tests | T2.3 | 否 |
| **T2.5** | Tier 2 契约测试、开盘无前视测试、Tier 3 双轨基线 E2E、性能与内存基线记录、阶段验收 | T2.4 | 否 |

## 8. 阶段完成检查清单

- [ ] `docs/adr/0004-p2-backtrader-go-no-go.md` 已签字落盘，只实现并维护选定的唯一引擎，引擎选择对上层透明。
- [ ] 业务包 `execution`、`ledger` 未直接导入 `backtrader`、`infrastructure` 或 `data`；`uv run lint-imports` 通过。
- [ ] 所有订单经过“提交前 + 撮合前”双重规则检查；买入先取整再查现金，卖出可卖不足默认截断。
- [ ] 账本事件含 `PositionIntent`、冻结可卖量与 `before/after_summary`，幂等不可篡改，重放结果一致；回测逐事件对账差异为 `0`。
- [ ] 开盘成交不依赖全天 `high/low/volume`，`test_open_fill_no_lookahead.py` 通过。
- [ ] M11 与 M08 的差异 100% 分解到具体经济来源，`unexplained_residual` 在容差内；五策略同引擎对照表已产出。
- [ ] 3 个模块 `verify` / `test` 全部离线通过。
