# Phase 3 实施方案：版本化 A 股规则库、未复权事件账本与原生日频回测

> 对应包：`src/qw/backtest/`
> 配套架构：[`docs/quant-workspace.md`](../quant-workspace.md) §6、[ADR-0004](../adr.md#adr-0004)

---

## 0. 阶段目标、边界与出口门禁

### 0.1 目标
1. 实现按 **交易所 × 板块 × 是否 ST × 生效日期区间** 版本化的 A 股市场规则库（`rules.py`）与费用/滑点/参与率模型（`cost.py`）。
2. 实现**未复权事件溯源账本**（`ledger.py`），严格区分现金、持仓股数、T+1 `sellable_shares` / `today_bought`、应收股息与除权送转，每日收盘强断言会计恒等式。
3. 实现**无前视保守日 bar 撮合器**（`matcher.py`）与 **原生 A 股日频回测引擎**（`engine.py`，约 400–600 行），与 Phase 4 实盘共享同一套规则与账本代码。
4. 实现回测绩效报告与 **Qlib 理论无摩擦曲线 vs 真实个人账户净值的瀑布差异归因**（`report.py`）。

### 0.2 明确不做（Non-goals）
- **完全不引入 Backtrader**（无 `adapters/backtrader`、无 P2 Go/No-Go 探针、无 GPL-3.0 依赖）；
- 不做盘中分钟线或逐笔盘口排队撮合；
- 不做融券做空、融资杠杆、衍生品保证金。

### 0.3 出口门禁（全部满足才进入 Phase 4）
1. `uv run pytest tests/backtest` 全绿；
2. **第一道校验（5 场景黄金手工算例）**：S1(T+1)、S2(停牌锁仓)、S3(一字涨跌停无日内前视)、S4(整手 + 5 元最低佣金)、S5(除权分红 + 10 送 2) 全部与手工独立计算精确到 `0.01 CNY`；
3. **第二道校验（防未来函数扰动）**：篡改 `T` 日之后的全部行情与公司行动，断言截至 `T` 日的委托、成交、账本现金/持仓与净值逐字节不变；
4. **第三道校验（无摩擦双轨对账）**：在无摩擦配置（无限流动性、允许碎股、零费用滑点、无涨跌停、无分红）下，原生回测引擎净值与向量化/Qlib 理论分段收益曲线误差 `< 1e-6`；打开 A 股规则后，差异瀑布各分项之和能完整解释净值差额；
5. **性能实测门禁**：在常规单核开发机（8GB+ 内存）上，合成或真实 5,000 只股 × 10 年（~2,400 交易日）月度/周度调仓回测 **总耗时 `< 30s`（目标 `< 10s`）、峰值内存 `peak_rss_mb < 2,048 MB`**（写入 `run_meta.json`）。

---

## 1. 文件清单

```text
config/
  cn_market_rules.yaml           # 版本化 A 股规则表（含 2026-07-06 ST 5%→10%、2023-08-28 印花税减半、科创板 200+1）
  backtest_200k.yaml             # 20 万个人资金默认回测配置
src/qw/backtest/
  __init__.py
  rules.py                       # RuleRegistry、规则匹配与订单合法性校验
  cost.py                        # 费用精确取整（5 元最低佣金/印花税/过户费）、滑点与参与率
  ledger.py                      # EventSourcedLedger、AccountSnapshot、除权送转、T+1 结转与恒等式校验
  matcher.py                     # 无前视保守日 bar 撮合器
  engine.py                      # NativeDailyBacktestEngine（4 步日循环）
  report.py                      # 绩效指标（CAGR/Sharpe/MaxDD/Calmar/换手/费用占比）与双轨瀑布差异归因
  cli.py                         # qw backtest run / compare
tests/
  backtest/
    test_rules_and_cost.py
    test_ledger_accounting.py
    test_five_golden_scenarios.py
    test_no_lookahead.py
    test_engine_and_attribution.py
```

---

## 2. 核心规则与算法细节

### 2.1 版本化 A 股市场规则（`config/cn_market_rules.yaml` + `rules.py`）

匹配维度：`(exchange, board, is_st, trade_date)`（及上市交易日序号用于新股无涨跌幅豁免），优先级 = 精确字段数最多 + 生效区间 `[effective_from, effective_to)` 最具体；若无匹配或存在歧义直接报错（`RULE_NOT_FOUND` / `RULE_AMBIGUOUS`），禁止静默回落默认常量。

必须内置并通过单测的真实历史规则版本（依据沪深北交易所《交易规则》及中国结算/财政部公告）：
1. **沪深主板普通股**（`XSHG/XSHE`, `main`, `is_st=false`）：涨跌幅 `10%`，`T+1`；
   - **买入**：最小 `100` 股、步长 `100` 股；
   - **卖出**：持有整手（`100` 股整数倍）时必须按 `100` 股整数倍申报；持有含零股时，不足 `100` 股的零股尾数须单独一次性卖出或与整手合并一次性卖出，不得拆分零股。
2. **沪深主板风险警示（ST/*ST）**：
   - `[1998-04-22, 2026-07-06)`：涨跌幅 **`5%`**（1998-04-22 沪深交易所正式实施 ST 制度）；
   - `[2026-07-06, null)`：涨跌幅 **`10%`**（上交所 2026-04-24 / 深交所深证上〔2026〕551 号修订）。
3. **创业板**（`XSHE`, `chinext`）：`[2020-08-24, null)` 涨跌幅 `20%`（含 ST），之前普通 `10%` / ST `5%`；买卖数量规则同沪深主板（`100/100` + 零股一次性卖出）。
4. **科创板**（`XSHG`, `star`）：涨跌幅 `20%`（含 ST）；**买/卖单笔均不小于 `200` 股、超过 `200` 股按 `1` 股递增**；卖出余额不足 `200` 股时须一次性申报卖出（且非清仓卖出后不得刻意拆分出低于 `200` 股的非法零股，遵循上交所交易规则第 6.1.7 条）。
5. **北交所**（`XBSE`, `bse`）：涨跌幅 `30%`；**买/卖单笔均不小于 `100` 股、超过 `100` 股按 `1` 股递增（`100+1`）**；卖出余额不足 `100` 股时须一次性申报卖出（遵循北交所交易规则，非 `100/100`）。
6. **IPO 新股上市初期涨跌幅豁免**（按板块及生效日期分版本）：
   - 科创板（`2019-07-22` 起）、创业板（`2020-08-24` 起）、沪深主板（`2023-04-10` 全面注册制起）：首次公开发行上市**前 5 个交易日**无价格涨跌幅限制（此前的 2014 年新股规则区间内沪深主板/创业板上市首日为 `+44% / -36%` 限制）；
   - 北交所（`2021-11-15` 起）：向不特定合格投资者公开发行并上市的股票**仅上市首日（1 个交易日）**无涨跌幅限制，次日起 `30%`（精选层平移上市股票无首日豁免）。
7. **涨跌停价来源优先级与除权推导基准**：
   - 优先读取交易所权威 `stk_limit` 表（未复权）；新股无涨跌幅限制日明确标为 `unrestricted`（`up_limit=None, down_limit=None`）；
   - 当 `stk_limit` 缺失按 `derive_in_backtest` 推导时，基准价优先取 `daily.pre_close`（Tushare 官方定义为除权后昨收）；若仍缺失，必须按沪深交易所标准除权（息）参考价公式 **`round_half_up((prev_close - cash_div_per_share) / (1 + bonus_ratio), 0.01)`** 计算基准价，再按 `round_half_up(ref_close * (1 ± band), 0.01)` 得出涨跌停价，并记录来源标记（`exchange_table` / `derived_pre_close` / `derived_ex_ref` / `unrestricted` / `unavailable`）。
8. **印花税费率版本**：
   - `[2008-09-19, 2023-08-28)`：卖出单边 `0.001`（千分之 1）；
   - `[2023-08-28, null)`：卖出单边 **`0.0005`**（万分之 5）。
9. **过户费历史版本**（中国结算公告，双边收取，`ROUND_HALF_UP` 至 `0.01 CNY`）：
   - `[2015-08-01, 2022-04-29)`：沪深 A 股 **`0.00002`**（`0.02‰`），北交所 A 股 **`0.000025`**（`0.025‰`）；
   - `[2022-04-29, null)`：沪深北 A 股统一下调为 **`0.00001`**（`0.01‰`）。
10. **佣金**（用户可在配置中覆盖券商费率）：
    - 默认双边 `0.00015`（万 1.5），**单笔最低 `5.00 CNY`**（分项计算后 `ROUND_HALF_UP` 至 `0.01 CNY`，再取 `max(min_commission, rounded_commission)`）。

### 2.2 固定订单检查顺序（`rules.py`）

每笔 `OrderIntent` 严格按以下顺序检查，返回 `RuleDecision(accepted, reason_code, adjusted_qty)`：
1. 账户与交易权限（现金账户禁止裸卖空）；
2. 证券交易状态（开盘停牌拒单；盘前已知无有效行情拒单）；
3. 价格与涨跌停限价合法性（无涨跌幅限制日豁免）；
4. 卖出检查 `sellable_shares`（超额部分截断或拒绝并记 `RULE_SELLABLE_INSUFFICIENT`）；
5. 数量单位规则（沪深主板/创业板买 `100/100`、非清仓卖 `100` 步长或一次性带走完整零股尾数；科创板买卖 `>=200` 且步长 `1`；北交所买卖 `>=100` 且步长 `1`；各板块不足最小申报量的零股余额须一次性清仓）；
6. 买入检查真实可用现金是否覆盖 `qty * price + exact_fees`。

### 2.3 未复权事件溯源账本（`ledger.py`）

状态对象 `AccountSnapshot`：
- `cash: Decimal`（可用现金，精确到 `0.01 CNY`）
- `dividend_receivable: Decimal`（已除权尚未到账的应收现金股息）
- `positions: dict[str, Position]`（每只股维护 `total_shares: int`、`sellable_shares: int`、`today_bought: int`、`avg_cost: Decimal`）
- `nav: Decimal`、`realized_pnl: Decimal`、`unrealized_pnl: Decimal`、`cumulative_dividends: Decimal`、`cumulative_fees: Decimal`、`delist_writeoff_pnl: Decimal`

核心事件处理器（纯函数式状态迁移，每条事件写入事件表便于回放与对账）：
- `apply_day_start_roll(trade_date)`：`sellable_shares += today_bought; today_bought = 0`。
- `apply_corporate_action(div_event, trade_date)`（按 `(instrument_id, end_date, ex_date)` 幂等防重，重放不得重复入账）：
  - **股权登记日收盘后**记录合格持仓股数 `entitled_shares`（在 §2.5 步骤 3 收盘显式登记；若 Tushare 历史数据缺失 `record_date`，回退取 `calendar.shift(ex_date, -1)` 收盘持仓并记录 `record_date_inferred` 标记）；
  - **除权除息日盘前**：
    - 现金股息：`div_amt = quantize_001(entitled_shares * cash_div_per_share * (1 - dividend_tax_rate))`（`dividend.parquet` 存税前股息，`dividend_tax_rate` 默认 `Decimal("0.0")` 按税前入账，可选 `0.10`/`0.20` 做保守敏感性测算；首期不做逐笔 FIFO 持股天数阶梯红利税），记入 `cumulative_dividends += div_amt` 与 `dividend_receivable += div_amt`；若 `pay_date` 缺失或 `pay_date == ex_date` 则同日转入 `cash`（缺失时标记 `pay_date_estimated`），否则在 `pay_date` 盘前转入 `cash`；
    - 送转股：遵循中国结算整数股登记规则（A 股默认按全体股东尾数排序分配、**不**按美股惯例折现发放零碎股现金），单账户回测保守向下取整 **`added = int(entitled_shares * bonus_ratio)`**（在事件明细中记录舍去的 `dropped_fractional_shares` 供审计），`total_shares += added`，并保持持仓总成本不变更新 **`avg_cost = old_total_cost / new_total_shares`**；红股可卖日优先取 `div_event.div_listdate`，缺失时按沪深交易所惯例默认回退（**深市 `XSHE` 为 `ex_date`（R+1）、沪市 `XSHG` 为 `calendar.shift(ex_date, 1)`（R+2）**），于该日盘前结转为 `sellable_shares`；
- `apply_delist_event(instrument_id, trade_date, last_close)`：
  - A 股股票摘牌后转入老三板而非自动现金赎回；当持仓股到达 `stock_basic.delist_date` 仍未能在退市整理期清仓时，显式触发 `DELIST_EXIT` 事件移除持仓，按可配置保守回收率 `delist_recovery_ratio`（默认 `Decimal("0.0")`，全额计提退市核销损失；可选设置折价比率做敏感性测试）结算残值至 `cash`、将差额记入 `delist_writeoff_pnl`（不继续按过期最后收盘价永久虚增净值）。
- `apply_fill(fill_event)`：
  - 买入：`cash -= (fill_price * qty + total_fee)`，`total_shares += qty`，`today_bought += qty`，重算加权 `avg_cost`；断言 `cash >= 0`；
  - 卖出：`cash += (fill_price * qty - total_fee)`，`total_shares -= qty`，`sellable_shares -= qty`，累计 `realized_pnl`；断言 `sellable_shares >= 0`。
- `assert_accounting_identity(close_prices)`：
  - `expected_nav = cash + dividend_receivable + sum(pos.total_shares * close_prices[id])`
  - 强校验净值与累计盈亏恒等式闭合：`expected_nav - initial_cash == realized_pnl + unrealized_pnl + cumulative_dividends + delist_writeoff_pnl - cumulative_fees`（送转总成本守恒下，整数股截断自然由 `unrealized_pnl` 闭合），超 `0.01 CNY` 抛 `LEDGER_ACCOUNTING_MISMATCH`。

### 2.4 无前视保守日 bar 撮合器（`matcher.py`）

针对 `T-1` 盘后决策、`T` 日开盘执行的日频主路径（撮合器入参严格仅接收开盘可见字段，不接收当日全天 `high`/`low`/`close`/`volume`）：
- **开盘停牌拦截**：复用 Phase 1 `qw.data._pit_helpers.is_open_suspended(suspend_type, suspend_timing)`。非复牌记录的任一时段满足 `start <= 09:30 < end`，或时段缺失（含旧数据）/无法解析，均按开盘停牌拒绝买卖（`REJECT_SUSPENDED`）；无有效开盘行情也拒单。仅午后临停（如 `14:00-14:30`）不事后取消原本可在 `09:30` 成交的委托。不要用 `is_full_day_suspended` 代替开盘判定。
- **无前视一字板拦截（严格禁止看全天 `low`/`high` 倒推开盘成交！）**：
  - 当日为无涨跌幅限制新股（`up_limit is None` / `down_limit is None`）时跳过触板拦截；
  - 将未复权 `open` 与 `up_limit` / `down_limit` 统一以 `Decimal` `ROUND_HALF_UP` 量化至 `0.01` 元（A 股最小申报变动单位）后**精确比较**（**禁止使用 `0.01` 元容差**，避免错杀低于涨停价 1 分钱如 `10.99` vs `11.00` 的正常开盘买单）：
    - 买单：`open_q >= up_limit_q` → 直接拒单（`REJECT_LIMIT_UP_OPEN`），**即使全天后来开板 `low < up_limit` 也绝不能追溯按开盘价买入**；
    - 卖单：`open_q <= down_limit_q` → 直接拒单（`REJECT_LIMIT_DOWN_OPEN`）。
- **成交价与滑点**：
  - 买单 `fill_price = quantize_price(open * (1 + slippage_bps / 10_000))`（有 `up_limit` 时裁剪至 `min(up_limit, fill_price)`；若开盘未触板而叠加滑点后触及 `up_limit`，按 `up_limit` 成交）；
  - 卖单 `fill_price = quantize_price(open * (1 - slippage_bps / 10_000))`（有 `down_limit` 时裁剪至 `max(down_limit, fill_price)`）。
- **无前视成交量参与率上限（与 `CONTEXT.md` 铁律严格一致，且对齐送转股本）**：
  - **主路径严格使用截至 `T-1` 日已知的近 20 个有成交交易日均成交股数 `trailing_adv20_shares × max_participation`**（默认 `0.10`）作为单日单股最大可成交股数上限，**严禁在开盘撮合中使用 `T` 日全天 `bar.volume_shares` 事后倒推**；
  - **跨送转股本对齐**：若过去 20 个有成交日窗口内（含 `T` 日盘前已生效的除权事件）存在送转，须将历史未复权 `volume_shares` 乘以对应区间累积送转倍数 `∏(1 + bonus_ratio)` 折算至 `T` 日股本口径后再求均量（全程仅用盘前已知信息，零前视；若历史有成交日不足 20 日，可配置按实际有成交日数均量或跳过），且同一 `(trade_date, instrument_id)` 多笔成交累计计入当日参与率额度；
  - 仅在显式配置 `participation_basis="ex_post_bar_volume"` 做事后流动性敏感性压力测试时才读取当日 `bar.volume_shares`，报告必须显式标注 `ex_post_sensitivity_only`；超限按板块步长向下取整截断并记录未成交残余。

### 2.5 原生日频回测引擎（`engine.py`）与双轨归因（`report.py`）

```python
for trade_date in trading_days:
    # 1. 盘前：T+1 结转 + 当日除权/送转/派息到账 + 退市持仓处置
    ledger.apply_day_start_roll(trade_date)
    ledger.apply_corporate_actions_for_date(trade_date, dividends)
    ledger.apply_delistings_for_date(trade_date, stock_basic, last_known_prices)

    # 2. 开盘两阶段先卖后买：先撮合全部卖单并更新账本真实资金，再按卖后真实资金生成并撮合买单
    #    （杜绝卖单因跌停/停牌被拒或参与率截断后，后续买单连环触发 RULE_CASH_INSUFFICIENT）
    if pending_target is not None:
        sell_orders = build_sell_orders(pending_target, ledger.snapshot(), open_prices, rules, cost_model)
        for order in sell_orders:
            decision, fill = matcher.match(order, open_bars_today, rules, cost_model, ledger.snapshot())
            record_order_and_fill(decision, fill)
            if fill is not None:
                ledger.apply_fill(fill)

        buy_orders = build_buy_orders(
            pending_target,
            ledger.snapshot(),
            open_prices,
            rules,
            cost_model,
            allow_sell_proceeds_reuse=False,  # 已在卖单阶段真实入账
        )
        for order in buy_orders:
            decision, fill = matcher.match(order, open_bars_today, rules, cost_model, ledger.snapshot())
            record_order_and_fill(decision, fill)
            if fill is not None:
                ledger.apply_fill(fill)
        pending_target = None

    # 3. 收盘：登记当日股权登记日(record_date)合格持仓 + 估值 + 强断言会计恒等式
    ledger.snapshot_record_date_entitlements(trade_date, dividends)
    snap = ledger.mark_to_market(trade_date, close_prices, last_known_prices)
    ledger.assert_accounting_identity()

    # 4. 若 trade_date 为调仓决策日：只用 <= trade_date 数据生成下一交易日目标
    if trade_date in rebalance_dates:
        pending_target = portfolio_builder.build(trade_date, signals_on_date, universe_on_date, snap)
```

**绩效指标与双轨差异瀑布归因（`report.py`）**：
- 除 CAGR / Sharpe / MaxDD / Calmar / 换手 / 费用占比外，补全 Phase 2 移交的基于真实持仓净值序列的 **Rolling Beta（相对基准）与滚动年化波动率**；
- 给定同一份 `signals.parquet`、日历、行情版本与基准，一键跑出：
  - **轨道 A（理论无摩擦基线 / 可导入 Qlib `backtest_daily` 曲线）**：理想权重、允许碎股、无涨跌停、零费用；
  - **轨道 B（真实个人账户回测）**：真实资金（如 20 万）、全部 A 股规则与 5 元最低佣金；
  - 按**固定开关顺序**逐步开启摩擦（现金缓冲 → T+1/整手与高价股过滤 → 停牌/一字板与参与率 → 滑点 → 印花税与过户费 → 佣金与 5 元最低补足），按相邻净值差拆解归因并显式记录多因子交互残差，让每一分钱偏差都说得清。

---

## 3. 黄金手工算例与核心测试（`tests/backtest/`）

**S1–S5 专用简化 `CostConfig`（隔离验证撮合与账本语义，不启用默认印花税/过户费/滑点）**：
```yaml
initial_cash_cny: "100000.00"
commission_rate: "0.0003"       # 万 3（仅 S1–S5 简化算例，生产默认见 §2.1 万 1.5）
min_commission_cny: "5.00"
stamp_tax_sell_rate: "0.0"      # S1–S5 关闭，完整税费由 S6 独立验证
transfer_fee_rate: "0.0"        # S1–S5 关闭，完整税费由 S6 独立验证
slippage_bps: 0.0
dividend_tax_rate: "0.0"        # 税前口径
```

| 场景 / 测试 | 输入与精确断言 |
|---|---|
| **S1：T+1 结转**（简化费率） | `T` 日开盘 `10.00` 买 `1,000` 股（金额 `10,000`，佣金 `5.00`，现金 `89,995.00`，`today_bought=1000`, `sellable=0`）；同日卖 `1,000` 股被拒（`RULE_SELLABLE_INSUFFICIENT`）；`T+1` 盘前结转 `sellable=1000`，开盘 `10.00` 卖出成功（回款 `9,995.00`，最终现金 `99,990.00`） |
| **S2：停牌持仓**（简化费率） | 持有 `500` 股（前收 `10.00`）；`T+1` 停牌且目标权重降为 `0` → 卖单被拒（`REJECT_SUSPENDED`），持仓仍为 `500` 股，估值沿用 `10.00` 标 `stale`；复牌日卖出成功 |
| **S3：一字板无前视**（简化费率） | 昨收 `10.00`，涨停 `11.00`，当日 `open=11.00, low=10.80, high=11.00`（开盘封死、下午曾开板）→ 开盘买单必须被拒（`REJECT_LIMIT_UP_OPEN`）；对照组 `open=10.60, high=11.00`（低开后盘中摸板）→ 开盘买单按 `10.60` 正常成交 |
| **S4：整手 + 5 元最低佣金**（简化费率） | 可用现金 `10,050.00 CNY` 买 `10.00` 元股票 → 向下取整 `1,000` 股，成交 `10,000.00`，佣金 `max(5.00, 3.00) = 5.00`，余款精确为 `45.00 CNY`；若后续因送股形成 `1,037` 股，清仓卖单一次性卖出 `1,037` 股通过 |
| **S5：除权分红 + 10 送 2**（简化费率） | 登记日 `T` 收盘持 `1,000` 股（收盘 `10.00`）+ 现金 `90,000.00`（总权益 `100,000.00`）；分红事件显式设定 `record_date=T`、`ex_date=T+1`、**`pay_date=T+2`**（晚于除权日 1 个交易日）、派现 `0.50`/股、10 送 2，除权日开盘/收盘均 `7.9167`（`(10 - 0.5)/1.2` 四舍五入）→ `T+1` 盘前持股变 `1,200` 股、`dividend_receivable = 500.00 CNY`、`cash = 90,000.00`，当日净值 `90,000 + 500 + 1,200 × 7.9167 = 100,000.04`（无除权虚假亏损）；`T+2` 盘前 `500.00` 转入 `cash`（`cash = 90,500.00`、`dividend_receivable = 0.00`）。另附边界断言：`pay_date == ex_date` 或 `pay_date is None` 时 `T+1` 当日直接入 `cash` |
| **S6：生产默认完整税费**（`cost.py` 独立单测；若走撮合引擎，初始资金设为 `200,000.00 CNY` 防买入含费超 10 万触发 `RULE_CASH_INSUFFICIENT`） | `cn_market_rules.yaml` 默认费率：佣金万 1.5（最低 `5.00`）+ 双边过户费 `0.001%` + 版本化卖出印花税：`10.00` 买 `10,000` 股（金额 `100,000.00`）→ 佣金 `15.00` + 过户费 `1.00` + 印花税 `0.00` = 总费 **`16.00 CNY`**；在 `2026-07-06` 同价卖出 → 佣金 `15.00` + 过户费 `1.00` + 印花税 `50.00`（`0.05%`）= 总费 **`66.00 CNY`**；在 `2023-08-25` 同价卖出 → 印花税 `100.00`（`0.1%`），总费 **`116.00 CNY`** |
| **规则版本切换与边界** | 同一沪深主板 ST 股：在 `2026-07-03` 涨跌停幅度精确为 `5%`（`1998-04-22` 起生效），在 `2026-07-06` 精确为 `10%`；同一卖出委托在 `2023-08-25` 印花税 `0.1%`，在 `2023-08-28` 为 `0.05%`；过户费在 `2022-04-28` 沪深 `0.02‰` / 北交所 `0.025‰`，在 `2022-04-29` 统一下调为 `0.01‰`；北交所 `99` 股买单被拒、`100`/`101` 股买单合法，科创板 `199` 股非清仓卖单被拒、`200`/`201` 股合法；IPO 新股无涨跌幅（科创 `2019-07-22` / 创业 `2020-08-24` / 主板 `2023-04-10` 前 5 日，北交所仅首日 1 日）；低于涨停 `0.01` 元（`10.99` vs `11.00`）买单正常成交；早盘临停拒单、仅午后临停正常开盘成交；窗口内 10 送 10 除权后 `trailing_adv20_shares` 按新股本翻倍对齐；卖单遇跌停被拒后两阶段买入不透支 |
| **账本独立重放与退市边界** | `tests/backtest/` 内置不调用 `EventSourcedLedger` 状态机的独立 `Decimal` 重放校验器（仅从 `initial_cash + fills + corporate_events` 核验现金、持仓、分红与恒等式）；覆盖非整股送转（`137 × 0.2 = 27` 股、`dropped_fractional_shares=0.4`、`avg_cost` 守恒、恒等式闭合）、`record_date` 缺失回退、`div_listdate` 缺失按沪 R+2 / 深 R+1 回退、重放防重与持仓股触及 `delist_date` 触发 `DELIST_EXIT` |
| **未来扰动防泄漏** | 对 60 日合成回测，篡改第 30 日之后的全部价格、停牌与分红 → 重跑后第 1–30 日的所有决策、成交记录与每日净值逐字节完全相等 |

---

## 4. 任务卡拆分（Phase 3）

| 任务卡 | 内容 | 依赖 | 可并行 |
|---|---|---|---|
| **T3.1** | 编写 `config/cn_market_rules.yaml`、实现 `backtest/rules.py` 与 `backtest/cost.py`（版本化规则匹配、科创板/主板整手、5 元最低佣金与 `ROUND_HALF_UP`）+ 单元测试 | 上游数据验收 | 与 T3.2 并行 |
| **T3.2** | 实现 `backtest/ledger.py`（事件溯源、T+1 结转、股权登记/除权/到账、送转、会计恒等式强断言）+ 单元测试 | 上游数据验收 | 与 T3.1 并行 |
| **T3.3** | 实现 `backtest/matcher.py`（无前视一字板/停牌/滑点/参与率）与 `backtest/engine.py`（4 步日循环），打通 Phase 2 `portfolio/position_diff.py` 复用同一 `rules`/`cost` | T3.1, T3.2, Phase 2 | 否 |
| **T3.4** | 实现 `backtest/report.py`（绩效指标 + 无摩擦双轨瀑布差异归因）、CLI 与全部 5 场景黄金测试 / 未来扰动测试 / 5,000 股性能基准测试 | T3.3 | 否 |
