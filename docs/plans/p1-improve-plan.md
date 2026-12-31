# Phase 1 数据导入客观缺陷验证与改动计划

> 日期：2026-12-31 · 基线提交：`ab4434f`
> 状态：**计划待实施（未修改任何源码）**
> 背景：对照 Tushare / AKShare 官方接口规格、公开真实 Tushare API 录制样本与外部实现对照评审，剥离主观架构差异，聚焦已确认的客观接口/字段/边界问题形成可执行改动计划。

---

## 1. 问题答复与总览表

### 1.1 针对评审疑问的说明

1. **Vibe-Trading 没调 `stk_limit`，截断风险是怎么比对出来的？**
   - 直接来源有两层：
     1. Vibe-Trading 仓库内收录了 Tushare 官方接口文档（`Vibe-Trading/agent/src/skills/tushare/references/股票数据/行情数据/每日涨跌停价格.md`，对应 `doc_id=183`），明确写明：`stk_limit` **包含全市场 A 股 + B 股 + 基金，单次最多提取 5,800 条记录**；
     2. 公开真实 Tushare 全接口审计记录（`DreamKongcheng/quantdb` `docs/postmortems/2026-07-16-tushare-pagination-truncation.md`，样本日 `trade_date=20250715`）实测：**单日 `stk_limit` 共返回 7,186 行**（远超 5,800 单次上限），且证实 `stk_limit` 支持 `limit`/`offset` 分页、跨页主键无重复。
2. **`daily` / `adj_factor` / `daily_basic` 逼近 6,000 上限，和 `stk_limit` 是不是同一个问题？**
   - **是同一个根因问题**：`TushareSource` 中 `fetch_daily_by_date`、`fetch_adj_factor_by_date`、`fetch_daily_basic_by_date`、`fetch_stk_limit_by_date`、`fetch_suspend_by_date`、`fetch_index_daily` 六个接口目前都直接调用单次 `_call_api(...)`、未接入 `_fetch_paginated(...)`。
   - 差别仅在于当前市场行数：
     - `stk_limit` 含 A+B 股+基金，实测单日 **7,186 行**，**当前即必然静默截断**；
     - `daily`（5,408 行）、`adj_factor`（5,445 行）、`daily_basic`（5,408 行）仅含股票，**尚未截断但距 6,000 上限仅余约 500–600 只新股空间**；
     - `index_daily` 官方单次上限 8,000 行（按单指数拉取约 32 年日线），超长区间亦会静默截断。
   - 因此应在同一套分页修复中统一纳入。

### 1.2 改动项总览

| 编号 | 问题 | 结论 / 动作 | 优先级 |
|---|---|---|---|
| **Fix 1** | `stk_limit`（5,800 上限必截断）、`daily`/`adj_factor`/`daily_basic`/`suspend_d`（6,000 逼近）、`index_daily`（8,000 上限）均未分页 | **改**：全部切入 `_fetch_paginated`，单页上限设 `5000`；同时升级通用分页器支持 Tushare 原生 `has_more` 与实际行步进 | P0 |
| **Fix 2** | `fina_indicator` / `fina_indicator_vip` 未传 `fields`，而官方 `update_flag` 为 **`默认显示=N`**，导致修订版 `1` 与原版 `0` 全部落为 `0` 误触发同批冲突阻断 | **改**：4 张财报表全部显式传 `fields=`（含 `update_flag`） | P0 |
| **Fix 3** | Tushare 限流退避默认 `1+2+4=7s`，未跨过官方 **1 分钟**频控窗口 | **改**：限流退避与网络重试解耦，参考 Vibe-Trading 引入默认 `(5.0, 20.0, 40.0)`（总计 65s）跨分钟退避 | P1 |
| **Fix 4** | `suspend_d` 丢弃官方默认返回的 `suspend_timing`（如 `14:00-14:30`），把仅午后临时停牌错判为全天/开盘停牌 | **改**：规范表新增可空 `suspend_timing`（兼容旧 4 列 Parquet），在 `_pit_helpers.py` 统一区分开盘停牌 vs 全天停牌并接入下游 | P1 |
| **验证项** | `index_member_all.out_date` 是闭区间（QW `+1d`）还是左闭右开（VT 不加） | **已实证：不改！** 真实 Tushare 样本证实 `out_date` 为**闭区间（含当日）**，QW 正确、VT 反而少一天 | 保持现状 |
| **附加发现（待确认）** | 真实 Tushare `index_member_all` 中多只股票 `in_date < list_date`（如贵州茅台 `20010731 < 20010827`），QW `sync.py:_exclude_prelisting_rows` 会**整行删除其现行有效行业区间** | **建议纳入 Fix 5（待用户拍板）**：见 §2.2 与 §3.5 | P1（待确认） |

---

## 2. `index_member_all` 真实数据验证结论

本机暂无配置 `TUSHARE_TOKEN`，但已通过 GitHub 公开仓库中**直接录制自真实 `https://api.tushare.pro` 的原始 JSON 响应**（带 Tushare `request_id` 与 `response_sha256`：`osborn-studio/osbornalpha` `src/lib/industry/fixtures/tushare/`）以及全市场分页审计报告（`DreamKongcheng/quantdb` `docs/postmortems/2026-07-16-tushare-pagination-truncation.md`）完成客观核验。

### 2.1 `out_date` 边界与 `limit`/`offset` 分页（已确证）

1. **`out_date` 实证为闭区间（旧行业最后一个有效交易日，含当日）**：
   比对 `index_member_all-801120.SI-N-p0.json`（`is_new="N"`）与 `index_member_all-801120.SI-Y-limit50-p0/p1/p2.json`（`is_new="Y"`）中同股衔接记录：

   | 股票 | 旧记录（`is_new="N"`）`in_date` → `out_date` | 新记录（`is_new="Y"`）`in_date` | 日期关系 |
   |---|---|---|---|
   | `600073.SH` 光明肉业 | `19970704` → **`20190723`**（周二） | **`20190724`**（周三） | 隔 1 个自然日（下一交易日） |
   | `002216.SZ` 三全食品 等 15+ 股 | `...` → **`20210729`**（周四） | **`20210730`**（周五） | 隔 1 个自然日（下一交易日） |
   | `000716.SZ` 黑芝麻 | `20210730` → **`20220728`**（周四） | **`20220729`**（周五） | 隔 1 个自然日（下一交易日） |
   | `002719.SZ` ST麦趣 | `20210730` → **`20240729`**（周一） | **`20240730`**（周二） | 隔 1 个自然日（下一交易日） |
   | `002568.SZ` 百润股份 | `20110110` → **`20151023`**（周五） | **`20151026`**（周一） | 跨周末下一交易日 |
   | `000869.SZ` 张裕A | `20001010` → **`20070629`**（周五） | **`20070702`**（周一） | 跨周末下一交易日 |
   | `600059.SH` 古越龙山 / `600616.SH` 金枫酒业 | `...` → **`20110107`**（周五） | **`20110110`**（周一） | 跨周末下一交易日 |

   - **结论**：
     - QuantWorkspace 的 `normalize_closed_intervals_to_half_open`（`effective_to = out_date + 1 day`，除非下段同日接续）**客观正确，不作修改**。
     - 反之，Vibe-Trading 的 `in_date <= d < out_date` 在每次行业切换前最后一个交易日（如 `2021-07-29`）会把换行业股票误判为无行业（`NaN`）。
2. **`index_member_all` 服务端确实支持 `limit`/`offset` 分页且返回 `has_more`**：
   - `osbornalpha` 录制样本：`limit=50, offset=0 / 50 / 100` 返回 `50 / 50 / 29` 条互不重复记录，响应内 `data.has_more` 依次为 `true / true / false`。
   - `quantdb` 全市场审计：全量 5,864 行以 `limit=2000` 正常分 3 页（`2000 + 2000 + 1864`），跨页主键零重复。
   - **重要附带发现**：`quantdb` 复盘披露，当客户端请求 `page_size` 大于 Tushare 服务端实际上限（如设 4,000 而服务端最多给 3,000）时，用 `len(page) < page_size` 判断末页会静默截断；而在 Fix 1 中利用 `_TushareHttpsClient` 原始响应中的 **`data.has_more`**（并用 `offset += len(page)` 推进），可以零额外请求地彻底根治该问题。

### 2.2 核查样本时顺带发现的 `industry_map` 上市前过滤隐患（供确认）

在 `osbornalpha` 的真实 `stock_basic` + `index_member_all` 样本中，申万经常在**发行/招股阶段**就赋予 `in_date`，导致 **`in_date` 早于 `stock_basic.list_date`**：
- `600519.SH` 贵州茅台：`list_date = 20010827`，现行行业行 `in_date = 20010731, out_date = None`（早 27 天）；
- `000869.SZ` 张裕A：`list_date = 20001026`，首段行业行 `in_date = 20001010, out_date = 20070629`（早 16 天）；
- `002770.SZ` 科迪退：`list_date = 20150630`，现行行业行 `in_date = 20150119, out_date = None`（早 5 个月）。

而 QW 当前 `src/qw/data/sync.py:445-467`（提交 `8f7f558` 新增）中的 `_exclude_prelisting_rows` 对 `industry_map` 直接判断 `effective_from < list_date` 并**整行删除**。按当前代码同步真实 Tushare 数据时，**贵州茅台等龙头股的唯一现行行业记录（`effective_to = None`）会被整行删掉，全历史无行业归属**。详见 §3.5。

---

## 3. 详细改动计划

### Fix 1：统一日频截面与指数接口分页 + `has_more` 分页器加固

- **目标文件**：
  - `src/qw/data/sources/tushare.py`
  - `tests/data/test_sources_and_mapping.py`、`tests/data/test_tushare_https.py`
- **建议单页条数默认值（`TushareSource.__init__` 可配置且校验 `> 0`）**：

  | 接口 | 官方单次上限 | 建议默认 `page_size` | 构造参数名 | 说明 |
  |---|---:|---:|---|---|
  | `stk_limit` | 5,800 | **`5000`** | `stk_limit_page_size` | 留 800 行缓冲；当前 7,186 行仅 2 页 |
  | `daily` / `adj_factor` / `daily_basic` / `suspend_d` | 6,000（`adj_factor`/`suspend_d` 未注明） | **`5000`** | `daily_page_size` | 留 1,000 行缓冲；当前 ~5,400 行 2 页覆盖 |
  | `index_daily` | 8,000 | **`5000`** | `index_daily_page_size` | 单指数 20 年 1 页，超 20 年自动分页 |
  | `namechange` / `dividend` / `index_member_all` / 财报 4 表 | 见已有 | `5000 / 2000 / 2000 / 100` | 保持不变 | 维持现有契约 |

- **具体设计**：
  1. **`_TushareHttpsClient` 保留 `has_more` 分页信号**：
     - Tushare 原始响应 `data` 字段包含可选布尔值 `has_more`。在 `_TushareHttpsClient` 新增内部返回（或 DataFrame `attrs["tushare_has_more"]` / 独立封装 `_TusharePage(frame, has_more: bool | None)`），仅在 `isinstance(data.get("has_more"), bool)` 时记录 `True`/`False`，不改变 `client.query(...)` 返回 `DataFrame` 的公开行为（或由 `_call_api_page` 消费）。
  2. **`_fetch_paginated` 加固**：
     - 增加参数 `stock: bool = True`（供 `index_daily` 传 `stock=False`）。
     - 翻页推进改用 `offset += len(page)`（而非硬加 `page_size`），避免服务端上限低于 `page_size` 时跳行漏数。
     - 终止条件：
       - 若本页带明确 `has_more is False` → 立即结束（省去满页时的多余空页请求）；
       - 若本页带明确 `has_more is True` → **即使 `len(page) < page_size`（服务端隐性降上限）仍继续拉下一页**；
       - 若无 `has_more` 元数据（注入的 SDK/Fake 客户端）→ 维持 `if len(page) < page_size: break`（完全兼容现有离线测试）；
       - 保留现有 `_pages_equal(page, prev_page)` 相邻重复页拦截与 `max_pages` 熔断（避免服务端忽略 `offset` 死循环）。
  3. **接入 6 个接口**：
     - `fetch_daily_by_date`：`_fetch_paginated("daily", page_size=self.daily_page_size, required_columns=("ts_code", "trade_date", "open", "high", "low", "close"), trade_date=fmt_date(trade_date))`，跨页按 `(trade_date, instrument_id)` 去重（若同键出现不同有限值则报错/阻断，避免静默覆盖）；
     - `fetch_adj_factor_by_date`：同用 `self.daily_page_size`，`required_columns=("ts_code", "trade_date", "adj_factor")`；
     - `fetch_daily_basic_by_date`：同用 `self.daily_page_size`，`required_columns=("ts_code", "trade_date")`，保留 `fields=_DAILY_BASIC_FIELDS`；
     - `fetch_stk_limit_by_date`：用 `self.stk_limit_page_size`，`required_columns=("ts_code", "trade_date", "up_limit", "down_limit")`；
     - `fetch_suspend_by_date`：用 `self.daily_page_size`，`required_columns=("ts_code", "trade_date")`；
     - `fetch_index_daily`：用 `self.index_daily_page_size`、`stock=False`，`required_columns=("trade_date", "open", "high", "low", "close")`，跨页按 `trade_date` 去重。
- **测试更新与新增**：
  - 更新 `test_tushare_daily_and_basic_unit_conversions_and_protocol` 中对 `daily` 调用参数的断言（增加 `limit`/`offset`），确保 `FakeTushareClient` 的 `daily`/`adj_factor`/`daily_basic`/`stk_limit`/`suspend_d`/`index_daily` 支持 `_slice_rows`。
  - 新增测试：
    1. `stk_limit` / `daily` / `adj_factor` / `daily_basic` / `index_daily` 超过单页时多页拉全、跨页重行去重；
    2. `_TushareHttpsClient` 返回 `has_more=True` 且 `len(page) < page_size`（模拟服务端上限低于客户端 `page_size`）时，继续以 `offset += len(page)` 拉取直至 `has_more=False`，无漏行、无多余空页；
    3. `stk_limit` / `index_daily` 遇服务端忽略 `offset` 触发 `pagination_duplicate_page` 报错。

---

### Fix 2：`fina_indicator` / `fina_indicator_vip`（及 4 张财报表）显式传 `fields=` 包含 `update_flag`

- **根因**：
  - Tushare 官方文档（`财务指标数据.md` / `doc_id=79`）中，`fina_indicator.update_flag` 的 **`默认显示 = N`**；不传 `fields` 时服务端不返回该列。
  - `TushareSource._fetch_financial_statement_records` 当前未传 `fields`，导致 `_normalize_financial_pit_rows` 进入 `else: update_flag = 0` 分支，把同一 `(ts_code, end_date, ann_date)` 下的原表（`0`）与修订表（`1`）混成同一冲突键，一旦修订值与原值不同就会误报 `DATA_QUALITY_BLOCKER: conflicting financial_pit values within the same fetch batch`。
- **目标文件**：
  - `src/qw/data/sources/tushare.py`
  - `tests/data/test_tushare_financial_pit.py`
- **具体设计**：
  1. 在 `tushare.py` 基于 `FINANCIAL_STATEMENT_CAPABILITIES` 与 `_FINANCIAL_MAPPINGS_BY_STATEMENT` 声明式生成每张表的 `_FINANCIAL_FIELDS_BY_STATEMENT: dict[str, str]`：
     - `income` / `balancesheet` / `cashflow`：`ts_code,ann_date,f_ann_date,end_date,report_type,update_flag` + 该表全部 `mapping.source_field`；
     - `fina_indicator`：`ts_code,ann_date,end_date,update_flag` + 该表全部 `mapping.source_field`（`roe_waa,roa,grossprofit_margin,netprofit_margin,debt_to_assets,profit_dedt`）。
     - 同步收益：除彻底修复 `update_flag` 缺失外，单次响应列数从 100+ 缩减到 ~10 列，大幅降低带宽与序列化开销，且避免未来 Tushare 变更默认列集合导致字段静默消失。
  2. 在 `_fetch_financial_statement_records` 中固定传入 `kwargs["fields"] = _FINANCIAL_FIELDS_BY_STATEMENT[capability.statement]`（并检查 probe 方法 `_probe_financial_by_symbol` / VIP 探针是否保持轻量兼容）。
- **测试新增**：
  - 在 `tests/data/test_tushare_financial_pit.py`：
    1. 断言 `fina_indicator`、`fina_indicator_vip`（及三表）每次调用均显式传入 `fields`，且 `update_flag` 与全部映射源字段均包含在内；
    2. 构造一个模拟真实 Tushare 行为的 fake client：**仅当 `fields` 显式含 `update_flag` 时才返回 `update_flag` 列**；注入同一 `(ts_code, end_date, ann_date)` 下 `update_flag=0`（如 `roe_waa=10.0`）和 `update_flag=1`（如 `roe_waa=12.0`）两条记录，验证修复后不再误触发 `DATA_QUALITY_BLOCKER`，而是两条版本均正确入库并保留 `update_flag ∈ {0, 1}`。

---

### Fix 3：Tushare 跨分钟限流退避（参考 Vibe-Trading）

- **根因**：
  - Tushare 限流配额按**每分钟**重置；当前 `TushareSource` 默认 `retry_times=3, backoff_base_sec=1.0`，撞频控后等待 `1s + 2s + 4s = 7s`，3 次重试全部落在同一分钟配额窗口内失败。
- **目标文件**：
  - `src/qw/core/config.py`、`config/sources.yaml`
  - `src/qw/data/sources/tushare.py`
  - `tests/data/test_sources_and_mapping.py`、`tests/core/test_core_contracts.py`（如涉及配置校验）
- **具体设计**：
  1. **将限流退避与普通网络抖动退避分离**：
     - 普通网络异常（`TimeoutError`、`ConnectionError`）：继续使用短指数退避 `self._backoff_base_sec * (2**attempt)`（默认 `1s, 2s, 4s`）；
     - 限流异常（`is_rate_limited`）：参考 Vibe-Trading `agent/backtest/loaders/tushare.py:42`，引入 `rate_limit_backoff_secs: tuple[float, ...] = (5.0, 20.0, 40.0)`（3 次重试总计 **65 秒 > 60 秒窗口**）：
       - 第 `attempt` 次重试（0-based）取 `self._rate_limit_backoff_secs[min(attempt, len(self._rate_limit_backoff_secs) - 1)]`；
       - 校验序列非空且每项 `>= 0`（否则抛 `CFG_INVALID`）；
       - 保留 `TushareSource(..., rate_limit_backoff_secs=...)` 构造参数，并在 `TushareSourceConfig`（`config/sources.yaml`）中提供可选字段 `rate_limit_backoff_secs`（默认值 `[5.0, 20.0, 40.0]`，旧配置文件未写该字段时无缝向后兼容）。
  2. **限流关键词微调**：
     - 在 `_RATE_LIMIT_KEYWORDS` 中补充 `"每分钟"`（当前为 `"每分钟最多访问"`，补充后可覆盖 Tushare 不同接口的分钟频控文案）；**不引入** Vibe-Trading 中过宽的 `"访问该接口"`（防止把无权限报错 `"没有访问该接口的权限"` 误判为限流）。
- **测试更新与新增**：
  - 更新 `test_tushare_rate_limit_backoff_error_classification_and_token_redaction`：
    - 验证默认配置下限流重试序列为 `[5.0, 20.0, 40.0]`（总计 65s > 60s），且自定义 `rate_limit_backoff_secs` 生效；
    - 验证网络错误（`ConnectionError`/`TimeoutError`）仍走短指数退避 `[backoff_base_sec * 2**i]`；
    - 验证 `"抱歉，您没有访问该接口的权限"` 仍精确归类为 `SOURCE_AUTH_FAILED` 且不重试。

---

### Fix 4：`suspend_d` 全链路保留 `suspend_timing` 并区分全天/开盘停牌与盘中临时停牌

- **根因**：
  - Tushare `suspend_d` 默认返回 `suspend_timing`（全天停牌为 `None`，日内临停为时段字符串如 `"09:30-10:00"`、`"14:00-14:30"`）。
  - QW 当前适配器丢弃了 `suspend_timing`，下游 `adjust.py`、`universe.py`、`qlib_export.py`、`viz/` 仅看 `suspend_type != R` 就判整日停牌，导致**仅下午停牌（如 `14:00-14:30`）且上午正常开盘成交的股票被错判为开盘不可买（`entry_not_tradable`）、可交易池被剔除、Qlib 当日整根 bar 被抹成 `NaN`**。
- **目标文件**：
  - Schema & 存储兼容：`src/qw/data/sources/_common.py`、`src/qw/data/sources/tushare.py`、`src/qw/data/store.py`
  - 共享停牌语义判定：`src/qw/data/_pit_helpers.py`
  - 下游消费方：`src/qw/data/adjust.py`、`src/qw/data/universe.py`、`src/qw/data/qlib_export.py`
  - 可视化只读视图与查询：`src/qw/viz/queries.py`、`src/qw/viz/_health_queries.py`、`src/qw/viz/_industry_queries.py`
  - 文档与测试：`CONTEXT.md`、`tests/fixtures/data/tushare_suspend_d.json`、`tests/data/test_sources_and_mapping.py`、`tests/data/test_store_and_merge.py`、`tests/data/test_adjust_and_labels.py`、`tests/data/test_universe_pit.py`、`tests/data/test_qlib_export.py`、`tests/viz/test_queries.py`、`tests/viz/test_industry_health_queries.py`
- **具体设计**：
  1. **Schema 演进与同日多行归并（保持主键 `("instrument_id", "trade_date")`）**：
     - `SUSPEND_COLS` 与 `CANONICAL_SPECS["suspend"]` 新增可空列 `("suspend_timing", pa.string())`：
       `["trade_date", "instrument_id", "suspend_type", "suspend_timing", "source"]`。
     - `TushareSource.fetch_suspend_by_date` 规范化 `suspend_timing`（空白/`None`/`NaN` → `None`，统一全角冒号/波浪号与空白）。
     - 若同 `(instrument_id, trade_date)` 在 `suspend_d` 中存在多条记录（例如同日既有 `S` 又有 `R`，或早盘与午盘两段临停），按确定性规则归并为 1 行（不依赖行序）：
       - 只要存在任一条全天停牌（`is_suspend_type` 且 `suspend_timing is None`）→ `suspend_type="S", suspend_timing=None`；
       - 否则若存在 1 条或多条带时段的停牌（`is_suspend_type` 且有 `suspend_timing`）→ `suspend_type="S"`, `suspend_timing=",".join(sorted(unique_timings))`（保留 `S` 不被同日 `R` 覆盖）；
       - 否则（仅复牌记录）→ `suspend_type="R", suspend_timing=None`。
  2. **旧 4 列 Parquet 文件与既有测试向后兼容**：
     - `store.py:_prepare_canonical_df`：对 `dataset == "suspend"`，若传入 DataFrame 不含 `suspend_timing`，自动补 `None` 列（老代码/老测试零改动通过）。
     - `store.py:read_canonical`、`_merge_and_write_file` 与 `_refresh_view_on_connection`：读取旧 4 列 `suspend/year=*/part.parquet` 时自动补齐 `suspend_timing = None`（DuckDB 视图使用 `union_by_name=true` + 缺列投影 `CAST(NULL AS VARCHAR) AS suspend_timing`，复用 `financial_pit.report_type` 成熟兼容模式）。
     - `viz/queries.py:_register_standard_dataset`：对 `suspend` 显式允许旧文件缺少 `suspend_timing` 并投影为 `CAST(NULL AS VARCHAR) AS suspend_timing`（避免已有数据仓在可视化页面触发 `DATA_QUALITY_BLOCKER`）。
  3. **统一停牌语义判定（`src/qw/data/_pit_helpers.py`）**：
     - 新增时段解析器 `_parse_suspend_intervals(suspend_timing)`，支持 `"HH:MM-HH:MM"` 及逗号分隔多段；**遇到无法解析的非空字符串一律按保守 fail-closed（视作全天+开盘停牌）处理**，绝不静默放行。
     - 暴露 3 个明确职责的共享函数（同时为 Phase 3 `backtest/matcher.py` 复用）：
       - `is_full_day_suspended(suspend_type, suspend_timing=None) -> bool`：
         - `is_suspend_type(suspend_type)` 为真，**且**（`suspend_timing` 为空 / 无法解析 / 覆盖 `<= 09:30` 至 `>= 15:00` 完整交易时段）；
         - 对 `"09:30-10:00"`、`"14:00-14:30"` 等有效盘中临停返回 **`False`**。
       - `is_open_suspended(suspend_type, suspend_timing=None) -> bool`：
         - `is_suspend_type(suspend_type)` 为真，**且**（`suspend_timing` 为空 / 无法解析 / 任一停牌时段覆盖开盘集合竞价或 `09:30` 开盘，即 `start <= 09:30 < end`）；
         - `"09:30-10:00"` / `"09:15-10:30"` / `None` → **`True`**（开盘不可成交）；
         - `"14:00-14:30"` / `"10:00-10:30"` / `"13:00-14:00"` → **`False`**（`09:30` 开盘正常可成交）。
       - `is_intraday_suspended(suspend_type, suspend_timing=None) -> bool`：
         - `is_suspend_type(suspend_type)` 为真且为有效非全天盘中停牌时段。
  4. **下游消费方精准对接**：
     - `adjust.py`（`compute_holding_period_labels`）：
       - `entry_date` 与 `exit_date` 为**开盘对开盘**标签：改用 `is_open_suspended` + `volume_shares > 0` + 有效 `raw_open` 判断开盘可交易性；仅下午临停（`14:00-14:30`）且有正成交量的股票**不再**误报 `entry_not_tradable`，而早盘临停（`09:30-10:00`）或全天停牌仍正确拒绝；
       - 长期停牌计数（`consecutive_non_traded`）与提前退市/长停回溯最后成交收盘价（`_find_last_traded_terminal_close`）：使用 `is_full_day_suspended` + `volume_shares > 0`。
     - `universe.py`（`get_universe`）：
       - 停牌剔除改用 `is_full_day_suspended`（仍配合 `inst_id not in actively_traded`，即当日零成交量或缺 bar 仍必剔除）。
     - `qlib_export.py`（`export_qlib_bin`）：
       - 日线特征整行掩码改用 `is_full_day_suspended`（仍配合零成交量掩码），不再因下午 30 分钟临停抹掉整根正常交易日 K 线。
     - `viz/`（`queries.py`、`_health_queries.py`、`_industry_queries.py`）：
       - 日 K 状态 `suspended` 与 `confirmed_suspended_count` 对齐 `is_full_day_suspended` 口径（DuckDB SQL 判定非复牌且 `suspend_timing` 为空或全天，避免把有成交的午后临停日涂成空白停牌）。
- **测试新增**：
  - 覆盖 6 种核心场景：① `suspend_timing=None`（全天停牌）；② `suspend_timing="09:30-10:00"`（开盘停牌：标签拒单、日线不整日抹空）；③ `suspend_timing="14:00-14:30"`（仅午后停牌：开盘入场/出场标签正常 `ok`、可交易池保留、Qlib 保留）；④ 无法解析脏字符串（保守按全天+开盘停牌处理）；⑤ 同股同日既有 `S(09:30-10:00)` 又有 `R` 或双段临停的确定性归并；⑥ 磁盘上旧 4 列 `suspend` Parquet 文件的读写、合并及 `viz` 查询兼容。

---

### Fix 5（附加发现，待确认是否一并纳入）：修正 `sync.py:_exclude_prelisting_rows` 对 `industry_map` 误删现行行业映射

- **现状与实证（见 §2.2）**：
  - `src/qw/data/sync.py:445-467` 将 `industry_map` 中 `effective_from < list_date` 的行整行丢弃。
  - 真实 Tushare 数据中，贵州茅台（`600519.SH`，`in_date=20010731 < list_date=20010827, out_date=None`）、张裕A（`000869.SZ`）、科迪退（`002770.SZ`）均存在申万发行期纳入导致 `in_date < list_date` 的情况，当前代码会把它们的有效上市后行业区间一并删除。
- **建议改法（若确认纳入）**：
  - 对 `daily` 保持 `trade_date < list_date` 严格剔除不变；
  - 对 `industry_map`：
    - 仅剔除**整段完全落在上市前**的区间（即 `effective_to is not None and effective_to <= list_date`）；
    - 对**跨越上市日**的有效区间（`effective_from < list_date` 且 `effective_to is None or effective_to > list_date`）予以保留（不篡改原始 `effective_from`，保持无覆写原则；且 `universe.py` 已强制 `trade_date >= list_date`，不会产生上市前泄露）。
  - 同步调整 `tests/data/test_sources_and_mapping.py:test_sync_excludes_prelisting_rows_without_rewriting_dates` 覆盖“纯上市前区间剔除 + 跨上市日现行区间保留”两个分支。

---

## 4. 实施顺序与验收门禁

1. **建议拆分顺序（可同一分支按 commit 推进，或拆 2 个小 PR）**：
   - **Batch A（Tushare 采集正确性）**：Fix 1（统一分页 + `has_more`）+ Fix 2（财报显式 `fields` 补 `update_flag`）+ Fix 3（跨分钟限流退避）。无存储 Schema 变化，零数据迁移成本。
   - **Batch B（`suspend_timing` Schema 与语义）**：Fix 4（新增可空 `suspend_timing` + 旧 4 列兼容 + `_pit_helpers` 语义拆分 + 下游与 `viz` 同步）。
   - **Batch C（如确认）**：Fix 5（`industry_map` 跨上市日行业区间保留）。
2. **数据重刷说明（针对已有本地 `data_store/`）**：
   - Fix 1 / Fix 2 / Fix 4 合入后，若本地已有历史数据，需对 `stk_limit`、`suspend`、`financial_pit`（含 `fina_indicator`）显式使用 `--no-resume` 重拉对应区间以补齐此前截断/缺失字段。
3. **完成验收（DoD）**：
   - [ ] `uv run --extra dev pytest` 全量离线测试通过（零外网访问、零 token 依赖）；
   - [ ] `uv run --extra dev ruff check src tests` 零报错；
   - [ ] `uv run --extra dev mypy src` 零报错；
   - [ ] 如 Fix 4 调整了 `suspend` 契约与 `qlib_export` 停牌掩码说明，同步更新 `CONTEXT.md` 与 `docs/plans/p3-native-backtest-and-ledger.md` 中对 `is_open_suspended` 的引用。
