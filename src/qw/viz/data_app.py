"""Thin Marimo read-only UI adapter for QuantWorkspace canonical data browsing.

Supports both ``marimo run`` (launched via ``qw viz data``) and ``marimo edit``.
All Parquet I/O and read guards live in ``qw.viz.queries``; all Plotly figure
construction lives in ``qw.viz.figures``.
"""

import marimo

__generated_with = "0.26.1"
app = marimo.App(width="full", app_title="QuantWorkspace 本地只读数据浏览")

with app.setup:
    from datetime import date
    from pathlib import Path

    import marimo as mo

    from qw.core.config import load_runtime_paths
    from qw.core.errors import QuantError
    from qw.viz.figures import (
        IndustrySummaryMetric,
        build_financial_pit_figure,
        build_health_benchmark_figure,
        build_health_coverage_figure,
        build_health_qa_heatmap_figure,
        build_industry_bubble_figure,
        build_industry_summary_figure,
        build_stock_price_figure,
        build_stock_valuation_figure,
    )
    from qw.viz.queries import (
        ALLOWED_UI_PAGE_SIZES,
        FINANCIAL_GROUP_ORDER,
        DrilldownColorBy,
        DrilldownXMetric,
        DrilldownYMode,
        IndustryCrossSectionResult,
        PriceMode,
        StoreOverview,
        query_financial_pit,
        query_health_inspection,
        query_industry_cross_section,
        query_industry_drilldown,
        query_stock_overview,
        query_store_overview,
        search_instruments,
    )

    def parse_optional_iso_date(raw: str, label: str) -> tuple[date | None, str | None]:
        text = raw.strip()
        if not text:
            return None, None
        try:
            return date.fromisoformat(text), None
        except ValueError:
            return None, f"{label} 日期格式无效（应为 YYYY-MM-DD）：{text!r}"

    def fmt_num(val: float | None, fmt: str = ",.2f", suffix: str = "") -> str:
        if val is None:
            return "—"
        return f"{val:{fmt}}{suffix}"

    def fmt_int(val: int | None) -> str:
        if val is None:
            return "—"
        return str(val)

    def coerce_ind_metric(raw: object) -> IndustrySummaryMetric:
        text = str(raw)
        if text == "stock_count":
            return "stock_count"
        if text == "median_pe_ttm":
            return "median_pe_ttm"
        if text == "median_pb":
            return "median_pb"
        if text == "limit_touches":
            return "limit_touches"
        if text == "confirmed_suspended_count":
            return "confirmed_suspended_count"
        return "total_circ_mv_cny"


@app.cell
def _() -> tuple[mo.ui.text, mo.Html, mo.ui.text]:
    cli_args = mo.cli_args()
    raw_cli_dir = cli_args.get("data-dir")
    if isinstance(raw_cli_dir, list):
        raw_cli_dir = raw_cli_dir[0] if raw_cli_dir else None

    if isinstance(raw_cli_dir, str) and raw_cli_dir.strip():
        default_dir = Path(raw_cli_dir.strip()).expanduser().resolve()
    else:
        default_dir = load_runtime_paths().data_dir.expanduser().resolve()

    data_dir_input = mo.ui.text(
        value=str(default_dir),
        label="规范数据目录 (只读)",
        full_width=True,
    )
    search_input = mo.ui.text(
        value="",
        placeholder="输入 instrument_id 或 symbol 搜索（例如 000001 / XSHE:000001）",
        label="标的搜索",
        full_width=True,
    )
    header = mo.vstack(
        [
            mo.md(
                "# QuantWorkspace 本地只读数据浏览\n"
                "严格只读扫描 `canonical/` 已发布 Parquet"
                "（内存 DuckDB，无落盘、不打开 `qw.duckdb`）。"
            ),
            mo.hstack([data_dir_input, search_input], widths="equal", gap=1.0),
        ]
    )
    return data_dir_input, header, search_input


@app.cell
def _(
    data_dir_input: mo.ui.text,
    header: mo.Html,
    search_input: mo.ui.text,
) -> tuple[Path, mo.ui.dropdown, StoreOverview | None]:
    active_data_dir = Path(str(data_dir_input.value).strip() or "data_store").expanduser()
    store_error: str | None = None
    overview: StoreOverview | None = None
    search_res = None

    try:
        overview = query_store_overview(active_data_dir)
        search_res = search_instruments(
            active_data_dir,
            query=str(search_input.value),
            limit=100,
        )
    except QuantError as exc:
        store_error = f"[{exc.code}] {exc.message}"

    status_blocks: list[object] = [header]
    if store_error is not None:
        status_blocks.append(
            mo.callout(mo.md(f"**读取异常**: {store_error}"), kind="danger")
        )
    elif overview is not None:
        if overview.state != "ready":
            hint = overview.warnings[0] if overview.warnings else "规范数据目录未就绪。"
            status_blocks.append(
                mo.callout(
                    mo.md(
                        f"**空态提示 (`{overview.state}`)**: {hint}\n\n"
                        "只读视图不会创建目录或写入任何文件。"
                        "请先执行 `qw data sync` 初始化本地数据。"
                    ),
                    kind="warn",
                )
            )
        else:
            latest_daily = (
                overview.latest_daily_date.isoformat()
                if overview.latest_daily_date is not None
                else "无"
            )
            latest_cal = (
                overview.latest_open_cal_date.isoformat()
                if overview.latest_open_cal_date is not None
                else "无"
            )
            avail_text = ", ".join(overview.available_tables) if overview.available_tables else "无"
            miss_text = ", ".join(overview.missing_tables) if overview.missing_tables else "无"
            status_blocks.append(
                mo.callout(
                    mo.md(
                        f"**目录**: `{overview.data_dir}` | "
                        f"**标的数**: `{overview.instrument_count}` "
                        f"(`{overview.instrument_source}`) | "
                        f"**最新行情日**: `{latest_daily}` | "
                        f"**最新开市日**: `{latest_cal}`\n\n"
                        f"**已有表**: {avail_text}\n\n"
                        f"**缺失可选表**: {miss_text}"
                    ),
                    kind="info",
                )
            )
            if overview.warnings:
                status_blocks.append(
                    mo.callout(
                        mo.md("\n".join(f"- {w}" for w in overview.warnings)),
                        kind="warn",
                    )
                )

    dropdown_options: dict[str, str] = {}
    if search_res is not None:
        for opt in search_res.options:
            parts = [opt.instrument_id]
            if opt.board:
                parts.append(opt.board)
            if opt.list_status:
                parts.append(opt.list_status)
            if opt.source_table == "daily":
                parts.append("来自daily")
            dropdown_options[" | ".join(parts)] = opt.instrument_id

    default_label = next(iter(dropdown_options.keys()), None)
    instrument_dropdown = mo.ui.dropdown(
        options=dropdown_options,
        value=default_label,
        searchable=True,
        label=f"选择标的（匹配 {search_res.total_matches if search_res else 0} 个）",
        full_width=True,
    )
    status_blocks.append(instrument_dropdown)
    mo.output.replace(mo.vstack(status_blocks))
    return active_data_dir, instrument_dropdown, overview


@app.cell
def _() -> tuple[
    mo.ui.text,
    mo.ui.dropdown,
    mo.ui.text,
    mo.ui.text,
    mo.ui.radio,
    mo.ui.text,
    mo.ui.radio,
    mo.ui.dropdown,
    mo.ui.number,
    mo.ui.dropdown,
    mo.ui.dropdown,
    mo.ui.radio,
    mo.ui.radio,
    mo.ui.radio,
    mo.ui.text,
    mo.ui.text,
    mo.ui.text,
]:
    price_mode_radio = mo.ui.radio(
        options={"未复权 (raw)": "raw", "复权 (adjusted)": "adjusted"},
        value="未复权 (raw)",
        inline=True,
        label="价格口径",
    )
    stock_start_input = mo.ui.text(
        value="",
        placeholder="YYYY-MM-DD（留空默认近120开市日）",
        label="开始日期",
    )
    stock_end_input = mo.ui.text(
        value="",
        placeholder="YYYY-MM-DD（留空默认最新行情日）",
        label="结束日期",
    )
    stock_as_of_input = mo.ui.text(
        value="",
        placeholder="YYYY-MM-DD（留空默认区间末）",
        label="as_of_date 截止",
    )

    group_options: dict[str, str | None] = {"全部 (21 字段)": None}
    for grp in FINANCIAL_GROUP_ORDER:
        group_options[grp] = grp
    fin_group_dropdown = mo.ui.dropdown(
        options=group_options,
        value="全部 (21 字段)",
        label="财报指标组",
    )
    fin_cutoff_input = mo.ui.text(
        value="",
        placeholder="YYYY-MM-DD（留空默认最新可见开市日）",
        label="财报 PIT 截止日",
    )

    # Tab 3: Industry Cross-Section & Drilldown controls
    ind_date_input = mo.ui.text(
        value="",
        placeholder="YYYY-MM-DD（留空默认最新开市有 bar 日）",
        label="行业截面日",
    )
    ind_metric_dropdown = mo.ui.dropdown(
        options={
            "总流通市值 (亿元)": "total_circ_mv_cny",
            "在市标的家数": "stock_count",
            "PE_TTM 中位数 (>0)": "median_pe_ttm",
            "PB 中位数 (>0)": "median_pb",
            "涨跌停触及次数 (原价/非停牌)": "limit_touches",
            "确认停牌家数 (suspend ∪ 零量)": "confirmed_suspended_count",
        },
        value="总流通市值 (亿元)",
        label="汇总条图指标",
    )
    ind_y_mode_radio = mo.ui.radio(
        options={
            "原价日比率 (close/pre_close - 1)": "price",
            "最新已核实可见 ROE (roe_wa)": "roe",
        },
        value="原价日比率 (close/pre_close - 1)",
        inline=True,
        label="下钻纵轴模式",
    )
    ind_x_metric_radio = mo.ui.radio(
        options={"PE_TTM": "pe_ttm", "PB": "pb"},
        value="PE_TTM",
        inline=True,
        label="气泡横轴",
    )
    ind_color_radio = mo.ui.radio(
        options={"板块 (board)": "board", "历史 ST": "st"},
        value="板块 (board)",
        inline=True,
        label="气泡着色",
    )
    ind_sort_dropdown = mo.ui.dropdown(
        options={
            "流通市值 (circ_mv_cny)": "circ_mv_cny",
            "原价日比率 (price_change_ratio)": "price_change_ratio",
            "最新 ROE (latest_roe)": "latest_roe",
            "PE_TTM (pe_ttm)": "pe_ttm",
            "PB (pb)": "pb",
            "收盘价 (raw_close)": "raw_close",
            "换手率 (turnover_rate)": "turnover_rate",
            "成交量 (volume_shares)": "volume_shares",
            "标的代码 (instrument_id)": "instrument_id",
            "板块 (board)": "board",
            "历史ST (is_st)": "is_st",
            "交易状态 (bar_status)": "bar_status",
        },
        value="流通市值 (circ_mv_cny)",
        label="明细排序列",
    )
    ind_desc_radio = mo.ui.radio(
        options={"降序 (NULLS LAST)": "desc", "升序 (NULLS LAST)": "asc"},
        value="降序 (NULLS LAST)",
        inline=True,
        label="排序方向",
    )
    ind_page_size_dropdown = mo.ui.dropdown(
        options={f"每页 {sz} 条": sz for sz in ALLOWED_UI_PAGE_SIZES},
        value=f"每页 {ALLOWED_UI_PAGE_SIZES[0]} 条",
        label="分页大小",
    )
    ind_page_input = mo.ui.number(
        start=1,
        stop=1000,
        step=1,
        value=1,
        label="页码",
    )

    # Tab 4: Health Inspection controls
    health_start_input = mo.ui.text(
        value="",
        placeholder="YYYY-MM-DD（留空不限起点）",
        label="巡检开始日期",
    )
    health_end_input = mo.ui.text(
        value="",
        placeholder="YYYY-MM-DD（留空默认上海今日）",
        label="巡检结束日期",
    )
    return (
        fin_cutoff_input,
        fin_group_dropdown,
        health_end_input,
        health_start_input,
        ind_color_radio,
        ind_date_input,
        ind_desc_radio,
        ind_metric_dropdown,
        ind_page_input,
        ind_page_size_dropdown,
        ind_sort_dropdown,
        ind_x_metric_radio,
        ind_y_mode_radio,
        price_mode_radio,
        stock_as_of_input,
        stock_end_input,
        stock_start_input,
    )


@app.cell
def _(
    active_data_dir: Path,
    ind_date_input: mo.ui.text,
    overview: StoreOverview | None,
) -> tuple[mo.ui.dropdown, str | None, IndustryCrossSectionResult | None]:
    ind_res: IndustryCrossSectionResult | None = None
    ind_err: str | None = None

    if overview is not None and overview.state == "ready":
        cs_d, cs_err = parse_optional_iso_date(str(ind_date_input.value), "行业截面日")
        if cs_err is not None:
            ind_err = cs_err
        else:
            try:
                ind_res = query_industry_cross_section(active_data_dir, trade_date=cs_d)
            except QuantError as exc:
                ind_err = f"[{exc.code}] {exc.message}"

    ind_options: dict[str, str] = {}
    if ind_res is not None:
        for row in ind_res.industries:
            ind_options[f"{row.industry_l1} ({row.stock_count} 家)"] = row.industry_l1

    default_ind_label = next(iter(ind_options.keys()), None)
    ind_drill_dropdown = mo.ui.dropdown(
        options=ind_options,
        value=default_ind_label,
        searchable=True,
        label=f"下钻行业（共 {len(ind_options)} 个）",
    )
    return ind_drill_dropdown, ind_err, ind_res


@app.cell
def _(
    active_data_dir: Path,
    fin_cutoff_input: mo.ui.text,
    fin_group_dropdown: mo.ui.dropdown,
    health_end_input: mo.ui.text,
    health_start_input: mo.ui.text,
    ind_color_radio: mo.ui.radio,
    ind_date_input: mo.ui.text,
    ind_desc_radio: mo.ui.radio,
    ind_drill_dropdown: mo.ui.dropdown,
    ind_err: str | None,
    ind_metric_dropdown: mo.ui.dropdown,
    ind_page_input: mo.ui.number,
    ind_page_size_dropdown: mo.ui.dropdown,
    ind_res: IndustryCrossSectionResult | None,
    ind_sort_dropdown: mo.ui.dropdown,
    ind_x_metric_radio: mo.ui.radio,
    ind_y_mode_radio: mo.ui.radio,
    instrument_dropdown: mo.ui.dropdown,
    overview: StoreOverview | None,
    price_mode_radio: mo.ui.radio,
    stock_as_of_input: mo.ui.text,
    stock_end_input: mo.ui.text,
    stock_start_input: mo.ui.text,
) -> tuple[mo.ui.tabs]:
    selected_inst = instrument_dropdown.value

    # --- Tab 1: Stock Overview ---
    stock_controls = mo.hstack(
        [price_mode_radio, stock_start_input, stock_end_input, stock_as_of_input],
        wrap=True,
        gap=0.75,
    )
    stock_items: list[object] = [stock_controls]

    if overview is None or overview.state != "ready":
        stock_items.append(
            mo.callout(mo.md("请先准备 `canonical/` 规范数据目录。"), kind="warn")
        )
    elif not selected_inst:
        stock_items.append(
            mo.callout(mo.md("当前未选择标的（或无可匹配标的）。"), kind="neutral")
        )
    else:
        sd, sd_err = parse_optional_iso_date(str(stock_start_input.value), "开始日期")
        ed, ed_err = parse_optional_iso_date(str(stock_end_input.value), "结束日期")
        ad, ad_err = parse_optional_iso_date(str(stock_as_of_input.value), "as_of_date")
        parse_errs = [e for e in (sd_err, ed_err, ad_err) if e is not None]
        if parse_errs:
            stock_items.append(
                mo.callout(mo.md("\n".join(f"- {e}" for e in parse_errs)), kind="danger")
            )
        else:
            raw_mode = str(price_mode_radio.value)
            mode: PriceMode = "adjusted" if raw_mode == "adjusted" else "raw"
            try:
                stock_res = query_stock_overview(
                    active_data_dir,
                    str(selected_inst),
                    start_date=sd,
                    end_date=ed,
                    as_of_date=ad,
                    price_mode=mode,
                )
            except QuantError as exc:
                stock_items.append(
                    mo.callout(
                        mo.md(f"**个股视图查询失败**: `[{exc.code}]` {exc.message}"),
                        kind="danger",
                    )
                )
            else:
                traded_n = sum(1 for b in stock_res.bars if b.bar_status == "traded")
                susp_n = sum(1 for b in stock_res.bars if b.bar_status == "suspended")
                zvol_n = sum(1 for b in stock_res.bars if b.bar_status == "zero_volume")
                miss_n = sum(1 for b in stock_res.bars if b.bar_status == "missing_bar")
                st_n = sum(1 for b in stock_res.bars if b.is_st is True)
                cutoff_str = (
                    stock_res.cutoff_date.isoformat()
                    if stock_res.cutoff_date is not None
                    else "无"
                )
                meta = stock_res.metadata
                list_date_str = (
                    meta.list_date.isoformat() if meta and meta.list_date else "未知"
                )
                meta_str = (
                    f"板块: `{meta.board or '未知'}` | "
                    f"状态: `{meta.list_status or '未知'}` | "
                    f"上市日: `{list_date_str}`"
                    if meta is not None
                    else "元数据缺失"
                )
                stock_items.append(
                    mo.md(
                        f"**标的**: `{stock_res.instrument_id}` | **截止**: `{cutoff_str}` | "
                        f"{meta_str}\n\n"
                        f"**会话统计**: 共 `{len(stock_res.bars)}` 日"
                        f"（正常 `{traded_n}` / 停牌 `{susp_n}` / "
                        f"零量 `{zvol_n}` / 缺bar `{miss_n}`） | "
                        f"**历史ST**: `{st_n}` 日 | "
                        f"**除权标记**: `{len(stock_res.ex_dividend_markers)}`"
                    )
                )
                if stock_res.warnings:
                    stock_items.append(
                        mo.callout(
                            mo.md("\n".join(f"- {w}" for w in stock_res.warnings)),
                            kind="warn",
                        )
                    )
                stock_items.append(mo.ui.plotly(build_stock_price_figure(stock_res)))
                stock_items.append(mo.ui.plotly(build_stock_valuation_figure(stock_res)))
                if stock_res.ex_dividend_markers:
                    ex_rows = [
                        {
                            "除权日": m.ex_date.isoformat(),
                            "公告日": ", ".join(d.isoformat() for d in m.ann_dates),
                            "每股分红(元)": m.total_cash_div_per_share,
                            "送转比例": m.total_bonus_ratio,
                            "合并事件数": m.event_count,
                        }
                        for m in stock_res.ex_dividend_markers
                    ]
                    stock_items.append(
                        mo.md("### 除权事件（按公告日 <= 截止日筛选，同日去重）")
                    )
                    stock_items.append(mo.ui.table(ex_rows, selection=None))

    # --- Tab 2: Financial PIT ---
    fin_controls = mo.hstack([fin_group_dropdown, fin_cutoff_input], wrap=True, gap=0.75)
    fin_items: list[object] = [fin_controls]

    if overview is None or overview.state != "ready":
        fin_items.append(
            mo.callout(mo.md("请先准备 `canonical/` 规范数据目录。"), kind="warn")
        )
    elif not selected_inst:
        fin_items.append(
            mo.callout(mo.md("当前未选择标的（或无可匹配标的）。"), kind="neutral")
        )
    else:
        fc, fc_err = parse_optional_iso_date(str(fin_cutoff_input.value), "财报 PIT 截止日")
        if fc_err is not None:
            fin_items.append(mo.callout(mo.md(fc_err), kind="danger"))
        else:
            raw_grp = fin_group_dropdown.value
            sel_grp = str(raw_grp) if raw_grp is not None else None
            try:
                fin_res = query_financial_pit(
                    active_data_dir,
                    str(selected_inst),
                    cutoff_date=fc,
                    field_group=sel_grp,
                )
            except QuantError as exc:
                fin_items.append(
                    mo.callout(
                        mo.md(f"**财报 PIT 查询失败**: `[{exc.code}]` {exc.message}"),
                        kind="danger",
                    )
                )
            else:
                fin_cutoff_str = (
                    fin_res.cutoff_date.isoformat() if fin_res.cutoff_date is not None else "无"
                )
                fin_items.append(
                    mo.md(
                        f"**标的**: `{fin_res.instrument_id}` | **截止日**: `{fin_cutoff_str}` "
                        f"(`{fin_res.cutoff_mode}`) | "
                        f"**趋势点数**: `{len(fin_res.trend_points)}` | "
                        f"**修订记录数**: `{len(fin_res.revision_rows)}`"
                    )
                )
                if fin_res.warnings:
                    fin_items.append(
                        mo.callout(
                            mo.md("\n".join(f"- {w}" for w in fin_res.warnings)),
                            kind="warn",
                        )
                    )
                fin_items.append(mo.ui.plotly(build_financial_pit_figure(fin_res)))
                if fin_res.revision_rows:
                    rev_table_rows = [
                        {
                            "公告日": r.ann_date.isoformat(),
                            "报告期": r.report_period,
                            "期末": r.report_period_end.isoformat(),
                            "指标": r.field,
                            "分组": r.field_group,
                            "口径": r.metric_kind,
                            "数值": (
                                f"{r.value:.2%}"
                                if r.value is not None and r.metric_kind == "ratio"
                                else (f"{r.value:,.2f}" if r.value is not None else "NULL")
                            ),
                            "update_flag": r.update_flag,
                            "report_type": r.report_type,
                            "生效日": (
                                r.effective_date.isoformat()
                                if r.effective_date is not None
                                else "—"
                            ),
                            "生效状态": r.effective_status_label,
                            "入趋势": "是" if r.in_trend else "否",
                            "修订高亮": r.revision_reason or "首报",
                        }
                        for r in fin_res.revision_rows
                    ]
                    fin_items.append(
                        mo.md(
                            "### 财报公告与修订表"
                            "（`ann_date DESC, report_period, field, update_flag DESC`）"
                        )
                    )
                    fin_items.append(mo.ui.table(rev_table_rows, selection=None))
                else:
                    fin_items.append(
                        mo.callout(
                            mo.md("截至当前截止日无该标的财报公告记录。"),
                            kind="neutral",
                        )
                    )

    # --- Tab 3: Industry Cross-Section ---
    ind_top_controls = mo.hstack(
        [ind_date_input, ind_metric_dropdown, ind_drill_dropdown],
        wrap=True,
        gap=0.75,
    )
    ind_drill_controls = mo.hstack(
        [
            ind_y_mode_radio,
            ind_x_metric_radio,
            ind_color_radio,
            ind_sort_dropdown,
            ind_desc_radio,
            ind_page_size_dropdown,
            ind_page_input,
        ],
        wrap=True,
        gap=0.75,
    )
    ind_items: list[object] = [ind_top_controls]

    if overview is None or overview.state != "ready":
        ind_items.append(
            mo.callout(mo.md("请先准备 `canonical/` 规范数据目录。"), kind="warn")
        )
    elif ind_err is not None:
        ind_items.append(
            mo.callout(mo.md(f"**行业截面查询失败**: {ind_err}"), kind="danger")
        )
    elif ind_res is not None:
        ind_date_str = (
            ind_res.trade_date.isoformat() if ind_res.trade_date is not None else "无"
        )
        univ_tag = (
            "完整在市基数 (`stock_basic`)"
            if ind_res.universe_complete
            else "非完整在市基数（当日观测回退）"
        )
        pit_summary_str = (
            f"exact: `{fmt_int(ind_res.pit_exact_count)}` / "
            f"近似: `{fmt_int(ind_res.approx_count)}` / "
            f"未分类: `{ind_res.unclassified_count}`"
            if ind_res.has_industry_map
            else "缺失 `industry_map`"
        )
        ind_items.append(
            mo.md(
                f"**截面日**: `{ind_date_str}` | **在市基数**: `{ind_res.total_listed_count}` "
                f"({univ_tag}) | **行业数**: `{len(ind_res.industries)}` | "
                f"**PIT 行业质量**: {pit_summary_str}"
            )
        )
        if ind_res.warnings:
            ind_items.append(
                mo.callout(
                    mo.md("\n".join(f"- {w}" for w in ind_res.warnings)),
                    kind="warn",
                )
            )

        ind_metric = coerce_ind_metric(ind_metric_dropdown.value)
        ind_items.append(
            mo.ui.plotly(build_industry_summary_figure(ind_res, metric=ind_metric))
        )

        if ind_res.industries:
            ind_summary_rows = [
                {
                    "一级行业": row.industry_l1,
                    "在市家数": row.stock_count,
                    "交易家数": row.traded_count,
                    "流通市值(亿元)": (
                        fmt_num(row.total_circ_mv_cny / 1e8)
                        if row.total_circ_mv_cny is not None
                        else "—"
                    ),
                    "PE中位数(>0)": fmt_num(row.median_pe_ttm),
                    "PB中位数(>0)": fmt_num(row.median_pb),
                    "原价涨停触及": fmt_int(row.limit_up_touches),
                    "原价跌停触及": fmt_int(row.limit_down_touches),
                    "确认停牌数": fmt_int(row.confirmed_suspended_count),
                    "观测零量": row.zero_volume_count,
                    "PIT行业质量": row.pit_quality_label,
                }
                for row in ind_res.industries
            ]
            ind_items.append(mo.md("### 行业汇总表（按行业键二进制升序，“未分类”置末）"))
            ind_items.append(mo.ui.table(ind_summary_rows, selection=None))

        ind_items.append(mo.md("---\n### 行业下钻（气泡图 + 分页明细表）"))
        ind_items.append(ind_drill_controls)

        sel_industry = ind_drill_dropdown.value
        if not sel_industry:
            ind_items.append(
                mo.callout(mo.md("当前无可选下钻行业。"), kind="neutral")
            )
        else:
            y_mode_val: DrilldownYMode = (
                "roe" if str(ind_y_mode_radio.value) == "roe" else "price"
            )
            x_metric_val: DrilldownXMetric = (
                "pb" if str(ind_x_metric_radio.value) == "pb" else "pe_ttm"
            )
            color_by_val: DrilldownColorBy = (
                "st" if str(ind_color_radio.value) == "st" else "board"
            )
            sort_col = str(ind_sort_dropdown.value or "circ_mv_cny")
            sort_desc = str(ind_desc_radio.value) != "asc"
            page_sz = int(ind_page_size_dropdown.value or 50)
            page_num = max(1, int(ind_page_input.value or 1))
            try:
                drill_res = query_industry_drilldown(
                    active_data_dir,
                    str(sel_industry),
                    trade_date=ind_res.trade_date,
                    y_mode=y_mode_val,
                    x_metric=x_metric_val,
                    color_by=color_by_val,
                    sort_by=sort_col,
                    descending=sort_desc,
                    page=page_num,
                    page_size=page_sz,
                )
            except QuantError as exc:
                ind_items.append(
                    mo.callout(
                        mo.md(f"**行业下钻查询失败**: `[{exc.code}]` {exc.message}"),
                        kind="danger",
                    )
                )
            else:
                total_pages = max(
                    1, (drill_res.total_rows + drill_res.page_size - 1) // drill_res.page_size
                )
                ind_items.append(
                    mo.md(
                        f"**下钻行业**: `{drill_res.industry_l1}` | "
                        f"**总标的数 (`total_rows`)**: `{drill_res.total_rows}` | "
                        f"**已绘气泡**: `{len(drill_res.bubbles)}` "
                        f"（缺坐标未绘 `{drill_res.omitted_bubble_count}` 只，均保留在下表） | "
                        f"**第 `{drill_res.page}` / `{total_pages}` 页** "
                        f"（每页 `{drill_res.page_size}` 条）"
                    )
                )
                if drill_res.warnings:
                    ind_items.append(
                        mo.callout(
                            mo.md("\n".join(f"- {w}" for w in drill_res.warnings)),
                            kind="warn",
                        )
                    )
                ind_items.append(mo.ui.plotly(build_industry_bubble_figure(drill_res)))
                if drill_res.rows:
                    drill_table_rows = [
                        {
                            "标的": r.instrument_id,
                            "板块": r.board or "—",
                            "历史ST": (
                                "是"
                                if r.is_st is True
                                else ("否" if r.is_st is False else "未知")
                            ),
                            "状态": r.bar_status,
                            "收盘价": fmt_num(r.raw_close),
                            "原价日比率": fmt_num(r.price_change_ratio, ".2%"),
                            "最新ROE": fmt_num(r.latest_roe, ".2%"),
                            "ROE报告期": (
                                str(r.roe_report_period)
                                if r.roe_report_period is not None
                                else "—"
                            ),
                            "ROE生效日": (
                                r.roe_effective_date.isoformat()
                                if r.roe_effective_date is not None
                                else "—"
                            ),
                            "PE_TTM": fmt_num(r.pe_ttm),
                            "PB": fmt_num(r.pb),
                            "流通市值(亿元)": (
                                fmt_num(r.circ_mv_cny / 1e8)
                                if r.circ_mv_cny is not None
                                else "—"
                            ),
                            "换手率": fmt_num(r.turnover_rate, ".2%"),
                            "成交量(股)": fmt_int(r.volume_shares),
                            "气泡入图": "是" if r.has_valid_bubble_coords else "缺坐标",
                        }
                        for r in drill_res.rows
                    ]
                    ind_items.append(mo.ui.table(drill_table_rows, selection=None))
                else:
                    ind_items.append(
                        mo.callout(
                            mo.md("当前页无明细记录（请检查页码是否超出总页数）。"),
                            kind="neutral",
                        )
                    )

    # --- Tab 4: Health Inspection ---
    health_controls = mo.hstack([health_start_input, health_end_input], wrap=True, gap=0.75)
    health_items: list[object] = [health_controls]

    if overview is None or overview.state != "ready":
        health_items.append(
            mo.callout(mo.md("请先准备 `canonical/` 规范数据目录。"), kind="warn")
        )
    else:
        hsd, hsd_err = parse_optional_iso_date(str(health_start_input.value), "巡检开始日期")
        hed, hed_err = parse_optional_iso_date(str(health_end_input.value), "巡检结束日期")
        h_errs = [e for e in (hsd_err, hed_err) if e is not None]
        if h_errs:
            health_items.append(
                mo.callout(mo.md("\n".join(f"- {e}" for e in h_errs)), kind="danger")
            )
        else:
            try:
                health_res = query_health_inspection(
                    active_data_dir,
                    start_date=hsd,
                    end_date=hed,
                )
            except QuantError as exc:
                health_items.append(
                    mo.callout(
                        mo.md(f"**健康巡检查询失败**: `[{exc.code}]` {exc.message}"),
                        kind="danger",
                    )
                )
            else:
                health_items.append(
                    mo.md(
                        f"**覆盖会话数**: `{len(health_res.coverage_points)}` | "
                        f"**基准指数数**: `{len(health_res.benchmarks)}` | "
                        f"**QA 热图日期数**: `{len(health_res.qa_dates)}` | "
                        f"**修订日志**: 展示最近 `{len(health_res.revisions)}` / "
                        f"总计 `{health_res.total_revisions_count}` 条\n\n"
                        "提示：QA 热图仅作只读数据巡检提示，**不作为 Quality Evidence 导出门禁**。"
                    )
                )
                if health_res.qa_error_code is not None:
                    health_items.append(
                        mo.callout(
                            mo.md(
                                f"**质量证据链异常 (`{health_res.qa_error_code}`)**: "
                                f"{health_res.qa_error_message}\n\n"
                                "QA 热图已隔离禁用（绝不重编号或伪造最新结论），"
                                "日度覆盖、基准覆盖、修订日志与 Tabs 1–3 正常运行。"
                            ),
                            kind="danger",
                        )
                    )
                if health_res.warnings:
                    health_items.append(
                        mo.callout(
                            mo.md("\n".join(f"- {w}" for w in health_res.warnings)),
                            kind="warn",
                        )
                    )

                health_items.append(mo.md("### 1. 日度覆盖与确认停牌去重计数"))
                health_items.append(mo.ui.plotly(build_health_coverage_figure(health_res)))

                health_items.append(mo.md("### 2. 基准指数覆盖 (`index_daily` · 独立展示)"))
                health_items.append(mo.ui.plotly(build_health_benchmark_figure(health_res)))
                if health_res.benchmarks:
                    bench_rows = [
                        {
                            "基准指数": b.index_id,
                            "覆盖日数": b.covered_sessions,
                            "最早日期": b.earliest_date.isoformat(),
                            "最新日期": b.latest_date.isoformat(),
                        }
                        for b in health_res.benchmarks
                    ]
                    health_items.append(mo.ui.table(bench_rows, selection=None))

                health_items.append(mo.md("### 3. 质量日志最新热图 (`quality_log`)"))
                health_items.append(mo.ui.plotly(build_health_qa_heatmap_figure(health_res)))

                health_items.append(
                    mo.md(
                        f"### 4. 最近 {health_res.revisions_limit} 条修订日志 (`revisions_log`)"
                    )
                )
                if not health_res.has_revisions_log:
                    health_items.append(
                        mo.callout(mo.md("`revisions_log` 表缺失：无修订日志。"), kind="neutral")
                    )
                elif not health_res.revisions:
                    health_items.append(
                        mo.callout(mo.md("`revisions_log` 当前为空（0 条记录）。"), kind="neutral")
                    )
                else:
                    rev_log_rows = [
                        {
                            "logged_at": (
                                r.logged_at.isoformat() if r.logged_at is not None else "—"
                            ),
                            "dataset": r.dataset or "—",
                            "instrument_id": r.instrument_id or "—",
                            "trade_date": (
                                r.trade_date.isoformat() if r.trade_date is not None else "—"
                            ),
                            "field": r.field or "—",
                            "old_value": r.old_value if r.old_value is not None else "NULL",
                            "new_value": r.new_value if r.new_value is not None else "NULL",
                            "source": r.source or "—",
                            "物理行号": r.physical_row_number,
                        }
                        for r in health_res.revisions
                    ]
                    health_items.append(mo.ui.table(rev_log_rows, selection=None))

    tabs = mo.ui.tabs(
        {
            "个股透视 (Stock Overview)": mo.vstack(stock_items),
            "财报 PIT (Financial PIT)": mo.vstack(fin_items),
            "行业截面 (Industry Cross-Section)": mo.vstack(ind_items),
            "数据健康巡检 (Health Inspection)": mo.vstack(health_items),
        }
    )
    mo.output.replace(tabs)
    return (tabs,)


if __name__ == "__main__":
    app.run()
