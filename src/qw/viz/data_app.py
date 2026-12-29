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
        build_financial_pit_figure,
        build_stock_price_figure,
        build_stock_valuation_figure,
    )
    from qw.viz.queries import (
        FINANCIAL_GROUP_ORDER,
        PriceMode,
        StoreOverview,
        query_financial_pit,
        query_stock_overview,
        query_store_overview,
        search_instruments,
    )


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
    return (
        fin_cutoff_input,
        fin_group_dropdown,
        price_mode_radio,
        stock_as_of_input,
        stock_end_input,
        stock_start_input,
    )


@app.cell
def _(
    active_data_dir: Path,
    fin_cutoff_input: mo.ui.text,
    fin_group_dropdown: mo.ui.dropdown,
    instrument_dropdown: mo.ui.dropdown,
    overview: StoreOverview | None,
    price_mode_radio: mo.ui.radio,
    stock_as_of_input: mo.ui.text,
    stock_end_input: mo.ui.text,
    stock_start_input: mo.ui.text,
) -> tuple[mo.ui.tabs]:
    def _parse_optional_iso_date(raw: str, label: str) -> tuple[date | None, str | None]:
        text = raw.strip()
        if not text:
            return None, None
        try:
            return date.fromisoformat(text), None
        except ValueError:
            return None, f"{label} 日期格式无效（应为 YYYY-MM-DD）：{text!r}"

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
        sd, sd_err = _parse_optional_iso_date(str(stock_start_input.value), "开始日期")
        ed, ed_err = _parse_optional_iso_date(str(stock_end_input.value), "结束日期")
        ad, ad_err = _parse_optional_iso_date(str(stock_as_of_input.value), "as_of_date")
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
        fc, fc_err = _parse_optional_iso_date(str(fin_cutoff_input.value), "财报 PIT 截止日")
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

    tabs = mo.ui.tabs(
        {
            "个股透视 (Stock Overview)": mo.vstack(stock_items),
            "财报 PIT (Financial PIT)": mo.vstack(fin_items),
        }
    )
    mo.output.replace(tabs)
    return (tabs,)


if __name__ == "__main__":
    app.run()
