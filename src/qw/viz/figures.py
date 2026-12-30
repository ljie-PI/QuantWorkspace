"""Isolated Plotly chart builders for local read-only visualization.

Hard invariants:
- Never import ``marimo`` or ``duckdb`` or perform file I/O.
- Consume typed query result dataclasses from ``qw.viz.queries`` and return
  ``plotly.graph_objects.Figure`` objects verifiable via ``Figure.to_plotly_json()``.
"""

from __future__ import annotations

import math
from collections import defaultdict
from typing import Any, Final, Literal

import plotly.graph_objects as go
from plotly.subplots import make_subplots

from qw.viz.queries import (
    FinancialPitResult,
    FinancialTrendPoint,
    HealthInspectionResult,
    HeatmapCellState,
    IndustryBubblePoint,
    IndustryCrossSectionResult,
    IndustryDrilldownResult,
    QualityHeatmapCell,
    StockOverviewResult,
)

IndustrySummaryMetric = Literal[
    "total_circ_mv_cny",
    "stock_count",
    "median_pe_ttm",
    "median_pb",
    "limit_touches",
    "confirmed_suspended_count",
]

_BOARD_COLORS: Final[dict[str, str]] = {
    "main": "#2563eb",
    "chinext": "#16a34a",
    "star": "#ea580c",
    "bse": "#9333ea",
    "未知板块": "#64748b",
}
_ST_COLORS: Final[dict[str, str]] = {
    "ST/退市警示": "#dc2626",
    "正常": "#2563eb",
    "ST状态未知": "#94a3b8",
}

_QA_STATE_CODES: Final[dict[HeatmapCellState, int]] = {
    "not_applicable": 0,
    "unchecked": 1,
    "pass": 2,
    "warning": 3,
    "blocked": 4,
    "invalid": 5,
}
_QA_STATE_TEXT: Final[dict[HeatmapCellState, str]] = {
    "not_applicable": "N/A",
    "unchecked": "未检",
    "pass": "PASS",
    "warning": "WARN",
    "blocked": "BLOCK",
    "invalid": "INVALID",
}
_QA_STATE_LABELS: Final[dict[HeatmapCellState, str]] = {
    "not_applicable": "不适用 (N/A)",
    "unchecked": "未检 (无记录 ≠ 通过)",
    "pass": "通过 (pass)",
    "warning": "警告 (warning)",
    "blocked": "阻断 (blocked)",
    "invalid": "非法/空状态 (invalid)",
}
_QA_DISCRETE_COLORSCALE: Final[list[list[Any]]] = [
    [0.0 / 6.0, "#e2e8f0"],
    [1.0 / 6.0, "#e2e8f0"],
    [1.0 / 6.0, "#cbd5e1"],
    [2.0 / 6.0, "#cbd5e1"],
    [2.0 / 6.0, "#22c55e"],
    [3.0 / 6.0, "#22c55e"],
    [3.0 / 6.0, "#f59e0b"],
    [4.0 / 6.0, "#f59e0b"],
    [4.0 / 6.0, "#ef4444"],
    [5.0 / 6.0, "#ef4444"],
    [5.0 / 6.0, "#a855f7"],
    [6.0 / 6.0, "#a855f7"],
]

_METRIC_KIND_ORDER: Final[tuple[str, ...]] = ("flow_ytd", "stock_point", "ratio")
_METRIC_KIND_LABELS: Final[dict[str, str]] = {
    "flow_ytd": "流量指标 YTD (元 / flow_ytd)",
    "stock_point": "存量指标 (元 / stock_point)",
    "ratio": "比率指标 (% / ratio)",
}

_STATUS_SHADING: Final[dict[str, tuple[str, str]]] = {
    "suspended": ("rgba(148, 163, 184, 0.30)", "停牌"),
    "missing_bar": ("rgba(245, 158, 11, 0.24)", "缺bar"),
    "zero_volume": ("rgba(96, 165, 250, 0.22)", "零成交量"),
}


def _empty_figure(title: str, message: str, *, height: int = 380) -> go.Figure:
    fig = go.Figure()
    fig.add_annotation(
        text=message,
        xref="paper",
        yref="paper",
        x=0.5,
        y=0.5,
        showarrow=False,
        font={"size": 14, "color": "#475569"},
        align="center",
    )
    fig.update_layout(
        title=title,
        height=height,
        template="plotly_white",
        xaxis={"visible": False},
        yaxis={"visible": False},
        margin={"l": 40, "r": 30, "t": 60, "b": 40},
    )
    return fig


def build_stock_price_figure(result: StockOverviewResult) -> go.Figure:
    """Build the Stock Overview K-line, limits, ex-div, ST, and share-volume figure."""
    mode_label = "复权" if result.price_mode == "adjusted" else "未复权"
    title = f"{result.instrument_id} 行情与成交量 ({mode_label})"
    if not result.calendar_complete and result.bars:
        title += " [缺交易日历·不完整]"

    if not result.bars:
        reason = (
            result.warnings[0]
            if result.warnings
            else f"无 {result.instrument_id} 的可展示行情会话。"
        )
        return _empty_figure(title, reason, height=520)

    x_dates = [bar.trade_date.isoformat() for bar in result.bars]
    date_to_idx = {bar.trade_date: idx for idx, bar in enumerate(result.bars)}

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.06,
        row_heights=[0.74, 0.26],
        subplot_titles=(f"价格与涨跌停 ({mode_label})", "成交量 (股 · 不复权缩放)"),
    )

    # Row 1: Candlestick — suspended, zero_volume, missing_bar, and invalid-adj days have None.
    fig.add_trace(
        go.Candlestick(
            x=x_dates,
            open=[bar.display_open for bar in result.bars],
            high=[bar.display_high for bar in result.bars],
            low=[bar.display_low for bar in result.bars],
            close=[bar.display_close for bar in result.bars],
            name=f"K线 ({mode_label})",
            increasing_line_color="#dc2626",
            decreasing_line_color="#16a34a",
            meta={"role": "candlestick", "price_mode": result.price_mode},
        ),
        row=1,
        col=1,
    )

    # Row 1: Up/Down limits (same-day raw or adjusted; None when invalid adj_factor).
    fig.add_trace(
        go.Scatter(
            x=x_dates,
            y=[bar.display_up_limit for bar in result.bars],
            mode="lines",
            name="涨停价",
            line={"color": "#ef4444", "width": 1.1, "dash": "dot"},
            connectgaps=False,
            meta={"role": "up_limit"},
        ),
        row=1,
        col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=x_dates,
            y=[bar.display_down_limit for bar in result.bars],
            mode="lines",
            name="跌停价",
            line={"color": "#22c55e", "width": 1.1, "dash": "dot"},
            connectgaps=False,
            meta={"role": "down_limit"},
        ),
        row=1,
        col=1,
    )

    # Distinct shading shapes for suspended / missing_bar / zero_volume blank session slots.
    shapes: list[dict[str, Any]] = []
    status_dates: dict[str, list[str]] = defaultdict(list)
    st_dates: list[str] = []
    st_hover: list[str] = []

    for idx, bar in enumerate(result.bars):
        if bar.bar_status in _STATUS_SHADING:
            fill_color, label = _STATUS_SHADING[bar.bar_status]
            status_dates[bar.bar_status].append(x_dates[idx])
            shapes.append(
                {
                    "type": "rect",
                    "xref": "x",
                    "yref": "y domain",
                    "x0": idx - 0.45,
                    "x1": idx + 0.45,
                    "y0": 0.0,
                    "y1": 1.0,
                    "fillcolor": fill_color,
                    "line": {"width": 0},
                    "layer": "below",
                    "name": f"status:{bar.bar_status}",
                    "label": {"text": ""} if label else {},
                }
            )
        if bar.is_st is True:
            st_dates.append(x_dates[idx])
            st_hover.append(
                f"{x_dates[idx]}<br>历史ST: 是"
                + (f"<br>名称: {bar.st_name}" if bar.st_name else "")
            )
            shapes.append(
                {
                    "type": "rect",
                    "xref": "x",
                    "yref": "y domain",
                    "x0": idx - 0.45,
                    "x1": idx + 0.45,
                    "y0": 0.94,
                    "y1": 1.0,
                    "fillcolor": "rgba(219, 39, 119, 0.35)",
                    "line": {"width": 0},
                    "layer": "above",
                    "name": "st_period",
                }
            )

    # Determine an anchor Y value for overlay markers (ST / ex-dividend) without distorting scale.
    valid_highs = [bar.display_high for bar in result.bars if bar.display_high is not None]
    valid_lows = [bar.display_low for bar in result.bars if bar.display_low is not None]
    marker_y_top = max(valid_highs) if valid_highs else 0.0
    marker_y_bottom = min(valid_lows) if valid_lows else 0.0

    # Legend entries + explicit hover traces for blank-session reasons (distinct by reason).
    for status_key in ("suspended", "missing_bar", "zero_volume"):
        dates_for_status = status_dates.get(status_key, [])
        if not dates_for_status:
            continue
        fill_color, label = _STATUS_SHADING[status_key]
        fig.add_trace(
            go.Scatter(
                x=dates_for_status,
                y=[marker_y_bottom for _ in dates_for_status],
                mode="markers",
                name=f"空白会话: {label}",
                marker={"symbol": "square", "size": 7, "color": fill_color, "line": {"width": 1}},
                hovertemplate=f"%{{x}}<br>会话状态: {label}<extra></extra>",
                meta={"role": "blank_session", "bar_status": status_key},
            ),
            row=1,
            col=1,
        )

    if st_dates:
        fig.add_trace(
            go.Scatter(
                x=st_dates,
                y=[marker_y_top for _ in st_dates],
                mode="markers",
                name="历史 ST",
                marker={"symbol": "triangle-down", "size": 7, "color": "#be185d"},
                text=st_hover,
                hovertemplate="%{text}<extra></extra>",
                meta={"role": "st_marker"},
            ),
            row=1,
            col=1,
        )

    # Deduplicated ex-dividend vertical lines + marker trace (1 per ex_date).
    ex_x: list[str] = []
    ex_y: list[float] = []
    ex_text: list[str] = []
    for marker in result.ex_dividend_markers:
        ex_idx = date_to_idx.get(marker.ex_date)
        if ex_idx is None:
            continue
        ex_iso = marker.ex_date.isoformat()
        shapes.append(
            {
                "type": "line",
                "xref": "x",
                "yref": "paper",
                "x0": ex_idx,
                "x1": ex_idx,
                "y0": 0.0,
                "y1": 1.0,
                "line": {"color": "#7c3aed", "width": 1.3, "dash": "dash"},
                "name": f"ex_dividend:{ex_iso}",
            }
        )
        ann_str = ", ".join(d.isoformat() for d in marker.ann_dates)
        cash_str = (
            f"{marker.total_cash_div_per_share:.4f}"
            if marker.total_cash_div_per_share is not None
            else "N/A"
        )
        bonus_str = (
            f"{marker.total_bonus_ratio:.4f}" if marker.total_bonus_ratio is not None else "N/A"
        )
        ex_x.append(ex_iso)
        ex_y.append(marker_y_top)
        ex_text.append(
            f"除权日: {ex_iso}<br>公告日: {ann_str}<br>"
            f"每股现金分红: {cash_str}<br>送转比例: {bonus_str}"
            + (f"<br>合并记录数: {marker.event_count}" if marker.event_count > 1 else "")
        )

    if ex_x:
        fig.add_trace(
            go.Scatter(
                x=ex_x,
                y=ex_y,
                mode="markers",
                name="除权日 (Ex-Div)",
                marker={"symbol": "diamond", "size": 9, "color": "#7c3aed"},
                text=ex_text,
                hovertemplate="%{text}<extra></extra>",
                meta={"role": "ex_dividend"},
            ),
            row=1,
            col=1,
        )

    # Row 2: Volume in shares (NEVER scaled by adj_factor).
    vol_y: list[int | None] = []
    vol_colors: list[str] = []
    for bar in result.bars:
        if bar.bar_status in ("traded", "zero_volume"):
            vol_y.append(bar.volume_shares)
        else:
            vol_y.append(None)
        if (
            bar.bar_status == "traded"
            and bar.raw_open is not None
            and bar.raw_close is not None
            and bar.raw_close >= bar.raw_open
        ):
            vol_colors.append("rgba(220, 38, 38, 0.70)")
        else:
            vol_colors.append("rgba(22, 163, 74, 0.70)")

    fig.add_trace(
        go.Bar(
            x=x_dates,
            y=vol_y,
            name="成交量 (股)",
            marker_color=vol_colors,
            hovertemplate="%{x}<br>成交量: %{y:,} 股<extra></extra>",
            meta={"role": "volume_shares", "unit": "shares"},
        ),
        row=2,
        col=1,
    )

    fig.update_layout(
        title=title,
        height=600,
        template="plotly_white",
        shapes=shapes,
        xaxis_rangeslider_visible=False,
        hovermode="x unified",
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.03, "xanchor": "left", "x": 0.0},
        margin={"l": 65, "r": 35, "t": 90, "b": 45},
    )
    fig.update_xaxes(
        type="category",
        categoryorder="array",
        categoryarray=x_dates,
    )
    fig.update_yaxes(title_text=f"价格 ({mode_label})", row=1, col=1)
    fig.update_yaxes(title_text="成交量 (股)", row=2, col=1)
    return fig


def build_stock_valuation_figure(result: StockOverviewResult) -> go.Figure:
    """Build multi-axis valuation & turnover figure strictly from ``daily_basic``."""
    title = f"{result.instrument_id} 估值与换手率 (daily_basic)"
    if not result.bars:
        reason = (
            result.warnings[0]
            if result.warnings
            else f"无 {result.instrument_id} 的可展示估值会话。"
        )
        return _empty_figure(title, reason, height=440)

    has_any_val = any(
        bar.pe_ttm is not None
        or bar.pb is not None
        or bar.circ_mv_cny is not None
        or bar.turnover_rate is not None
        for bar in result.bars
    )
    if not has_any_val:
        msg = (
            "daily_basic 表缺失，无法展示 PE/PB、流通市值与换手率。"
            if "daily_basic" in result.missing_tables
            else "当前窗口内无 daily_basic 有效估值/换手率记录。"
        )
        return _empty_figure(title, msg, height=400)

    x_dates = [bar.trade_date.isoformat() for bar in result.bars]
    fig = make_subplots(
        rows=3,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.08,
        specs=[[{"secondary_y": True}], [{}], [{}]],
        subplot_titles=("PE (TTM) / PB", "流通市值 (元)", "换手率 (%)"),
    )

    fig.add_trace(
        go.Scatter(
            x=x_dates,
            y=[bar.pe_ttm for bar in result.bars],
            mode="lines",
            name="PE (TTM)",
            line={"color": "#2563eb", "width": 1.6},
            connectgaps=False,
            meta={"role": "pe_ttm"},
        ),
        row=1,
        col=1,
        secondary_y=False,
    )
    fig.add_trace(
        go.Scatter(
            x=x_dates,
            y=[bar.pb for bar in result.bars],
            mode="lines",
            name="PB",
            line={"color": "#d97706", "width": 1.6, "dash": "dash"},
            connectgaps=False,
            meta={"role": "pb"},
        ),
        row=1,
        col=1,
        secondary_y=True,
    )
    fig.add_trace(
        go.Scatter(
            x=x_dates,
            y=[bar.circ_mv_cny for bar in result.bars],
            mode="lines",
            name="流通市值 (元)",
            line={"color": "#0d9488", "width": 1.6},
            fill="tozeroy",
            fillcolor="rgba(13, 148, 136, 0.10)",
            connectgaps=False,
            hovertemplate="%{x}<br>流通市值: %{y:,.2f} 元<extra></extra>",
            meta={"role": "circ_mv_cny", "unit": "CNY"},
        ),
        row=2,
        col=1,
    )
    fig.add_trace(
        go.Bar(
            x=x_dates,
            y=[bar.turnover_rate for bar in result.bars],
            name="换手率 (%)",
            marker_color="rgba(99, 102, 241, 0.72)",
            hovertemplate="%{x}<br>换手率: %{y:.2%}<extra></extra>",
            meta={"role": "turnover_rate", "unit": "ratio_percent"},
        ),
        row=3,
        col=1,
    )

    fig.update_layout(
        title=title,
        height=540,
        template="plotly_white",
        hovermode="x unified",
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.03, "xanchor": "left", "x": 0.0},
        margin={"l": 70, "r": 65, "t": 85, "b": 45},
    )
    fig.update_xaxes(
        type="category",
        categoryorder="array",
        categoryarray=x_dates,
    )
    fig.update_yaxes(title_text="PE (TTM)", row=1, col=1, secondary_y=False)
    fig.update_yaxes(title_text="PB", row=1, col=1, secondary_y=True)
    fig.update_yaxes(title_text="流通市值 (元)", row=2, col=1)
    fig.update_yaxes(title_text="换手率 (%)", tickformat=".2%", row=3, col=1)
    return fig


def build_financial_pit_figure(result: FinancialPitResult) -> go.Figure:
    """Build Financial PIT trend figure grouped by canonical ``metric_kind``.

    Never draws an unverified trend when ``result.can_plot_trend`` is False, and
    separates ``legacy_pre_calendar_unverified`` points from verified sessions.
    """
    group_label = result.selected_group if result.selected_group is not None else "全部 21 指标"
    cutoff_label = result.cutoff_date.isoformat() if result.cutoff_date is not None else "N/A"
    title = f"{result.instrument_id} 财报 PIT 趋势 ({group_label} · 截止 {cutoff_label})"

    if not result.can_plot_trend:
        msg = (
            "无可用交易日历：禁止绘制未经验证的 PIT 趋势（请查看下方自然日修订表）。"
            if not result.has_usable_calendar
            else (
                result.warnings[0]
                if result.warnings
                else "当前截止条件下无法绘制已验证的 PIT 趋势。"
            )
        )
        return _empty_figure(title, msg, height=360)

    if not result.trend_points:
        msg = (
            "financial_pit 表缺失。"
            if "financial_pit" in result.missing_tables
            else f"截至 {cutoff_label} 无已生效的 {group_label} 财报 PIT 趋势数据。"
        )
        return _empty_figure(title, msg, height=360)

    points_by_kind: dict[str, list[FinancialTrendPoint]] = defaultdict(list)
    for pt in result.trend_points:
        kind = pt.metric_kind or "unknown"
        points_by_kind[kind].append(pt)

    ordered_kinds = [k for k in _METRIC_KIND_ORDER if k in points_by_kind]
    for k in sorted(points_by_kind):
        if k not in ordered_kinds:
            ordered_kinds.append(k)

    all_periods = sorted({(pt.report_period_end, pt.report_period) for pt in result.trend_points})
    period_labels = [f"{pe.isoformat()} ({rp})" for pe, rp in all_periods]
    period_to_label = {
        (pe, rp): lbl for (pe, rp), lbl in zip(all_periods, period_labels, strict=True)
    }

    subplot_titles = tuple(_METRIC_KIND_LABELS.get(k, k) for k in ordered_kinds)
    fig = make_subplots(
        rows=len(ordered_kinds),
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.10 if len(ordered_kinds) > 1 else 0.08,
        subplot_titles=subplot_titles,
    )

    for row_idx, kind in enumerate(ordered_kinds, start=1):
        kind_pts = points_by_kind[kind]
        by_field: dict[str, list[FinancialTrendPoint]] = defaultdict(list)
        for pt in kind_pts:
            by_field[pt.field].append(pt)

        value_fmt = ".2%" if kind == "ratio" else ",.2f"
        unit_suffix = "" if kind == "ratio" else " 元"

        for field_name in sorted(by_field):
            field_pts = sorted(
                by_field[field_name],
                key=lambda p: (p.report_period_end, p.report_period),
            )
            verified_pts = [p for p in field_pts if not p.is_legacy_unverified]
            legacy_pts = [p for p in field_pts if p.is_legacy_unverified]

            if verified_pts:
                verified_x = [
                    period_to_label[(p.report_period_end, p.report_period)]
                    for p in verified_pts
                ]
                fig.add_trace(
                    go.Scatter(
                        x=verified_x,
                        y=[p.value for p in verified_pts],
                        mode="lines+markers",
                        name=field_name,
                        text=[
                            (
                                f"指标: {p.field} ({p.metric_kind})<br>"
                                f"报告期: {p.report_period} ({p.report_period_end.isoformat()})<br>"
                                f"公告日: {p.ann_date.isoformat()}<br>"
                                f"生效日 (+1开市日): {p.effective_date.isoformat()}<br>"
                                f"update_flag: {p.update_flag} | report_type: {p.report_type}<br>"
                                f"数值: {p.value:{value_fmt}}{unit_suffix}"
                            )
                            for p in verified_pts
                        ],
                        hovertemplate="%{text}<extra></extra>",
                        meta={
                            "role": "financial_trend_verified",
                            "field": field_name,
                            "metric_kind": kind,
                        },
                    ),
                    row=row_idx,
                    col=1,
                )

            if legacy_pts:
                legacy_x = [
                    period_to_label[(p.report_period_end, p.report_period)]
                    for p in legacy_pts
                ]
                fig.add_trace(
                    go.Scatter(
                        x=legacy_x,
                        y=[p.value for p in legacy_pts],
                        mode="markers",
                        name=f"{field_name} (兼容回退·未核实)",
                        marker={"symbol": "diamond-open", "size": 10, "line": {"width": 2}},
                        text=[
                            (
                                f"指标: {p.field} ({p.metric_kind})<br>"
                                "状态: 兼容回退（早于交易日历起点·非已核实交易日）<br>"
                                f"报告期: {p.report_period} ({p.report_period_end.isoformat()})<br>"
                                f"原始公告日: {p.ann_date.isoformat()}<br>"
                                f"update_flag: {p.update_flag} | report_type: {p.report_type}<br>"
                                f"数值: {p.value:{value_fmt}}{unit_suffix}"
                            )
                            for p in legacy_pts
                        ],
                        hovertemplate="%{text}<extra></extra>",
                        meta={
                            "role": "financial_trend_legacy_unverified",
                            "field": field_name,
                            "metric_kind": kind,
                        },
                    ),
                    row=row_idx,
                    col=1,
                )

        if kind == "ratio":
            fig.update_yaxes(title_text="比率 (%)", tickformat=".2%", row=row_idx, col=1)
        elif kind == "flow_ytd":
            fig.update_yaxes(title_text="金额 (元 · YTD)", row=row_idx, col=1)
        elif kind == "stock_point":
            fig.update_yaxes(title_text="金额 (元 · 存量)", row=row_idx, col=1)
        else:
            fig.update_yaxes(title_text=kind, row=row_idx, col=1)

    fig.update_layout(
        title=title,
        height=max(380, 290 * len(ordered_kinds)),
        template="plotly_white",
        hovermode="closest",
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.03, "xanchor": "left", "x": 0.0},
        margin={"l": 75, "r": 35, "t": 90, "b": 60},
    )
    fig.update_xaxes(
        type="category",
        categoryorder="array",
        categoryarray=period_labels,
    )
    return fig


def _fmt_opt_float(val: float | None, fmt: str = ",.2f", suffix: str = "") -> str:
    if val is None:
        return "缺失"
    return f"{val:{fmt}}{suffix}"


def _fmt_opt_int(val: int | None) -> str:
    if val is None:
        return "缺失"
    return str(val)


def build_industry_summary_figure(
    result: IndustryCrossSectionResult,
    *,
    metric: IndustrySummaryMetric = "total_circ_mv_cny",
) -> go.Figure:
    """Build the Industry Cross-Section summary bar figure (Tab 3)."""
    date_label = result.trade_date.isoformat() if result.trade_date is not None else "未知截面日"
    tags: list[str] = []
    if not result.calendar_complete and result.industries:
        tags.append("缺交易日历")
    if not result.universe_complete and result.industries:
        tags.append("非完整在市基数")
    if result.has_industry_map and (result.approx_count or 0) > 0:
        tags.append("含近似行业映射")
    suffix = f" [{' · '.join(tags)}]" if tags else ""

    metric_titles: dict[IndustrySummaryMetric, str] = {
        "total_circ_mv_cny": "总流通市值 (亿元)",
        "stock_count": "在市标的家数",
        "median_pe_ttm": "正有限 PE_TTM 中位数",
        "median_pb": "正有限 PB 中位数",
        "limit_touches": "非停牌原价涨跌停触及次数",
        "confirmed_suspended_count": "确认停牌标的家数",
    }
    title = f"行业截面汇总 ({date_label}) — {metric_titles[metric]}{suffix}"

    if not result.industries or result.trade_date is None:
        msg = result.warnings[0] if result.warnings else "当前截面日无行业汇总数据。"
        return _empty_figure(title, msg, height=420)

    if metric in ("total_circ_mv_cny", "median_pe_ttm", "median_pb") and not result.has_daily_basic:
        return _empty_figure(
            title,
            "daily_basic 表缺失：估值与流通市值指标留空（绝不填充 0）。",
            height=420,
        )
    if metric == "limit_touches" and not result.has_stk_limit:
        return _empty_figure(
            title,
            "stk_limit 表缺失：涨跌停触及次数留空（绝不伪造 0）。",
            height=420,
        )
    if metric == "confirmed_suspended_count" and not result.has_suspend:
        return _empty_figure(
            title,
            "suspend 表缺失：确认停牌数留空（绝不伪造 0；请参考观测零量）。",
            height=420,
        )

    x_labels = [row.industry_l1 for row in result.industries]
    hover_texts: list[str] = []
    for row in result.industries:
        mv_yi = row.total_circ_mv_cny / 1e8 if row.total_circ_mv_cny is not None else None
        mv_text = _fmt_opt_float(mv_yi, ",.2f", " 亿元")
        lu_text = _fmt_opt_int(row.limit_up_touches)
        ld_text = _fmt_opt_int(row.limit_down_touches)
        hover_texts.append(
            f"行业: {row.industry_l1}<br>"
            f"在市家数: {row.stock_count} (交易 {row.traded_count})<br>"
            f"流通市值: {mv_text}<br>"
            f"PE_TTM 中位数 (>0): {_fmt_opt_float(row.median_pe_ttm)}<br>"
            f"PB 中位数 (>0): {_fmt_opt_float(row.median_pb)}<br>"
            f"原价涨停/跌停触及: {lu_text} / {ld_text}<br>"
            f"确认停牌数: {_fmt_opt_int(row.confirmed_suspended_count)} "
            f"(观测零量: {row.zero_volume_count})<br>"
            f"行业 PIT 质量: {row.pit_quality_label}"
        )

    fig = go.Figure()
    if metric == "limit_touches":
        fig.add_trace(
            go.Bar(
                x=x_labels,
                y=[row.limit_up_touches for row in result.industries],
                name="涨停触及 (high >= up_limit)",
                marker_color="#ef4444",
                text=hover_texts,
                hovertemplate="%{text}<extra></extra>",
                meta={"role": "limit_up_touches", "metric": metric},
            )
        )
        fig.add_trace(
            go.Bar(
                x=x_labels,
                y=[row.limit_down_touches for row in result.industries],
                name="跌停触及 (low <= down_limit)",
                marker_color="#16a34a",
                text=hover_texts,
                hovertemplate="%{text}<extra></extra>",
                meta={"role": "limit_down_touches", "metric": metric},
            )
        )
        y_title = "非停牌触及次数 (次)"
        barmode = "group"
    else:
        y_vals: list[float | int | None]
        if metric == "total_circ_mv_cny":
            y_vals = [
                (row.total_circ_mv_cny / 1e8) if row.total_circ_mv_cny is not None else None
                for row in result.industries
            ]
            y_title = "流通市值 (亿元)"
            bar_color = "#2563eb"
        elif metric == "stock_count":
            y_vals = [row.stock_count for row in result.industries]
            y_title = "标的家数"
            bar_color = "#0284c7"
        elif metric == "median_pe_ttm":
            y_vals = [row.median_pe_ttm for row in result.industries]
            y_title = "PE_TTM 中位数"
            bar_color = "#7c3aed"
        elif metric == "confirmed_suspended_count":
            y_vals = [row.confirmed_suspended_count for row in result.industries]
            y_title = "确认停牌家数"
            bar_color = "#f59e0b"
        else:
            y_vals = [row.median_pb for row in result.industries]
            y_title = "PB 中位数"
            bar_color = "#0d9488"

        fig.add_trace(
            go.Bar(
                x=x_labels,
                y=y_vals,
                name=metric_titles[metric],
                marker_color=bar_color,
                text=hover_texts,
                hovertemplate="%{text}<extra></extra>",
                meta={"role": "industry_summary_bar", "metric": metric},
            )
        )
        barmode = "relative"

    fig.update_layout(
        title=title,
        height=440,
        template="plotly_white",
        barmode=barmode,
        hovermode="closest",
        xaxis={
            "title": "一级行业 (industry_l1)",
            "type": "category",
            "categoryorder": "array",
            "categoryarray": x_labels,
            "tickangle": -35,
        },
        yaxis={"title": y_title},
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.02, "xanchor": "left", "x": 0.0},
        margin={"l": 70, "r": 30, "t": 85, "b": 90},
    )
    return fig


def _scale_bubble_sizes(mvs: list[float]) -> list[float]:
    if not mvs:
        return []
    roots = [math.sqrt(max(v, 0.0)) for v in mvs]
    lo = min(roots)
    hi = max(roots)
    if hi <= lo:
        return [18.0 for _ in roots]
    return [9.0 + 31.0 * ((r - lo) / (hi - lo)) for r in roots]


def build_industry_bubble_figure(result: IndustryDrilldownResult) -> go.Figure:
    """Build the Industry Drilldown scatter bubble chart for Price or Latest ROE mode."""
    date_label = result.trade_date.isoformat() if result.trade_date is not None else "未知截面日"
    y_label = (
        "原价日比率 (close / pre_close - 1，非 Qlib $change)"
        if result.y_mode == "price"
        else "最新已核实可见 ROE (roe_wa)"
    )
    x_label = "PE_TTM" if result.x_metric == "pe_ttm" else "PB"
    title = f"{result.industry_l1} 行业下钻 ({date_label}) — {y_label}"

    if not result.bubbles:
        if result.total_rows > 0:
            msg = (
                f"行业 {result.industry_l1} 共 {result.total_rows} 只标的，"
                f"但全部缺少有效气泡坐标（{x_label} / {y_label} / 正流通市值），"
                "已保留在下方明细表中。"
            )
        elif result.warnings:
            msg = result.warnings[0]
        else:
            msg = f"行业 {result.industry_l1} 在 {date_label} 无可展示标的。"
        return _empty_figure(title, msg, height=460)

    all_mvs = [b.circ_mv_cny for b in result.bubbles]
    all_sizes = _scale_bubble_sizes(all_mvs)
    size_by_inst = {
        b.instrument_id: sz for b, sz in zip(result.bubbles, all_sizes, strict=True)
    }

    groups: dict[str, list[IndustryBubblePoint]] = defaultdict(list)
    for b in result.bubbles:
        if result.color_by == "st":
            if b.is_st is True:
                grp = "ST/退市警示"
            elif b.is_st is False:
                grp = "正常"
            else:
                grp = "ST状态未知"
        else:
            grp = b.board if b.board else "未知板块"
        groups[grp].append(b)

    palette = _ST_COLORS if result.color_by == "st" else _BOARD_COLORS
    fig = go.Figure()

    for grp_name in sorted(groups):
        pts = groups[grp_name]
        color = palette.get(grp_name, "#475569")
        hover_texts: list[str] = []
        for p in pts:
            st_disp = "是" if p.is_st is True else ("否" if p.is_st is False else "未知")
            if result.y_mode == "price":
                y_line = f"原价日比率: {p.y_value:.2%}"
            else:
                rp_str = str(p.roe_report_period) if p.roe_report_period is not None else "—"
                eff_str = (
                    p.roe_effective_date.isoformat() if p.roe_effective_date is not None else "—"
                )
                uf_str = str(p.roe_update_flag) if p.roe_update_flag is not None else "—"
                y_line = (
                    f"最新可见 ROE: {p.y_value:.2%}<br>"
                    f"报告期: {rp_str} | 生效日: {eff_str} | update_flag: {uf_str}"
                )
            hover_texts.append(
                f"标的: {p.instrument_id}<br>"
                f"板块: {p.board or '未知'} | 历史ST: {st_disp}<br>"
                f"交易状态: {p.bar_status}<br>"
                f"PE_TTM: {_fmt_opt_float(p.pe_ttm)} | PB: {_fmt_opt_float(p.pb)}<br>"
                f"流通市值: {p.circ_mv_cny / 1e8:,.2f} 亿元<br>"
                f"{y_line}"
            )

        fig.add_trace(
            go.Scatter(
                x=[p.x_value for p in pts],
                y=[p.y_value for p in pts],
                mode="markers",
                name=grp_name,
                marker={
                    "size": [size_by_inst[p.instrument_id] for p in pts],
                    "color": color,
                    "opacity": 0.78,
                    "line": {"width": 1.0, "color": "#ffffff"},
                },
                text=hover_texts,
                hovertemplate="%{text}<extra></extra>",
                meta={
                    "role": "industry_bubble",
                    "y_mode": result.y_mode,
                    "x_metric": result.x_metric,
                    "color_by": result.color_by,
                    "group": grp_name,
                },
            )
        )

    subtitle_note = (
        f"已绘 {len(result.bubbles)} / {result.total_rows} 只（缺有效坐标未绘点 "
        f"{result.omitted_bubble_count} 只，仍保留在明细表）"
    )
    fig.update_layout(
        title=f"{title}<br><sup>{subtitle_note}</sup>",
        height=470,
        template="plotly_white",
        hovermode="closest",
        xaxis={"title": x_label},
        yaxis={"title": y_label, "tickformat": ".2%"},
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.04, "xanchor": "left", "x": 0.0},
        margin={"l": 75, "r": 30, "t": 95, "b": 55},
    )
    return fig


def build_health_coverage_figure(result: HealthInspectionResult) -> go.Figure:
    """Build the Health Inspection daily coverage & deduplicated suspended count figure."""
    title = "日度覆盖与确认停牌去重计数（按去重开市日）"
    if not result.calendar_complete and result.coverage_points:
        title += " [缺 trade_cal·覆盖基线不完整]"

    if not result.coverage_points:
        msg = result.warnings[0] if result.warnings else "无日度覆盖或交易日历数据。"
        return _empty_figure(title, msg, height=400)

    x_dates = [p.trade_date.isoformat() for p in result.coverage_points]
    susp_title = (
        "确认停牌去重标的数 (suspend ∪ 零成交量)"
        if result.has_suspend
        else "零成交量标的数 (缺 suspend 表·仅观测零量)"
    )

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.10,
        row_heights=[0.55, 0.45],
        subplot_titles=("daily 有行去重标的数", susp_title),
    )

    fig.add_trace(
        go.Scatter(
            x=x_dates,
            y=[p.daily_coverage_count for p in result.coverage_points],
            mode="lines+markers",
            name="daily 覆盖标的数",
            line={"color": "#2563eb", "width": 2.0},
            connectgaps=False,
            meta={"role": "daily_coverage"},
        ),
        row=1,
        col=1,
    )

    if result.has_suspend:
        fig.add_trace(
            go.Bar(
                x=x_dates,
                y=[p.confirmed_suspended_count for p in result.coverage_points],
                name="确认停牌标的数 (去重)",
                marker_color="#f59e0b",
                meta={"role": "confirmed_suspended"},
            ),
            row=2,
            col=1,
        )
    else:
        fig.add_trace(
            go.Bar(
                x=x_dates,
                y=[p.zero_volume_count for p in result.coverage_points],
                name="零成交量标的数 (缺 suspend 表)",
                marker_color="#94a3b8",
                meta={"role": "zero_volume_fallback"},
            ),
            row=2,
            col=1,
        )

    fig.update_layout(
        title=title,
        height=460,
        template="plotly_white",
        hovermode="x unified",
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.03, "xanchor": "left", "x": 0.0},
        margin={"l": 70, "r": 30, "t": 85, "b": 55},
    )
    fig.update_xaxes(type="category", categoryorder="array", categoryarray=x_dates)
    fig.update_yaxes(title_text="标的数", row=1, col=1)
    fig.update_yaxes(title_text="停牌/零量数", row=2, col=1)
    return fig


def build_health_benchmark_figure(result: HealthInspectionResult) -> go.Figure:
    """Build the independent Benchmark (``index_daily``) coverage figure."""
    title = "基准指数覆盖 (index_daily · 独立统计)"
    if not result.has_index_daily:
        return _empty_figure(title, "index_daily 表缺失：基准指数覆盖为空态。", height=320)
    if not result.benchmarks:
        return _empty_figure(title, "当前日期范围内 index_daily 无覆盖记录。", height=320)

    x_ids = [b.index_id for b in result.benchmarks]
    hover_texts = [
        (
            f"指数: {b.index_id}<br>"
            f"覆盖交易日数: {b.covered_sessions}<br>"
            f"最早日期: {b.earliest_date.isoformat()}<br>"
            f"最新日期: {b.latest_date.isoformat()}"
        )
        for b in result.benchmarks
    ]

    fig = go.Figure(
        data=[
            go.Bar(
                x=x_ids,
                y=[b.covered_sessions for b in result.benchmarks],
                name="覆盖交易日数",
                marker_color="#0f766e",
                text=hover_texts,
                hovertemplate="%{text}<extra></extra>",
                meta={"role": "benchmark_coverage"},
            )
        ]
    )
    fig.update_layout(
        title=title,
        height=320,
        template="plotly_white",
        xaxis={"title": "基准指数 (index_id)", "type": "category"},
        yaxis={"title": "覆盖日数"},
        margin={"l": 70, "r": 30, "t": 65, "b": 55},
    )
    return fig


def build_health_qa_heatmap_figure(result: HealthInspectionResult) -> go.Figure:
    """Build the QA Latest Heatmap (scope / layer / date) with error & N/A isolation."""
    title = "质量日志最新热图 (分 scope / layer / date · 仅供参考，非导出门禁)"

    if result.qa_error_code is not None:
        fig = _empty_figure(
            f"{title} [DATA_QUALITY_BLOCKER]",
            (
                f"quality_log 证据链校验失败 ({result.qa_error_code})：<br>"
                f"{result.qa_error_message or 'evidence_seq 异常'}<br>"
                "已隔离错误，不重编号、不展示伪造的最新结论。"
            ),
            height=360,
        )
        fig.update_layout(
            meta={
                "role": "qa_heatmap_error",
                "error_code": result.qa_error_code,
            }
        )
        return fig

    if not result.has_quality_log or not result.qa_dates or not result.qa_cells:
        msg = (
            "quality_log 表缺失：无质量巡检记录。"
            if not result.has_quality_log
            else "当前日期范围内无质量巡检热图数据。"
        )
        return _empty_figure(title, msg, height=340)

    # Display rows top-to-bottom (market/layer1 at top).
    display_rows = list(reversed(result.qa_row_specs))
    cell_lookup: dict[tuple[str, str | None, str], QualityHeatmapCell] = {
        (c.scope, c.layer, c.trade_date.isoformat()): c for c in result.qa_cells
    }
    closed_by_date: dict[str, bool] = {
        c.trade_date.isoformat(): c.is_closed_calendar_day for c in result.qa_cells
    }

    x_keys = [d.isoformat() for d in result.qa_dates]
    x_labels = [
        f"{k} (非开市)" if closed_by_date.get(k, False) else k for k in x_keys
    ]
    y_labels = [spec.label for spec in display_rows]

    z_matrix: list[list[int]] = []
    text_matrix: list[list[str]] = []
    hover_matrix: list[list[str]] = []

    for spec in display_rows:
        z_row: list[int] = []
        t_row: list[str] = []
        h_row: list[str] = []
        for dk, dlbl in zip(x_keys, x_labels, strict=True):
            cell = cell_lookup[(spec.scope, spec.layer, dk)]
            z_row.append(_QA_STATE_CODES[cell.state])
            t_row.append(_QA_STATE_TEXT[cell.state])
            layer_disp = "(NULL)" if cell.raw_layer is None else cell.raw_layer
            status_disp = "(NULL)" if cell.raw_status is None else cell.raw_status
            gen_disp = (
                str(cell.data_generation) if cell.data_generation is not None else "—"
            )
            seq_disp = str(cell.evidence_seq) if cell.evidence_seq is not None else "—"
            chk_disp = (
                cell.checked_at.isoformat() if cell.checked_at is not None else "—"
            )
            day_tag = "非开市自然日 (含周末/节假日)" if cell.is_closed_calendar_day else "开市日"
            h_row.append(
                f"日期: {dlbl} ({day_tag})<br>"
                f"scope: {cell.scope} | layer: {layer_disp}<br>"
                f"热图分类: {_QA_STATE_LABELS[cell.state]}<br>"
                f"原始 status: {status_disp}<br>"
                f"blockers / warnings: {_fmt_opt_int(cell.blocker_count)} / "
                f"{_fmt_opt_int(cell.warning_count)}<br>"
                f"代次提示 (data_generation): {gen_disp} | evidence_seq: {seq_disp}<br>"
                f"checked_at: {chk_disp}<br>"
                "说明: 仅作巡检提示，非 Quality Evidence 导出门禁"
            )
        z_matrix.append(z_row)
        text_matrix.append(t_row)
        hover_matrix.append(h_row)

    fig = go.Figure(
        data=[
            go.Heatmap(
                z=z_matrix,
                x=x_labels,
                y=y_labels,
                text=text_matrix,
                texttemplate="%{text}",
                customdata=hover_matrix,
                hovertemplate="%{customdata}<extra></extra>",
                colorscale=_QA_DISCRETE_COLORSCALE,
                zmin=-0.5,
                zmax=5.5,
                xgap=2,
                ygap=2,
                colorbar={
                    "title": "状态",
                    "tickmode": "array",
                    "tickvals": [0, 1, 2, 3, 4, 5],
                    "ticktext": ["N/A", "未检", "通过", "警告", "阻断", "非法"],
                },
                meta={
                    "role": "qa_heatmap",
                    "state_codes": dict(_QA_STATE_CODES),
                },
            )
        ]
    )
    fig.update_layout(
        title=title,
        height=max(340, 56 * len(display_rows) + 120),
        template="plotly_white",
        xaxis={
            "title": "日期（含财报自然日/周末）",
            "type": "category",
            "categoryorder": "array",
            "categoryarray": x_labels,
            "tickangle": -35,
        },
        yaxis={
            "title": "scope / layer",
            "type": "category",
            "categoryorder": "array",
            "categoryarray": y_labels,
        },
        margin={"l": 195, "r": 40, "t": 75, "b": 90},
    )
    return fig


__all__ = [
    "IndustrySummaryMetric",
    "build_financial_pit_figure",
    "build_health_benchmark_figure",
    "build_health_coverage_figure",
    "build_health_qa_heatmap_figure",
    "build_industry_bubble_figure",
    "build_industry_summary_figure",
    "build_stock_price_figure",
    "build_stock_valuation_figure",
]
