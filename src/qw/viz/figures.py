"""Isolated Plotly chart builders for local read-only visualization.

Hard invariants:
- Never import ``marimo`` or ``duckdb`` or perform file I/O.
- Consume typed query result dataclasses from ``qw.viz.queries`` and return
  ``plotly.graph_objects.Figure`` objects verifiable via ``Figure.to_plotly_json()``.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Final

import plotly.graph_objects as go
from plotly.subplots import make_subplots

from qw.viz.queries import (
    FinancialPitResult,
    FinancialTrendPoint,
    StockOverviewResult,
)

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


__all__ = [
    "build_financial_pit_figure",
    "build_stock_price_figure",
    "build_stock_valuation_figure",
]
