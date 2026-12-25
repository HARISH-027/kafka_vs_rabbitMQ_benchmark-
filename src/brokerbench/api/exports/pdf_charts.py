"""Charts for the PDF report."""

from __future__ import annotations

import math
from typing import Any

from reportlab.graphics.charts.lineplots import LinePlot
from reportlab.graphics.shapes import Drawing, Rect, String
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.platypus import Paragraph, Table, TableStyle

from brokerbench.api.exports.series import NAME, TIME_CHARTS, Recording, TimeChart, tick_step
from brokerbench.api.exports.tables import readable
from brokerbench.core.metrics import METRIC_BY_KEY

COLOR = {"kafka": colors.HexColor("#1f6feb"), "rabbitmq": colors.HexColor("#e8590c")}
INK, MUTED, RULE = (colors.HexColor(c) for c in ("#111827", "#4b5563", "#d1d5db"))
_GOOD = colors.HexColor("#15803d")
_HALF, _BAR = 64 * mm, 40 * mm
# The rows of the first section of the Compare page, in the same order.
COMPARED = (
    "order_p50",
    "order_p99",
    "execution_s",
    "cpu_avg",
    "cpu_peak",
    "disk_growth",
    "disk_after_drain",
    "mem_peak",
    "success_pct",
)
_MEASURED = colors.HexColor("#f3f4f6")


def face_off(rows: dict[str, dict[str, Any]]) -> Table:
    """The first section of the Compare page: both brokers on one scale, back to back."""
    keys = [k for k in COMPARED if any(rows[k][b]["median"] is not None for b in COLOR)]
    marks = [_mark("kafka", "end"), "Results", _mark("rabbitmq", "start")]
    label = ParagraphStyle("label", fontSize=8, leading=9.5, alignment=TA_CENTER, textColor=INK)
    lines: list[list[Any]] = [marks]
    for key in keys:
        row, unit = rows[key], METRIC_BY_KEY[key].unit
        largest = max(abs(row[b]["median"] or 0) for b in COLOR)
        kafka, rabbit = (_half(b, row, unit, largest) for b in COLOR)
        lines.append([kafka, Paragraph(METRIC_BY_KEY[key].label, label), rabbit])
    table = Table(lines, colWidths=[_HALF, 46 * mm, _HALF], hAlign="LEFT")
    table.setStyle(
        TableStyle(
            [
                ("BOX", (0, 0), (-1, -1), 0.6, RULE),
                ("LINEBELOW", (0, 0), (-1, -2), 0.4, RULE),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                ("ALIGN", (1, 0), (1, 0), "CENTER"),
                ("FONTSIZE", (1, 0), (1, 0), 8.5),
                ("TEXTCOLOR", (1, 0), (1, 0), MUTED),
                ("LEFTPADDING", (0, 0), (-1, -1), 0),
                ("RIGHTPADDING", (0, 0), (-1, -1), 0),
                ("LEFTPADDING", (1, 0), (1, -1), 6),
                ("RIGHTPADDING", (1, 0), (1, -1), 6),
                ("TOPPADDING", (0, 0), (-1, -1), 2.5),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 2.5),
            ]
        )
    )
    return table


def _mark(broker: str, side: str) -> Drawing:
    drawing = Drawing(_HALF, 14)
    square = _HALF - 9 if side == "end" else 3
    text = square - 5 if side == "end" else square + 11
    drawing.add(Rect(square, 4, 6, 6, fillColor=COLOR[broker], strokeColor=None))
    name = String(text, 4, NAME[broker], fontName="Helvetica-Bold", fontSize=9.5, fillColor=INK)
    name.textAnchor = side
    drawing.add(name)
    return drawing


def _half(broker: str, row: dict[str, Any], unit: str, largest: float) -> Drawing:
    """One broker's bar, growing away from the middle, with its value at the outer edge."""
    value, wins = row[broker]["median"], row["verdict"] == broker
    drawing = Drawing(_HALF, 20)
    length = _BAR * abs(value) / largest if value and largest else 0
    length = max(length, 1) if value else 0
    left = broker == "kafka"
    x = _HALF - length if left else 0
    drawing.add(Rect(x, 6, length, 8, fillColor=COLOR[broker], strokeColor=None))
    edge, anchor = (_HALF - _BAR - 5, "end") if left else (_BAR + 5, "start")
    texts: list[tuple[str, str, float, colors.Color, float]] = [
        (readable(value, unit), "Helvetica-Bold", 9, INK, 10.5 if wins else 7)
    ]
    if wins:
        texts.append(("Better", "Helvetica", 7.5, _GOOD, 2))
    for text, font, size, color, height in texts:
        drawing.add(String(edge, height, text, fontName=font, fontSize=size, fillColor=color))
        drawing.contents[-1].textAnchor = anchor
    return drawing


def time_charts(recordings: list[Recording]) -> Table | None:
    """All readings over time, two charts to a row, with one line for each run."""
    cells = [d for chart in TIME_CHARTS if (d := _over_time(chart, recordings))]
    if not cells:
        return None
    rows = [[*cells[i : i + 2], ""][:2] for i in range(0, len(cells), 2)]
    table = Table(rows, colWidths=[87 * mm, 87 * mm], hAlign="LEFT")
    table.setStyle(TableStyle([("LEFTPADDING", (0, 0), (-1, -1), 0)]))
    return table


def _over_time(chart: TimeChart, recordings: list[Recording]) -> Drawing | None:
    shown = [r for r in recordings if len(r.points[chart.title]) > 1]
    if not shown:
        return None
    drawing = Drawing(84 * mm, 58 * mm)
    drawing.add(
        String(0, 54 * mm, chart.heading, fontName="Helvetica-Bold", fontSize=9, fillColor=INK)
    )
    _legend(drawing, sorted({r.broker for r in shown}))

    plot = LinePlot()
    plot.x, plot.y, plot.width, plot.height = 12 * mm, 7 * mm, 69 * mm, 38 * mm
    plot.data = [r.points[chart.title] for r in shown]
    for index, recording in enumerate(shown):
        plot.lines[index].strokeColor = COLOR[recording.broker]
        plot.lines[index].strokeWidth = 0.9
    first = min(points[0][0] for points in plot.data)
    last = max(points[-1][0] for points in plot.data)
    x, y = plot.xValueAxis, plot.yValueAxis
    x.valueMin, x.valueMax = first, last
    step = tick_step(last - first)
    x.valueSteps = list(range(math.ceil(first / step) * step, math.floor(last) + 1, step))
    x.labelTextFormat = _clock
    y.valueMin = 0
    y.labelTextFormat = lambda v: f"{v:,.4g}" if v < 1000 else f"{v:,.0f}"
    y.visibleGrid, y.gridStrokeColor, y.gridStrokeWidth = True, RULE, 0.3
    y.maximumTicks = 6
    for axis in (x, y):
        axis.strokeColor, axis.strokeWidth = RULE, 0.5
        axis.labels.fontSize, axis.labels.fillColor = 7, MUTED

    scale = plot.width / (last - first)
    end = min(last, max(r.load_end for r in shown))
    if end > 0:
        left = plot.x + (max(0, first) - first) * scale
        width = (end - max(0, first)) * scale
        drawing.add(Rect(left, plot.y, width, plot.height, fillColor=_MEASURED, strokeColor=None))
    drawing.add(plot)
    return drawing


def _legend(drawing: Drawing, brokers: list[str]) -> None:
    left = 0.0
    for broker in brokers:
        drawing.add(
            Rect(left, 49 * mm, 6, 6, fillColor=COLOR[broker], strokeColor=None, rx=1, ry=1)
        )
        drawing.add(String(left + 9, 49 * mm, NAME[broker], fontSize=8, fillColor=MUTED))
        left += 20 * mm


def _clock(seconds: float) -> str:
    size = abs(round(seconds))
    return f"{'-' if seconds < 0 else ''}{size // 60}:{size % 60:02d}"
