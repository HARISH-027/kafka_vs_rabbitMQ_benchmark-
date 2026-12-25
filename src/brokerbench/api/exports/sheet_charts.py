"""Native Excel charts, each drawn from cells in the same workbook."""

from __future__ import annotations

import math
from typing import Any

from openpyxl import Workbook
from openpyxl.chart import BarChart, Reference, ScatterChart, Series
from openpyxl.chart.label import DataLabelList
from openpyxl.chart.legend import LegendEntry
from openpyxl.chart.series import DataPoint
from openpyxl.chart.shapes import GraphicalProperties
from openpyxl.drawing.line import LineProperties
from openpyxl.drawing.text import CharacterProperties, ParagraphProperties
from openpyxl.worksheet.worksheet import Worksheet

from brokerbench.api.exports.series import (
    MIB,
    NAME,
    TIME_CHARTS,
    Recording,
    reading_at,
    tick_step,
)
from brokerbench.core.metrics import METRIC_BY_KEY

_COLOR = {"kafka": "1F6FEB", "rabbitmq": "E8590C"}
_GRID = "D9DDE3"
_WIDTH, _HEIGHT, _ROWS_PER_CHART = 16, 7.5, 16
_CHARTS = (
    ("Time to complete an order, typical (P50)", "order_p50"),
    ("Time to complete an order, slow 1 in 100 (P99)", "order_p99"),
    ("CPU cores used, average", "cpu_avg"),
    ("Disk growth", "disk_growth"),
    ("RAM used, peak", "mem_peak"),
)


def add_charts(
    book: Workbook, suffix: str, rows: dict[str, dict[str, Any]], recordings: list[Recording]
) -> None:
    charts = book.create_sheet(f"Charts{suffix}")
    _bar_charts(charts, rows)
    if recordings:
        readings = book.create_sheet(f"Over time{suffix}")
        _time_charts(charts, readings, recordings)


def _bar_charts(sheet: Worksheet, rows: dict[str, dict[str, Any]]) -> None:
    sheet.append(("Measure", "Kafka", "RabbitMQ", "Unit"))
    for title, key in _CHARTS:
        unit = METRIC_BY_KEY[key].unit
        scale, shown = (MIB, "MiB") if unit == "bytes" else (1, unit)
        kafka, rabbit = (rows[key][b]["median"] for b in ("kafka", "rabbitmq"))
        if kafka is None or rabbit is None:
            continue
        sheet.append((title, kafka / scale, rabbit / scale, shown))
        line = sheet.max_row
        for cell in sheet[line][1:3]:
            cell.number_format = "#,##0.00"
        chart = BarChart()
        chart.type, chart.legend, chart.gapWidth = "bar", None, 60
        chart.title = f"{title}, {shown}"
        chart.add_data(Reference(sheet, min_col=2, max_col=3, min_row=line), from_rows=True)
        chart.set_categories(Reference(sheet, min_col=2, max_col=3, min_row=1))
        for index, color in enumerate(_COLOR.values()):
            point = DataPoint(idx=index)
            point.graphicalProperties.solidFill = color
            chart.series[0].dPt.append(point)
        chart.x_axis.scaling.orientation = "maxMin"  # Kafka first, as everywhere else
        chart.y_axis.scaling.min = 0
        chart.y_axis.majorGridlines = None
        chart.dataLabels = DataLabelList(showVal=True, showSerName=False, showCatName=False)
        chart.dataLabels.showLegendKey, chart.dataLabels.numFmt = False, "#,##0.0"
        _place(sheet, chart, column="F", position=line - 2)
    sheet.column_dimensions["A"].width = 46


def _time_charts(sheet: Worksheet, data: Worksheet, recordings: list[Recording]) -> None:
    times = [t for r in recordings for points in r.points.values() for t, _ in points]
    first, last = math.floor(min(times)), math.ceil(max(times))
    step = tick_step(last - first)
    columns = [(chart, r) for chart in TIME_CHARTS for r in recordings]
    data.append(("Second", *(f"{r.label}: {c.heading}" for c, r in columns)))
    for second in range(first, last + 1):
        data.append((second, *(reading_at(r.points[c.title], second) for c, r in columns)))
    data.freeze_panes = "B2"

    seconds = Reference(data, min_col=1, min_row=2, max_row=data.max_row)
    for position, chart in enumerate(TIME_CHARTS):
        plot = ScatterChart()
        plot.title, plot.style, plot.scatterStyle = chart.heading, 2, "line"
        plot.x_axis.title = "Seconds from the first measured order"
        plot.x_axis.scaling.min = math.floor(first / step) * step
        plot.x_axis.scaling.max, plot.x_axis.majorUnit = math.ceil(last / step) * step, step
        plot.x_axis.majorGridlines = None
        plot.y_axis.majorGridlines.spPr = GraphicalProperties(ln=LineProperties(solidFill=_GRID))
        plot.y_axis.number_format = "#,##0"
        plot.x_axis.crosses, plot.y_axis.crosses = "min", "min"
        plot.y_axis.scaling.min = 0
        plot.legend.position = "t"
        plot.legend.legendEntry = _hide_repeats(recordings)
        for index, recording in enumerate(recordings):
            column = 2 + position * len(recordings) + index
            values = Reference(data, min_col=column, min_row=2, max_row=data.max_row)
            line = Series(values, seconds, title=NAME[recording.broker])
            line.marker.symbol, line.smooth = "none", False
            line.graphicalProperties.line.solidFill = _COLOR[recording.broker]
            line.graphicalProperties.line.width = 15_000  # 1.2 points
            plot.series.append(line)
        _place(sheet, plot, column="P", position=position)


def _hide_repeats(recordings: list[Recording]) -> list[LegendEntry]:
    """Every run has its own line, but each broker is named once."""
    brokers = [r.broker for r in recordings]
    return [LegendEntry(idx=i, delete=True) for i, b in enumerate(brokers) if b in brokers[:i]]


def _place(sheet: Worksheet, chart: BarChart | ScatterChart, column: str, position: int) -> None:
    chart.width, chart.height = _WIDTH, _HEIGHT
    chart.x_axis.delete = False
    chart.y_axis.delete = isinstance(chart, BarChart)  # its bars carry their values
    chart.title.tx.rich.p[0].pPr = ParagraphProperties(defRPr=CharacterProperties(sz=1100, b=True))
    sheet.add_chart(chart, f"{column}{1 + position * _ROWS_PER_CHART}")
