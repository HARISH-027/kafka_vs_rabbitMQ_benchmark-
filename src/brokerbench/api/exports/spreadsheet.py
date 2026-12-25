"""Excel workbook: charts, comparison, every run, settings and the metric dictionary."""

from __future__ import annotations

import io
import json
from typing import Any

from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill
from openpyxl.worksheet.worksheet import Worksheet

from brokerbench.api.exports.series import load_recording
from brokerbench.api.exports.sheet_charts import add_charts
from brokerbench.api.exports.tables import (
    HEADER,
    comparison_rows,
    comparisons,
    safe_cell,
    variants,
)
from brokerbench.core.metrics import METRICS

_HEAD_FILL = PatternFill("solid", fgColor="1F2937")
_HEAD_FONT = Font(bold=True, color="FFFFFF")


def _fill(sheet: Worksheet, header: tuple[str, ...], rows: list[tuple[Any, ...]]) -> None:
    sheet.append(header)
    for cell in sheet[1]:
        cell.fill, cell.font = _HEAD_FILL, _HEAD_FONT
    for row in rows:
        sheet.append([safe_cell(v) for v in row])
    sheet.freeze_panes = "A2"
    for column in sheet.columns:
        longest = max(len(str(c.value or "")) for c in column)
        sheet.column_dimensions[column[0].column_letter].width = min(60, longest + 2)


def build_workbook(experiment: dict[str, Any]) -> bytes:
    book = Workbook()
    book.remove(book.active)  # type: ignore[arg-type]
    runs = variants(experiment)
    for name, comparison in comparisons(experiment).items():
        suffix = "" if name == "base" else f" {name}"[:20].replace("/", "-").replace(":", "-")
        rows = {r["key"]: r for r in comparison["rows"]}
        add_charts(book, suffix, rows, [r for t in runs[name] if (r := load_recording(t))])
        _fill(book.create_sheet(f"Compare{suffix}"), HEADER, comparison_rows(comparison))
    _fill(
        book.create_sheet("Every run"),
        ("Run", "Broker", "Variant", "Repetition", "Status", "Metric", "Unit", "Value", "Note"),
        _run_rows(experiment),
    )
    settings = [
        (k, json.dumps(v) if isinstance(v, dict | list) else v)
        for k, v in {**experiment["request"]["config"], **(experiment["manifest"] or {})}.items()
    ]
    _fill(book.create_sheet("Settings"), ("Setting", "Value"), settings)
    _fill(
        book.create_sheet("What each number means"),
        ("Metric", "Unit", "Meaning", "Formula", "Source", "Better"),
        [(m.label, m.unit, m.explain, m.formula, m.source, m.better.value) for m in METRICS],
    )
    buffer = io.BytesIO()
    book.save(buffer)
    return buffer.getvalue()


def _run_rows(experiment: dict[str, Any]) -> list[tuple[Any, ...]]:
    rows = []
    for trial in experiment["trials"]:
        metrics = trial["summary"]["metrics"] if trial["summary"] else {}
        for metric in METRICS:
            if entry := metrics.get(metric.key):
                rows.append(
                    (
                        trial["id"],
                        trial["broker"],
                        trial["variant"],
                        trial["repetition"],
                        trial["status"],
                        metric.label,
                        metric.unit,
                        entry["value"],
                        entry["reason"] or "",
                    )
                )
    return rows
