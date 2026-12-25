"""Report formats for one experiment."""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Callable
from typing import Any

from brokerbench.api.exports.pdf import build_pdf
from brokerbench.api.exports.spreadsheet import build_workbook
from brokerbench.api.exports.tables import HEADER, comparison_rows, comparisons, safe_cell

Experiment = dict[str, Any]


def _csv(experiment: Experiment) -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(("Variant", *HEADER))
    for name, comparison in comparisons(experiment).items():
        for row in comparison_rows(comparison):
            writer.writerow([safe_cell(v) for v in (name, *row)])
    return buffer.getvalue().encode()


def _json(experiment: Experiment) -> bytes:
    document = {**experiment, "comparisons": comparisons(experiment)}
    return json.dumps(document, indent=2).encode()


_XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
EXPORTERS: dict[str, tuple[str, Callable[[Experiment], bytes]]] = {
    "pdf": ("application/pdf", build_pdf),
    "xlsx": (_XLSX, build_workbook),
    "csv": ("text/csv", _csv),
    "json": ("application/json", _json),
}
