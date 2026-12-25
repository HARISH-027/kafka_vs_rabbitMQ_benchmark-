"""The report for a manager: use case, architecture, then the results the dashboard shows."""

from __future__ import annotations

import io
from datetime import datetime
from typing import Any

from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import (
    Flowable,
    KeepTogether,
    PageBreak,
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)

from brokerbench.api.exports.pdf_charts import INK, MUTED, RULE, face_off, time_charts
from brokerbench.api.exports.pdf_diagrams import kafka_diagram, rabbitmq_diagram
from brokerbench.api.exports.pdf_text import (
    KAFKA,
    RABBITMQ,
    SHARED_RUN,
    TIME_NOTE,
    USE_CASE,
    headline,
    scenario,
)
from brokerbench.api.exports.series import load_recording
from brokerbench.api.exports.tables import comparisons, readable, variants
from brokerbench.core.metrics import METRIC_BY_KEY

_TABLE = (
    "confirmed_rate",
    "full_order_rate",
    "confirm_p50",
    "confirm_p99",
    "completion_p50",
    "completion_p99",
    "order_p50",
    "order_p95",
    "order_p99",
    "execution_s",
    "cpu_avg",
    "cpu_peak",
    "cpu_per_million",
    "mem_idle",
    "mem_avg",
    "mem_peak",
    "disk_growth",
    "disk_after_cleanup",
    "storage_amplification",
    "net_amplification",
    "success_pct",
    "missing_pairs",
    "duplicate_attempts",
    "duplicate_effects",
    "orders_per_core",
    "orders_per_gib",
)


def _styles() -> dict[str, ParagraphStyle]:
    base = getSampleStyleSheet()["BodyText"]
    return {
        "title": ParagraphStyle(
            "t", base, fontName="Helvetica-Bold", fontSize=20, leading=25, textColor=INK
        ),
        "h2": ParagraphStyle(
            "h",
            base,
            fontName="Helvetica-Bold",
            fontSize=12.5,
            leading=17,
            spaceBefore=10,
            spaceAfter=4,
            textColor=INK,
        ),
        "body": ParagraphStyle("b", base, fontSize=9.5, leading=13.5, textColor=INK),
        "lead": ParagraphStyle(
            "l", base, fontName="Helvetica-Bold", fontSize=14, leading=18, textColor=INK
        ),
        "small": ParagraphStyle("s", base, fontSize=8, leading=11, textColor=MUTED),
    }


def _comparison_table(rows: dict[str, dict[str, Any]], small: ParagraphStyle) -> Table:
    names = {
        "kafka": "Kafka better",
        "rabbitmq": "RabbitMQ better",
        "inconclusive": "Inconclusive",
        "context": "Context",
    }
    data: list[list[Any]] = [["Measure", "Kafka", "RabbitMQ", "Finding"]]
    for key in _TABLE:
        metric, row = METRIC_BY_KEY[key], rows[key]
        data.append(
            [
                Paragraph(metric.label, small),
                readable(row["kafka"]["median"], metric.unit),
                readable(row["rabbitmq"]["median"], metric.unit),
                names[row["verdict"]],
            ]
        )
    table = Table(data, colWidths=[70 * mm, 36 * mm, 36 * mm, 30 * mm], repeatRows=1)
    table.setStyle(
        TableStyle(
            [
                ("FONT", (0, 0), (-1, 0), "Helvetica-Bold", 8.5),
                ("FONTSIZE", (0, 1), (-1, -1), 8.5),
                ("LINEBELOW", (0, 0), (-1, -1), 0.4, RULE),
                ("ALIGN", (1, 0), (2, -1), "RIGHT"),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                ("TOPPADDING", (0, 0), (-1, -1), 2.5),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 2.5),
            ]
        )
    )
    return table


def _scenario_table(experiment: dict[str, Any]) -> Table:
    table = Table(scenario(experiment), colWidths=[45 * mm, 129 * mm], hAlign="LEFT")
    table.setStyle(
        TableStyle(
            [
                ("FONTSIZE", (0, 0), (-1, -1), 9),
                ("TEXTCOLOR", (0, 0), (0, -1), MUTED),
                ("TEXTCOLOR", (1, 0), (1, -1), INK),
                ("LINEBELOW", (0, 0), (-1, -1), 0.4, RULE),
                ("LEFTPADDING", (0, 0), (0, -1), 0),
                ("TOPPADDING", (0, 0), (-1, -1), 2.5),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 3.5),
            ]
        )
    )
    return table


def _introduction(experiment: dict[str, Any], style: dict[str, ParagraphStyle]) -> list[Flowable]:
    """What was tested and how each broker works, for a reader who knows neither."""
    created = datetime.fromisoformat(experiment["created_utc"])
    return [
        Paragraph("Kafka and RabbitMQ: benchmark report", style["title"]),
        Paragraph(
            f"{experiment['name']} | {created:%d %B %Y, %H:%M} UTC | run {experiment['id']}",
            style["small"],
        ),
        Paragraph("The use case", style["h2"]),
        *(Paragraph(text, style["body"]) for text in USE_CASE),
        Paragraph("This test", style["h2"]),
        _scenario_table(experiment),
        Paragraph("Architecture", style["h2"]),
        KeepTogether(
            [
                Paragraph(KAFKA, style["body"]),
                Spacer(1, 6),
                kafka_diagram(experiment["request"]["config"]["partitions"]),
            ]
        ),
        Spacer(1, 8),
        KeepTogether([Paragraph(RABBITMQ, style["body"]), Spacer(1, 6), rabbitmq_diagram()]),
        PageBreak(),
    ]


def _results(
    title: str, comparison: dict[str, Any], trials: list[dict[str, Any]], style: dict[str, Any]
) -> list[Flowable]:
    rows = {r["key"]: r for r in comparison["rows"]}
    faults = any(t["config"]["faults"] for t in trials)
    parts: list[Flowable] = [
        KeepTogether(
            [
                Paragraph(title, style["h2"]),
                Paragraph(headline(rows, faults), style["lead"]),
                Spacer(1, 8),
                face_off(rows),
                Spacer(1, 4),
                Paragraph(comparison["note"], style["small"]),
            ]
        )
    ]
    if lines := time_charts([r for t in trials if (r := load_recording(t))]):
        heading = [Paragraph("Over time", style["h2"]), Paragraph(TIME_NOTE, style["body"])]
        parts.append(KeepTogether([*heading, Spacer(1, 6), lines]))
    parts += [Paragraph("All measures", style["h2"]), _comparison_table(rows, style["small"])]
    return parts


def build_pdf(experiment: dict[str, Any]) -> bytes:
    style = _styles()
    story = _introduction(experiment, style)
    if experiment["request"]["mode"] == "live":
        story.append(Paragraph(SHARED_RUN, style["body"]))
    runs = variants(experiment)
    for name, comparison in comparisons(experiment).items():
        title = "Results" if name == "base" else f"Results: {name}"
        story += _results(title, comparison, runs[name], style)
    footer = f"Settings fingerprint {experiment['config_hash']}."
    story += [Spacer(1, 8), Paragraph(footer, style["small"])]
    buffer = io.BytesIO()
    SimpleDocTemplate(
        buffer,
        pagesize=A4,
        leftMargin=18 * mm,
        rightMargin=18 * mm,
        topMargin=14 * mm,
        bottomMargin=14 * mm,
        title="BrokerBench report",
    ).build(story)
    return buffer.getvalue()
