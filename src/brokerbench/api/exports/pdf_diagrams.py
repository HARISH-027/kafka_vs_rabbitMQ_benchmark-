"""How each broker carries an order, drawn from the settings of the run."""

from __future__ import annotations

from reportlab.graphics.shapes import Drawing, Line, Polygon, Rect, String
from reportlab.lib import colors
from reportlab.lib.units import mm

from brokerbench.api.exports.pdf_charts import COLOR, INK, MUTED
from brokerbench.core.models import SERVICE_NAMES

_TINT = {"kafka": colors.HexColor("#e8f0fe"), "rabbitmq": colors.HexColor("#fdeee6")}
_WIDTH, _HEIGHT = 174 * mm, 47 * mm
_ROW, _BOX = 10 * mm, 8 * mm  # one service: its share of the height, and its box
_MIDDLE = 2 * _ROW
_SHOWN_PARTITIONS = 8


def kafka_diagram(partitions: int) -> Drawing:
    """One shared log. Every service reads the same copy at its own pace."""
    drawing, left, right = _frame("kafka", "Kafka broker")
    drawing.add(_text(left + 5 * mm, 36 * mm, "Topic: one shared log", bold=True))
    shown = min(partitions, _SHOWN_PARTITIONS)
    some = f" (first {shown} drawn)" if shown < partitions else ""
    drawing.add(_text(left + 5 * mm, 32.5 * mm, f"{partitions} partitions, one stored copy{some}"))
    for index in range(shown):
        x = left + (5 + 32 * (index % 2)) * mm
        y = (24.5 - 7.5 * (index // 2)) * mm
        _box(drawing, x, y, 29 * mm, 5.5 * mm, "kafka", f"Partition {index}")
    for y in _service_rows():
        _arrow(drawing, right, _MIDDLE, 128 * mm, y, "kafka")
    return drawing


def rabbitmq_diagram() -> Drawing:
    """One queue for each service. The exchange puts every order in all of them."""
    drawing, left, right = _frame("rabbitmq", "RabbitMQ broker")
    _box(drawing, left + 4 * mm, _MIDDLE - 7 * mm, 22 * mm, 14 * mm, "rabbitmq", "Exchange")
    for name, y in zip(SERVICE_NAMES, _service_rows(), strict=True):
        queue = left + 39 * mm
        _arrow(drawing, left + 26 * mm, _MIDDLE, queue, y, "rabbitmq")
        label = f"{name.capitalize()} queue"
        _box(drawing, queue, y - 3.5 * mm, 29 * mm, 7 * mm, "rabbitmq", label)
        _arrow(drawing, right, y, 128 * mm, y, "rabbitmq")
    return drawing


def _frame(broker: str, title: str) -> tuple[Drawing, float, float]:
    """The parts both drawings share: the sender, the broker's outline and the services."""
    drawing = Drawing(_WIDTH, _HEIGHT)
    left, right = 38 * mm, 109 * mm
    drawing.add(Rect(left, 0, right - left, 4 * _ROW + 6 * mm, rx=4, ry=4, fillColor=_TINT[broker]))
    drawing.contents[-1].strokeColor = COLOR[broker]
    _box(drawing, 0, _MIDDLE - 7 * mm, 26 * mm, 14 * mm, broker, "Order sender")
    _arrow(drawing, 26 * mm, _MIDDLE, left, _MIDDLE, broker)
    drawing.add(_text(left + 5 * mm, 42 * mm, title, bold=True, size=9))
    for name, y in zip(SERVICE_NAMES, _service_rows(), strict=True):
        _box(drawing, 128 * mm, y - _BOX / 2, 46 * mm, _BOX, broker, f"{name.capitalize()} service")
    return drawing, left, right


def _service_rows() -> list[float]:
    return [(3.5 - index) * _ROW for index in range(4)]


def _box(
    drawing: Drawing, x: float, y: float, width: float, height: float, broker: str, label: str
) -> None:
    drawing.add(
        Rect(x, y, width, height, rx=3, ry=3, fillColor=colors.white, strokeColor=COLOR[broker])
    )
    drawing.contents[-1].strokeWidth = 0.7
    text = _text(x + width / 2, y + height / 2 - 2.7, label)
    text.textAnchor, text.fillColor = "middle", INK
    drawing.add(text)


def _text(x: float, y: float, text: str, bold: bool = False, size: float = 8) -> String:
    font = "Helvetica-Bold" if bold else "Helvetica"
    return String(x, y, text, fontName=font, fontSize=size, fillColor=INK if bold else MUTED)


def _arrow(drawing: Drawing, x1: float, y1: float, x2: float, y2: float, broker: str) -> None:
    drawing.add(Line(x1, y1, x2 - 4, y2, strokeColor=COLOR[broker], strokeWidth=0.8))
    drawing.add(
        Polygon(
            [x2, y2, x2 - 5, y2 + 2.4, x2 - 5, y2 - 2.4], fillColor=COLOR[broker], strokeColor=None
        )
    )
