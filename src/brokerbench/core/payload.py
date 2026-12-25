"""Deterministic synthetic OrderCreated events.

Every byte depends only on (seed, sequence number, size), so both brokers can be given the
same stream without storing it. Padding is drawn from a seeded 1 MiB block of base64
characters (6 bits of entropy per byte), which keeps it realistic but not compressible to
nothing. Sizes too small for JSON use a fixed binary layout instead.
"""

from __future__ import annotations

import base64
import json
import random
import struct
from dataclasses import dataclass

_PAD_BLOCK = 1 << 20
_PAD_STRIDE = 7919  # prime, so consecutive orders start at unrelated pad offsets
_BINARY = struct.Struct("<4sQIHHBIH")
_MAGIC = b"BBO1"
JSON_MIN_BYTES = 256


@dataclass(frozen=True, slots=True)
class Order:
    seq: int
    order_id: str
    customer: int
    product: int
    quantity: int
    amount_minor: int
    sequence: int

    @property
    def event_id(self) -> str:
        return f"E{self.seq + 1:07d}"


class PayloadFactory:
    """Builds and parses payloads for one seed and size."""

    def __init__(self, seed: int, size: int, events_per_order: int = 1) -> None:
        self._seed = seed
        self._size = size
        self._per_order = events_per_order
        raw = random.Random(seed).randbytes(_PAD_BLOCK * 3 // 4)
        block = base64.b64encode(raw)
        self._pad = block + block  # doubled so any slice up to 1 MiB is contiguous

    def order(self, seq: int) -> Order:
        mixed = (seq * 2654435761 + self._seed * 40503) & 0xFFFFFFFF
        quantity = 1 + mixed % 5
        return Order(
            seq=seq,
            order_id=f"O{seq // self._per_order + 1:07d}",
            customer=mixed % 9973,
            product=(mixed >> 8) % 97,
            quantity=quantity,
            amount_minor=quantity * (1000 + (mixed >> 12) % 499_000),
            sequence=seq % self._per_order + 1,
        )

    def build(self, seq: int) -> bytes:
        order = self.order(seq)
        head = self._json_head(order) if self._size >= JSON_MIN_BYTES else self._binary_head(order)
        tail = b'"}' if self._size >= JSON_MIN_BYTES else b""
        missing = self._size - len(head) - len(tail)
        if missing < 0:
            raise ValueError(f"{self._size} bytes is too small for this order")
        start = (seq * _PAD_STRIDE) % _PAD_BLOCK
        return head + self._pad[start : start + missing] + tail

    @staticmethod
    def _json_head(o: Order) -> bytes:
        return (
            f'{{"event_id":"{o.event_id}","order_id":"{o.order_id}","customer_id":"C{o.customer}",'
            f'"product_id":"P{o.product:02d}","quantity":{o.quantity},'
            f'"amount_minor":{o.amount_minor},"currency":"INR","event_type":"OrderCreated",'
            f'"sequence":{o.sequence},"pad":"'
        ).encode()

    @staticmethod
    def _binary_head(o: Order) -> bytes:
        order_number = int(o.order_id[1:])
        return _BINARY.pack(
            _MAGIC,
            o.seq,
            order_number,
            o.customer,
            o.product,
            o.quantity,
            o.amount_minor,
            o.sequence,
        )


def read_amount(body: bytes) -> tuple[int, int]:
    """Return (quantity, amount_minor), the only fields the handlers need."""
    if body[:4] == _MAGIC:
        fields = _BINARY.unpack_from(body)
        return fields[5], fields[6]
    doc = json.loads(body)
    return doc["quantity"], doc["amount_minor"]
