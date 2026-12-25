import json

import numpy as np
import pytest

from brokerbench.core.models import RunConfig, Spike
from brokerbench.core.payload import PayloadFactory, read_amount
from brokerbench.core.schedule import NS, arrival_offsets_ns


@pytest.mark.parametrize("size", [100, 255, 256, 1024, 10_240, 1_048_576])
def test_payload_has_exact_size_and_is_deterministic(size):
    first, second = PayloadFactory(7, size), PayloadFactory(7, size)
    for seq in (0, 1, 999_999, 1_999_999):
        body = first.build(seq)
        assert len(body) == size
        assert body == second.build(seq)


def test_payload_depends_on_seed_and_sequence():
    assert PayloadFactory(1, 1024).build(5) != PayloadFactory(2, 1024).build(5)
    assert PayloadFactory(1, 1024).build(5) != PayloadFactory(1, 1024).build(6)


@pytest.mark.parametrize("size", [100, 1024])
def test_handlers_read_back_the_same_amount_in_both_formats(size):
    factory = PayloadFactory(42, size)
    order = factory.order(123)
    assert read_amount(factory.build(123)) == (order.quantity, order.amount_minor)


def test_json_payload_is_valid_and_orders_group_events():
    factory = PayloadFactory(42, 1024, events_per_order=5)
    docs = [json.loads(factory.build(i)) for i in range(10)]
    assert [d["sequence"] for d in docs] == [1, 2, 3, 4, 5] * 2
    assert len({d["order_id"] for d in docs}) == 2
    assert len({d["event_id"] for d in docs}) == 10


def test_steady_schedule_is_evenly_spaced():
    offsets = arrival_offsets_ns(1000, 100)
    assert offsets[0] == 0
    assert offsets[100] == NS
    assert np.all(np.diff(offsets) > 0)


def test_spike_schedule_sends_ten_times_as_many_orders_during_the_spike():
    config = RunConfig(
        events=33_000, rate=100, spike=Spike(start_s=60, duration_s=15, multiplier=10)
    )
    seconds = arrival_offsets_ns(config.events, config.rate, config.spike) / NS
    assert np.sum((seconds >= 60) & (seconds < 75)) == pytest.approx(15_000, abs=2)
    assert np.sum(seconds < 60) == pytest.approx(6000, abs=2)
    assert seconds[-1] == pytest.approx(config.planned_load_s, abs=0.1)


def test_unpaced_schedule_is_all_zero():
    assert not arrival_offsets_ns(10, None).any()


def test_impossible_settings_are_rejected():
    with pytest.raises(ValueError, match="partitions"):
        RunConfig(workers_per_service=9, partitions=8)
    with pytest.raises(ValueError, match="1 MiB"):
        RunConfig(events=1_000_000, payload_bytes=1_048_576)
    with pytest.raises(ValueError):
        RunConfig(events=10)
    with pytest.raises(ValueError):
        RunConfig(unknown_setting=1)
