from brokerbench.core.control import Control
from brokerbench.core.ledger import DoneMap, Outcome, service_records
from brokerbench.core.models import Broker, RunConfig, Service
from brokerbench.core.payload import PayloadFactory
from brokerbench.core.trial import Trial
from brokerbench.workers.engine import Delivery, HandlerEngine, Verdict
from brokerbench.workers.offsets import OffsetTracker


def make_engine(tmp_path, monkeypatch, **config):
    monkeypatch.setattr("brokerbench.core.trial.RESULTS", tmp_path)
    trial = Trial("t1", Broker.KAFKA, RunConfig(**config))
    trial.save()
    (trial.dir / "state").mkdir()
    Control().save(trial.dir)
    DoneMap.create_all(trial.dir, 1000)
    return trial, HandlerEngine(trial, Service.PAYMENT, 0)


def delivery(seq=1):
    import zlib

    body = PayloadFactory(42, 1024).build(seq)
    return Delivery(seq, body, zlib.crc32(body), 0, 5, False, 1)


def outcomes(trial):
    return [int(o) for o in service_records(trial.dir, Service.PAYMENT)["outcome"]]


def test_repeat_delivery_has_no_second_effect(tmp_path, monkeypatch):
    trial, engine = make_engine(tmp_path, monkeypatch)
    for _ in range(2):
        engine.begin(item := delivery())
        assert engine.finish(item) is Verdict.DONE
    engine.close()
    assert outcomes(trial) == [Outcome.SUCCESS, Outcome.DUPLICATE]


def test_retries_stop_at_the_cap_then_dead_letter(tmp_path, monkeypatch):
    trial, engine = make_engine(tmp_path, monkeypatch, retry_cap=2)
    monkeypatch.setattr(engine, "_should_fail", lambda _d: True)
    engine.begin(item := delivery())
    assert [engine.finish(item) for _ in range(3)] == [Verdict.RETRY, Verdict.RETRY, Verdict.DEAD]
    engine.close()
    assert outcomes(trial) == [Outcome.FAILED_ATTEMPT] * 2 + [Outcome.DEAD_LETTERED]


def test_injected_failures_are_the_same_for_both_brokers(tmp_path, monkeypatch):
    _, engine = make_engine(tmp_path, monkeypatch, failure_rate=0.2)
    pattern = [engine._should_fail(delivery(s)) for s in range(500)]
    assert pattern == [engine._should_fail(delivery(s)) for s in range(500)]
    assert 60 < sum(pattern) < 140


def test_repeated_failures_are_independent(tmp_path, monkeypatch):
    """One order in 125 should fail three times running (0.2 cubed); CRC gave none."""
    _, engine = make_engine(tmp_path, monkeypatch, failure_rate=0.2)

    def fails(seq, attempt):
        item = delivery()
        item.seq, item.attempt = seq, attempt
        return engine._should_fail(item)

    doomed = sum(all(fails(seq, n) for n in (1, 2, 3)) for seq in range(10_000))
    assert 50 < doomed < 110


def test_damaged_payload_is_flagged(tmp_path, monkeypatch):
    trial, engine = make_engine(tmp_path, monkeypatch)
    item = delivery()
    item.crc ^= 1
    engine.begin(item)
    engine.finish(item)
    engine.close()
    assert service_records(trial.dir, Service.PAYMENT)["corrupt"].tolist() == [1]


def test_offsets_never_skip_an_unfinished_order():
    tracker = OffsetTracker()
    for offset in range(4):
        tracker.start(0, offset)
    tracker.finish(0, 1)
    tracker.finish(0, 2)
    assert tracker.take() == {}
    tracker.finish(0, 0)
    assert tracker.take() == {0: 3}
    assert tracker.take() == {}
    tracker.forget(0)
    tracker.finish(0, 3)
    assert tracker.take() == {}
