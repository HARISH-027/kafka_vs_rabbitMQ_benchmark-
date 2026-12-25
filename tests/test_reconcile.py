import pytest

from brokerbench.core.ledger import Outcome, PublishStatus
from brokerbench.core.models import SERVICES, Service
from brokerbench.core.reconcile import reconcile, view_service
from tests.factory import complete_everything, publish_all, record, write


def result(folder, log, total, first=0, per_order=1):
    views = {s: view_service(folder, s, first, total, per_order) for s in SERVICES}
    return reconcile(log, views, first, total)


def test_missing_task_is_found_even_when_the_delivery_total_looks_right(tmp_path):
    """1,000 orders, 3,999 distinct successes and one duplicate: 4,000 deliveries, 1 missing."""
    log = publish_all(tmp_path, 1000)
    complete_everything(tmp_path, 1000, skip=(500, Service.ANALYTICS))
    write(
        tmp_path, Service.PAYMENT, [record(3, Service.PAYMENT, Outcome.DUPLICATE, done=5 * 10**9)]
    )
    counts = result(tmp_path, log, 1000)
    assert counts.deliveries == 4000
    assert counts.unique_completions == 3999
    assert counts.full_orders == 999
    assert counts.missing_pairs == 1
    assert counts.missing_examples == ["E0000501/analytics"]
    assert counts.duplicate_attempts == 1
    assert counts.duplicate_effects == 0


def test_second_success_is_reported_as_work_done_twice(tmp_path):
    log = publish_all(tmp_path, 1000)
    complete_everything(tmp_path, 1000)
    write(tmp_path, Service.PAYMENT, [record(3, Service.PAYMENT, done=5 * 10**9)], worker=1)
    counts = result(tmp_path, log, 1000)
    assert counts.unique_completions == 4000
    assert counts.duplicate_effects == 1


def test_dead_letters_are_not_counted_as_missing(tmp_path):
    log = publish_all(tmp_path, 1000)
    complete_everything(tmp_path, 1000, skip=(7, Service.INVENTORY))
    failed = [
        record(7, Service.INVENTORY, Outcome.FAILED_ATTEMPT, attempt=1),
        record(7, Service.INVENTORY, Outcome.DEAD_LETTERED, attempt=2),
    ]
    write(tmp_path, Service.INVENTORY, failed)
    counts = result(tmp_path, log, 1000)
    assert (counts.dead_lettered, counts.missing_pairs, counts.failed_attempts) == (1, 0, 1)
    assert counts.success_pct == pytest.approx(99.975)


def test_unconfirmed_order_is_not_a_missing_delivery(tmp_path):
    log = publish_all(tmp_path, 1000)
    log.status[9] = PublishStatus.UNCERTAIN
    for service in SERVICES:
        write(tmp_path, service, [record(s, service) for s in range(1000) if s != 9])
    counts = result(tmp_path, log, 1000)
    assert (counts.uncertain, counts.missing_pairs, counts.confirmed) == (1, 0, 999)


def test_warmup_orders_are_excluded(tmp_path):
    log = publish_all(tmp_path, 1100)
    complete_everything(tmp_path, 1100)
    counts = result(tmp_path, log, 1100, first=100)
    assert (counts.generated, counts.unique_completions) == (1000, 4000)


def test_order_violations_only_exist_for_multi_event_orders(tmp_path):
    log = publish_all(tmp_path, 1000)
    complete_everything(tmp_path, 1000)
    assert result(tmp_path, log, 1000).receipt_order_violations is None
    assert result(tmp_path, log, 1000, per_order=5).receipt_order_violations == 0


def test_swapped_events_are_an_order_violation(tmp_path):
    log = publish_all(tmp_path, 1000)
    for service in SERVICES:
        times = {s: (s + 10) * 10**6 for s in range(1000)}
        if service is Service.PAYMENT:
            times[0], times[1] = times[1], times[0]
        write(tmp_path, service, [record(s, service, done=times[s]) for s in range(1000)])
    assert result(tmp_path, log, 1000, per_order=5).receipt_order_violations == 1
