"""Drives the real dashboard against recorded runs. Needs the lab up and one finished pair."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.browser
sys.path.insert(0, str(Path(__file__).parent.parent / "scripts"))


@pytest.fixture(scope="module")
def session():
    from smoke import client

    return client()


@pytest.fixture(scope="module")
def pair(session):
    """Newest finished demo-sized experiment that has both brokers."""
    for run in session.get("/api/runs").json():
        if run["status"] == "completed" and "," in (run["brokers"] or ""):
            return run["id"]
    pytest.skip("run scripts/lab.sh smoke first")


@pytest.fixture(scope="module")
def browser():
    from playwright.sync_api import sync_playwright
    from smoke import chromium

    with sync_playwright() as p:
        instance = p.chromium.launch(executable_path=chromium())
        yield instance
        instance.close()


@pytest.fixture
def page(browser, session):
    base = str(session.base_url).rstrip("/")
    cookie = session.cookies["brokerbench_session"]
    context = browser.new_context(
        viewport={"width": 1440, "height": 900}, base_url=base, reduced_motion="reduce"
    )
    context.add_cookies([{"name": "brokerbench_session", "value": cookie, "url": base}])
    tab = context.new_page()
    errors: list[str] = []
    tab.on("pageerror", lambda e: errors.append(str(e)))
    yield tab
    context.close()
    assert not errors


def test_sign_in_is_required(browser, session):
    context = browser.new_context(base_url=str(session.base_url))
    tab = context.new_page()
    tab.goto("/")
    tab.get_by_label("Access code").fill("wrong")
    tab.get_by_role("button", name="Open dashboard").click()
    assert tab.get_by_role("alert").inner_text() == "Wrong access code"
    context.close()


def test_comparison_row_opens_exact_values(page, pair):
    page.goto(f"/#/compare/{pair}")
    row = page.get_by_role("button", name="slow 1 in 100 (P99)").first
    row.click()
    assert row.get_attribute("aria-expanded") == "true"
    assert page.get_by_text("Calculated as: p99(").first.is_visible()


def test_settings_are_few_and_bounded(page):
    page.goto("/#/run")
    orders = page.get_by_label("Number of orders")
    orders.fill("50")
    orders.press("Enter")
    assert orders.input_value() == "1000"  # the smallest allowed test
    orders.fill("5000")
    orders.press("Enter")
    page.get_by_text("11,000").wait_for()  # both brokers, warm-up included
    assert page.locator("input").count() == 4


def test_chart_has_a_table_view(page, pair):
    page.goto(f"/#/compare/{pair}")
    page.get_by_role("button", name="Table").first.click()
    page.get_by_role("columnheader", name="Time").first.wait_for(timeout=5000)


def test_timeline_moves_the_flow_view(page, pair):
    page.goto(f"/#/flow/{pair}")
    slider = page.get_by_label("Move through the recording")
    slider.wait_for()
    slider.fill(slider.get_attribute("max"))
    page.wait_for_timeout(300)
    config = page.request.get(f"/api/runs/{pair}").json()["request"]["config"]
    done = page.get_by_text("orders complete").first.inner_text()
    assert f"{config['events']:,}" in done
    slider.press("Home")
    page.wait_for_timeout(300)
    assert f"{config['events']:,}" not in page.get_by_text("orders complete").first.inner_text()


def test_order_can_be_looked_up_in_both_brokers(page, pair):
    page.goto(f"/#/flow/{pair}")
    page.get_by_label("Order number").fill("7")
    page.get_by_role("button", name="Show").click()
    page.get_by_text("confirmed after").nth(1).wait_for()
    assert page.get_by_text("Service working").is_visible()


def test_formal_benchmark_is_locked(page, session):
    if session.get("/api/capabilities").json()["heavy_allowed"]:
        pytest.skip("heavy runs are unlocked")
    page.goto("/#/run")
    page.get_by_role("button", name="Formal: medium load").click()
    page.get_by_text("Needs an agreed benchmark window").wait_for()
    assert page.get_by_role("button", name="Run Kafka").is_disabled()


@pytest.mark.parametrize(("kind", "magic"), [("pdf", b"%PDF"), ("xlsx", b"PK"), ("json", b"{")])
def test_reports_download(session, pair, kind, magic):
    response = session.get(f"/api/runs/{pair}/exports/{kind}")
    assert response.status_code == 200
    assert response.content.startswith(magic)


def test_csv_covers_every_metric_and_leaks_no_secret(session, pair):
    text = session.get(f"/api/runs/{pair}/exports/csv").text
    metrics = session.get("/api/capabilities").json()["metrics"]
    assert text.count("\n") == len(metrics) + 1
    assert "BB_TOKEN" not in text


def test_writes_from_another_site_are_refused(session):
    response = session.post("/api/cancel", headers={"Origin": "http://evil.example"})
    assert response.status_code == 403


def test_stop_button_really_stops_the_test(page, session):
    if session.get("/api/state").json()["experiment"]:
        pytest.skip("another run is in progress")
    page.on("dialog", lambda dialog: dialog.accept())
    page.goto("/#/run")
    page.get_by_role("button", name="Run RabbitMQ", exact=True).click()
    page.get_by_text("Running. RabbitMQ").wait_for(timeout=15_000)
    page.get_by_role("button", name="Stop test").click()
    page.get_by_text("Recorded run, aborted").wait_for(timeout=30_000)
    assert session.get("/api/state").json()["experiment"] is None


def test_run_one_broker_then_the_other_from_the_page(page, session):
    """The demonstration itself: about two minutes, on both real brokers."""
    if session.get("/api/state").json()["experiment"]:
        pytest.skip("another run is in progress")
    page.goto("/#/run")
    page.get_by_role("button", name="Run Kafka", exact=True).click()
    page.wait_for_url("**/#/flow/*", timeout=10_000)
    page.get_by_text("Running. Kafka").wait_for(timeout=15_000)
    run = page.url.rsplit("/", 1)[1]
    page.get_by_text("Recorded run, completed").wait_for(timeout=120_000)

    page.get_by_role("button", name="Run", exact=True).click()
    page.get_by_role("button", name="Run RabbitMQ to compare").click()
    page.get_by_text("Running. RabbitMQ").wait_for(timeout=15_000)
    page.get_by_text("Recorded run, completed").wait_for(timeout=120_000)

    trials = session.get(f"/api/runs/{run}").json()["trials"]
    assert {t["broker"] for t in trials} == {"kafka", "rabbitmq"}
    assert len({t["fixture"] for t in trials}) == 1  # byte-identical orders
    page.get_by_role("button", name="Compare", exact=True).click()
    page.get_by_role("heading", name="Both completed every order").wait_for()


def test_history_replays_a_run_from_its_first_order(page, pair):
    page.goto("/#/history")
    page.get_by_role("row").filter(has_text=pair).get_by_role("button", name="Replay").click()
    page.wait_for_url(f"**/#/flow/{pair}")
    page.get_by_role("button", name="Pause").wait_for()
    before = page.locator("output").inner_text()
    page.wait_for_timeout(1500)
    assert page.locator("output").inner_text() != before
