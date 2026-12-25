"""Saves presentation-size screenshots of every page, and reports browser errors.

Usage: python scripts/screenshots.py OUTPUT_DIR [RUN_ID]
"""

from __future__ import annotations

import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from playwright.sync_api import sync_playwright
from smoke import chromium, client

PAGES = ("compare", "flow", "storage", "run", "faults", "history")


def capture(page_name: str, width: int, folder: Path, base: str, cookie: str, run: str) -> str:
    problems: list[str] = []
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=chromium())
        context = browser.new_context(viewport={"width": width, "height": 900})
        context.add_cookies([{"name": "brokerbench_session", "value": cookie, "url": base}])
        page = context.new_page()
        page.on("pageerror", lambda e: problems.append(str(e)))
        page.on("console", lambda m: problems.append(m.text) if m.type == "error" else None)
        page.goto(f"{base}/#/{page_name}{'/' + run if run else ''}")
        page.wait_for_selector("h1", timeout=15_000)
        page.wait_for_timeout(2500)
        slider = page.get_by_label("Move through the recording")
        if slider.count():
            slider.evaluate("e => { e.step = 'any' }")
            slider.fill("18")
            page.wait_for_timeout(500)
        overflow = page.evaluate("document.documentElement.scrollWidth - innerWidth")
        page.screenshot(path=folder / f"{page_name}-{width}.png", full_page=True)
        browser.close()
    return f"{page_name:<8} {width:>5}px  overflow {overflow}px  errors {problems or 'none'}"


def main() -> None:
    folder, run = Path(sys.argv[1]), (sys.argv[2:] or [""])[0]
    folder.mkdir(parents=True, exist_ok=True)
    session = client()
    base, cookie = str(session.base_url).rstrip("/"), session.cookies["brokerbench_session"]
    jobs = [(name, width) for name in PAGES for width in (1440, 390)]
    with ThreadPoolExecutor(4) as pool:
        for line in pool.map(lambda j: capture(*j, folder, base, cookie, run), jobs):
            print(line)


if __name__ == "__main__":
    main()
