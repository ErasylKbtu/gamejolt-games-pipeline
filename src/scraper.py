"""
Step 1 of the pipeline: scraping.

Collects game cards from https://itch.io/games/top-rated with Playwright.
The page is dynamic: only ~36 games are in the first HTML, the next batches
are loaded by JavaScript when the user scrolls to the bottom (infinite scroll).
So we open a real (headless) Chromium, scroll, and wait until new cards appear.

The scraper saves RAW data (strings exactly as they are on the page) to
data/raw/*.json. All parsing/cleaning happens later in cleaner.py.
"""

import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
from playwright.sync_api import sync_playwright

logger = logging.getLogger(__name__)

PROJECT_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_DIR / "data" / "raw"

START_URL = "https://itch.io/games/top-rated"
CARD_SELECTOR = "div.game_cell"

# JavaScript that runs inside the browser and turns every game card into a dict.
# We only read text/attributes here - no cleaning.
EXTRACT_JS = """
(cards) => cards.map((card, index) => {
    const text = (sel) => {
        const el = card.querySelector(sel);
        return el ? el.textContent : null;
    };
    const attr = (sel, name) => {
        const el = card.querySelector(sel);
        return el ? el.getAttribute(name) : null;
    };
    return {
        position:      index + 1,
        game_id:       card.getAttribute('data-game_id'),
        title:         text('.game_title a.title'),
        url:           attr('.game_title a.title', 'href'),
        description:   text('.game_text'),
        author:        text('.game_author a'),
        author_url:    attr('.game_author a', 'href'),
        verified:      card.querySelector('.game_author .icon_verified') !== null,
        rating_tooltip: attr('.game_rating', 'data-tooltip'),
        rating_count:  text('.game_rating .rating_count'),
        genre:         text('.game_genre'),
        price_value:   text('.price_tag .price_value'),
        price_title:   attr('.price_tag', 'title'),
        sale_tag:      text('.price_tag .sale_tag'),
        web_playable:  card.querySelector('.game_platform .web_flag') !== null,
        platforms:     Array.from(card.querySelectorAll('.game_platform .icon'))
                            .map(el => el.getAttribute('title')),
    };
})
"""


def _scroll_and_wait(page, previous_count: int, timeout_ms: int) -> int:
    """Scroll to the bottom and wait until more cards are loaded.

    Returns the new number of cards (equal to previous_count if nothing new came).
    """
    page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
    try:
        page.wait_for_function(
            f"document.querySelectorAll('{CARD_SELECTOR}').length > {previous_count}",
            timeout=timeout_ms,
        )
    except PlaywrightTimeoutError:
        pass  # nothing new appeared during timeout
    return page.locator(CARD_SELECTOR).count()


def scrape_games(target: int = 300, headless: bool = True, max_scrolls: int = 40,
                 output_dir: Path = RAW_DIR) -> str:
    """Scrape at least `target` game cards and save them to a JSON file.

    Returns the path of the saved raw file (Airflow passes it to the next task).
    """
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    started = time.time()
    logger.info("Start scraping %s (target = %d games)", START_URL, target)

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=headless)
        context = browser.new_context(
            viewport={"width": 1366, "height": 900},
            user_agent=("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                        "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"),
        )
        page = context.new_page()
        # Images are not needed for the data -> do not download them (faster).
        page.route("**/*.{png,jpg,jpeg,gif,webp,svg}", lambda route: route.abort())

        page.goto(START_URL, wait_until="domcontentloaded", timeout=60_000)
        page.wait_for_selector(CARD_SELECTOR, timeout=30_000)
        count = page.locator(CARD_SELECTOR).count()
        logger.info("First page loaded: %d cards", count)

        # Infinite scroll loop
        empty_scrolls = 0
        for i in range(1, max_scrolls + 1):
            if count >= target:
                break
            new_count = _scroll_and_wait(page, count, timeout_ms=15_000)
            if new_count == count:
                empty_scrolls += 1
                logger.warning("Scroll %d: no new cards (%d/3 attempts)", i, empty_scrolls)
                if empty_scrolls >= 3:
                    logger.warning("Stop scrolling: the page does not load new games")
                    break
                page.wait_for_timeout(2_000)
            else:
                empty_scrolls = 0
                logger.info("Scroll %d: %d -> %d cards", i, count, new_count)
            count = new_count

        records = page.locator(CARD_SELECTOR).evaluate_all(EXTRACT_JS)
        browser.close()

    scraped_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    for r in records:
        r["scraped_at"] = scraped_at
        r["source_url"] = START_URL

    if len(records) < target:
        logger.warning("Collected only %d records (< target %d)", len(records), target)
    if not records:
        raise RuntimeError("Scraper collected 0 records - page structure may have changed")

    file_name = f"itch_games_raw_{datetime.now():%Y%m%d_%H%M%S}.json"
    out_path = output_dir / file_name
    out_path.write_text(json.dumps(records, ensure_ascii=False, indent=2), encoding="utf-8")

    logger.info("Scraped %d records in %.1f s -> %s", len(records), time.time() - started, out_path)
    return str(out_path)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    scrape_games()
