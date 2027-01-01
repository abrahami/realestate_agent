import json
import re
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urldefrag, urljoin, urlsplit, urlunsplit

from prefect import flow, task
from prefect.logging import get_run_logger
from playwright.sync_api import sync_playwright
from config.yad2_options import PROPERTY_CONDITIONS, PROPERTY_FEATURES, PROPERTY_TYPES


LISTING_LINK_SELECTOR = 'a[href*="/realestate/item/"]'
NEXT_PAGE_SELECTOR = 'a[aria-label="עמוד הבא"]'
PROJECT_DIR = Path(__file__).resolve().parents[1]


def _clean_lines(text: str) -> list[str]:
    text = re.sub(r"[\u200e\u200f\u202a-\u202e]", "", text)
    return [line.strip() for line in text.splitlines() if line.strip()]


def _canonical_url(url: str) -> str:
    url = urldefrag(url)[0]
    parts = urlsplit(url)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))


def _check_for_block(page: Any) -> None:
    title = page.title().lower()
    body_text = page.locator("body").inner_text().lower()
    if "captcha" in title or "captcha" in body_text or "radware" in title:
        raise RuntimeError(
            "Yad2 presented a CAPTCHA or bot check. The scraper will not attempt to bypass it."
        )


def _build_search_url(location_url: str, config: dict[str, Any]) -> str:
    parts = urlsplit(location_url)
    generated_keys = {
        "page",
        "minRooms",
        "maxRooms",
        "minPrice",
        "maxPrice",
        "minFloor",
        "maxFloor",
        "minSquaremeter",
        "maxSquaremeter",
        "minSquareMeterBuild",
        "maxSquareMeterBuild",
        "minEntranceDate",
        "maxEntranceDate",
        "text",
        "property",
        *PROPERTY_FEATURES.values(),
        "propertyCondition",
        "timelineStatus",
        "imageOnly",
        "settlements",
        "priceOnly",
        "priceDropped",
        "tour",
    }
    query = [
        (key, value)
        for key, value in parse_qsl(parts.query, keep_blank_values=True)
        if key not in generated_keys
    ]
    filters: list[tuple[str, str]] = []

    def add(name: str, value: Any) -> None:
        if value is not None:
            filters.append((name, str(value)))

    def add_flag(name: str, enabled: bool) -> None:
        if enabled:
            filters.append((name, "1"))

    for config_key, query_key in (
        ("min_rooms", "minRooms"),
        ("max_rooms", "maxRooms"),
        ("min_price", "minPrice"),
        ("max_price", "maxPrice"),
        ("min_floor", "minFloor"),
        ("max_floor", "maxFloor"),
        ("min_area_sqm", "minSquaremeter"),
        ("max_area_sqm", "maxSquaremeter"),
        ("min_built_area_sqm", "minSquareMeterBuild"),
        ("max_built_area_sqm", "maxSquareMeterBuild"),
    ):
        value = config[config_key]
        if config_key.endswith("_rooms") and value is not None and float(value).is_integer():
            value = int(value)
        add(query_key, value)

    if config["entry_date"] is not None:
        entry_timestamp = int(
            datetime.combine(
                date.fromisoformat(config["entry_date"]),
                datetime.min.time(),
                tzinfo=timezone.utc,
            ).timestamp()
        )
        add("minEntranceDate", entry_timestamp)
    if config["available_now"]:
        add("maxEntranceDate", int(time.time()))
    if config["free_text"]:
        add("text", config["free_text"])

    filters.extend(("property", str(PROPERTY_TYPES[item])) for item in config["property_types"])
    filters.extend((PROPERTY_FEATURES[item], "1") for item in config["features"])
    filters.extend(
        ("propertyCondition", str(PROPERTY_CONDITIONS[item])) for item in config["conditions"]
    )
    filters.extend(("timelineStatus", str(status)) for status in config["construction_statuses"])
    for key, enabled in (
        ("imageOnly", config["with_image"]),
        ("settlements", config["settlements_only"]),
        ("priceOnly", config["with_price"]),
        ("priceDropped", config["price_dropped"]),
        ("tour", config["has_3d_tour"]),
    ):
        add_flag(key, enabled)

    query.extend(filters)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), ""))


def _parse_listing(url: str, text: str, images: list[str]) -> dict[str, Any]:
    lines = _clean_lines(text)
    price = None
    price_line_index = -1
    price_candidates = []

    for index, line in enumerate(lines):
        for match in re.finditer(r"(?:₪\s*([\d,]+)|([\d,]+)\s*₪)", line):
            amount = int((match.group(1) or match.group(2)).replace(",", ""))
            is_price_reduction = "ירד ב" in line or "הוזל" in line
            price_candidates.append((index, amount, is_price_reduction))

    actual_prices = [candidate for candidate in price_candidates if not candidate[2]]
    if actual_prices:
        price_line_index, price, _ = actual_prices[0]
    elif price_candidates:
        price_line_index, price, _ = price_candidates[0]

    address = (
        lines[price_line_index + 1]
        if price_line_index >= 0 and price_line_index + 1 < len(lines)
        else ""
    )
    full_text = " ".join(lines)

    rooms_match = re.search(r"(\d+(?:\.\d+)?)\s*חדרים?", full_text)
    area_match = re.search(r"([\d,]+)\s*מ[״\"']ר", full_text)
    floor_match = re.search(r"(קומת קרקע|קומה\s*[\d-]+)", full_text)

    return {
        "url": _canonical_url(url),
        "price_ils": price,
        "address": address,
        "rooms": float(rooms_match.group(1)) if rooms_match else None,
        "floor": floor_match.group(1) if floor_match else None,
        "area_sqm": int(area_match.group(1).replace(",", "")) if area_match else None,
        "description": full_text,
        "images": images,
    }


def _read_page(page: Any, url: str) -> list[dict[str, Any]]:
    page.goto(url, wait_until="domcontentloaded", timeout=60_000)
    page.wait_for_timeout(1_500)
    _check_for_block(page)

    cards = page.locator(LISTING_LINK_SELECTOR).evaluate_all(
        """links => links.map(link => ({
            url: link.href,
            text: link.innerText,
            images: Array.from(link.querySelectorAll('img'))
                .map(image => image.currentSrc || image.src)
                .filter(src => src && !src.startsWith('data:'))
        }))"""
    )
    if not cards:
        raise RuntimeError(
            "No Yad2 listing cards were found. Check that this is a filtered results URL "
            "and that Yad2 did not block the browser session."
        )

    listings = []
    seen_urls = set()
    for card in cards:
        listing = _parse_listing(card["url"], card["text"], card["images"])
        if listing["url"] not in seen_urls:
            listings.append(listing)
            seen_urls.add(listing["url"])
    return listings


@task
def fetch_yad2_listings(config: dict[str, Any], location_url: str) -> dict[str, Any]:
    """Apply filters and fetch matching listings from Yad2, following its pagination."""
    location = config["location"]
    max_pages = config["max_pages"]
    if not location.strip():
        raise ValueError("location cannot be empty")
    if max_pages is not None and max_pages < 1:
        raise ValueError("max_pages must be at least 1, or None to fetch all pages")

    logger = get_run_logger()
    listings = []
    seen_listings = set()
    visited_pages = set()
    crawled_at = datetime.now(timezone.utc).isoformat()

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=config["headless"])
        page = browser.new_page(locale="he-IL", viewport={"width": 390, "height": 844})
        try:
            search_url = _build_search_url(location_url, config)
            page_url = search_url
            while page_url and page_url not in visited_pages:
                if max_pages is not None and len(visited_pages) >= max_pages:
                    break

                visited_pages.add(page_url)
                page_listings = _read_page(page, page_url)
                for listing in page_listings:
                    if listing["url"] not in seen_listings:
                        listings.append(listing)
                        seen_listings.add(listing["url"])

                logger.info(
                    "Collected %d unique listings from page %d",
                    len(listings),
                    len(visited_pages),
                )
                next_href = page.locator(NEXT_PAGE_SELECTOR).get_attribute("href")
                if not next_href:
                    break
                page_url = urljoin(page.url, next_href)
                if page_url in visited_pages:
                    raise RuntimeError("Yad2 pagination returned to a page already visited.")
                time.sleep(1)
        finally:
            browser.close()

    return {
        "crawled_at": crawled_at,
        "search_url": search_url,
        "filters": {
            key: value
            for key, value in config.items()
            if key not in {"max_pages", "headless", "output_file"}
        },
        "pages_fetched": len(visited_pages),
        "listing_count": len(listings),
        "listings": listings,
    }


@task
def save_results(result: dict[str, Any], output_file: str) -> None:
    """Write the fetched listings to the configured JSON output file."""
    output_path = Path(output_file)
    if not output_path.is_absolute():
        output_path = PROJECT_DIR / output_path
    output_path.write_text(
        json.dumps(result, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    get_run_logger().info(
        "Saved %d listings to %s",
        result["listing_count"],
        output_path,
    )


@flow(name="fetch-yad2-listings")
def fetch_yad2_flow(config: dict[str, Any], location_url: str) -> dict[str, Any]:
    """Fetch and save listings after receiving validated configuration and location."""
    result = fetch_yad2_listings(config, location_url)
    save_results(result, config["output_file"])
    return result
