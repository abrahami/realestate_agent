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


LISTING_LINK_SELECTOR = 'a[href*="/realestate/item/"]'
NEXT_PAGE_SELECTOR = 'a[aria-label="עמוד הבא"]'
YAD2_FOR_SALE_URL = "https://www.yad2.co.il/realestate/forsale"
ROOM_CHOICES = (1, 1.5, 2, 2.5, 3, 3.5, 4, 4.5, 5, 5.5, 6)
CONFIG_FILE = Path(__file__).resolve().with_name("yad2_config.json")

PROPERTY_TYPES = {
    "apartment": 1,
    "garden_apartment": 3,
    "penthouse": 6,
    "duplex": 7,
    "vacation_home": 25,
    "basement": 49,
    "triplex": 51,
    "housing_unit": 11,
    "studio_loft": 4,
    "private_house": 5,
    "semi_detached": 39,
    "agricultural_farm": 32,
    "auxiliary_farm": 55,
    "lot": 33,
    "protected_housing": 61,
    "residential_building": 44,
    "storage": 45,
    "parking": 30,
    "group_purchase": 50,
    "other": 41,
}

PROPERTY_FEATURES = {
    "parking": "parking",
    "elevator": "elevator",
    "balcony": "balcony",
    "air_conditioner": "airConditioner",
    "bars": "bars",
    "accessibility": "accessibility",
    "renovated": "renovated",
    "furnished": "furniture",
    "shelter": "shelter",
    "exclusive": "assetExclusive",
    "building_shelter": "buildingShelter",
    "floor_shelter": "floorShelter",
    "warehouse": "warehouse",
}

PROPERTY_CONDITIONS = {
    "new_from_contractor": 1,
    "new": 6,
    "refurbished": 2,
    "saved_mode": 3,
    "needs_renovation": 5,
}

CONFIG_DEFAULTS: dict[str, Any] = {
    "min_rooms": None,
    "max_rooms": None,
    "min_price": None,
    "max_price": None,
    "property_types": [],
    "min_floor": None,
    "max_floor": None,
    "min_area_sqm": None,
    "max_area_sqm": None,
    "min_built_area_sqm": None,
    "max_built_area_sqm": None,
    "features": [],
    "conditions": [],
    "construction_statuses": [],
    "with_image": False,
    "settlements_only": False,
    "with_price": False,
    "price_dropped": False,
    "has_3d_tour": False,
    "entry_date": None,
    "available_now": False,
    "free_text": None,
    "max_pages": None,
    "headless": False,
}

CONFIG_KEYS = set(CONFIG_DEFAULTS) | {
    "location",
    "output_file",
}


def _load_config(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as config_file:
        config = json.load(config_file)

    if not isinstance(config, dict):
        raise ValueError("The config file must contain a JSON object.")

    unknown_keys = set(config) - CONFIG_KEYS
    if unknown_keys:
        raise ValueError(f"Unknown config setting(s): {', '.join(sorted(unknown_keys))}")

    required_keys = {"location", "output_file"}
    missing_keys = required_keys - set(config)
    if missing_keys:
        raise ValueError(f"Missing required config setting(s): {', '.join(sorted(missing_keys))}")

    config = {**CONFIG_DEFAULTS, **config}
    location = config["location"]
    if not isinstance(location, str) or not location.strip():
        raise ValueError("'location' must be a non-empty string.")

    output_file = config["output_file"]
    if not isinstance(output_file, str) or not output_file.strip():
        raise ValueError("'output_file' must be a non-empty path string.")

    for key in ("min_rooms", "max_rooms"):
        value = config.get(key)
        if value is not None and (
            isinstance(value, bool) or not isinstance(value, (int, float))
        ):
            raise ValueError(f"'{key}' must be a number or null.")

    for key in (
        "min_price",
        "max_price",
        "min_area_sqm",
        "max_area_sqm",
        "min_built_area_sqm",
        "max_built_area_sqm",
        "min_floor",
        "max_floor",
    ):
        value = config.get(key)
        if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
            raise ValueError(f"'{key}' must be an integer or null.")
        if value is not None and value < 0:
            raise ValueError(f"'{key}' cannot be negative.")

    max_pages = config.get("max_pages")
    if max_pages is not None and (
        isinstance(max_pages, bool) or not isinstance(max_pages, int) or max_pages < 1
    ):
        raise ValueError("'max_pages' must be a positive integer or null.")

    for key in (
        "headless",
        "with_image",
        "settlements_only",
        "with_price",
        "price_dropped",
        "has_3d_tour",
        "available_now",
    ):
        if not isinstance(config[key], bool):
            raise ValueError(f"'{key}' must be true or false.")

    for key, allowed_values in (
        ("property_types", PROPERTY_TYPES),
        ("features", PROPERTY_FEATURES),
        ("conditions", PROPERTY_CONDITIONS),
    ):
        values = config[key]
        if not isinstance(values, list) or not all(
            isinstance(value, str) and value in allowed_values for value in values
        ):
            raise ValueError(
                f"'{key}' must be a list of supported values: "
                f"{', '.join(allowed_values)}."
            )

    statuses = config["construction_statuses"]
    if not isinstance(statuses, list) or any(
        isinstance(status, bool) or not isinstance(status, int) or status not in (1, 2, 3, 4)
        for status in statuses
    ):
        raise ValueError("'construction_statuses' must be a list of integers from 1 to 4.")

    free_text = config["free_text"]
    if free_text is not None and not isinstance(free_text, str):
        raise ValueError("'free_text' must be a string or null.")

    entry_date = config["entry_date"]
    if entry_date is not None:
        if not isinstance(entry_date, str):
            raise ValueError("'entry_date' must be YYYY-MM-DD or null.")
        try:
            date.fromisoformat(entry_date)
        except ValueError as error:
            raise ValueError("'entry_date' must be a valid YYYY-MM-DD date.") from error
    if entry_date is not None and config["available_now"]:
        raise ValueError("'entry_date' and 'available_now' cannot both be set.")

    for lower, upper in (
        ("min_rooms", "max_rooms"),
        ("min_price", "max_price"),
        ("min_area_sqm", "max_area_sqm"),
        ("min_built_area_sqm", "max_built_area_sqm"),
        ("min_floor", "max_floor"),
    ):
        if config[lower] is not None and config[upper] is not None:
            if config[lower] > config[upper]:
                raise ValueError(f"'{lower}' must not exceed '{upper}'.")

    if any(room is not None and room not in ROOM_CHOICES for room in (
        config["min_rooms"],
        config["max_rooms"],
    )):
        raise ValueError(f"'min_rooms' and 'max_rooms' must be one of {ROOM_CHOICES}.")
    if config["max_floor"] is not None and config["max_floor"] > 20:
        raise ValueError("'max_floor' must be between 0 and 20.")
    if config["min_floor"] is not None and config["min_floor"] > 20:
        raise ValueError("'min_floor' must be between 0 and 20.")

    return config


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


def _select_location(page: Any, location: str) -> str:
    page.goto(YAD2_FOR_SALE_URL, wait_until="domcontentloaded", timeout=60_000)
    _check_for_block(page)

    search_trigger = page.locator('[data-testid="searchbar-input"]')
    if not search_trigger.count():
        raise RuntimeError("Could not find Yad2's location search control.")
    search_trigger.first.click(force=True)

    search_input = page.locator('[data-testid="lobby-input"]')
    search_input.wait_for(state="visible", timeout=15_000)
    search_input.fill(location)

    options = page.locator('[role="option"]:visible')
    options.first.wait_for(state="visible", timeout=15_000)
    option_texts = options.evaluate_all(
        "items => items.map(item => item.innerText.trim().replace(/\\s+/g, ' '))"
    )
    normalized_location = re.sub(r"\s+", " ", location).strip().casefold()
    match_index = next(
        (
            index
            for index, option_text in enumerate(option_texts)
            if option_text.casefold() == normalized_location
        ),
        None,
    )
    if match_index is None:
        suggestions = ", ".join(option_texts[:10])
        raise ValueError(
            f"Yad2 did not offer an exact location match for {location!r}. "
            f"Suggestions: {suggestions}"
        )

    options.nth(match_index).click()
    page.wait_for_function(
        "() => location.pathname !== '/realestate/forsale' || location.search.length > 0",
        timeout=15_000,
    )
    _check_for_block(page)
    search_url = page.url
    if search_url.rstrip("/") == YAD2_FOR_SALE_URL:
        raise RuntimeError("Yad2 did not navigate to results for the selected location.")
    return search_url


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
def fetch_yad2_listings(config: dict[str, Any]) -> dict[str, Any]:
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
            location_url = _select_location(page, location)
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
        output_path = CONFIG_FILE.parent / output_path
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
def main() -> dict[str, Any]:
    """Load search settings from JSON, fetch Yad2 listings, and save the results."""
    config = _load_config(CONFIG_FILE)
    result = fetch_yad2_listings(config)
    save_results(result, config["output_file"])
    return result


if __name__ == "__main__":
    main()
