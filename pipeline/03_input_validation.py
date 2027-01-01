import json
import re
from datetime import date
from pathlib import Path
from typing import Any

from prefect import flow, task
from prefect.logging import get_run_logger
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
from playwright.sync_api import sync_playwright
from config.yad2_options import PROPERTY_CONDITIONS, PROPERTY_FEATURES, PROPERTY_TYPES


YAD2_FOR_SALE_URL = "https://www.yad2.co.il/realestate/forsale"
ROOM_CHOICES = (1, 1.5, 2, 2.5, 3, 3.5, 4, 4.5, 5, 5.5, 6)
CONFIG_FILE = Path(__file__).resolve().parents[1] / "config" / "yad2_config.json"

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
    if not re.search(r"[\u0590-\u05FF]", location) or re.search(r"[A-Za-z]", location):
        raise ValueError(
            "'location' must be entered in Hebrew, for example "
            "'כפר סבא, שכונת הפרחים'."
        )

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


def _check_for_block(page: Any) -> None:
    title = page.title().lower()
    body_text = page.locator("body").inner_text().lower()
    if "captcha" in title or "captcha" in body_text or "radware" in title:
        raise RuntimeError(
            "Yad2 presented a CAPTCHA or bot check. The scraper will not attempt to bypass it."
        )


def _normalize_location_component(value: str) -> str:
    normalized = re.sub(r"\s+", " ", value).strip().casefold()
    return re.sub(r"^שכונ(?:ת|ה)\s+", "", normalized)


def _select_location(page: Any, location: str) -> str:
    page.goto(YAD2_FOR_SALE_URL, wait_until="domcontentloaded", timeout=60_000)
    _check_for_block(page)

    search_trigger = page.locator('[data-testid="searchbar-input"]')
    if not search_trigger.count():
        raise RuntimeError("Could not find Yad2's location search control.")
    search_trigger.first.click(force=True)

    search_input = page.locator('[data-testid="lobby-input"]')
    search_input.wait_for(state="visible", timeout=15_000)
    options = page.locator('[role="option"]:visible')
    location_parts = [part.strip() for part in location.split(",") if part.strip()]
    normalized_parts = [_normalize_location_component(part) for part in location_parts]
    search_terms = [location]
    if len(location_parts) > 1:
        search_terms.extend(location_parts)

    match_index = None
    option_texts: list[str] = []
    for search_term in search_terms:
        search_input.fill(search_term)
        try:
            options.first.wait_for(
                state="visible",
                timeout=4_000 if search_term == location and len(location_parts) > 1 else 15_000,
            )
        except PlaywrightTimeoutError:
            continue

        option_texts = options.evaluate_all(
            "items => items.map(item => item.innerText.trim().replace(/\\s+/g, ' '))"
        )
        if len(normalized_parts) == 1:
            normalized_term = _normalize_location_component(search_term)
            match_index = next(
                (
                    index
                    for index, option_text in enumerate(option_texts)
                    if _normalize_location_component(option_text) == normalized_term
                ),
                None,
            )
        else:
            requested_components = set(normalized_parts)
            match_index = next(
                (
                    index
                    for index, option_text in enumerate(option_texts)
                    if {
                        _normalize_location_component(part)
                        for part in option_text.split(",")
                    }
                    == requested_components
                ),
                None,
            )
        if match_index is not None:
            break

    if match_index is None:
        suggestions = ", ".join(option_texts[:10])
        if not option_texts:
            raise ValueError(
                f"Yad2 returned no location suggestions for {location!r}. "
                "For a city and neighborhood, use a comma-separated value such as "
                "'כפר סבא, הפרחים'."
            )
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


@task(name="validate-input")
def validate_input(config_path: Path) -> dict[str, Any]:
    """Validate config values and confirm the location is available on Yad2."""
    config = _load_config(config_path)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=config["headless"])
        page = browser.new_page(locale="he-IL", viewport={"width": 390, "height": 844})
        try:
            location_url = _select_location(page, config["location"])
        finally:
            browser.close()

    get_run_logger().info(
        "Input validation passed; Yad2 resolved location %s",
        location_url,
    )
    return {"config": config, "location_url": location_url}


@flow(name="validate-yad2-input")
def main() -> dict[str, Any]:
    """Run the input validation step on the configured search."""
    return validate_input(CONFIG_FILE)


if __name__ == "__main__":
    main()
