from importlib import import_module
from typing import Any

from prefect import flow


input_validation = import_module("pipeline.03_input_validation")
fetch_yad2 = import_module("pipeline.04_fetch_yad2")


@flow(name="realestate-main")
def main() -> dict[str, Any]:
    """Validate the search inputs before starting the Yad2 fetch flow."""
    validation = input_validation.main()
    return fetch_yad2.fetch_yad2_flow(
        validation["config"],
        validation["location_url"],
    )


if __name__ == "__main__":
    main()
