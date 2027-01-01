# realestate_agent
A project to create an agent that crawls real-estate ads, record them and updates the user about new ones created 

## Fetch Yad2 listings

Set the search filters in `config/yad2_config.json`, then run the main flow from the project
directory:

```powershell
python main.py
```

`pipeline/03_input_validation.py` checks JSON fields and types, then uses Yad2's location
suggestions to resolve the configured city/neighborhood. It does not fetch listing pages.
The main flow runs validation first and starts `pipeline/04_fetch_yad2.py` only if
validation passes. Run `python -m pipeline.03_input_validation` separately when you want
to test the config/location without fetching listings. The numbered scripts are in
`pipeline/`; the Yad2 config and option mappings are in `config/`.

The flow reads its search filters, page limit, browser mode, and output file from the JSON
config. `location` must use Hebrew and can be a city or a comma-separated city and
neighborhood, such as `"כפר סבא, שכונת הפרחים"`; validation matches this against Yad2's
suggestion format. In addition to location, room and price ranges, it supports:

- `property_types`: `apartment`, `garden_apartment`, `penthouse`, `duplex`,
  `vacation_home`, `basement`, `triplex`, `housing_unit`, `studio_loft`, `private_house`,
  `semi_detached`, `agricultural_farm`, `auxiliary_farm`, `lot`, `protected_housing`,
  `residential_building`, `storage`, `parking`, `group_purchase`, `other`.
- `min_floor`/`max_floor`, `min_area_sqm`/`max_area_sqm`, and
  `min_built_area_sqm`/`max_built_area_sqm`.
- `features`: `parking`, `elevator`, `balcony`, `air_conditioner`, `bars`,
  `accessibility`, `renovated`, `furnished`, `shelter`, `exclusive`, `building_shelter`,
  `floor_shelter`, `warehouse`.
- `conditions`: `new_from_contractor`, `new`, `refurbished`, `saved_mode`,
  `needs_renovation`; `construction_statuses` accepts integers 1–4.
- Boolean filters: `with_image`, `settlements_only`, `with_price`, `price_dropped`,
  `has_3d_tour`, and `available_now`. `entry_date` uses `YYYY-MM-DD`; `free_text` accepts
  a search phrase.

Leave optional values `null`, `false`, or `[]` to disable them. `max_pages` can be `null`
to fetch all result pages.

The output JSON includes `crawled_at` as a UTC ISO-8601 timestamp, the applied filters,
page/listing counts, and the listings. Results are written to `output_file`; relative paths
are resolved from the project directory. Yad2 may present a CAPTCHA or bot check; the flow
stops rather than attempting to bypass it.
