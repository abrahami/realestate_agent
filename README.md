# realestate_agent
A project to create an agent that crawls real-estate ads, record them and updates the user about new ones created 

## Fetch Yad2 listings

Set the search filters in `yad2_config.json`, then run the Prefect flow from the project directory:

```powershell
python 03_fetch_yad2.py
```

The flow reads its search filters, page limit, browser mode, and output file from the JSON
config. In addition to location, room and price ranges, it supports:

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
