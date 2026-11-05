# IRT web app: changes needed for the 2026-10-29 data delivery

Nov 5, 2026 · Abu Bakar Siddiqui Thakur

## Summary

The new data package (`shared_data_20261029.zip`) cannot be dropped in on its own: the filter configuration must change in the same release. If only the data is swapped, the four current "Outdoor WBGT" metrics and the Flood Severity Index show blank maps (their data folders are gone), and the new metrics never appear in the dropdowns.

The server code needs no change to read the new files. All metrics keep the `<value_col>__<scenario>__<period>__<statistic>` column pattern described in the Filter Configuration Guide. One server guard is still needed for metrics that have no yearly series (edit S1), and the colour-bar range script needs a fix to its minimum (edit M1).

Do the work in this order:

1. Make the edits in this document, file by file, in the order given (R, D, T, C, J, S, M).
2. Replace the data folder with the new package.
3. Re-run the metric range seeding script and restart the server.
4. Run the acceptance checks at the end of this document.

## How to use the edits

Every edit has an ID (R1, D2, ...), a file, and one of these actions:

- **Find / Replace with:** search the file for the Find text (copy it from the block), then paste the Replace block over it. The Find text matches exactly one place in the file unless the edit says otherwise.
- **Delete:** remove the text described, including the lines named as the first and last line.

The Find texts were copied from the source you shared (`resillence-dev-backup.tar.gz`). If your current file has changed since then and a Find text does not match, make the same change at the slug or key the edit names, and tell us which edit did not match.

Indentation in the blocks matches the files: two spaces for top-level keys, four for fields inside them. JavaScript keys in `metricRegistry.js` are quoted, as in the rest of that file.

A checklist of all edits is at the end.

## Data delivery

`shared_data_20261029.zip` holds one folder, `processed_optimised/`, with 60 metrics for all 36 States and UTs, at district and block level. Size 7.76 GB; sha256 `9e16dee36d7aa11704ff1436e814d7f0bab045e49ff56cd5e6f9bdda15572934`.

It contains `bundle_manifest.json` (artifact version 6), `geometry/` and `metrics/`. Each metric folder has `masters/`, `state_values/` and, for most metrics, `yearly_ensemble/` and `yearly_models/`. There is no `context/`, `logs/` or `parity_report.json` this time. Point `PARQUET_DATA_PATH` at `processed_optimised/metrics/`.

| Change vs the August package | Metrics (slugs) | What the web app must do |
| --- | --- | --- |
| New | `wbgt_outdoor_route_b_annual_mean`, `wbgt_outdoor_route_b_annual_max`, `wbgt_outdoor_route_b_days_ge_28`, `wbgt_outdoor_route_b_days_ge_30`, `wbgt_outdoor_route_b_days_ge_32` | Add (R2). These replace the old Outdoor WBGT metrics |
| New | `aridity_index_p_over_pet` | Add (R4), show under Drought Risk |
| New | `relative_sea_level_change_mm` | Add (R3) as a new Sea Level Rise domain |
| Values changed | `twb_annual_mean`, `twb_summer_mean`, `twb_annual_max`, `twb_days_ge_28`, `twb_days_ge_30`, `wbgt_shade_stull_annual_mean`, `wbgt_shade_stull_days_ge_28`, `wbgt_shade_stull_days_ge_30`, `wbgt_shade_stull_days_ge_32` | Same slugs; method improved. Replace the data and re-seed metric ranges |
| Removed | `swbgt_empirical_annual_mean`, `swbgt_empirical_days_ge_28`, `swbgt_empirical_days_ge_30`, `swbgt_empirical_days_ge_32` | Delete from config (R2; replaced by `wbgt_outdoor_route_b_*`) |
| Removed | `jrc_flood_depth_index_rp100` (Flood Severity Index) | Delete from config (R3) |
| Removed | All `composite_*` | Delete from config (R1, D1). No composite data is shipped |
| Removed | Groundwater (`gw_*`), water scarcity (`water_scarcity_*`), population, rural facilities, built-up area, agricultural land cover, `jrc_flood_depth_rp10`, `jrc_flood_depth_rp50`, `jrc_flood_depth_rp500` | None are shown in the live app today; keep them out of the dropdowns |

The consecutive-dry-days, `r99p_extreme_wet_precip`, `r95p_interannual_variability` and `spi3_count_months_lt_minus1` metrics are already in your registry and are included. The last three belong to the Sector-wise domains, which are in your source code but not yet live.

Lakshadweep has no aridity values (blank, not zero), and Wet Bulb Globe Temperature (WBGT) is blank for some coastal and island units. In both cases the rows exist with empty values, so the app should show "No data".

## File 1: `client/src/utils/filters/metricRegistry.js`

All edits are inside `METRIC_REGISTRY`. `value_col` must match exactly: it is the prefix of the parquet columns. The UI label is built as `name (units)`.

Ranking direction: higher is worse for all new metrics except `aridity_index_p_over_pet`, where lower is worse. If your ranking or legend assumes higher is worse, add an exception for aridity.

### R1. Delete the composite entries

**Delete** the whole commented-out composite block:

- first line: `  //Composite Score`
- last line: the `  // },` that closes `// "composite_water_risk": {`, which is the last `// },` before `  // Additional Pipeline Metrics (not in active domains)`

Keep the `// Additional Pipeline Metrics` line. If you have already removed the composite entries, skip this edit.

### R2. Replace the old Outdoor WBGT entries with the new ones

**Delete** the four `swbgt_empirical_*` entries:

- first line: `  "swbgt_empirical_annual_mean": {`
- last line: the `  },` that closes `"swbgt_empirical_days_ge_32"`, directly before `  "wsdi_warm_spell_days": {`

**Paste in their place:**

```javascript
  "wbgt_outdoor_route_b_annual_mean": {
    "name": "Outdoor WBGT (Annual Mean)",
    "value_col": "wbgt_outdoor_route_b_annual_mean_C",
    "units": "°C",
    "var": "tas",
    "compute": null,
    "params": {},
    "group": "temperature",
    "description": "Average outdoor Wet Bulb Globe Temperature (WBGT, °C) over the year. WBGT is the standard measure of heat stress on the human body. This outdoor version accounts for temperature, humidity, sunshine and wind, so it describes conditions for people working or moving in direct sun. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably."
  },
  "wbgt_outdoor_route_b_annual_max": {
    "name": "Outdoor WBGT (Annual Maximum)",
    "value_col": "wbgt_outdoor_route_b_annual_max_C",
    "units": "°C",
    "var": "tas",
    "compute": null,
    "params": {},
    "group": "temperature",
    "description": "The hottest outdoor Wet Bulb Globe Temperature (WBGT, °C) of the year. WBGT is the standard measure of heat stress on the human body; this outdoor version accounts for temperature, humidity, sunshine and wind. The value is the average, across the district or block, of each location's hottest day, so it can be lower than the single hottest spot. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably."
  },
  "wbgt_outdoor_route_b_days_ge_28": {
    "name": "Outdoor WBGT Days (≥ 28°C)",
    "value_col": "wbgt_outdoor_route_b_days_ge_28_days",
    "units": "days",
    "var": "tas",
    "compute": null,
    "params": {},
    "group": "temperature",
    "description": "Number of days per year when outdoor Wet Bulb Globe Temperature (WBGT) reaches 28°C or more. Outdoor WBGT accounts for temperature, humidity, sunshine and wind. Values can be fractional because they average the day counts across the whole district or block. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably."
  },
  "wbgt_outdoor_route_b_days_ge_30": {
    "name": "Outdoor WBGT Days (≥ 30°C)",
    "value_col": "wbgt_outdoor_route_b_days_ge_30_days",
    "units": "days",
    "var": "tas",
    "compute": null,
    "params": {},
    "group": "temperature",
    "description": "Number of days per year when outdoor Wet Bulb Globe Temperature (WBGT) reaches 30°C or more. Outdoor WBGT accounts for temperature, humidity, sunshine and wind. Values can be fractional because they average the day counts across the whole district or block. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably."
  },
  "wbgt_outdoor_route_b_days_ge_32": {
    "name": "Outdoor WBGT Days (≥ 32°C)",
    "value_col": "wbgt_outdoor_route_b_days_ge_32_days",
    "units": "days",
    "var": "tas",
    "compute": null,
    "params": {},
    "group": "temperature",
    "description": "Number of days per year when outdoor Wet Bulb Globe Temperature (WBGT) reaches 32°C or more. Outdoor WBGT accounts for temperature, humidity, sunshine and wind. Values can be fractional because they average the day counts across the whole district or block. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably."
  },
```

### R3. Replace the Flood Severity Index entry with Relative Sea-Level Change

**Find:**

```javascript
  "jrc_flood_depth_index_rp100": {
    "name": "Flood Severity Index (RP-100)",
    "value_col": "jrc_flood_depth_index_rp100",
    "units": "severity class (1-5)",
    "var": null,
    "compute": null,
    "params": {},
    "group": "water",
    "description": "Ordinal severity class derived from RP-100 JRC flood depth and RP-100 flood extent using a fixed 5x5 depth-by-extent scoring matrix. Depth uses flooded-cell p95 block depth and flooded-area-weighted district depth; extent uses the share of total polygon area covered by positive modeled depth. Class 1 is VeryLow and class 5 is Extreme. This is an externally sourced snapshot severity index, not a climate scenario projection."
  },
```

**Replace with:**

```javascript
  "relative_sea_level_change_mm": {
    "name": "Relative Sea-Level Change",
    "value_col": "relative_sea_level_change_mm",
    "units": "mm",
    "var": null,
    "compute": null,
    "params": {},
    "group": "water",
    "description": "Projected rise in sea level at the coast, in millimetres, compared with the 1995-2014 average, from the IPCC Sixth Assessment Report (median projection). The three periods show single years: Early century = 2030, Mid century = 2050, End century = 2070. Only coastal districts and blocks have values; inland areas are left blank. Mean and Median summarise values at points along the unit's coastline. This shows how much the sea rises, not how much land floods."
  },
```

### R4. Add the Aridity Index after Consecutive Dry Days

**Find:**

```javascript
    "description": "Maximum consecutive days with precipitation < 1mm. Climdex CDD index."
  },
```

**Replace with:**

```javascript
    "description": "Maximum consecutive days with precipitation < 1mm. Climdex CDD index."
  },
  "aridity_index_p_over_pet": {
    "name": "Aridity Index (P/PET)",
    "value_col": "aridity_index_p_over_pet",
    "units": "ratio",
    "var": "pr",
    "compute": null,
    "params": {},
    "group": "rain",
    "description": "Annual rainfall divided by the amount of water the atmosphere could evaporate in a year (potential evapotranspiration). Lower values mean drier conditions. Standard UN dryland classes: below 0.05 hyper-arid, 0.05-0.20 arid, 0.20-0.50 semi-arid, 0.50-0.65 dry sub-humid; above 0.65 humid. Because these are fixed thresholds, the index can be compared directly between places. Lower is worse."
  },
```

### R5 to R19: replace descriptions of existing entries

Each edit replaces one `"description"` line. Nothing else in the entry changes.

#### R5. `wbgt_shade_stull_annual_mean`

**Find:**

```javascript
    "description": "Annual mean Shaded WBGT (°C), computed from tas and hurs as 0.7 × Stull wet-bulb temperature + 0.3 × near-surface air temperature. It estimates humid heat stress in shaded or no-direct-sun conditions, but does not include direct solar radiation or radiant heat load.",
```

**Replace with:**

```javascript
    "description": "Average of each day's peak Wet Bulb Globe Temperature (WBGT, °C) in the shade, over the year. WBGT is the standard measure of heat stress on the human body. This shaded version accounts for temperature and humidity but not direct sunshine; for conditions in the sun, see the Outdoor WBGT metrics. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably.",
```

#### R6. `wbgt_shade_stull_days_ge_28`

**Find:**

```javascript
    "description": "Number of days per year with Shaded WBGT ≥ 28°C, computed from tas and hurs using Stull wet-bulb temperature and near-surface air temperature. It captures humid heat stress in shaded or no-direct-sun conditions, but does not include direct solar radiation or radiant heat load.",
```

**Replace with:**

```javascript
    "description": "Number of days per year when peak Wet Bulb Globe Temperature (WBGT) in the shade reaches 28°C or more. Shaded WBGT accounts for temperature and humidity but not direct sunshine; for conditions in the sun, see the Outdoor WBGT metrics. Values can be fractional because they average the day counts across the whole district or block. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably.",
```

#### R7. `wbgt_shade_stull_days_ge_30`

**Find:**

```javascript
    "description": "Number of days per year with Shaded WBGT ≥ 30°C, computed from tas and hurs using Stull wet-bulb temperature and near-surface air temperature. It captures humid heat stress in shaded or no-direct-sun conditions, but does not include direct solar radiation or radiant heat load.",
```

**Replace with:**

```javascript
    "description": "Number of days per year when peak Wet Bulb Globe Temperature (WBGT) in the shade reaches 30°C or more. Shaded WBGT accounts for temperature and humidity but not direct sunshine; for conditions in the sun, see the Outdoor WBGT metrics. Values can be fractional because they average the day counts across the whole district or block. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably.",
```

#### R8. `wbgt_shade_stull_days_ge_32`

**Find:**

```javascript
    "description": "Number of days per year with Shaded WBGT ≥ 32°C, computed from tas and hurs using Stull wet-bulb temperature and near-surface air temperature. It captures humid heat stress in shaded or no-direct-sun conditions, but does not include direct solar radiation or radiant heat load.",
```

**Replace with:**

```javascript
    "description": "Number of days per year when peak Wet Bulb Globe Temperature (WBGT) in the shade reaches 32°C or more. Shaded WBGT accounts for temperature and humidity but not direct sunshine; for conditions in the sun, see the Outdoor WBGT metrics. Values can be fractional because they average the day counts across the whole district or block. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably.",
```

#### R9. `twb_annual_mean`

**Find:**

```javascript
    "description": "Annual mean wet-bulb temperature (°C) derived from near-surface air temperature (tas) and relative humidity (hurs) using the Stull (2011) approximation.",
```

**Replace with:**

```javascript
    "description": "Annual mean wet-bulb temperature (°C), derived from air temperature and relative humidity (Stull 2011 method).",
```

#### R10. `twb_summer_mean`

**Find:**

```javascript
    "description": "Mean wet-bulb temperature (°C) during summer (March-May), derived from near-surface air temperature (tas) and relative humidity (hurs) using the Stull (2011) approximation.",
```

**Replace with:**

```javascript
    "description": "Mean wet-bulb temperature (°C) during summer (March-May), derived from air temperature and relative humidity (Stull 2011 method).",
```

#### R11. `twb_annual_max`

**Find:**

```javascript
    "description": "Annual maximum wet-bulb temperature (°C) derived from near-surface air temperature (tas) and relative humidity (hurs) using the Stull (2011) approximation.",
```

**Replace with:**

```javascript
    "description": "Highest wet-bulb temperature (°C) of the year, derived from air temperature and relative humidity (Stull 2011 method).",
```

#### R12. `twb_days_ge_28`

**Find:**

```javascript
    "description": "Number of days per year with wet-bulb temperature >= 28°C, derived from tas and hurs using the Stull (2011) approximation.",
```

**Replace with:**

```javascript
    "description": "Number of days per year with wet-bulb temperature of 28°C or more, derived from air temperature and relative humidity (Stull 2011 method).",
```

#### R13. `twb_days_ge_30`

**Find:**

```javascript
    "description": "Number of days per year with wet-bulb temperature ≥ 30°C, derived from tas and hurs using the Stull (2011) approximation.",
```

**Replace with:**

```javascript
    "description": "Number of days per year with wet-bulb temperature of 30°C or more, derived from air temperature and relative humidity (Stull 2011 method).",
```

#### R14. `tasmin_tropical_nights_gt25`

**Find:**

```javascript
    "description": "Number of nights when daily minimum temperature exceeds 25°C. This higher tropical-nights threshold is used for the Indian Heat Risk bundle context."
```

**Replace with:**

```javascript
    "description": "Number of nights per year when the minimum temperature stays above 25°C, so the body gets little relief from daytime heat."
```

#### R15. `tasmin_tropical_nights_gt28`

**Find:**

```javascript
    "description": "Number of nights when daily minimum temperature exceeds 28°C. This higher threshold is used for the Heat Stress bundle's night-time heat component."
```

**Replace with:**

```javascript
    "description": "Number of nights per year when the minimum temperature stays above 28°C: very warm nights that add to heat stress."
```

#### R16. `hwa_heatwave_amplitude`

**Find:**

```javascript
    "description": "Peak daily maximum temperature (°C) within the hottest heatwave spell (the spell with the highest mean exceedance above the baseline DOY 90p threshold), using tasmax and >= 5-day spells."
```

**Replace with:**

```javascript
    "description": "The highest daily maximum temperature (°C) reached during the year's most intense heatwave. A heatwave is a run of at least 5 days with maximum temperature above the 90th percentile for that time of year in the 1990-2010 baseline."
```

#### R17. `hwfi_events_tmean_90p`

**Find:**

```javascript
    "description": "Number of distinct heatwave spells per year, where spells are runs of >= 5 consecutive days with daily maximum temperature (tasmax) above a baseline-calibrated day-of-year 90th-percentile threshold (moving-window, multi-year baseline)."
```

**Replace with:**

```javascript
    "description": "Number of distinct heatwave spells per year, where spells are runs of >= 5 consecutive days with daily maximum temperature above a baseline-calibrated day-of-year 90th-percentile threshold (moving-window, multi-year baseline)."
```

#### R18. `jrc_flood_depth_rp100`

**Find:**

```javascript
    "description": "JRC flood-depth snapshot for the 100-year return period. Block values use flooded-cell p95 depth and district values use flooded-area-weighted means of child block flooded-cell p95 depth. This is an externally sourced inundation layer, not a climate scenario projection."
```

The `rp10`, `rp50` and `rp500` entries have similar text with a different return period; leave them unchanged.

**Replace with:**

```javascript
    "description": "Typical flood depth (metres) in the flooded part of each block during a 1-in-100-year river flood, from the European Commission Joint Research Centre (JRC) flood maps. District values combine their blocks, weighted by flooded area. This is a present-day flood map, not a climate projection."
```

#### R19. `jrc_flood_extent_rp100`

**Find:**

```javascript
    "description": "JRC RP-100 flood extent, defined as the share of total polygon area covered by positive modeled flood depth. Block and district values are both based on total polygon area, while raster-supported area is retained as QA."
```

**Replace with:**

```javascript
    "description": "Share of the district or block that would be under water in a 1-in-100-year river flood, from the European Commission Joint Research Centre (JRC) flood maps. This is a present-day flood map, not a climate projection."
```

## File 2: `client/src/utils/filters/domains.js`

Heat Risk, Extreme Rainfall | Flash Flood Risk and Cold Risk keep their metrics; only their composite slug is removed (D1).

### D1. Delete the composite slugs from `DOMAINS`

**Delete** every line in `DOMAINS` that is a composite slug. There are 15 in the source you shared:

```javascript
    "composite_heat_risk",
    "composite_heat_stress",
    "composite_cold_risk",
    "composite_flood_extreme_rainfall_risk",
    "composite_drought_risk",
    "composite_agricultural_risk",
    "composite_health_risk",
    "composite_industrial_risk",
    "composite_investment_financial_risk",
    "composite_infrastructure_risk",
    "composite_asset_risk_thermal_power",
    "composite_asset_risk_hydropower",
    "composite_life_livelihood_loss_risk",
    "composite_flood_jrc_depth",
    "composite_water_risk",
```

If your editor supports regular expressions, find `^\s*"composite_[a-z_]+",\r?\n` and replace with nothing. Do D1 before D2-D4: their Find texts assume the composite lines are gone.

### D2. Replace the Heat Stress list

**Find:**

```javascript
  "Heat Stress": [
    "twb_annual_mean",
    "twb_summer_mean",
    "twb_annual_max",
    "twb_days_ge_28",
    "twb_days_ge_30",
    "tasmin_tropical_nights_gt28",
    "tn90p_warm_nights_pct",
    "wsdi_warm_spell_days",
    "wbgt_shade_stull_annual_mean",
    "wbgt_shade_stull_days_ge_28",
    "wbgt_shade_stull_days_ge_30",
    "wbgt_shade_stull_days_ge_32",
    "swbgt_empirical_annual_mean",
    "swbgt_empirical_days_ge_28",
    "swbgt_empirical_days_ge_30",
    "swbgt_empirical_days_ge_32",
  ],
```

**Replace with:**

```javascript
  "Heat Stress": [
    "twb_annual_mean",
    "twb_summer_mean",
    "twb_annual_max",
    "twb_days_ge_28",
    "twb_days_ge_30",
    "tasmin_tropical_nights_gt28",
    "tn90p_warm_nights_pct",
    "wsdi_warm_spell_days",
    "wbgt_shade_stull_annual_mean",
    "wbgt_shade_stull_days_ge_28",
    "wbgt_shade_stull_days_ge_30",
    "wbgt_shade_stull_days_ge_32",
    "wbgt_outdoor_route_b_annual_mean",
    "wbgt_outdoor_route_b_annual_max",
    "wbgt_outdoor_route_b_days_ge_28",
    "wbgt_outdoor_route_b_days_ge_30",
    "wbgt_outdoor_route_b_days_ge_32",
  ],
```

### D3. Replace the Drought Risk list

**Find:**

```javascript
  "Drought Risk": [
    "spi3_count_events_lt_minus1",
```

**Replace with:**

```javascript
  "Drought Risk": [
    "pr_consecutive_dry_days_lt1mm",
    "aridity_index_p_over_pet",
    "spi3_count_events_lt_minus1",
```

The rest of the Drought Risk list stays as it is. The list should now have 8 slugs.

### D4. Replace the Riverine Flood list and add Sea Level Rise

**Find:**

```javascript
  "Riverine Flood": [
    "jrc_flood_depth_index_rp100",
    "jrc_flood_extent_rp100",
    "jrc_flood_depth_rp100",
  ],
```

**Replace with:**

```javascript
  "Riverine Flood": [
    "jrc_flood_extent_rp100",
    "jrc_flood_depth_rp100",
  ],
  "Sea Level Rise": [
    "relative_sea_level_change_mm",
  ],
```

### D5. `PILLAR_DOMAINS`: add Sea Level Rise to Climate Hazards

**Find** (four-space indent; this matches only inside `PILLAR_DOMAINS`):

```javascript
    "Cold Risk",
```

**Replace with:**

```javascript
    "Cold Risk",
    "Sea Level Rise",
```

### D6. `DOMAIN_ORDER`: add Sea Level Rise after Cold Risk

**Find** (two-space indent, both lines; this matches only inside `DOMAIN_ORDER`):

```javascript
  "Cold Risk",
  "Agricultural Risk",
```

**Replace with:**

```javascript
  "Cold Risk",
  "Sea Level Rise",
  "Agricultural Risk",
```

### D7. `DOMAIN_TO_PILLAR`: add Sea Level Rise

**Find:**

```javascript
  "Cold Risk": "Climate Hazards",
```

**Replace with:**

```javascript
  "Cold Risk": "Climate Hazards",
  "Sea Level Rise": "Climate Hazards",
```

### D8. `DASHBOARD_BUNDLES`: add a Sea Level Rise bundle

In `DASHBOARD_BUNDLES`, find the entry with `canonicalBundle: "Cold Risk",`. Directly after the `  },` that closes that entry, **paste:**

```javascript
  {
    groupKey: "thematic",
    groupLabel: "Thematic",
    canonicalBundle: "Sea Level Rise",
    selectorLabel: "Thematic - Sea Level Rise",
    supportedLevels: ["district", "block"],
    showInLanding: true,
    supportedScenarios: ["ssp245", "ssp585"],
  },
```

There is no `compositeSlug` line because composites are gone. If your other bundle entries still have a `compositeSlug` field, add `compositeSlug: null,` after `selectorLabel` so the entry has the same shape, and check that nothing reads `compositeSlug` without a null check.

### D9. `DOMAIN_DESCRIPTIONS`: replace the Riverine Flood text

**Find:**

```javascript
  "Riverine Flood":
    "JRC flood snapshot domain covering RP-100 Flood Extent and RP-100 Flood Depth. Flood extent uses total polygon area; depth uses flooded-cell p95 block depth and flooded-area-weighted district rollups. State availability depends on which state-scoped JRC masters have been built and published.",
```

**Replace with:**

```javascript
  "Riverine Flood":
    "River flooding during a 1-in-100-year flood: how much of each area floods and how deep, from the European Commission Joint Research Centre (JRC) flood maps. Present-day conditions, not a climate projection.",
```

### D10. `DOMAIN_DESCRIPTIONS`: replace Drought Risk, add Heat Stress and Sea Level Rise

**Find:**

```javascript
  "Drought Risk":
    "Metrics related to dry spells and drought conditions. Includes SPI and SPEI indices at multiple timescales.",
```

**Replace with:**

```javascript
  "Drought Risk":
    "Dry spells and drought: the longest run of days without meaningful rain, how often and how long rainfall falls well below normal (SPI), and how dry the climate is overall (aridity index).",
  "Heat Stress":
    "How heat and humidity together affect the human body: wet-bulb temperature, Wet Bulb Globe Temperature (WBGT) in the shade and outdoors, and very warm nights.",
  "Sea Level Rise":
    "Projected sea-level rise along India's coast under two emission scenarios, from the IPCC Sixth Assessment Report. Coastal districts and blocks only.",
```

## File 3: `client/src/utils/filters/tooltipData.js`

The domain texts here are the same as in D9 and D10. The current Heat Stress text mentions Wet Bulb Depression and the Drought Risk text mentions SPEI; neither is in the app. The Riverine Flood text says "Telangana-only", which no longer applies.

### T1. `DOMAIN_DESCRIPTIONS`: replace the Drought Risk text

**Find:**

```javascript
  "Drought Risk":
    "Metrics related to dry spells and drought conditions. " +
    "Includes SPI and SPEI indices at multiple timescales.",
```

**Replace with:**

```javascript
  "Drought Risk":
    "Dry spells and drought: the longest run of days without meaningful rain, " +
    "how often and how long rainfall falls well below normal (SPI), and how dry " +
    "the climate is overall (aridity index).",
```

### T2. `DOMAIN_DESCRIPTIONS`: replace the Heat Stress text

**Find:**

```javascript
  "Heat Stress":
    "Metrics combining temperature and humidity into a heat-stress signal. " +
    "Includes wet-bulb temperature and Wet Bulb Depression (WBD) indices.",
```

**Replace with:**

```javascript
  "Heat Stress":
    "How heat and humidity together affect the human body: wet-bulb temperature, " +
    "Wet Bulb Globe Temperature (WBGT) in the shade and outdoors, and very warm nights.",
```

### T3. `DOMAIN_DESCRIPTIONS`: replace Riverine Flood, add Sea Level Rise

**Find:**

```javascript
  "Riverine Flood":
    "Telangana-only JRC flood snapshot domain covering RP-100 Flood Extent " +
    "and RP-100 Flood Depth. Flood extent uses total polygon area; depth uses " +
    "flooded-cell p95 block depth and flooded-area-weighted district rollups.",
```

**Replace with:**

```javascript
  "Riverine Flood":
    "River flooding during a 1-in-100-year flood: how much of each area floods " +
    "and how deep, from the European Commission Joint Research Centre (JRC) " +
    "flood maps. Present-day conditions, not a climate projection.",
  "Sea Level Rise":
    "Projected sea-level rise along India's coast under two emission scenarios, " +
    "from the IPCC Sixth Assessment Report. Coastal districts and blocks only.",
```

### T4. `BASE_TOOLTIP_COPY.period`: add a Sea Level Rise bullet

**Find:**

```javascript
          "End century: 2061-2080",
```

**Replace with:**

```javascript
          "End century: 2061-2080",
          "Sea Level Rise uses single years: Early century = 2030, Mid-century = 2050, End century = 2070.",
```

## File 4: `client/src/utils/filters/constants.js`

These edits remove help text about composites, Water Risk and Population Exposure, none of which are in the app.

### C1. `TOOLTIP_COPY.bundleGroup.description`

**Find:**

```javascript
      "Selects which dashboard bundle catalog to browse: Thematic (hazard-oriented composites such as Heat Risk or Drought Risk) or Sector-wise (composites scoped to a sector such as Agriculture or Health).",
```

**Replace with:**

```javascript
      "Selects which group of risk domains to browse: Thematic (hazards such as Heat Risk or Drought Risk) or Sector-wise (hazards that matter for one sector, such as Agriculture or Health).",
```

### C2. `TOOLTIP_COPY.riskDomain`

**Find:**

```javascript
      "The risk domain (e.g. Heat Risk, Drought Risk, Population Exposure) groups related metrics that describe the same hazard or exposure theme.",
    howToUse: [
      "Choose a risk domain to see its available metrics, including its persisted composite score where one exists.",
```

**Replace with:**

```javascript
      "The risk domain (e.g. Heat Risk, Drought Risk, Sea Level Rise) groups related metrics that describe the same hazard.",
    howToUse: [
      "Choose a risk domain to see its available metrics.",
```

### C3. `TOOLTIP_COPY.metric`

**Find:**

```javascript
      "The specific indicator computed for the selected risk domain, such as an index, threshold count, or composite score.",
    howToUse: [
      "Choose a metric to control which layer is mapped and charted.",
      "Composite metrics summarize an entire domain into a single weighted score.",
```

**Replace with:**

```javascript
      "The specific indicator computed for the selected risk domain, such as an index or a threshold count.",
    howToUse: [
      "Choose a metric to control which layer is mapped and charted.",
```

### C4. `TOOLTIP_COPY.scenario`

**Find:**

```javascript
      "Some domains (Riverine Flood, Water Risk) are snapshot-only and do not use a projection scenario.",
```

**Replace with:**

```javascript
      "Riverine Flood is a present-day snapshot and does not use a projection scenario.",
```

### C5. `TOOLTIP_COPY.period`

**Find:**

```javascript
      "Not applicable for snapshot-only domains (Riverine Flood, Water Risk).",
```

**Replace with:**

```javascript
      "Not applicable for Riverine Flood, which is a present-day snapshot.",
```

## File 5: `client/src/features/dashboard/components/TrendOverTime.jsx`

Sea Level Rise has no year-by-year series. After edit S1 the server returns an empty series for it; this edit shows a message instead of an empty chart.

### J1. Show a message when there is no yearly series

**Find:**

```jsx
          {canFetch && !loading && !error && trendData && (
```

**Replace with:**

```jsx
          {canFetch && !loading && !error && trendData && (trendData.ensemble || []).length === 0 && (
            <p className="text-[12px] font-inter text-resilience-text-placeholder">
              Year-by-year values are not available for this metric.
            </p>
          )}

          {canFetch && !loading && !error && trendData && (trendData.ensemble || []).length > 0 && (
```

The same applies to `r95p_interannual_variability` (Asset Risk, Hydropower), which also has no yearly data, once the Sector-wise domains go live.

## File 6: `server/services/parquetService.js`

`getTrendDataUncached()` returns HTTP 500 for any metric without yearly files. It opens `yearly_ensemble/.../state=<State>.parquet` and `yearly_models/.../state=<State>.parquet` without checking that they exist, and DuckDB throws. This affects `relative_sea_level_change_mm` now and `r95p_interannual_variability` later. `fs` is already imported at the top of this file.

### S1. Return an empty series when the yearly files are missing

**Find:**

```javascript
    if (!ensemblePath.startsWith(base) || !modelsPath.startsWith(base)) {
      return { status: 400, body: { success: false, message: "Invalid path" } };
    }
```

**Replace with:**

```javascript
    if (!ensemblePath.startsWith(base) || !modelsPath.startsWith(base)) {
      return { status: 400, body: { success: false, message: "Invalid path" } };
    }

    // Some metrics publish no yearly series (e.g. relative_sea_level_change_mm,
    // r95p_interannual_variability). Return an empty series instead of letting
    // DuckDB throw on a missing file.
    if (!fs.existsSync(ensemblePath) || !fs.existsSync(modelsPath)) {
      return {
        status: 200,
        body: {
          success: true,
          ensemble: [],
          models: [],
          modelNames: [],
          periodMean: null,
          period,
        },
      };
    }
```

No other change to `parquetService.js` is needed. Specifically:

- `getMetricOptions` already keeps only the `mean` and `median` statistics. The WBGT files also carry an `n_models` column per slice; it is ignored, which is correct.
- `getStateMapData` already returns an empty result when `state_values/` is missing, but every shipped metric now has it.
- No composite data is shipped. If any composite endpoint or `isCompositeMetric` check is still in your code, nothing in the new registry reaches it.

## File 7: `server/scripts/seedMetricRanges.js`

The stored national colour-bar range has the wrong minimum for most climate metrics. The script mixes change-from-baseline values (future − 1990-2010) into the same MIN/MAX as the absolute values. It also subtracts the 1990-2010 column from itself, which adds a 0. As a result the colour bar starts at 0 or below even when no unit has a value that low:

| Metric | Colour bar minimum now | Lowest real value (new data) |
| --- | --- | --- |
| Hot Days % (TX90p) | 0 | 10.2 |
| Warm Spell Duration Index (WSDI) | 0 | 5.7 |
| Wet-Bulb Temperature (Annual Max) | 0 °C | 7.4 °C |
| Outdoor WBGT (Annual Maximum) | 0 °C | 16.4 °C |
| Aridity Index (P/PET) | −0.86 | 0.067 |

On the new data this affects 44 of the 60 metrics. The maximum is correct and does not change.

### M1. Compute the range from absolute values only

**Find:**

```javascript
  // Composites have one mean column per scenario/period and no baseline mode.
  const isComposite = metric.startsWith("composite_");
  for (const column of candidates) {
    const suffix = column.slice(valueCol.length + 2).split("__");
    if (isComposite) {
      if (suffix.length === 3) expressions.add(quoteIdentifier(column));
      continue;
    }
    if (suffix.length !== 3) continue;
    const [, , statistic] = suffix;
    if (!["mean", "median"].includes(statistic.toLowerCase())) continue;
    expressions.add(quoteIdentifier(column));

    // The legend's baseline-change mode uses this metric's historical
    // 1990-2010 column for the same statistic when it exists.
    const baselineName = `${valueCol}__historical__1990-2010__${statistic}`;
    const baselineColumn = columns.find(
      (available) => available.toLowerCase() === baselineName.toLowerCase(),
    );
    if (baselineColumn) {
      expressions.add(
        `(${quoteIdentifier(column)} - ${quoteIdentifier(baselineColumn)})`,
      );
    }
  }
  return [...expressions];
```

**Replace with:**

```javascript
  for (const column of candidates) {
    const suffix = column.slice(valueCol.length + 2).split("__");
    if (suffix.length !== 3) continue;
    const [, , statistic] = suffix;
    if (!["mean", "median"].includes(statistic.toLowerCase())) continue;
    // Absolute values only. Change-from-baseline values are not mixed in:
    // they pulled the minimum below any real value (e.g. 0 for TX90p).
    expressions.add(quoteIdentifier(column));
  }
  return [...expressions];
```

The composite branch is removed as well, because composites are deleted. The function keeps its `metric` parameter, so no caller changes.

**Release together with the Change-mode scale.** In National view, the "Change from 1990-2010 baseline" map reads this same stored range, and the map paints values outside the range as "no data". Today the wrong minimum happens to cover the change values. With M1 alone, 27 of 57 metrics would show more than half of their units as "no data" in National Change mode (for example Hottest Day, Annual Max Wet-Bulb and Consecutive Dry Days would be entirely grey). Deploy M1 in the same release as the symmetric change scale already requested in the Basecamp thread "Choosing 'Selection-based' with nothing selected greys out the whole map", and not before it.

## Sea Level Rise behaviour

Sea Level Rise differs from every current metric in four ways. Two are handled by existing code; two are handled by J1, S1 and the "No data" rule.

| Behaviour | Data | What to do |
| --- | --- | --- |
| Scenarios | `ssp245` and `ssp585` only; no `historical` | Nothing: the dropdown is built from the parquet columns |
| Map Mode "Change from 1990-2010 baseline" | No 1990-2010 column; values are already a change relative to 1995-2014 | Nothing: `supportsBaselineComparison()` in `ResilienceFilters.jsx` and `RefineFiltersSection.jsx` already turns the mode off when there is no `historical` scenario. Please confirm in testing |
| Trend over time chart | No `yearly_ensemble/` or `yearly_models/` folders | Edits J1 and S1 |
| Inland units | 23 inland States and all inland districts and blocks have empty values | Show these as "No data" on the map, tooltip and ranking table, never as 0 |

The national (State-level) map works for Sea Level Rise: `state_values/` is included. Inland States have empty values there too.

## Deployment steps

Deploy the code changes and the new data together; either one alone leaves blank or missing metrics.

1. Check the zip: `sha256sum shared_data_20261029.zip` must print `9e16dee36d7aa11704ff1436e814d7f0bab045e49ff56cd5e6f9bdda15572934`.
2. Replace the parquet data folder entirely; do not copy the new files over the old ones. Old folders such as `swbgt_empirical_*` or `composite_*` would otherwise stay on disk.
3. Set `PARQUET_DATA_PATH` to the new `processed_optimised/metrics/` folder.
4. Deploy the client changes (Files 1-5) and the server changes (Files 6-7). File 7 goes in the same release as the symmetric Change-mode scale (see File 7).
5. Re-run `node server/scripts/seedMetricRanges.js` after edit M1. This is required: the legend ranges stored in MongoDB have wrong minimums, are out of date for the wet-bulb and shaded WBGT metrics, whose values changed, and are missing for the 7 new metrics.
6. Restart the server. This clears the in-memory parquet cache, which otherwise serves old results for up to 1 hour.

## Edit checklist

| ID | File | Edit |
| --- | --- | --- |
| R1 | `metricRegistry.js` | Delete the commented-out composite block |
| R2 | `metricRegistry.js` | Replace 4 `swbgt_empirical_*` entries with 5 `wbgt_outdoor_route_b_*` entries |
| R3 | `metricRegistry.js` | Replace `jrc_flood_depth_index_rp100` with `relative_sea_level_change_mm` |
| R4 | `metricRegistry.js` | Add `aridity_index_p_over_pet` after `pr_consecutive_dry_days_lt1mm` |
| R5-R19 | `metricRegistry.js` | Replace 15 descriptions |
| D1 | `domains.js` | Delete 15 composite slugs from `DOMAINS` |
| D2 | `domains.js` | Replace the Heat Stress list |
| D3 | `domains.js` | Add 2 slugs to the top of the Drought Risk list |
| D4 | `domains.js` | Replace the Riverine Flood list, add the Sea Level Rise list |
| D5 | `domains.js` | `PILLAR_DOMAINS`: add Sea Level Rise |
| D6 | `domains.js` | `DOMAIN_ORDER`: add Sea Level Rise |
| D7 | `domains.js` | `DOMAIN_TO_PILLAR`: add Sea Level Rise |
| D8 | `domains.js` | `DASHBOARD_BUNDLES`: add the Sea Level Rise bundle |
| D9 | `domains.js` | `DOMAIN_DESCRIPTIONS`: Riverine Flood |
| D10 | `domains.js` | `DOMAIN_DESCRIPTIONS`: Drought Risk, Heat Stress, Sea Level Rise |
| T1-T3 | `tooltipData.js` | `DOMAIN_DESCRIPTIONS`: Drought Risk, Heat Stress, Riverine Flood, Sea Level Rise |
| T4 | `tooltipData.js` | Period bullet for Sea Level Rise |
| C1-C5 | `constants.js` | Help text without composites, Water Risk or Population Exposure |
| J1 | `TrendOverTime.jsx` | "Not available" message for metrics with no yearly series |
| S1 | `parquetService.js` | Empty series instead of HTTP 500 |
| M1 | `seedMetricRanges.js` | Colour-bar range from absolute values only (release with the Change-mode scale) |

After all edits, check by searching:

- `swbgt_empirical` and `jrc_flood_depth_index_rp100`: no matches in `client/src/utils/filters/` (ignore the `backup/` folder).
- `composite_`: no matches in `metricRegistry.js` or in the `DOMAINS` object of `domains.js`. Any `compositeSlug: "composite_..."` values still in `DASHBOARD_BUNDLES` are not reached by the new registry; remove them as part of your own composite clean-up if you have not already.

## Acceptance checks

Run these on dev after deployment and report any that fail.

- [ ] Risk Domain lists 7 domains: Heat Risk, Drought Risk, Extreme Rainfall | Flash Flood Risk, Riverine Flood, Heat Stress, Cold Risk, Sea Level Rise.
- [ ] No domain lists a composite metric.
- [ ] Heat Stress lists 17 metrics, including 5 Outdoor WBGT metrics with no "Route B" in their names; no old Outdoor WBGT entries remain.
- [ ] Drought Risk lists 8 metrics, with Consecutive Dry Days first and Aridity Index second.
- [ ] Riverine Flood lists 2 metrics; Flood Severity Index is gone.
- [ ] Every metric's map has values for a sample State (e.g. Maharashtra), at district and block level.
- [ ] The national (all-India) map shows State values for Aridity Index and Relative Sea-Level Change.
- [ ] Lakshadweep shows "No data" for Aridity Index, not 0.
- [ ] Relative Sea-Level Change: Scenario offers only Business as usual and Pessimistic; Map Mode offers only Absolute value; inland districts show "No data"; the trend chart shows "Year-by-year values are not available for this metric." with no error.
- [ ] Some coastal or island units show "No data" for the WBGT metrics, never 0.
- [ ] Legend ranges for wet-bulb and shaded WBGT match the new values (no clipped or empty legend).
- [ ] National colour bar minimums (Absolute value, Mean or Median): Hot Days % (TX90p) about 10.2, not 0; Wet-Bulb Temperature (Annual Max) about 7.4 °C, not 0; Annual Mean Temperature still below zero (about −3.3 °C, Ladakh). Maximums are unchanged, e.g. Hot Days (TX ≥ 30°C) about 364.9.
- [ ] National "Change from 1990-2010 baseline" map: no unit with data shows as "No data".
- [ ] No tooltip mentions composites, Water Risk, "Telangana-only", Route B, or variable codes such as tasmax or hurs.
- [ ] The browser console and server log show no 500 responses while switching through all metrics.
