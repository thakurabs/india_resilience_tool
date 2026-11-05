# IRT web app: changes needed for the 2026-10-29 data delivery

Nov 5, 2026 · Abu Bakar Siddiqui Thakur

## Summary

The new data package (`shared_data_20261029.zip`) cannot be dropped in on its own: the filter configuration must change in the same release. If only the data is swapped, the four current "Outdoor WBGT" metrics and the Flood Severity Index show blank maps (their data folders are gone), and the new metrics never appear in the dropdowns.

The server code needs no change to read the new files. All metrics keep the `<value_col>__<scenario>__<period>__<statistic>` column pattern described in the Filter Configuration Guide. One server guard is still needed for metrics that have no yearly series (File 4).

Do the work in this order:

1. Edit the four files in this document (Files 1-4) and the Sea Level Rise behaviour.
2. Replace the data folder with the new package.
3. Re-run the metric range seeding script and restart the server.
4. Run the acceptance checks at the end of this document.

## Data delivery

`shared_data_20261029.zip` holds one folder, `processed_optimised/`, with 60 metrics for all 36 States and UTs, at district and block level. Size 7.76 GB; sha256 `9e16dee36d7aa11704ff1436e814d7f0bab045e49ff56cd5e6f9bdda15572934`.

It contains `bundle_manifest.json` (artifact version 6), `geometry/` and `metrics/`. Each metric folder has `masters/`, `state_values/` and, for most metrics, `yearly_ensemble/` and `yearly_models/`. There is no `context/`, `logs/` or `parity_report.json` this time. Point `PARQUET_DATA_PATH` at `processed_optimised/metrics/`.

| Change vs the August package | Metrics (slugs) | What the web app must do |
| --- | --- | --- |
| New | `wbgt_outdoor_route_b_annual_mean`, `wbgt_outdoor_route_b_annual_max`, `wbgt_outdoor_route_b_days_ge_28`, `wbgt_outdoor_route_b_days_ge_30`, `wbgt_outdoor_route_b_days_ge_32` | Add (File 1). These replace the old Outdoor WBGT metrics |
| New | `aridity_index_p_over_pet` | Add (File 1), show under Drought Risk |
| New | `relative_sea_level_change_mm` | Add (File 1) as a new Sea Level Rise domain |
| Values changed | `twb_annual_mean`, `twb_summer_mean`, `twb_annual_max`, `twb_days_ge_28`, `twb_days_ge_30`, `wbgt_shade_stull_annual_mean`, `wbgt_shade_stull_days_ge_28`, `wbgt_shade_stull_days_ge_30`, `wbgt_shade_stull_days_ge_32` | Same slugs; method improved. Replace the data and re-seed metric ranges |
| Removed | `swbgt_empirical_annual_mean`, `swbgt_empirical_days_ge_28`, `swbgt_empirical_days_ge_30`, `swbgt_empirical_days_ge_32` | Delete from config (replaced by `wbgt_outdoor_route_b_*`) |
| Removed | `jrc_flood_depth_index_rp100` (Flood Severity Index) | Delete from config |
| Removed | All `composite_*`, groundwater (`gw_*`), water scarcity (`water_scarcity_*`), population, rural facilities, built-up area, agricultural land cover, `jrc_flood_depth_rp10`, `jrc_flood_depth_rp50`, `jrc_flood_depth_rp500` | None are shown in the live app today; keep them out of the dropdowns |

The consecutive-dry-days, `r99p_extreme_wet_precip`, `r95p_interannual_variability` and `spi3_count_months_lt_minus1` metrics are already in your registry and are included. The last three belong to the Sector-wise domains, which are in your source code but not yet live.

Lakshadweep has no aridity values (blank, not zero), and Wet Bulb Globe Temperature (WBGT) is blank for some coastal and island units. In both cases the rows exist with empty values, so the app should show "No data".

## File 1: `client/src/utils/filters/metricRegistry.js`

Add 7 entries, replace 15 descriptions and delete 5 entries, all inside `METRIC_REGISTRY`. `value_col` must match exactly: it is the prefix of the parquet columns. The UI label is built as `name (units)`.

### 1a. Add these 7 entries

```javascript
  "wbgt_outdoor_route_b_annual_mean": {
    name: "Outdoor WBGT (Annual Mean)",
    value_col: "wbgt_outdoor_route_b_annual_mean_C",
    units: "°C",
    var: "tas",
    group: "temperature",
    description: "Average outdoor Wet Bulb Globe Temperature (WBGT, °C) over the year. WBGT is the standard measure of heat stress on the human body. This outdoor version accounts for temperature, humidity, sunshine and wind, so it describes conditions for people working or moving in direct sun. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably.",
  },
  "wbgt_outdoor_route_b_annual_max": {
    name: "Outdoor WBGT (Annual Maximum)",
    value_col: "wbgt_outdoor_route_b_annual_max_C",
    units: "°C",
    var: "tas",
    group: "temperature",
    description: "The hottest outdoor Wet Bulb Globe Temperature (WBGT, °C) of the year. WBGT is the standard measure of heat stress on the human body; this outdoor version accounts for temperature, humidity, sunshine and wind. The value is the average, across the district or block, of each location's hottest day, so it can be lower than the single hottest spot. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably.",
  },
  "wbgt_outdoor_route_b_days_ge_28": {
    name: "Outdoor WBGT Days (≥ 28°C)",
    value_col: "wbgt_outdoor_route_b_days_ge_28_days",
    units: "days",
    var: "tas",
    group: "temperature",
    description: "Number of days per year when outdoor Wet Bulb Globe Temperature (WBGT) reaches 28°C or more. Outdoor WBGT accounts for temperature, humidity, sunshine and wind. Values can be fractional because they average the day counts across the whole district or block. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably.",
  },
  "wbgt_outdoor_route_b_days_ge_30": {
    name: "Outdoor WBGT Days (≥ 30°C)",
    value_col: "wbgt_outdoor_route_b_days_ge_30_days",
    units: "days",
    var: "tas",
    group: "temperature",
    description: "Number of days per year when outdoor Wet Bulb Globe Temperature (WBGT) reaches 30°C or more. Outdoor WBGT accounts for temperature, humidity, sunshine and wind. Values can be fractional because they average the day counts across the whole district or block. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably.",
  },
  "wbgt_outdoor_route_b_days_ge_32": {
    name: "Outdoor WBGT Days (≥ 32°C)",
    value_col: "wbgt_outdoor_route_b_days_ge_32_days",
    units: "days",
    var: "tas",
    group: "temperature",
    description: "Number of days per year when outdoor Wet Bulb Globe Temperature (WBGT) reaches 32°C or more. Outdoor WBGT accounts for temperature, humidity, sunshine and wind. Values can be fractional because they average the day counts across the whole district or block. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably.",
  },
  "aridity_index_p_over_pet": {
    name: "Aridity Index (P/PET)",
    value_col: "aridity_index_p_over_pet",
    units: "ratio",
    var: "pr",
    group: "rain",
    description: "Annual rainfall divided by the amount of water the atmosphere could evaporate in a year (potential evapotranspiration). Lower values mean drier conditions. Standard UN dryland classes: below 0.05 hyper-arid, 0.05-0.20 arid, 0.20-0.50 semi-arid, 0.50-0.65 dry sub-humid; above 0.65 humid. Because these are fixed thresholds, the index can be compared directly between places. Lower is worse.",
  },
  "relative_sea_level_change_mm": {
    name: "Relative Sea-Level Change",
    value_col: "relative_sea_level_change_mm",
    units: "mm",
    group: "water",
    description: "Projected rise in sea level at the coast, in millimetres, compared with the 1995-2014 average, from the IPCC Sixth Assessment Report (median projection). The three periods show single years: Early century = 2030, Mid century = 2050, End century = 2070. Only coastal districts and blocks have values; inland areas are left blank. Mean and Median summarise values at points along the unit's coastline. This shows how much the sea rises, not how much land floods.",
  },
```

Ranking direction: higher is worse for all of these except `aridity_index_p_over_pet`, where lower is worse. If your ranking or legend assumes higher is worse, add an exception for aridity.

### 1b. Replace the `description` of these existing entries

| Slug | New description |
| --- | --- |
| `wbgt_shade_stull_annual_mean` | Average of each day's peak Wet Bulb Globe Temperature (WBGT, °C) in the shade, over the year. WBGT is the standard measure of heat stress on the human body. This shaded version accounts for temperature and humidity but not direct sunshine; for conditions in the sun, see the Outdoor WBGT metrics. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably. |
| `wbgt_shade_stull_days_ge_28` | Number of days per year when peak Wet Bulb Globe Temperature (WBGT) in the shade reaches 28°C or more. Shaded WBGT accounts for temperature and humidity but not direct sunshine; for conditions in the sun, see the Outdoor WBGT metrics. Values can be fractional because they average the day counts across the whole district or block. Some coastal and island areas have no value, because the observed data used to calibrate this metric does not cover them reliably. |
| `wbgt_shade_stull_days_ge_30` | Same text as `wbgt_shade_stull_days_ge_28`, with 30°C in place of 28°C. |
| `wbgt_shade_stull_days_ge_32` | Same text as `wbgt_shade_stull_days_ge_28`, with 32°C in place of 28°C. |
| `twb_annual_mean` | Annual mean wet-bulb temperature (°C), derived from air temperature and relative humidity (Stull 2011 method). |
| `twb_summer_mean` | Mean wet-bulb temperature (°C) during summer (March-May), derived from air temperature and relative humidity (Stull 2011 method). |
| `twb_annual_max` | Highest wet-bulb temperature (°C) of the year, derived from air temperature and relative humidity (Stull 2011 method). |
| `twb_days_ge_28` | Number of days per year with wet-bulb temperature of 28°C or more, derived from air temperature and relative humidity (Stull 2011 method). |
| `twb_days_ge_30` | Number of days per year with wet-bulb temperature of 30°C or more, derived from air temperature and relative humidity (Stull 2011 method). |
| `tasmin_tropical_nights_gt25` | Number of nights per year when the minimum temperature stays above 25°C, so the body gets little relief from daytime heat. |
| `tasmin_tropical_nights_gt28` | Number of nights per year when the minimum temperature stays above 28°C: very warm nights that add to heat stress. |
| `hwa_heatwave_amplitude` | The highest daily maximum temperature (°C) reached during the year's most intense heatwave. A heatwave is a run of at least 5 days with maximum temperature above the 90th percentile for that time of year in the 1990-2010 baseline. |
| `hwfi_events_tmean_90p` | Keep the current text, but replace the word "tasmax" with "daily maximum temperature". |
| `jrc_flood_depth_rp100` | Typical flood depth (metres) in the flooded part of each block during a 1-in-100-year river flood, from the European Commission Joint Research Centre (JRC) flood maps. District values combine their blocks, weighted by flooded area. This is a present-day flood map, not a climate projection. |
| `jrc_flood_extent_rp100` | Share of the district or block that would be under water in a 1-in-100-year river flood, from the European Commission Joint Research Centre (JRC) flood maps. This is a present-day flood map, not a climate projection. |

### 1c. Delete these 5 entries

`swbgt_empirical_annual_mean`, `swbgt_empirical_days_ge_28`, `swbgt_empirical_days_ge_30`, `swbgt_empirical_days_ge_32`, `jrc_flood_depth_index_rp100`.

Leave the `composite_*` entries commented out as they are now.

## File 2: `client/src/utils/filters/domains.js`

Change three domain lists and add a Sea Level Rise domain in all six places the Filter Configuration Guide lists. Heat Risk, Extreme Rainfall | Flash Flood Risk and Cold Risk do not change.

### 2a. `DOMAINS`: replace these three lists and add the fourth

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
  "Drought Risk": [
    "pr_consecutive_dry_days_lt1mm",
    "aridity_index_p_over_pet",
    "spi3_count_events_lt_minus1",
    "spi6_count_events_lt_minus1",
    "spi12_count_events_lt_minus1",
    "spi3_max_spell_lt_minus1",
    "spi6_max_spell_lt_minus1",
    "spi12_max_spell_lt_minus1",
  ],
  "Riverine Flood": [
    "jrc_flood_extent_rp100",
    "jrc_flood_depth_rp100",
  ],
  "Sea Level Rise": [
    "relative_sea_level_change_mm",
  ],
```

The composite slugs that currently start the Heat Stress, Drought Risk and Riverine Flood lists are dropped: their registry entries are commented out and no composite data is shipped. The consecutive-dry-days metric (`pr_consecutive_dry_days_lt1mm`) is already in your registry and now leads Drought Risk.

### 2b. Register the Sea Level Rise domain

1. `PILLAR_DOMAINS["Climate Hazards"]`: add `"Sea Level Rise"`.
2. `DOMAIN_ORDER`: add `"Sea Level Rise"` directly after `"Cold Risk"`.
3. `DOMAIN_TO_PILLAR`: add `"Sea Level Rise": "Climate Hazards"`.
4. `DASHBOARD_BUNDLES`: add the entry below, so it sits with the other Thematic domains.

```javascript
  {
    groupKey: "thematic",
    groupLabel: "Thematic",
    canonicalBundle: "Sea Level Rise",
    selectorLabel: "Thematic - Sea Level Rise",
    compositeSlug: null,
    supportedLevels: ["district", "block"],
    showInLanding: true,
    supportedScenarios: ["ssp245", "ssp585"],
  },
```

There is no composite for this domain, so `compositeSlug` is `null`; check that nothing dereferences it without a null check.

### 2c. `DOMAIN_DESCRIPTIONS`: replace or add

| Domain | Description |
| --- | --- |
| Heat Stress | How heat and humidity together affect the human body: wet-bulb temperature, Wet Bulb Globe Temperature (WBGT) in the shade and outdoors, and very warm nights. |
| Drought Risk | Dry spells and drought: the longest run of days without meaningful rain, how often and how long rainfall falls well below normal (SPI), and how dry the climate is overall (aridity index). |
| Riverine Flood | River flooding during a 1-in-100-year flood: how much of each area floods and how deep, from the European Commission Joint Research Centre (JRC) flood maps. Present-day conditions, not a climate projection. |
| Sea Level Rise | Projected sea-level rise along India's coast under two emission scenarios, from the IPCC Sixth Assessment Report. Coastal districts and blocks only. |

## File 3: tooltip text in `tooltipData.js` and `constants.js`

Both files are in `client/src/utils/filters/`. Several tooltips still describe composites, Water Risk and a "Telangana-only" Riverine Flood, none of which apply any more.

### 3a. `tooltipData.js`, `DOMAIN_DESCRIPTIONS`

Use the same four texts as in section 2c for Heat Stress, Drought Risk, Riverine Flood and Sea Level Rise (add the Sea Level Rise key). The current Heat Stress text mentions Wet Bulb Depression, which is not in the app, and the current Drought Risk text mentions SPEI, which is not in the app either.

### 3b. `tooltipData.js`, `BASE_TOOLTIP_COPY.period`

Add one bullet after the four period bullets:

```javascript
          "Sea Level Rise uses single years: Early century = 2030, Mid-century = 2050, End century = 2070.",
```

### 3c. `constants.js`, filter help text

| Where | Change |
| --- | --- |
| `metric` help, bullet "Composite metrics summarize an entire domain into a single weighted score." | Delete: no composite metrics are offered. |
| `scenario` help, "Some domains (Riverine Flood, Water Risk) are snapshot-only and do not use a projection scenario." | Change to: "Riverine Flood is a present-day snapshot and does not use a projection scenario." |
| `period` help, "Not applicable for snapshot-only domains (Riverine Flood, Water Risk)." | Change to: "Not applicable for Riverine Flood, which is a present-day snapshot." |

## Sea Level Rise behaviour

Sea Level Rise differs from every current metric in four ways. Two are handled by existing code; two need a change.

| Behaviour | Data | What to do |
| --- | --- | --- |
| Scenarios | `ssp245` and `ssp585` only; no `historical` | Nothing: the dropdown is built from the parquet columns |
| Map Mode "Change from 1990-2010 baseline" | No 1990-2010 column; values are already a change relative to 1995-2014 | Nothing: `supportsBaselineComparison()` in `ResilienceFilters.jsx` and `RefineFiltersSection.jsx` already turns the mode off when there is no `historical` scenario. Please confirm in testing |
| Trend over time chart | No `yearly_ensemble/` or `yearly_models/` folders | Change: `TrendOverTime.jsx` should not show an error. When `/trend` returns no rows (after the File 4 fix), show "Year-by-year values are not available for this metric" |
| Inland units | 23 inland States and all inland districts and blocks have empty values | Change if needed: show these as "No data" on the map, tooltip and ranking table, never as 0 |

The same trend-chart rule applies to `r95p_interannual_variability` (Asset Risk, Hydropower), which also has no yearly data, once the Sector-wise domains go live.

The national (State-level) map works for Sea Level Rise: `state_values/` is included. Inland States have empty values there too.

## File 4: `server/services/parquetService.js`

`getTrendDataUncached()` returns HTTP 500 for any metric without yearly files. It opens `yearly_ensemble/.../state=<State>.parquet` and `yearly_models/.../state=<State>.parquet` without checking that they exist, and DuckDB throws. This affects `relative_sea_level_change_mm` now and `r95p_interannual_variability` later.

Add this check directly after the existing `if (!ensemblePath.startsWith(base) || !modelsPath.startsWith(base))` block and before `const conn = await getConnection();`. `fs` is already imported in this file.

```javascript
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

No other server change is needed. Specifically:

- `getMetricOptions` already keeps only the `mean` and `median` statistics. The WBGT files also carry an `n_models` column per slice; it is ignored, which is correct.
- `getStateMapData` already returns an empty result when `state_values/` is missing, but every shipped metric now has it.
- Composite endpoints are only called for metrics whose registry `group` is `composite`, and those entries stay commented out.

## Deployment steps

Deploy the code changes and the new data together; either one alone leaves blank or missing metrics.

1. Check the zip: `sha256sum shared_data_20261029.zip` must print `9e16dee36d7aa11704ff1436e814d7f0bab045e49ff56cd5e6f9bdda15572934`.
2. Replace the parquet data folder entirely; do not copy the new files over the old ones. Old folders such as `swbgt_empirical_*` or `composite_*` would otherwise stay on disk.
3. Set `PARQUET_DATA_PATH` to the new `processed_optimised/metrics/` folder.
4. Deploy the client changes (Files 1-3, and the trend-chart message) and the server change (File 4).
5. Re-run `node server/scripts/seedMetricRanges.js`. This is required: the legend ranges stored in MongoDB are wrong for the wet-bulb and shaded WBGT metrics, whose values changed, and missing for the 7 new metrics.
6. Restart the server. This clears the in-memory parquet cache, which otherwise serves old results for up to 1 hour.

## Acceptance checks

Run these on dev after deployment and report any that fail.

- [ ] Risk Domain lists 7 domains: Heat Risk, Drought Risk, Extreme Rainfall | Flash Flood Risk, Riverine Flood, Heat Stress, Cold Risk, Sea Level Rise.
- [ ] Heat Stress lists 17 metrics, including 5 Outdoor WBGT metrics with no "Route B" in their names; no old Outdoor WBGT entries remain.
- [ ] Drought Risk lists 8 metrics, with Consecutive Dry Days first and Aridity Index second.
- [ ] Riverine Flood lists 2 metrics; Flood Severity Index is gone.
- [ ] Every metric's map has values for a sample State (e.g. Maharashtra), at district and block level.
- [ ] The national (all-India) map shows State values for Aridity Index and Relative Sea-Level Change.
- [ ] Lakshadweep shows "No data" for Aridity Index, not 0.
- [ ] Relative Sea-Level Change: Scenario offers only Business as usual and Pessimistic; Map Mode offers only Absolute value; inland districts show "No data"; the trend chart shows the not-available message with no error.
- [ ] Some coastal or island units show "No data" for the WBGT metrics, never 0.
- [ ] Legend ranges for wet-bulb and shaded WBGT match the new values (no clipped or empty legend).
- [ ] No tooltip mentions composites, Water Risk, "Telangana-only", Route B, or variable codes such as tasmax or hurs.
- [ ] The browser console and server log show no 500 responses while switching through all metrics.
