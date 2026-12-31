# "Read More" links: changes needed

**Site:** dev.resilience.org.in, checked 29 December 2026 in Chromium, not logged in
**Attached:** `read_more_link_map.json` (every link below, ready to load)

The help pop-ups in "Select Resilience Filters" each have a "Read More" link to the technical documentation.
Please make the four changes below.

## 1. Send the links to the Resources page

Links now open a separate copy: `/dashboard/data/Technical_documentation_IRT.html`.
Please use the page in the Resources tab instead: `/technical-documentation/`.
The text of the two is the same today, but keeping two copies means they can drift apart. Once nothing links to the
separate copy, please redirect its address to the Resources page.

## 2. Choose the section from the metric, not only the risk domain

Today the link depends only on the risk domain. Aridity Index and SPI, for example, open the same place, and all
eight sector-wise domains open the top of section 5.

### Risk Domain pop-up

| Risk domain | Section | Link ending |
|---|---|---|
| Heat Risk | 5.1 | `#51-temperature-and-heat-metrics` |
| Cold Risk | 5.1 | `#51-temperature-and-heat-metrics` |
| Extreme Rainfall / Flash Flood Risk | 5.2 | `#52-precipitation-and-extreme-rainfall-metrics` |
| Drought Risk | 5.3 | `#53-drought-indicators` |
| Heat Stress | 5.4 | `#54-wet-bulb-temperature-and-wet-bulb-globe-temperature` |
| Riverine Flood | 5.5 | `#55-riverine-flood-metrics-jrc` |
| Sea Level Rise | 5.6 | `#56-projected-relative-sea-level-change` |
| All eight sector-wise domains | 5 | `#5-individual-metric-definitions` |

### Metric pop-up

A metric uses the same link in every risk domain, including the sector-wise ones. The full list of 60 metrics is at the
end of this note. If no metric is selected, use the Risk Domain link.

Two cases that are easy to miss:

- Three Heat Stress metrics go to **5.1**, not 5.4: Tropical Nights (TN > 28°C), Warm Nights (TN90p) and Warm Spell
  Duration Index.
- Three metrics that appear only in sector-wise domains go to **A.6**, the only place they are defined: R99p, SPI3 count
  of months, and R95p interannual variability.

### Other pop-ups

| Pop-up | Default | Riverine Flood | Sea Level Rise |
|---|---|---|---|
| Scenario | `#21-cmip6-model-ensemble-and-scenarios` | `#24-jrc-global-flood-data` | `#25-ipcc-ar6-regional-sea-level-projections` |
| Period | `#22-temporal-coverage-and-analysis-periods` | `#24-jrc-global-flood-data` | `#25-ipcc-ar6-regional-sea-level-projections` |
| Statistic | `#43-period-aggregation-and-ensemble-handling` | same | same |
| Map Mode (no link today) | `#22-temporal-coverage-and-analysis-periods` | same | same |

## 3. Fix section links on the documentation page

### 3a. A section link does nothing if the documentation is already open

**Steps**
1. Open `https://dev.resilience.org.in/dashboard/data/Technical_documentation_IRT.html`.
2. In the same tab, change the address to
   `https://dev.resilience.org.in/dashboard/data/Technical_documentation_IRT.html#53-drought-indicators` and press Enter.

**Expected:** section 5.3 opens.
**Actual:** the page stays on section 1. Reloading the page then opens 5.3.

The Resources page does the same. The same link works in a new tab.

**Cause:** the page shows one chapter at a time and reads the section from the address only when it first loads.

**Fix:** add this inside the existing `DOMContentLoaded` script, after the block that reads `location.hash`:

```js
window.addEventListener("hashchange", () => {
  const target = document.getElementById(location.hash.slice(1));
  if (!target || !document.querySelector(".content").contains(target)) return;
  const link = document.createElement("a");
  link.href = "#" + target.id;
  document.body.append(link);
  link.click();
  link.remove();
});
```

We tried this in the browser on both pages. Moving between four sections in different chapters worked, and so did one
step back with the Back button.

### 3b. The first line of the section is covered

When a section link is opened in a new tab, the title bar fixed at the top covers the first one to two lines of text.
This happened on all 10 sections we measured on the Resources page (17 to 42 pixels covered, at 1440 × 900).
Please stop the scroll lower, so the heading and first line sit below the title bar.

## 4. Correct the dates in the Period pop-up

| Period | Pop-up says | Should say |
|---|---|---|
| Early century | 2021-2040 | 2020-2040 |
| Mid-century | 2041-2060 | 2040-2060 |
| Late century | 2061-2080 | 2060-2080 |

The Map Mode pop-up's example also says 2041-2060; it should say 2040-2060.

## How to check the result

1. For each of the 15 risk domains, open the Risk Domain "Read More" and confirm the section in the table above.
2. For each metric in the list below, open the Metric "Read More" and confirm the section.
3. Confirm every link starts with `/technical-documentation/`.
4. Repeat the steps in 3a on the Resources page and confirm that 5.3 opens without a reload.
5. Confirm the heading and first line of text are visible each time.

## Full metric list

All links start with `/technical-documentation/`.

| Metric | Metric ID | Section | Link ending |
|---|---|---|---|
| Annual Mean Temperature (TM Mean) | `tas_annual_mean` | 5.1 | `#51-temperature-and-heat-metrics` |
| Annual Maximum Temperature (TXx) | `txx_annual_max` | 5.1 | `#51-temperature-and-heat-metrics` |
| Hot Days (TX ≥ 30°C) | `txge30_hot_days` | 5.1 | `#51-temperature-and-heat-metrics` |
| Extreme Heat Days (TX ≥ 35°C) | `txge35_extreme_heat_days` | 5.1 | `#51-temperature-and-heat-metrics` |
| Tropical Nights (TR, TN > 25°C) | `tasmin_tropical_nights_gt25` | 5.1 | `#51-temperature-and-heat-metrics` |
| Hot Days (TX90p) | `tx90p_hot_days_pct` | 5.1 | `#51-temperature-and-heat-metrics` |
| Warm Nights (TN90p) | `tn90p_warm_nights_pct` | 5.1 | `#51-temperature-and-heat-metrics` |
| Warm Spell Duration Index (WSDI) | `wsdi_warm_spell_days` | 5.1 | `#51-temperature-and-heat-metrics` |
| Heat Wave Frequency Index (HWFI, #Days) | `hwfi_tmean_90p` | 5.1 | `#51-temperature-and-heat-metrics` |
| Heat Wave Frequency (tasmax 90p, #Events) | `hwfi_events_tmean_90p` | 5.1 | `#51-temperature-and-heat-metrics` |
| Heatwave Amplitude (peak day) | `hwa_heatwave_amplitude` | 5.1 | `#51-temperature-and-heat-metrics` |
| Warmest Night | `tnx_annual_max` | 5.1 | `#51-temperature-and-heat-metrics` |
| Summer Max Temperature (MAM Mean) | `tasmax_summer_mean` | 5.1 | `#51-temperature-and-heat-metrics` |
| Summer Mean Temperature (TM; MAM Mean) | `tas_summer_mean` | 5.1 | `#51-temperature-and-heat-metrics` |
| Winter Mean Temperature (TM; DJF Mean) | `tas_winter_mean` | 5.1 | `#51-temperature-and-heat-metrics` |
| Winter Min Temperature (DJF Mean) | `tasmin_winter_mean` | 5.1 | `#51-temperature-and-heat-metrics` |
| Annual Minimum of Daily Minimum Temperature (TNn) | `tnn_annual_min` | 5.1 | `#51-temperature-and-heat-metrics` |
| Winter Minimum Tmin (DJF Min TN) | `tasmin_winter_min` | 5.1 | `#51-temperature-and-heat-metrics` |
| Cold Nights (TN <= 10°C) | `tnle10_cold_nights` | 5.1 | `#51-temperature-and-heat-metrics` |
| Severe Cold Nights (TN <= 5°C) | `tnle5_severe_cold_nights` | 5.1 | `#51-temperature-and-heat-metrics` |
| Cold Days (TX <= 15°C) | `txle15_cold_days` | 5.1 | `#51-temperature-and-heat-metrics` |
| Cool Days (TX10p) | `tx10p_cool_days_pct` | 5.1 | `#51-temperature-and-heat-metrics` |
| Cool Nights (TN10p) | `tn10p_cool_nights_pct` | 5.1 | `#51-temperature-and-heat-metrics` |
| Cold Spell Duration Index (CSDI) | `csdi_cold_spell_days` | 5.1 | `#51-temperature-and-heat-metrics` |
| Consecutive Cold Nights (TN <= 10°C) | `tnle10_consecutive_cold_nights` | 5.1 | `#51-temperature-and-heat-metrics` |
| Maximum 1-day Precipitation (Rx1day) | `pr_max_1day_precip` | 5.2 | `#52-precipitation-and-extreme-rainfall-metrics` |
| Maximum 5-day Precipitation (Rx5day) | `pr_max_5day_precip` | 5.2 | `#52-precipitation-and-extreme-rainfall-metrics` |
| Very Heavy Precipitation Days (R20mm) | `r20mm_very_heavy_precip_days` | 5.2 | `#52-precipitation-and-extreme-rainfall-metrics` |
| Very Wet Day Precipitation (R95p) | `r95p_very_wet_precip` | 5.2 | `#52-precipitation-and-extreme-rainfall-metrics` |
| Very Wet Day Contribution (R95pTOT) | `r95ptot_contribution_pct` | 5.2 | `#52-precipitation-and-extreme-rainfall-metrics` |
| Consecutive Wet Days (CWD) | `cwd_consecutive_wet_days` | 5.2 | `#52-precipitation-and-extreme-rainfall-metrics` |
| Consecutive Dry Days (CDD) | `pr_consecutive_dry_days_lt1mm` | 5.3.1 | `#531-consecutive-dry-days-cdd` |
| Aridity Index (P/PET) | `aridity_index_p_over_pet` | 5.3.2 | `#532-aridity-index-and-reference-evapotranspiration` |
| SPI3: Count of drought events with SPI < -1 | `spi3_count_events_lt_minus1` | 5.3.3 | `#533-standardised-precipitation-index-spi` |
| SPI6: Count of drought events with SPI < -1 | `spi6_count_events_lt_minus1` | 5.3.3 | `#533-standardised-precipitation-index-spi` |
| SPI12: Count of drought events with SPI < -1 | `spi12_count_events_lt_minus1` | 5.3.3 | `#533-standardised-precipitation-index-spi` |
| SPI3: Maximum drought spell length with SPI < -1 | `spi3_max_spell_lt_minus1` | 5.3.3 | `#533-standardised-precipitation-index-spi` |
| SPI6: Maximum drought spell length with SPI < -1 | `spi6_max_spell_lt_minus1` | 5.3.3 | `#533-standardised-precipitation-index-spi` |
| SPI12: Maximum drought spell length with SPI < -1 | `spi12_max_spell_lt_minus1` | 5.3.3 | `#533-standardised-precipitation-index-spi` |
| Wet-Bulb Temperature (Annual Mean) | `twb_annual_mean` | 5.4.1 | `#541-wet-bulb-temperature` |
| Wet-Bulb Temperature (Summer Mean; MAM Mean) | `twb_summer_mean` | 5.4.1 | `#541-wet-bulb-temperature` |
| Wet-Bulb Temperature (Annual Max) | `twb_annual_max` | 5.4.1 | `#541-wet-bulb-temperature` |
| Heat Stress Days (Twb ≥ 28°C) | `twb_days_ge_28` | 5.4.1 | `#541-wet-bulb-temperature` |
| Wet-Bulb Days (Twb ≥ 30°C) | `twb_days_ge_30` | 5.4.1 | `#541-wet-bulb-temperature` |
| Tropical Nights (TR, TN > 28°C) | `tasmin_tropical_nights_gt28` | 5.1 | `#51-temperature-and-heat-metrics` |
| Shaded WBGT (Annual Mean) | `wbgt_shade_stull_annual_mean` | 5.4.2 | `#542-wbgt-in-shade` |
| Shaded WBGT Days (≥ 28°C) | `wbgt_shade_stull_days_ge_28` | 5.4.2 | `#542-wbgt-in-shade` |
| Shaded WBGT Days (≥ 30°C) | `wbgt_shade_stull_days_ge_30` | 5.4.2 | `#542-wbgt-in-shade` |
| Shaded WBGT Days (≥ 32°C) | `wbgt_shade_stull_days_ge_32` | 5.4.2 | `#542-wbgt-in-shade` |
| Outdoor WBGT (Annual Mean) | `wbgt_outdoor_route_b_annual_mean` | 5.4.3 | `#543-wbgt-in-sun` |
| Outdoor WBGT (Annual Maximum) | `wbgt_outdoor_route_b_annual_max` | 5.4.3 | `#543-wbgt-in-sun` |
| Outdoor WBGT Days (≥ 28°C) | `wbgt_outdoor_route_b_days_ge_28` | 5.4.3 | `#543-wbgt-in-sun` |
| Outdoor WBGT Days (≥ 30°C) | `wbgt_outdoor_route_b_days_ge_30` | 5.4.3 | `#543-wbgt-in-sun` |
| Outdoor WBGT Days (≥ 32°C) | `wbgt_outdoor_route_b_days_ge_32` | 5.4.3 | `#543-wbgt-in-sun` |
| RP-100 Flood Extent | `jrc_flood_extent_rp100` | 5.5 | `#55-riverine-flood-metrics-jrc` |
| RP-100 Flood Depth | `jrc_flood_depth_rp100` | 5.5 | `#55-riverine-flood-metrics-jrc` |
| Relative Sea-Level Change | `relative_sea_level_change_mm` | 5.6 | `#56-projected-relative-sea-level-change` |
| Extremely Wet Day Precipitation (R99p) | `r99p_extreme_wet_precip` | A.6 | `#a6-additional-source-metrics` |
| SPI3: Count of months with SPI < -1 (moderate drought) | `spi3_count_months_lt_minus1` | A.6 | `#a6-additional-source-metrics` |
| Very Wet Day Precipitation Interannual Variability (R95p CV) | `r95p_interannual_variability` | A.6 | `#a6-additional-source-metrics` |
