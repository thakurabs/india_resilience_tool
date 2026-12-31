# Removing CMCC-CM2-SR5 and TaiESM1: result

**Date:** 2026-12-31. **Status:** published to `D:\projects\irt_data` and to Ask IRT's copy, `C:\irt_data` (CHG-1333), with
the old files in `_backup_faulty_models_20261231/` beside each bundle. The website still has the old data. Tool:
`tools/optimized/drop_excluded_models.py`. Plan: [data_fix_itinerary.md](../../data_fix_itinerary.md), Group 1.

## Checks

| Check | Result |
|---|---|
| Rebuilt with all models, compared with the published values (35 metrics, 2,520 files) | All match (float32 rounding) |
| Files staged, aridity included | 2,592 of 2,592 |
| Faulty models left; new blanks; places lost (784 districts, 7,137 blocks) | None |
| Ask IRT's separate calculation without the two models (districts, 35 metrics) | 34 match. `hwa_heatwave_amplitude` does not: Ask IRT drops a model that had any year without a heatwave. It reads the published values once these are published |
| Corrected aridity against the pipeline's own recompute files (150 Kerala block values) | Identical |

## Before and after

District values, SSP2-4.5, 2040-2060. "Change" is the typical (median) district's change from 1990-2010. "Largest move" is the
largest change in any district's 2040-2060 mean. "Rank match" is the Spearman correlation of the district ranking before and after.

| Metric | Models now | Change, mean: before | after | Change, median: before | after | Largest move (mean) | Rank match (mean) |
|---|---|---|---|---|---|---|---|
| `aridity_index_p_over_pet` | 21 | 0.03 | 0.06 | 0.04 | 0.04 | 0.09 | 1.00 |
| `csdi_cold_spell_days` | 21 | 11.88 | -3.35 | -4.94 | -4.97 | 15.85 | 0.86 |
| `hwa_heatwave_amplitude` | 21 | 2.00 | 1.61 | 1.67 | 1.55 | 0.68 | 1.00 |
| `hwfi_events_tmean_90p` | 21 | 5.69 | 5.64 | 5.66 | 5.62 | 0.32 | 0.99 |
| `hwfi_tmean_90p` | 22 | 94.10 | 99.24 | 87.80 | 91.61 | 12.17 | 1.00 |
| `tas_annual_mean` | 22 | 1.19 | 1.31 | 1.24 | 1.20 | 0.33 | 1.00 |
| `tas_summer_mean` | 22 | 1.33 | 1.47 | 1.44 | 1.41 | 0.34 | 1.00 |
| `tas_winter_mean` | 22 | 1.39 | 1.50 | 1.40 | 1.38 | 0.45 | 1.00 |
| `tasmax_summer_mean` | 21 | 1.68 | 1.35 | 1.31 | 1.30 | 0.41 | 1.00 |
| `tasmin_tropical_nights_gt25` | 21 | 24.22 | 36.94 | 33.45 | 34.03 | 11.85 | 1.00 |
| `tasmin_tropical_nights_gt28` | 21 | 12.62 | 19.87 | 16.94 | 17.37 | 12.14 | 1.00 |
| `tasmin_winter_mean` | 21 | 1.04 | 1.63 | 1.45 | 1.46 | 0.51 | 1.00 |
| `tasmin_winter_min` | 21 | 1.11 | 1.79 | 1.60 | 1.68 | 0.47 | 1.00 |
| `tn10p_cool_nights_pct` | 21 | -2.06 | -6.21 | -6.57 | -6.72 | 4.35 | 0.96 |
| `tn90p_warm_nights_pct` | 21 | 29.32 | 31.71 | 29.59 | 30.24 | 4.20 | 1.00 |
| `tnle10_cold_nights` | 21 | -11.85 | -16.14 | -15.08 | -15.39 | 4.24 | 1.00 |
| `tnle10_consecutive_cold_nights` | 21 | -3.43 | -4.92 | -4.56 | -4.70 | 5.52 | 1.00 |
| `tnle5_severe_cold_nights` | 21 | -0.53 | -1.06 | -0.88 | -1.00 | 4.23 | 0.98 |
| `tnn_annual_min` | 21 | 1.13 | 1.78 | 1.60 | 1.68 | 0.47 | 1.00 |
| `tnx_annual_max` | 21 | 1.17 | 1.68 | 1.52 | 1.58 | 0.51 | 1.00 |
| `tx10p_cool_days_pct` | 21 | -4.44 | -4.19 | -4.86 | -4.73 | 0.42 | 1.00 |
| `tx90p_hot_days_pct` | 21 | 22.50 | 19.87 | 19.79 | 19.32 | 3.09 | 1.00 |
| `txge30_hot_days` | 21 | 31.19 | 27.43 | 29.67 | 28.61 | 12.80 | 1.00 |
| `txge35_extreme_heat_days` | 21 | 28.37 | 21.30 | 19.89 | 18.95 | 12.24 | 1.00 |
| `txle15_cold_days` | 21 | -0.02 | -0.02 | -0.03 | -0.03 | 5.66 | 1.00 |
| `txx_annual_max` | 21 | 1.74 | 1.38 | 1.35 | 1.29 | 0.57 | 1.00 |
| `wbgt_outdoor_route_b_annual_max` | 16 | 1.33 | 1.15 | 1.19 | 1.14 | 0.30 | 1.00 |
| `wbgt_outdoor_route_b_annual_mean` | 16 | 1.28 | 1.08 | 1.13 | 1.10 | 0.28 | 1.00 |
| `wbgt_outdoor_route_b_days_ge_28` | 16 | 29.92 | 25.02 | 24.93 | 23.89 | 8.67 | 1.00 |
| `wbgt_outdoor_route_b_days_ge_30` | 16 | 32.64 | 28.12 | 28.59 | 27.89 | 9.38 | 1.00 |
| `wbgt_outdoor_route_b_days_ge_32` | 16 | 37.12 | 31.92 | 32.85 | 31.59 | 7.86 | 1.00 |
| `wbgt_shade_stull_annual_mean` | 16 | 1.30 | 1.10 | 1.11 | 1.08 | 0.29 | 1.00 |
| `wbgt_shade_stull_days_ge_28` | 16 | 34.85 | 30.18 | 29.84 | 29.06 | 10.06 | 1.00 |
| `wbgt_shade_stull_days_ge_30` | 16 | 39.46 | 34.25 | 34.04 | 33.01 | 7.93 | 1.00 |
| `wbgt_shade_stull_days_ge_32` | 16 | 18.92 | 13.97 | 13.34 | 12.62 | 8.60 | 1.00 |
| `wsdi_warm_spell_days` | 21 | 69.18 | 58.38 | 53.09 | 50.83 | 12.24 | 0.99 |

All columns, block checks included: `before_after.csv`.

## Aridity: two changes, not one

The published aridity was built at 14:39 on 2026-09-18. The rule that days with a minimum temperature above the maximum count as
missing (CHG-0526) was committed at 17:58, and the recompute with it was never published. The staged values use the recompute. With
all 23 models in, that alone moves a period value by at most 0.11 in a district and 0.65 in a block. Large moves are in a few coastal
and island blocks: Okhamandal (Dwarka) 1.00 to 0.35, Bhoghapuram 0.96 to 0.73 (1990-2010). Lakshadweep stays blank.
