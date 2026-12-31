# Baseline period audit: percentile and SPI metrics (2026-12-10)

Read-only audit. No code, config or data changed; no pipeline run. Working snapshot
`GIT:add_flood_depth@965c5f4` (working tree dirty with unrelated files; this note is new and uncommitted).

**Question.** Which baseline (threshold / calibration) period were the *published* values of the
percentile- and SPI-based metrics computed with? The registry says 1981–2010 for 16 of them, the
technical note and Ask IRT say 1990–2010 (or, in the metric cards, 1981–2010).

**Answer in one line.** Every percentile metric (heat 90p family, cold 10p family, R95p / R99p /
R95pTOT) was computed with **1990–2010**. The registry's `(1981, 2010)` is not used for them. **Only the
seven SPI metrics** were computed with **1981–2010**.

Terms: *baseline* here means the window the percentile thresholds or the SPI Gamma fits are calculated
from. It is separate from the dashboard's historical comparison window (`historical__1990-2010__*`),
which is the `SCENARIOS["historical"]` period (`tools/pipeline/compute_indices_multiprocess.py:193`)
and is 1990–2010 for every metric.

---

## 1. Per-metric table

Every metric below is published at admin `district` and `block` only
(`processed_optimised/metrics/<slug>/masters/admin/{district,block}`). At those levels all of them
go through a grid-first module, so the legacy per-polygon functions in `compute_indices_multiprocess.py`
(defaults `(1985, 2014)` and `(1961, 1990)`, lines 1208–1720) are not on the published path.

| Metric(s) | Registry `compute` | Published code path | Baseline the code uses | Evidence | Status | Confidence |
|---|---|---|---|---|---|---|
| `tx90p_hot_days_pct`, `tn90p_warm_nights_pct` | `tx90p_etccdi` | `heat_risk_gridfirst` (slug in `HEAT_RISK_GRIDFIRST_SLUGS`, `heat_risk_gridfirst.py:29-40`) | **1990–2010** | The pipeline overwrites the registry value before the call: `grid_params["baseline_years"] = HEAT_RISK_GRIDFIRST_BASELINE_YEARS` (`compute_indices_multiprocess.py:4141`), constant `DEFAULT_BASELINE_YEARS = (1990, 2010)` (`heat_risk_gridfirst.py:55`). `heat_risk_gridfirst.py:559` reads `params["baseline_years"]`, which already holds the override. Metadata: threshold caches exist only as `1990-2010` (see §3), and grid-metric sidecars record `baseline_years [1990, 2010]` in both the top-level and the `params` field | VERIFIED | High |
| `wsdi_warm_spell_days` | `warm_spell_duration_index` | `heat_risk_gridfirst` | **1990–2010** | Same override (`:4141`); sidecar for `wsdi_warm_spell_days/MPI-ESM1-2-HR/.../ssp585/2015.nc.json` records `[1990, 2010]` | VERIFIED | High |
| `hwfi_tmean_90p`, `hwfi_events_tmean_90p` | `heatwave_frequency_percentile`, `heatwave_event_count_percentile` | `heat_risk_gridfirst` | **1990–2010** | Same override; `hwfi_events_tmean_90p` sidecar records `[1990, 2010]`; tas threshold caches only `1990-2010` | VERIFIED | High |
| `hwa_heatwave_amplitude` | `heatwave_amplitude` | `heat_risk_gridfirst` | **1990–2010** | Same override; this compute is in `GRIDFIRST_BASELINE_THRESHOLD_COMPUTES` (`heat_risk_gridfirst.py:56-64`); tasmax threshold caches only `1990-2010` | VERIFIED (code + caches); sidecar not read for this slug | High |
| `r95p_very_wet_precip`, `r99p_extreme_wet_precip`, `r95ptot_contribution_pct` | `percentile_precipitation_total`, `..._contribution` | `extreme_rainfall_gridfirst` (district/block, `extreme_rainfall_gridfirst.py:33-44, 54-59`) | **1990–2010** | Hard-coded `R95P_BASELINE_YEARS = (1990, 2010)` (`:45`), used to filter baseline years (`:219-221`, `:311-312`); the docstring says the module "intentionally ignores R95p/R95pTOT registry baseline, quantile, and exceedance params" (`:275-278`). The percentile (95 or 99) is read from params (`:294`); the baseline is not. Metadata: 1,728 threshold sidecars, all under `baseline=1990-2010/` (864 p95 + 864 p99); a sample sidecar lists only the 1990–2010 input files | VERIFIED | High |
| `r95p_interannual_variability` (Ask IRT lists it with the 1981–2010 group) | offline builder | `compute/r95p_variability.py` reads the published yearly `r95p_very_wet_precip` (`:4`, `:75`) | **1990–2010** (inherited) | It is a coefficient of variation of R95p yearly values, so it inherits R95p's threshold | INFERRED from code | High |
| `tn10p_cool_nights_pct`, `tx10p_cool_days_pct`, `csdi_cold_spell_days` | `tx90p_etccdi`, `cold_spell_duration_index` | `cold_risk_gridfirst` (`cold_risk_gridfirst.py:56-76`) | **1990–2010** | Reads registry `params["baseline_years"]` (default also `(1990, 2010)`, `:314`), and the registry says `(1990, 2010)` (`metrics_registry.py:407, 438, 1399`); there is no pipeline override (`compute_indices_multiprocess.py:4196-4270`). Metadata: 1,656 threshold sidecars, all `1990-2010__p10_w5_nearest`; the `csdi_cold_spell_days` sidecar records `[1990, 2010]` | VERIFIED | High |
| `spi3/6/12_count_events_lt_minus1`, `spi3/6/12_max_spell_lt_minus1` | `standardised_precipitation_index` | `drought_risk_gridfirst` (`DROUGHT_GRIDFIRST_SLUGS`, `drought_risk_gridfirst.py:40-49, 57-66`) | **1981–2010** | The pipeline passes registry params through unchanged, adding only `grid_id` (`compute_indices_multiprocess.py:4549-4550`); `baseline_years = params.get("baseline_years", (1981, 2010))` (`drought_risk_gridfirst.py:567`) goes to `compute_spi_grid(...)` (`:586`) and then to climate-indices as the calibration years (`:156-157`). Registry: `(1981, 2010)` for all of them. **Recomputation check (§3.3): an in-memory recompute with 1981–2010 reproduces the cached published grid values exactly; 1990–2010 does not** | VERIFIED | High |
| `spi3_count_months_lt_minus1` | `standardised_precipitation_index` | `drought_risk_gridfirst` (`DROUGHT_GRIDFIRST_ADMIN_ONLY_SLUGS`, `:50`) | **1981–2010** | Same path; recompute check exact with 1981–2010 (794/794 cells), not with 1990–2010 (630/794) | VERIFIED | High |

### Does the historical model data cover 1981–1989?

Yes. `r1i1p1f1/historical/{pr,tas,tasmax,tasmin}/<model>/` holds one file per year, **1951–2014**
(64 years), for all 23–24 models listed. The pipeline does not clip historical years:
- `year_to_paths` is every validated yearly file (`compute_indices_multiprocess.py:3990-4031`). Only the shade slugs are restricted.
- `_resolve_baseline_year_to_paths` returns every validated historical year (`:2381-2411`).
- Each grid-first module then filters to its own baseline window (`heat_risk_gridfirst.py:570-571`, `cold_risk_gridfirst.py:320-321`, `extreme_rainfall_gridfirst.py:219-221`).

For SPI, the monthly precipitation cubes span **1951–2014** (historical) and **1951–2100** (SSP), as the
directory names under `processed/_internal/drought_risk/monthly_cube/<model>/<grid>/` show. The
installed climate-indices (2.2.0, the version recorded in the sidecars) resets the calibration window to
the *full data span* if the requested window falls outside the data (`climate_indices/compute.py:332-335`,
`adjust_calibration_years`). Here 1981–2010 lies inside 1951–2100, so that reset does not fire and the
fit really is 1981–2010. The recompute check confirms it.

### Within-family splits

- **Temperature percentiles: no split.** TX90p/TN90p/WSDI/HWFI/HWA and TX10p/TN10p/CSDI all use 1990–2010.
  The registry and `docs/metric_distribution_review.md` FLAG E call this a split, but the split is
  only in configuration. There is a *method* difference within the family: heat thresholds use the `linear` quantile and strict `>`
  (pipeline `setdefault`s at `:4142-4143`, cache names `p90_w5_linear`), while cold thresholds use
  `nearest` and strict `<` (cache names `p10_w5_nearest`). That difference is outside this audit's question.
- **Rainfall percentiles: no split** (R95p, R99p, R95pTOT all 1990–2010).
- **Across hazards: SPI is the only exception** (1981–2010), alongside a 1990–2010 comparison window.

---

## 2. Git history versus publication dates

| Item | Introduced | Changed since? |
|---|---|---|
| Heat override `grid_params["baseline_years"] = HEAT_RISK_GRIDFIRST_BASELINE_YEARS` and `DEFAULT_BASELINE_YEARS = (1990, 2010)` | `85196f2` 2026-05-15 (Heat Risk v2 grid-first) | No (`git log -S`) |
| `R95P_BASELINE_YEARS = (1990, 2010)` | `a1992ba` 2026-05-20 | No |
| Cold `(1990, 2010)` in registry | `4f1c9e8` 2026-05-20 | No |
| SPI registry `(1981, 2010)` | `79495b4` 2026-04-14 / `ccbe6d4` 2026-05-18 | Never 1990–2010 in any commit touching the registry |
| Last commit to the four grid-first modules before publication | `8d6a6f0` 2026-07-27 09:46 (Lakshadweep atoll fill) | It touched no baseline lines. Later commits to `drought_risk_gridfirst.py` (`e76bfae`, `c99d5bf`, 2026-09-18) are aridity-only and change no baseline line |

Published artifacts: compute markers under `processed/<slug>/.markers/compute/` last written
2026-07-27; `processed_optimised/metrics/<slug>/masters/` files dated 2026-07-28 for all 19 slugs;
SPI grid-metric caches dated 2026-06-30. Every baseline-relevant line predates all of these, so the
code read today is the code that produced the published values.

---

## 3. Metadata evidence

### 3.1 Completion markers
`processed/<slug>/.markers/compute/.../*.json` (schema 5) and `.markers/ensembles/...` (schema 4)
record boundary, models, source-file signatures (historical 1951–2014 for eval) and timestamps.
**They do not record a baseline.** `processed_optimised/bundle_manifest.json` has no baseline field.

### 3.2 Grid-first cache sidecars (`processed/_internal/`)
- `heat_risk/thresholds/<model>/<var>/`: tas 864, tasmax 828, tasmin 828 sidecars, **all**
  `1990-2010__grid=…__p90_w5_linear.nc.json`, each with `"baseline_years": [1990, 2010]`. None exist for 1981–2010.
- `heat_risk/grid_metrics/{tx90p_hot_days_pct,hwfi_events_tmean_90p,wsdi_warm_spell_days}/…/ssp585/2015.nc.json`:
  `baseline_years [1990, 2010]`, `params.baseline_years [1990, 2010]`, `method_version heat-risk-v2-gridfirst-1`.
- `cold_risk/thresholds`: tasmax 828 and tasmin 828, all `1990-2010__p10_w5_nearest`. The `csdi_cold_spell_days` grid sidecar records `[1990, 2010]`.
- `extreme_rainfall/thresholds/<model>/<grid>/baseline=1990-2010/{p95,p99}.nc.json`: 864 + 864. The sample sidecar
  (`GFDL-ESM4/1f839de6158e4a8e`) lists input hashes for historical `pr` 1990.nc–2010.nc only.
- `drought_risk/grid_metrics/<slug>/…/*.nc.json`: records `climate_indices_version 2.2.0`, distribution,
  model, grid, year and input hashes, **but no baseline** (sidecar built at `drought_risk_gridfirst.py:605-615`).
  A cache written under a different baseline would therefore still be reused. That has not happened, because the
  SPI baseline has never changed, but it is a latent cache-key gap.

### 3.3 Recomputation check (SPI; read-only, in memory, nothing written)
Script: `/tmp/claude-1000/s/846081056888/scratchpad/spicheck.py`. It loads the cached monthly cube and
recomputes with the repo's own `compute_spi_grid` and `annual_spi_metric_grid` under each baseline, then
compares with the cached per-cell annual values that fed the published rows.
- `spi3_count_months_lt_minus1`, ACCESS-CM2, grid `0e688bc2bc8f2621`, historical 1985/1995/2005/2012:
  **1981–2010 → 794/794 cells identical (max diff 0)**; 1990–2010 → 630/794 identical, max diff 2 months.
- `spi6_count_events_lt_minus1`, same model and grid, ssp245 2030/2050/2075:
  **1981–2010 → 1509/1509 identical**; 1990–2010 → 1262/1509, max diff 2 events.

### 3.4 Data sanity check (weak, supporting only)
Mean historical yearly value in published `yearly_models` (4 States, 64 districts, all models):
TN10p over 1990–2010 = 9.34 % against 11.01 % over 1981–2010, and TN90p over 1990–2010 = 10.29 % against 9.81 %.
Both are consistent with 1990–2010 thresholds, but they are not decisive, because window pooling and strict
inequality shift the in-base rate away from exactly 10 %. This check is not relied on.

---

## 4. Documentation statements affected

### 4.1 Statements that are WRONG given the verified answer

**A. Say SPI is calibrated on 1990–2010 (actual: 1981–2010).** 8 statements in the technical note
source, each mirrored in the in-dashboard copy:

| # | File:line | Statement |
|---|---|---|
| 1 | `docs/technical_guidance_note.md:411` | "The 1990–2010 baseline … supplies the data used to calculate … SPI distribution fits (§5.3)" (the temperature and rainfall parts of the sentence are correct) |
| 2 | `docs/technical_guidance_note.md:635` | "IRT fits a separate rainfall distribution … using **1990–2010** as the baseline" |
| 3 | `docs/technical_guidance_note.md:639` | "Each fit uses at most 21 baseline accumulated totals" (actual: up to 30) |
| 4 | `docs/technical_guidance_note.md:665` | fig_14 caption: "IRT fits each calendar month … using its 1990–2010 baseline" |
| 5 | `docs/technical_guidance_note.md:874` | A.3: "All SPI metrics use a Gamma distribution fitted by MoM over the calibration period 1990–2010" |
| 6 | `docs/technical_guidance_note.md:917` | A.10 SPI-3 months row, Baseline column "1990–2010 (SPI calibration)" |
| 7 | `india_resilience_tool/app/assets/read_the_docs.html` | rendered copy of items 1–6 (the caption appears twice) |
| 8 | `docs/figure_gen_instructions.md:768` | "fitted to a Gamma distribution over 1990-2010" |

**B. Say heat-percentile and rainfall-percentile metrics use 1981–2010 (actual: 1990–2010).**

| # | File:line | Statement |
|---|---|---|
| 9 | `india_resilience_tool/assistant/metric_cards.py:503-514` | `PLANNED_REFERENCE_NOTE` "Calibrated on 1981–2010; IRT plans to move it … which will change the values" is appended to 17 cards. **Wrong for 10 of them** (tx90p, tn90p, wsdi, hwfi_tmean_90p, hwfi_events_tmean_90p, hwa, r95p, r95ptot, r99p, r95p_interannual_variability), which already use 1990–2010; moving them to 1990–2010 would change nothing. Correct for the 7 SPI cards. The comment "not yet applied in code" is likewise wrong for those 10. Guarded by `tests/test_assistant_metric_cards.py:26` |
| 10 | `docs/technical_note_appendix_changes.md:275-282` | "The heat calculation reads the baseline from the registry (`heat_risk_gridfirst.py`, line 559), so the published values very likely use 1981–2010". Wrong for heat (the pipeline overrides at `:4141` before line 559) and for R95p/R99p/R95pTOT (hard-coded); right for SPI |
| 11 | `docs/metric_distribution_review.md:90-95` | historical noise explained by "threshold baseline (1981-2010 for the 90p indices …)" |
| 12 | `docs/metric_distribution_review.md:363-378` | FLAG E "Split baselines inside the percentile family", listing tx90p/tn90p/wsdi/hwfi/hwa and R95p/R99p/R95pTOT as 1981–2010. The note says "from `config/metrics_registry.py`, not from data", but its impact claim (warm and cool tails reference different normals) does not hold for the published values |
| 13 | `docs/climate_risk_indicator_inventory.md:24-29, 82` | heat rows "baseline years `1981-2010`" |
| 14 | `docs/climate_risk_indicator_inventory.md:62-64` | TX10p/TN10p/CSDI "baseline years `1981-2010`" (registry and data say 1990–2010) |
| 15 | `docs/bundle_calculation_audit.md:286, 308, 331, 354, 378, 408, 490, 2090, 2374` | heat entries "Baseline years: `(1981, 2010)`" and "Percentile and heatwave metrics currently use `(1981, 2010)`". `:1449` in the same file correctly says 1990–2010 |
| 16 | `docs/bundle_calculation_audit.md:1686, 1703, 1720` | cold entries "Baseline currently configured as `(1981, 2010)`" (stale since `4f1c9e8`; `:1884-1886` in the same file records the fix) |

Count: **16 wrong statements or statement groups**: 8 on SPI (A) and 8 on heat, rainfall and cold (B). Counted
line by line, that is about 30 lines. The Ask IRT card note (#9) and the technical note A.3 / §5.3 (#2, #5)
are the user-facing ones.

### 4.2 Statements that are CORRECT (no change needed)
- `docs/technical_guidance_note.md:393, 441, 476, 840-848, 867-869, 916, 918`: 1990–2010 for temperature and rainfall percentile thresholds.
- `docs/heat_risk_methodology_v2.md:68-70`: "Calibration period in v2 remains 1990–2010" and the registry 1981–2010 alignment is "deferred". This is the clearest existing record of the override.
- `docs/drought_risk_methodology_v2.md:16`: "Calibration uses baseline years `(1981, 2010)`".
- `docs/extreme_rainfall_flash_flood_methodology_v2.md:91-92`, `docs/climate_risk_indicator_inventory.md:94, 351`, `docs/bundle_calculation_audit.md:895-903, 920-922, 1449`.
- `docs/bundle_calculation_audit.md:621, 643, 664, 748`: SPI `(1981, 2010)`.
- `docs/vendor_webapp_changes_20261029_delivery.md:356`: HWA "90th percentile … in the 1990-2010 baseline".
- `india_resilience_tool/assistant/plain_labels.py:143-149`: TN10p/TX10p/CSDI "in 1990-2010". The SPI labels name no period.
- README, `assistant/ARCHITECTURE.md`, `docs/briefing_templates.md` and the IRT 101 deck mention 1990–2010 only as the comparison or reference period, which is correct.

### 4.3 Statements made stale (hedges or open items that can now be resolved)
- `india_resilience_tool/assistant/plain_labels.py:13-14` and the labels at `:38-65, 161-167` say "the recent past (the baseline period)" "until the baseline actually used is confirmed". For heat and rainfall it is now confirmed as 1990–2010.
- `docs/HANDOFF.md:229` open thread "confirm the reference period of the percentile, heatwave, SPI and very-wet-day metrics". Answered by this audit.
- `india_resilience_tool/config/metrics_registry.py` `baseline_years = (1981, 2010)` on the 9 heat and rainfall slugs (lines 349, 378, 1007, 1079, 1122, 1171, 1501, 1524, 1545) is **dead configuration** on the published path. It misleads every reader who takes the registry as the source of truth, which is how both the earlier reviewer and the Ask IRT cards went wrong.

---

## 5. Recorded decisions on a single baseline

- `india_resilience_tool/assistant/metric_cards.py:503-505`: "IRT adopted 1990–2010 as its single reference period (decision of 2026-06-24, not yet applied in code). Option A of 2026-11-25: cards state the period actually used and say that it will change." This is the only place in the repo that records the decision. The search found no matching entry in `docs/HANDOFF.md`, `docs/BACKLOG.md` or `assistant/ARCHITECTURE.md`.
- `docs/HANDOFF.md`: no decision, only the open go-live item at `:229`.
- `docs/BACKLOG.md`: BL-0016 (`:118-122`) is about proposal-bundle change-rule baseline semantics, not calibration windows.
- `assistant/ARCHITECTURE.md:429-430`: "Individual metrics can have different baseline contracts; preserve those contracts rather than silently imposing one baseline on every dataset". This is a principle, not a decision.
- `docs/metric_distribution_review.md:373-377` defers the "universal-baseline (1990–2010) harmonization" as a deliberate, re-tested methodology change.
- `docs/heat_risk_methodology_v2.md:70` records the heat side as kept at 1990–2010, with registry alignment deferred.

Given the verified answer, the 2026-06-24 decision is **already met for every percentile metric**. Only the
**seven SPI metrics** remain on 1981–2010.

---

## 6. Open questions

1. **SPI move to 1990–2010.** The user decides whether to apply the recorded decision to SPI. Effects:
   - It is a methodology change, so it needs a test (`compute/CLAUDE.md`).
   - The Gamma fits would rest on 21 years instead of 30. The 0.83 coverage gate would then require 18 of 21 years per calendar month.
   - The drought grid-metric cache key carries no baseline, so a re-run must force recomputation. Otherwise the stale 1981–2010 caches will be reused (§3.2).
   - It needs a recompute and republish of 7 slugs and a new composite input. Approval required.
2. **Registry clean-up.** Should the 9 dead `(1981, 2010)` entries for heat and rainfall be set to
   `(1990, 2010)` so the registry matches what the code does? It is a config-only change with no output effect,
   but check for tests that assert registry params before editing. The only baseline test found is the
   drought-only `test_drought_slugs_share_baseline_years`, `compute/tests/test_drought_monthly_cube_cache.py:258`.
3. **Docs and Ask IRT corrections.** Fix groups A and B in §4.1. Most urgent: restrict `_OLD_REFERENCE` in
   `metric_cards.py` to the 7 SPI slugs, and correct technical note §5.3 and A.3 (plus the Read the Docs HTML).
   Then close `docs/HANDOFF.md:229` and fill the appendix "Reference period" sentence: "1990–2010 for all
   percentile thresholds; SPI calibrated on 1981–2010".
4. **Residual (low risk).** The SPI recompute covered one model (ACCESS-CM2) and one grid at two scenarios.
   The code path is identical for every model and grid, and no commit changed the baseline, so extending it is optional.
   HWA's own grid sidecar was not opened. Its thresholds are the shared tasmax `1990-2010` caches and its code path is the same override.

### VERIFIED vs INFERRED summary
- VERIFIED from code and metadata: heat 90p family (6 slugs) = 1990–2010; R95p/R99p/R95pTOT = 1990–2010; cold 10p family = 1990–2010; SPI (7 slugs) = 1981–2010 (also confirmed by exact recomputation); historical inputs cover 1951–2014 with no clipping.
- INFERRED: `r95p_interannual_variability` inherits 1990–2010 from R95p. The published masters equal the cached grid values, which is one step of area-weighted aggregation in the same run; this was not recomputed end to end.
