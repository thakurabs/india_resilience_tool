# Data fix itinerary

The work agreed on 2026-12-30/31 after reviewing the 60 live metrics against the Ask IRT journeys, in the order it will be
done. Update the status line of a group when it moves. Requirements for the vendor's web app stay in
[web_app_requirements.md](web_app_requirements.md) (WR numbers); this file covers the data and the order of work.

**How to read the status:** *agreed* = the user asked for it; *proposed* = waits for a decision; *done* = names the commit.

| Group | What | Status (2026-12-31) |
|---|---|---|
| 1 | Fix what is live | Faulty models: done in both local bundles; vendor delivery to come. Eight metrics hidden in the local dashboard, WR-03 written for the vendor. Cold metric direction is the vendor's (WR-01) |
| 2 | New metrics from data on disk | Six metrics published to both local bundles (CHG-1345, CHG-1346); vendor delivery to come |
| 3 | Check against IMD, then the technical note | Agreed; scope proposed |
| 4 | Fill the blank WBGT | Method proposed |
| 5 | Flooding and landslides | Partly agreed |
| 6 | Population and hydrology in the Resilience Profile | Agreed, if sources can be cited |
| 7 | Wording for the website and technical note | Drafts proposed |

Not in scope now: cyclone wind (user decision, 2026-12-31).

## Resume here (2026-12-31)

**Done:** faulty models removed from both local bundles (CHG-1331 to 1333); eight metrics left out of the local dashboard's menus
(CHG-1343). Their label numbers are shared with other sessions' changes; the commit identifies them.

**Next, in order:**

1. Commit, if `git status` still shows this work uncommitted (see the CHG-1331, 1332, 1333 and 1343 rows marked "(data)" in
   [HANDOFF.md](HANDOFF.md)).
2. Before any push: update one entry of the Ask IRT replay snapshot (`r4b-PD-04.5.draft1`, unverified number 0.6 becomes 1.1).
   The draft was refused before and still is. The cause is that Ask IRT now leaves the two models out of aridity.
3. Group 2: done locally. The national output and review maps are in `C:\irt_new_metrics_national` (`_review`); keep it until the vendor delivery is accepted.
4. Vendor delivery. Suggested: one package with the Group 1 data and the Group 2 metrics, sent with WR-01, WR-02 and WR-03. Not decided.

**Decisions waiting for the user:** one vendor package or two; how many IMD years and which checks (Group 3); ERA5 as the coastal WBGT reference (Group 4); which coastal return periods
to show (Group 5); the wording drafts (Group 7).

**Files outside the repo:** backups in `_backup_faulty_models_20261231/` beside each bundle (`D:\projects\irt_data`, `C:\irt_data`); keep
them until the vendor delivery is accepted. `C:\irt_drop_models` and `C:\irt_drop_models_run1` are staging and can be deleted.

## Group 1: Fix what is live

1. **Remove CMCC-CM2-SR5 and TaiESM1** from the 36 published metrics that contain them: 26 heat and cold metrics, aridity and the
   nine WBGT metrics (WR-02). The five wet-bulb metrics are already clean. Rainfall-only metrics keep both models.
   - Why: with the website's default statistic (the mean), cold-spell days *rise* in 783 of 784 districts by 2040-2060 under
     SSP2-4.5 (+11.9 days in a typical district). Without the two models they fall (-3.4).
   - Steps: shared rule (CHG-1331); correction tool, run in staging (CHG-1332); user review; publish locally with a backup
     (CHG-1333, separate go-ahead); vendor delivery, after which the colour ranges are re-seeded.
   - Published to both local bundles on 2026-12-31 (CHG-1333): [result and checks](diagnostics/faulty_model_removal/README.md). Aridity also moves to the corrected
     method of CHG-0526, which was never published before.
   - Ask IRT's note that the website still includes the two models (`DASHBOARD_MEAN_NOTE`, `about.RECORDS`) goes only when the
     *website* has the new data.
2. **Cold metric direction** (WR-01). The registry is right: lower is worse for `tnn_annual_min`, `tasmin_winter_min`,
   `tasmin_winter_mean`, `tas_winter_mean` and `aridity_index_p_over_pet`; higher is worse for the cold-day and cold-night counts.
   The website has to apply it.
3. **Hide eight metrics** from the menus and keep their data. Done in the local dashboard (CHG-1343, `MENU_HIDDEN_METRICS`); the
   vendor's part is WR-03. Ask IRT still uses them, because it answers from whatever the website shows; take them out of
   `permitted_metrics.py` when the website hides them. None is in a sector list (WR-20). Correlations are Spearman, across
   districts, SSP2-4.5 2040-2060.

   | Hide | Keep instead | Correlation |
   |---|---|---|
   | `tnle10_consecutive_cold_nights` | `tnle10_cold_nights` | 0.999 |
   | `tasmin_winter_min` | `tnn_annual_min` | 0.999 |
   | `tas_winter_mean` | `tasmin_winter_mean` | 0.985 |
   | `wbgt_shade_stull_annual_mean` | `wbgt_outdoor_route_b_days_ge_28` | 0.984 |
   | `twb_summer_mean` | `twb_annual_mean` | 0.982 |
   | `wbgt_outdoor_route_b_annual_mean` | `wbgt_outdoor_route_b_days_ge_28` | 0.978 |
   | `hwa_heatwave_amplitude` | `txx_annual_max` | name misleads: a 12 °C "heatwave peak" in Lahul & Spiti |
   | `twb_days_ge_30` | `twb_days_ge_28` | zero in 95 % of districts in 1990-2010 |

4. **Do not rank TX90p, TN90p, TX10p, TN10p for 1990-2010:** every district is about 10 % by design.

## Group 2: New metrics from data on disk

Approved by the user on 2026-12-31 (CHG-1345); published to both local bundles on 2027-01-01 (CHG-1346), under Heat Risk and Drought Risk. The website and Ask IRT get them with the next vendor delivery.

| Metric | Method | Worse |
|---|---|---|
| `txge40_very_hot_days` | Days with a maximum of 40 °C or more | higher |
| `heat_season_start_tx40` | First day of the year's first run of three days >= 40 °C, as a day number (110 = 20 April); supporting detail | lower |
| `heat_season_days_earlier_tx40` | Days earlier than each model's own 1990-2010 average start; the main value to show | higher |
| `pr_annual_total`, `pr_jjas_total` | Rainfall of all days: the year, and 1 June to 30 September | lower |
| `pr_jjas_consecutive_dry_days_lt1mm` | Longest run of days < 1 mm within 1 June to 30 September | higher |

- **Season start is blank where 40 °C is not regular:** a cell needs such a run in 90 % of 1990-2010 years, counted over all 21 models
  together, and a place needs half its area in such cells. Testing each model alone left 39 districts with a date from 10 models or
  fewer. Blanks are not filled from neighbours. It is the tool's own definition, not an IMD heatwave season.
- **Check against IMD (all districts):** 366 of 784 have a date; the same rule on IMD agrees in 91 %. The model dates are 5 days late on
  average, 8 in Rajasthan, 12 in Haryana and 15 in Delhi, so the shift is the main value; it may be overstated in that area.
- **Left out:** days >= 45 °C (0.5 days a year; the models' error is larger); season length (follows days >= 40 °C); IMD's 37 °C coast and
  30 °C hill thresholds (no numeric definition of coast or hill was found).
- **Trial, Andhra Pradesh districts, 1990-2010, trial against IMD:** annual rain 940 / 1,033 mm; June-September rain 599 / 585 mm; monsoon
  dry spell 13.9 / 13.4 days; days >= 40 °C 11.8 / 11.6. Output: `C:\irt_new_metrics_trial`.
- **Annual rainfall** is 9 % below IMD in Andhra Pradesh; the shortfall is outside June-September.
- **National check (784 districts, against IMD 1990-2010):** days >= 40 °C 19.3 / 18.2 (rank 0.94); annual rain 1,231 / 1,300 mm; June-September 945 / 959 mm; monsoon dry spell 15.6 / 14.1 days. Rain is far off in some wet hill and coastal states (Goa about half of IMD; Mizoram above it); the descriptions say so.
- **Still to do:** vendor requirement and delivery; Ask IRT (`permitted_metrics.py`) once the website has them.
- **Found, not fixed:** the published day counts treat sea cells as 0 days. Lakshadweep is the only district noticeably affected (about 120
  nights above 25 °C instead of 176, one model, 2000-2005); blocks not checked.
- All temperature metrics here leave out the two models. The rainfall metrics carry the Group 3 caveat until that is settled.

## Group 3: Check against IMD

- **What exists:** `docs/diagnostics/qdm_applicability/README.md` §5-§6: IMD 1990-2010, correction fitted on 1990-2002 and scored on
  2003-2010, 5 climate models, 74 rainfall cells. Raw rainfall: wettest day about 31 mm too low (of 82), longest dry spell about 22
  days too long.
- **What is needed before the technical note says so:** more IMD years, every land cell, all models.
- **IMD, not reanalysis, for rainfall** (ERA5 makes wet spells about twice as long as IMD in the Telangana test). Observations are used
  to correct and check the models, not shown as a second series on the website, as wet-bulb and WBGT already do.
- **Return-period rainfall** (1 in 10 to 1 in 100 years, daily) and % change. Screening information, not a drainage design value.
- **Temperature correction:** built and piloted in October 2026, failed its accuracy checks (Northeast warm nights worst) and was
  deferred on 2026-10-25 (`release/qdm_v1`, ROLLOUT_CONTRACTS revision 7). The Northeast problem comes first.

## Group 4: Fill the blank WBGT

31 districts and 138 blocks are blank because the reference data has no values over the sea and a place needs 95 % coverage
(`docs/diagnostics/fingerprint_followups_20261210.md` §1).

- Lowering the rule to 90 % fills 18 districts but only 26 blocks; Chennai (60 %) stays blank.
- **Proposed:** ERA5 as the coastal reference, tested first on coastal places where both references exist. Shade WBGT can use the
  hourly ERA5 temperature and dew point on disk; outdoor WBGT also needs solar radiation and wind.

## Group 5: Flooding and landslides

- **River flood, other return periods:** fetch 10, 50 and 500 years from JRC v2.1.2, the version of the published 100-year layer. The
  layers on disk come from an older download.
- **Future river flood:** no global JRC product was found. Look first at the CMIP6 study of how often today's 100-year flood recurs
  (Hirabayashi et al. 2021, doi 10.1038/s41598-021-83279-w); WRI Aqueduct Floods uses five CMIP5 models.
- **Coastal flood:** results exist for 1, 10, 100 and 500 years, today and 2030, 2050, 2070 under both scenarios
  (`docs/coastal/national-run.md`). Publication was deferred on 2026-11-06, before the national maps had been run and checked. To decide:
  which return periods to show. To state: the 100-year extent is untested, embankments are not represented, low-end estimate.
- **Waterlogging:** later. A susceptibility map (low ground, built-up area, heavy rain) is possible; a measure needs drainage maps.
- **Landslides:** present-day susceptibility only, for example the IIT Delhi map (Zenodo 10085272, about 100 m), once its licence is
  checked. No future projection.

## Group 6: Context in the Resilience Profile

- **Population** as an exposure card: WorldPop 2025, R2025A (CC BY 4.0; `irt_data/worldpop_agesex/SOURCE.md`).
- **Hydrology:** basin, sub-basin and river network. The Streamlit code and data are present; run the app to confirm. The source of the
  river and basin files is not recorded, so replace or verify them (HydroRIVERS, India-WRIS) before the vendor gets them. See BL-0027.

## Group 7: Wording

- **Longest dry spell:** "The longest run of days with under 1 mm of rain. It usually falls in the dry season, so it does not show gaps
  in the monsoon. Little change here does not mean drought risk is unchanged."
- **SPI:** "Compares rainfall with this place's own 1981-2010 normal. Models project more rain for most of India, so these rainfall
  droughts become less frequent. SPI does not count evaporation, groundwater or water demand, so this does not mean less water stress."
- **Flood depth:** "Depth in the deepest flooded parts of a block in a 1-in-100-year river flood; 95 % of its flooded area is shallower.
  District values average the blocks, weighted by flooded area. This is often the river channel or valley floor, not the depth at a
  building."
