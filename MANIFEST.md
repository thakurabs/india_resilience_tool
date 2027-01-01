# India Resilience Tool (IRT) - Codebase Manifest

## Overview

IRT is a Streamlit-based climate-risk and resilience dashboard organized around admin geographies:

- **Admin**: district, block

The current working tree supports:
- direct entry into the individual climate-metric map/rankings/details workflow; the former composite landing / Overview surface is retired
- a grouped dashboard bundle scope covering exact selector labels like `Thematic - Heat Risk` and `Sector-wise - Health Risk`
- thematic domains for `Heat Risk`, `Heat Stress`, `Drought Risk`, `Extreme Rainfall | Flash Flood Risk`, `Riverine Flood`, `Cold Risk`, and `Sea Level Rise`
- sector-wise bundles for `Agricultural Risk`, `Health Risk`, `Industrial Risk`, `Investment / Financial Risk`, `Infrastructure Risk`, `Asset Risk (Thermal Power Plants)`, `Asset Risk (Hydropower Plants)`, and `Life & Livelihood Loss Risk`
- `Agricultural Risk` is the survivor agriculture bundle; the former `Agriculture & Growing Conditions` thematic bundle is retired and retained only as a legacy alias
- the Sector-wise metric lists live in `DOMAINS` in `config/metrics_registry.py` (CHG-0762) and are offered at district and block level only
- no composite indices: composites were retired from `processed_optimised` (CHG-0757) and their code, rulers and builders removed (CHG-0775/0779); each Thematic or Sector-wise domain lists its individual metrics. The Glance view-model, Glance exports and landing (Overview) code were removed in CHG-0771..0773
- map, rankings, and details flows for district and block
- drill-down-only nationwide behavior for the finest-grain views:
  - `Admin -> Block` requires a selected state
- portfolio workflows for district and block
- domain-based metric navigation under a single `Climate Hazards` pillar (exposure/groundwater domains retained for pipelines but hidden from UI nav)
- retained exposure preparation for district/block units and display-only reference overlays; exposure metric domains are hidden from pillar navigation
- retained offline groundwater district snapshot preparation; its metrics are excluded from dashboard selection and routine optimized publication
- retained hydro boundaries (`basins.geojson`/`subbasins.geojson`) for admin-side hydrology context (basin-outline overlay, crosswalk context); the navigable Hydro spatial family and offline basin/sub-basin climate compute pipeline have been removed
- Aqueduct Water Risk Atlas baseline preparation, basin/sub-basin and district/block transfer, and validation use [standalone offline commands](docs/aqueduct_onboarding_methodology.md#command-reference). Dashboard planning and chart selection exclude the Atlas (CHG-0881). Coastal WRI Aqueduct Floods v2 comparisons are a separate workflow.
- population exposure masters for total population and population density on district/block units
- `population_exposure_2025_raster` display-only overlay support across admin map levels, backed by exported PNG/metadata artifacts rather than the raw TIFF
- rural facilities exposure masters for total/category counts and per-100k people rates on district/block units
- `rural_facilities_density` display-only overlay support across admin map levels, backed by exported category PNG/metadata artifacts
- groundwater district masters for extraction stage, future availability, extractable resource, and total extraction
- actionable polygon crosswalk context and related-unit highlighting from district/block to basin/sub-basin context
- shared reference overlay framework for the river network in admin district/block views sliced by selected district when the river artifact carries a `district_names_clean` column, plus the admin RP-100 flood-depth raster

The crosswalk layer is currently **read-optimized and explanatory**. It is not yet a full weighted transfer engine across spatial families.

**Author:** Abu Bakar Siddiqui Thakur  
**Email:** absthakur@resilience.org.in  
**Primary stack:** Python 3.10+, Streamlit, Pandas, GeoPandas, Folium, Matplotlib, Plotly, Xarray

## Quick reference

- `early_warning/`: standalone rainfall early warning pilot in its own WSL
  environment. Demo page (CHG-0844–0849): `units.csv` (37 Re Sustainability units,
  `load_units()`), `fetch_current.py` (one current run for all units to 15 days: IFS rain and
  surface weather, GFS/GEFS India extracts, raw GRIB kept; CHG-1015), `met_daily.py` (daily
  temperature, humidity, wind, radiation and FAO-56 ET0 per site and member; CHG-1016), `bulletin.py`
  (daily ReEWS 14-day forecast bulletin per site, emails to the outbox; CHG-1018a), `arcgis_forecast.py`
  (forecast_days/run_status tables and forecast_sites points for ArcGIS Online; CHG-1018b), `arcgis_reews.py`
  (ReEWS Dashboard rework and item rename; CHG-1018c), `priority.py` (Prepare now / Heads-up / Watch / Clear
  ranking; tests `tests/test_priority.py`), `community.py` (GHSL ring population, OpenStreetMap
  and IRT rural facilities for the top sites), `vendor/` (Leaflet 1.9.4, BSD-2). `build_page.py`
  builds the Today tab (landing) and "2024: would it have worked?"; performance moved into
  Technical details. `arcgis_publish.py` (CHG-0851) pushes the Today data to one ArcGIS Online
  hosted feature service (8 layers + `daily` table; dry run by default; tests
  `tests/test_arcgis_publish.py`); `ARCGIS_DASHBOARD.md` (CHG-0852) is the Dashboard build sheet; `arcgis_webmap.py` (CHG-0856)
  builds its web map in code (VR styling since CHG-0857, icons in `arcgis_vr_symbols.json`; tests
  `tests/test_arcgis_webmap.py`). CHG-0855: `community._simplify` keeps closed rings (ponds, tanks;
  guard `tests/test_community_simplify.py`). `DISCUSSION_NOTES_20261112.md` consolidates the three-site demo
  direction, experiment findings, daily transfer estimates and deferred
  methodology/retention work (CHG-0843).
  `sites.csv` registers all six active IWM workbook sites;
  `sites.py` loads them; `fetch_forecasts.py` refuses silently incomplete site
  archives; `build_page.py`, `live.py` and `page_template.html` show missing site
  forecasts explicitly. Existing saved replay data cover three sites, pending
  backfill. `early_warning/tests/test_site_expansion.py` covers partial-site,
  empty and all-NaN data. `early_warning/PROVIDER_ACCESS.md` records sourced
  provider access/subsetting research (CHG-0832).
  `cmorph_subset.py` qualifies NCAR point transport; the CMORPH downloader
  extends incomplete site coverage without replacing valid old site-days.
  `replay.py` explicitly excludes sites lacking forecast-cycle coverage from
  scoring. `tigge.py` prepares a small ECDS sample and validates downloaded
  member/grid/value parity without automatic adoption. `gfs.py` fetches paced
  regional deterministic forecasts and writes separate guidance for the page.
  `tests/test_provider_sources.py` and `QUALIFICATION_RESULTS.md` document
  source-specific gates and measured results (CHG-0833–0835).
  `build_page.py` bounds current rainfall display windows to seven days from
  each saved snapshot and recomputes peaks/member counts; regression coverage:
  `tests/test_current_forecast_period.py` (CHG-0838). `ALERT_METHOD_REVIEW.md`
  records 2024 GFS/GEFS archive checks and proposed combined probability-to-action
  methods; no new alert methodology is adopted (CHG-0839).
  CHG-0841: `gfs_history.py` and `noaa_rain_field.py` retrieve bounded historical
  rainfall; `gefs_daily.py` extracts the distinct one-degree daily IRI/CPC GEFS
  product. `calibration.py` fits numpy ridge-logistic candidates;
  `probability_replay.py` evaluates common windows with purged weather-period
  folds; `study_report.py` renders a separate offline comparison. Coverage,
  results and limits: `COMBINED_REPLAY_RESULTS.md`; frozen audit/report:
  `docs/diagnostics/ews_combined_replay_20261112/`; regression checks:
  `tests/test_calibration.py`. The 67-run daily pilot did not support adopting
  the fitted combination; operational files and dashboard are unchanged.

- `tools/diagnostics/plot_wbgt_city_comparison.py`: sole city-tier outdoor WBGT
  figure renderer; paired historical/future panels, fixed city positions, rounded
  shared colour bins and mathtext labels. Canonical PNG/SVG/PDF, audits and
  provenance: `docs/figures/wbgt_city_tiers/`; frozen inputs: its `inputs/` folder.
- `tools/diagnostics/build_city_heat_article.py`: builds the living city heat article
  (`docs/artifacts/city_heat_article/`) from its template and the published block data;
  `--check` reports whether the committed article is current and writes nothing.
- `docs/artifacts/CASE_STUDY_STYLE_GUIDE.md`: layout, type, colour, components, writing rules and
  checks for website case studies; reference page: `docs/artifacts/city_heat_article/`.
- `tools/diagnostics/build_data_centre_case_study.py`: builds the data centre cooling case study
  (`docs/artifacts/data_centre_cooling/`) from its template, `case_study/data_centres/source/` and the published block data.

### Main entry points

CHG-0811 (national coastal direction, ruled 2026-11-06): `tools/coastal/bathtub.py`
is the static connected-and-attenuated inundation method (numpy/heapq core, runs in
the main `irt` env) plus the INCOIS-gap interpolation for the upper estimate.
`tools/coastal/bathtub_calibration.py --spec examples/coastal/bathtub_paradip_calibration.yml`
fits the inland drop rate to retained Paradip SFINCS maps; SFINCS is now the
calibration benchmark, not the production engine. Upper-estimate anchors:
`examples/coastal/incois_esl100_baseline_2025.yml`. Tests:
`tests/test_coastal_bathtub.py`; guide: `docs/coastal/national-bathtub-method.md`.
CHG-0812: `tools/coastal/national_sources.py` (bounded per-tile downloads) and
`tools/coastal/national_run.py` (point levels, tiled flooding with halo, block/district
tables, riverine co-exposure flag from `jrc_flood_extent_rp100`). Spec:
`examples/coastal/national_odisha.yml`; tests: `tests/test_coastal_national_run.py`;
guide: `docs/coastal/national-odisha-pilot.md`. Outputs are scratch-only; nothing is
published to `processed_optimised` yet. `domain_sources.py` now imports netCDF4 lazily
and `crop_raster` takes an optional bounds validator.
CHG-0956: `national_run` spec key `flood_mode` (`max_surface` default | `local_level`);
`bathtub.local_level_flood` floods each cell against its own nearest COAST-RP level with
connected-components connectivity (Kulp & Strauss 2019); `national_india.yml` uses it.
CHG-0957: `local_level_interp` (`nearest` | `shepard`); `national_run.shepard_weights`,
`coarse_level_weights`, `smooth_local_level` blend point levels smoothly (1 deg + weak 2 deg).
CHG-0959: spec `exclude_points` (`flag_excluded_points`, `used_points`); `national_india.yml`
leaves out Hooghly-estuary points 18310/18312 (yearly level 1.15 m below the Diamond Harbour tide).
CHG-0961: `national_run` spec `terrain_adjustment` (`apply_terrain_adjustment`); `tools/coastal/build_terrain_adjustment.py`
builds an ICESat-2 (GLL_DTM v2) terrain correction field; `examples/coastal/national_india_terrain_sensitivity.yml`
(sensitivity run only; v8 settings since CHG-1259). Evidence: `docs/coastal/evidence/dem_test_20261124/`,
`docs/coastal/evidence/national_india_20261225_v8_terrain/`.
CHG-1267: `national_run` spec `return_periods` and `bounds` (`level_runs`), packed boundary water (`pack_seeds`), `--resume`
(`check_resumable`); `examples/coastal/national_india_return_periods.yml`; `tests/test_coastal_return_periods.py`; evidence
`docs/coastal/evidence/national_india_20261227_return_periods/`.
CHG-1253: `national_run.people_grid` places each population cell's people on its land cells only (Kulp & Strauss
2019); `tools/coastal/recount_people.py` recounts people for a finished run from its saved depths. Tests:
`tests/test_coastal_people.py`; tables: `docs/coastal/evidence/national_india_20261123_v6_people/`.
CHG-1254 (coastal; run v7): `bathtub.tide_correction`, `override_uplift`, `wet_open_water`; `national_run` runs tiles in
parallel, can re-flood only changed tiles (`reuse_run`) and tabulates from the saved rasters (`tabulate`); block areas in
EPSG:6933. CHG-1256 (run v8): `tide_correction` along longitude and `in_upper_gap`, `national_run.level_weights`/`local_level`
(`level_regions`); evidence `docs/coastal/evidence/national_india_20261225_v8/`. Tests: `tests/test_coastal_v7.py`; v7 evidence: `docs/coastal/evidence/national_india_20261224_v7/`.
CHG-0815: `tools/coastal/reference_check.py` compares national-run district areas
with WRI Aqueduct coastal maps; the Odisha reference comparison (Aqueduct, tide-gauge
return levels, Paradip datum) is in `docs/coastal/national-odisha-pilot.md` and
`docs/coastal/evidence/national_odisha_20261106/reference_comparison/`.
CHG-0813a: Kerala test (`examples/coastal/national_kerala.yml`; guide
`docs/coastal/national-kerala-test.md`). Geoid/mean-sea-surface windows now live per
region under `national_sources/reference/<bounds>/` (`national_run.reference_dir`);
DeltaDTM tile downloads retry after clearing incomplete folders.
CHG-0816: lower-estimate check (COAST-RP vs GTSM-ERA5-E and UHSLC gauges) in
`docs/coastal/national-bathtub-method.md`; evidence and reproducing script in
`docs/coastal/evidence/lower_estimate_check_20261106/`. Two estimates kept as they are (user ruling).
CHG-0813: all-India spec `examples/coastal/national_india.yml` (96 tiles, 13 coastal
states/UTs). Lakshadweep, which has no COAST-RP point, uses flagged island copies of
point 9804 (`proxy_points` in the spec, `national_run.proxy_points`; `levels.csv`
columns `proxy_of`, `proxy_site`, `proxy_distance_km`). Region windows may be up to
32 degrees (`national_sources.MAX_WINDOW_DEG`); `admin_raster` burns only blocks near each tile.
CHG-0813b: `tools/coastal/review_maps.py` renders per-state review maps of a national run (scratch output).
CHG-0813c: optional `national_run` spec blocks `mdt_outlier` (neighbour-median replacement of
mean-sea-level offsets; `levels.csv` keeps `msl_above_geoid_raw_m`, `msl_offset_replaced`),
`separate_areas` (Rann of Kutch, `examples/coastal/rann_of_kutch_osm.geojson`, OSM ODbL; main
`flooded_*` columns exclude it, `separate_flooded_*` columns hold it), `population` (WorldPop 2025;
`flooded_people__*`) and `comparison_runs` (annual flood with/without the inland drop). Climate
Central (Kulp & Strauss 2019) comparison: `docs/coastal/evidence/climate_central_comparison_20261107/`.
Results guide: `docs/coastal/national-run.md`; compact outputs in `docs/coastal/evidence/national_india_20261107/`.
CHG-0813d: `national_run.run` passes water between tiles (stored int16-cm edge surfaces under
`<work_dir>/surface/`, re-run passes until nothing changes; `bathtub.with_boundary_seeds`), so a
tiled run equals one global run, including runs without the inland drop. Spec adds
`exchange_max_passes` and 100-year no-drop comparison runs matching Climate Central's Coastal Risk
Screening Tool; regional side-by-side maps and matching links:
`docs/coastal/evidence/climate_central_comparison_20261107/compare_regions.py`.
CHG-0813e: `tools/coastal/webmap.py` builds an interactive Leaflet map of a national run (`<work_dir>/webmap/`, scratch).
CHG-0819: national coastal method switched to Climate Central's published connected bathtub with no inland
drop (`rate_m_per_km: 0.0` in `examples/coastal/national_india.yml`; user ruling 2026-11-10); both water levels kept;
the 0.2 m/km Paradip calibration is retired (documented in `docs/coastal/national-bathtub-method.md`).
CHG-1035: consolidated step-by-step method of the v6 national coastal run, for internal review: `docs/coastal/method-step-by-step.md`.
CHG-1132: illustrated HTML technical note on the connected bathtub, Kulp & Strauss (2019) and the IRT v6 differences: `docs/coastal/bathtub-technical-note.html` (self-contained; figures are inline SVG).
Coastal module status (CHG-0814): reused by the national run: `deltadtm.py`,
`domain_sources.py`, `ar6.py`, `validation_metrics.py`, and `pipeline.write_cog` /
`pipeline.administrative_statistics`. Frozen benchmark (rerun only for a new SFINCS
check site): rest of `pipeline.py`, `real_pilot.py`, `synthetic.py`, `fetch_solver.py`,
`paradip_pilot.py`. Retired, completed experiments: `grid_diagnostics.py`,
`reference_cases.py`, `controlled_cases.py`, `domain_diagnostics.py`. The rejected
CHG-0807 case `delta_rp100_32km` stays rejected as a known limitation; not pursued.

CHG-0807: `tools/coastal/domain_sources.py` acquires bounded native windows for
domain tests via cached, budgeted raster ranges, GEBCO DAP subsetting and a
loopback DTU NetCDF range relay; no global dataset or vertical conversion.
`tools/coastal/domain_diagnostics.py` exposes `check`, `build`, `run`, `report`,
`retain` with `--spec examples/coastal/paradip_domain_diagnostics.yml`. It tests
32/40 km domains against completed 24 km high-level/DeltaDTM parents, freezing
inner terrain/roughness/marine inputs and the prescribed waveform, maintaining
fixed admin selection and a 15 km reporting square. Pairwise common-land area,
weighted wet-union depth errors, support partitions and wet-edge counts are
reported separately; scientific gates remain independent. Tests:
`tests/test_coastal_domain_diagnostics.py`; guide:
`docs/coastal/paradip-domain-diagnostics.md`.

CHG-0804–0806: `tools/coastal/controlled_cases.py` exposes `check`, `build`,
`run`, `report`, `retain` for explicit single-ingredient changes to the completed
no-added-SLR parent. Specs: `examples/coastal/paradip_forcing_ladder.yml`,
`paradip_terrain.yml`, `paradip_channel_beds.yml`. Numerical water-level
sensitivities have null return periods; held-out pixel-depth interpolation is
tested on common valid land. Alternative terrain replaces only covered active
land; counted gaps explicitly retain the baseline. Channel cases change only
previously assumed marine beds, preserving masks, roughness and land elevations.
`tools/coastal/deltadtm.py` retrieves selected official v1.1 archive members via
strict budgeted HTTP ranges and records CRC, hashes, ETags and native metadata;
no Earth Engine credentials required. Tests: `test_coastal_controlled_cases.py`,
`test_coastal_deltadtm.py`. Guide/evidence: `docs/coastal/paradip-priority-followup.md`.

CHG-0803: `tools/coastal/reference_cases.py` exposes `check`, `build`, `run`,
`report`, `retain` with `--spec examples/coastal/paradip_reference_cases.yml`.
It reuses the verified CHG-0799 baseline's spatial inputs for no-added-SLR
RP100, tide-only (null return period) and RP1 experiments; records immutable
source/config identities, compares common valid land separately from support
changes, and retains selected COGs/admin tables/receipts/logs. The pipeline
defaults to projected SLR; explicit `sea_level_mode: no_added_slr` requires a
1995–2014 reference and `reference_sensitivity` purpose. CSVs/COGs identify
forcing kind and SLR mode. Guide: `docs/coastal/paradip-reference-cases.md`;
tests: `tests/test_coastal_reference_cases.py`. No scientific gate is relaxed.

Offline coastal pilot (CHG-0785): `tools/coastal/pipeline.py` exposes `validate`,
`prepare`, `run`, `postprocess` with `--config`. Uses HydroMT-SFINCS 1.2.1 and
an explicitly checksum-pinned real SFINCS binary. Physical four-neighbour coastal
domain; strict shared vertical reference; AR6 target-minus-event-baseline SLR;
full time-resolved boundary forcing; maximum-land-depth/extent COGs and direct
pixel-intersection block/district CSV statistics with coverage/QC. `ar6.py`
normalizes local regional AR6 NetCDF; `synthetic.py` creates a 240-cell test;
`fetch_solver.py` retrieves the verified official Linux AMD64 solver image.
Configuration/environment: `examples/coastal/`; instructions, functional evidence
and historical-pilot validation procedure: `docs/coastal/`;
tests: `tests/test_coastal_pipeline.py`. Outputs stay under the configured work
directory; no runtime metric/registry or dashboard publication. Production
Paradip inputs and scientific validation remain outstanding.

CHG-0792 adds `tools/coastal/paradip_pilot.py` (`init`, `preflight`) and
`capture_reference.cjs` for a bounded real-data Paradip/Climate Central extent
study. Source DSM is checksum-pinned and cropped separately from model-ready
terrain; full LGD admin polygons, reporting ROI and a provisional envelope are
staged with provenance. Readiness requires core validation and a documented
scientific audit; current status is `BLOCKED_INPUTS`, with no real simulation.
Guide: `docs/coastal/paradip-map-pilot.md`; tests: `tests/test_paradip_pilot.py`;
audit template: `examples/coastal/paradip_scientific_audit.json`. The public
reference image is qualitative, not a georeferenced flood raster.

CHG-0794 records bounded real-source qualification in
`docs/coastal/paradip-source-qualification.md`, with compact findings under
`docs/coastal/evidence/source_qualification_20261103/`. Native WorldCover,
GEBCO 2026 elevation/TID, DTU21 and EGM2008 windows and the exact AR6 SSP585
regional member remain in ignored scratch. The existing AR6 adapter worked
on Paradip 1161; 26 artifact checks passed. COAST-HG/DeltaDTM file retrieval and
scientific reference reconciliation remain outstanding; no real simulation.

CHG-0795: `docs/coastal/paradip-input-reconciliation.md` and
`docs/coastal/evidence/input_reconciliation_20261103/` record a retrieved GEDTM30
v1.2 terrain/mask alternative, 15 artifact checks, channel-support screening,
PSMSL baseline coverage and pinned COAST-HG download identifiers. Hydrograph
retrieval, reference reconciliation and numeric channel-bed treatment remain
unfinished. Existing model code/configuration and the earlier evidence are unchanged.

CHG-0796: `docs/coastal/paradip-hydrograph-alternatives.md` and
`docs/coastal/evidence/hydrograph_alternatives_20261103/` record a downloaded
GTSM-ERA5-E statistics file, nearby RP100 candidates, actual GESLA regional API
queries and alternative hydrograph access/reference routes. Peaks are not event
hydrographs; CDS requires free account/licence acceptance. Gauge incompleteness
does not make COAST-HG or a complete observed baseline mandatory. No model run.

CHG-0797: `docs/coastal/paradip-cds-retrieval.md` and
`docs/coastal/evidence/cds_preparation_20261103/` preserve live CDS schemas,
constraints, candidate October-1999 request JSON, anonymous resource estimates,
12 request checks and an isolated HTTP-client dependency lock. Reanalysis v3
supports total/surge; tide/annual means use separate v1 selections. No regional
request filter or archive byte size verified; no authenticated retrieval yet.

CHG-0798: `docs/coastal/paradip-cds-retrieval-results.md` and
`docs/coastal/evidence/cds_retrieval_20261103/` record actual CDS hourly/ten-minute
October-1999 water levels and annual mean fields (1986–2014), native-source QC,
regional diagnostic CSVs and a figure. Provider multipart checksum semantics
were verified. Nearest-point five-day window is complete; RP100 event fidelity,
absolute datum adoption, channel treatment and a real SFINCS run remain outstanding.

CHG-0799 adds `tools/coastal/real_pilot.py` (`normalize-coast-rp`, `check`, `build`,
`run`, `report`), `examples/coastal/paradip_experiment.yml` and
`tests/test_coastal_real_pilot.py`. It consumes hash-pinned acquired native
terrain/water, GEBCO, DTU21/geoid, CDS tide/surge/annual fields, an independently
retrieved author COAST-RP table and AR6; builds explicit sensitivity cases and
executes the existing stage APIs. Core `pipeline.py` adds coast-connected initial
states, explicitly gated unresolved-reference experiments, propagated quality
labels, bounded depth roundoff diagnostics and all-step wet duration to identify
censored shallow maxima. `depth_validity.tif` distinguishes those NoData cells
from true dry zeros. Ten real runs, 134 tests and 161 output checks passed;
100/200 m wet-area sensitivity is 46%, so the finest-tested export is marked
`GRID_NOT_CONVERGED`. No scientific/observational validation or dashboard publication.
Guide and retained evidence: `docs/coastal/paradip-experiment.md` and
`docs/coastal/evidence/paradip_experiment_20261103/` (including a candidate COG/CSV
package, comparison HTML/images, source/solver receipts and per-case logs).

CHG-0800: `tools/coastal/grid_diagnostics.py` (`build`, `run`, `report`) and
`examples/coastal/paradip_grid_diagnostic.yml` add a frozen-input nested-grid
control and conservative shared/lost/gained-land flood-area accounting.
Original CHG-0799 cases remain immutable; the control uses the same pinned
solver and exports its own COGs/tables. Tests:
`tests/test_coastal_grid_diagnostics.py`; guide/evidence:
`docs/coastal/paradip-grid-diagnostics.md` and
`docs/coastal/evidence/grid_attribution_20261103/`. This is attribution, not
proof of grid convergence, resolved references or observational validation.
Measured controlled area change is +2.97% (13.48 → 13.88 km²); the native-input
100 m result remains 7.27 km². Seven invariants, 15 output checks and 156 coastal
tests passed. Narrow `.gitignore` exceptions retain both small selected COG packages.

CHG-0801: `tools/coastal/validation_metrics.py` supplies gap-preserving metre
error/gauge/maximum-depth and area-weighted extent scores using the existing
project gates. `tests/test_coastal_validation_metrics.py` tests QC, clocks,
missing support, independent-mark identifiers, peak concealment and zero-flood
edge cases. Source qualification and numerical p90 review are retained under
`docs/coastal/evidence/scientific_validation_20261103/`; guide and unsent data
request: `docs/coastal/paradip-scientific-validation.md` and
`docs/coastal/paradip-validation-data-request.md`. Actual historical observations,
absolute datum/geometry resolution, native-grid convergence, a tested historical
mode and scientific signoff remain outstanding; no observed skill is claimed.

CHG-0802: documentation-only consolidated report through CHG-0801 at
`docs/coastal/progress-report-20261104.md` and its self-contained printable HTML
counterpart. Covers pipeline/data preparation, 11 real-data simulations, test
evidence, uncertainty/validation status and recommended continuation. No new
model execution, scientific scoring or methodology change.

| Command | Purpose |
|---------|---------|
| `python -m tools.diagnostics.wbgt_route_b_pilot --build` | Build the offline ACCESS-CM2 grid-first outdoor WBGT working pilot from signed completed outputs; HTML selectors/charts and CSV exports under `docs/diagnostics/wbgt_outdoor_route_b_pilot/working_pilot/`. Default plans only. No climate computation, second-model dependency or production publication (CHG-0654). |
| `streamlit run main.py` | Launch dashboard from root entrypoint |
| `python -m tools.data_acquisition.uhe_daily --sample --dry-run` | Plan bounded diagnostic UHE-Daily reference acquisition for outdoor WBGT Route B; no network or writes by default. `--download` uses validated HTTP ranges and a transfer cap, writes atomic native-grid NPZs with provenance/QC, and verifies cached days on resume. `--verify` checks selected local dates without network or writes. Programme: `docs/wbgt_outdoor_route_b.md`; contracts: `tests/test_uhe_daily.py`. No pilot compute or production publication. |
| `python -m tools.diagnostics.wbgt_route_b_reference --help` | Native UHE support QC and separate CarbonPlan published-footprint reproduction control (CHG-0649); results and frozen specification under `docs/diagnostics/wbgt_outdoor_route_b_reference/`. |
| `python -m tools.diagnostics.wbgt_route_b_prepare --stage support` | Plan conservative native-UHE/NEX/admin support, reference reduction or local driver extraction; `--run` writes signed resumable diagnostic inputs (CHG-0650). `--states all` / `--models all` select the national roster and the 18-model ingestible ensemble; `--workers N` shards the reference and driver stages (CHG-0656). |
| `python -m tools.diagnostics.wbgt_route_b_run --help` | Pinned-environment paired QDM/sun pilot: `--smoke`, `--probe`, or explicit `--run`; kernels in `wbgt_route_b.py`. Preserves native calendars, held-out validation, excluded roster units and distinct count/max estimands (CHG-0650). `--grid-first-only` drops the regional-series comparator and its dense day-by-unit arrays (CHG-0658). |
| `python -m tools.diagnostics.wbgt_route_b_elevation` | Plan the national Route B cell-elevation table; `--run` fetches CarbonPlan's published `inputs/elevation.zarr` chunk-wise and writes `elevation_cells.csv` plus provenance. Reproduces the pilot's cells exactly; IRT's GMTED field is deliberately not substituted (CHG-0657). |
| `python -m tools.diagnostics.wbgt_route_b_fit` | Shard the grid-first QDM fit: `--prepare` writes per-cell reference/shade series once, `--fit --shard k/N` memory-maps them and writes the cell caches the assembling run consumes, `--status` counts them and `--prune-stale` clears caches left by a signature change (dry run unless `--apply`) (CHG-0659). |
| `python -m tools.diagnostics.wbgt_route_b_campaign` | Drive the 18-model national roster through a resumable staged queue: preflight, drivers, prepare, fit, verify, assemble, validate. Records per-stage exit codes, logs, timings and measured series-per-hour; a lock refuses a second concurrent launch and a failed validation stops the queue advancing. Orchestration only, deliberately outside the shared cache signature. Default plans only (CHG-0662). |
| `python -m tools.diagnostics.wbgt_route_b_validate --model-dir <DIR>` | Read-only release gate for one assembled model: roster completeness, excluded units missing rather than zero, threshold bounds and monotonicity, count-first versus series estimand distinctness, held-out skill with named geographic outliers, and the measured day-366 leap exposure behind xclim's dayofyear warning (CHG-0663). |
| `python -m tools.pipeline.publish_route_b_outdoor` | Convert the validated Route B assembly into the production `processed/<slug>` tree for the five additive `wbgt_outdoor_route_b_*` slugs. Refuses a partial roster, a failing validation report or mixed per-model eligibility. Counts stay fractional cell-first exceedance days; excluded units keep missing values. Writes the per-unit yearly, period and yearly-ensemble CSVs plus the per-state `support_coverage` table for exports and diagnostics. The three columns needed to explain a blank unit (`support_coverage`, `support_gap_kind`, `exclusion_reason`) also travel in the master, because nothing in the application reads that table (CHG-0669, CHG-0674). Stage `--processed-root` on a local filesystem: measured 36 small files/s to the data drive against 636 to C:. Default plans only (CHG-0664). |
| `python -m tools.diagnostics.wbgt_route_b_exposure` | Predict the QDM application-window missingness of any model from input screening alone, without fitting it: reports lost unit-years by scenario, window, admin level and state, and the resulting ensemble thinning per unit. Verified exact against both fitted models (CHG-0667). |
| `python -m tools.diagnostics.wbgt_route_b_report` | Plan completed-pilot summaries; `--run` writes complete-period metrics, aggregation gaps, support-labelled W1 comparisons and measured cost evidence (CHG-0650). |
| `python -m tools.diagnostics.wbgt_route_b_finish` | Plan sequential pilot completion; `--run` waits for local inputs, verifies, probes cost, computes both models and reports with atomic status/logs. No network, national scale-out or publication (CHG-0650). |
| `python docs/diagnostics/wbgt_outdoor_route_b_pilot/scripts/recover_solar_precision.py` | Read-only cache-recovery plan; `--run` audits the solar-only change from 9979326 and migrates matching QDM signatures without changing numerical arrays, preserving original timings (CHG-0651). |
| `python docs/diagnostics/wbgt_outdoor_route_b_pilot/scripts/finish_recovery.py` | Plan the specific audited solar-failure recovery; `--run` validates completed ACCESS outputs, cost-gates/runs CMCC, reports and writes the stratified `REVIEW.md` through `scripts/review_results.py`. Offline, locked, bounded, diagnostic-only (CHG-0651). |
| `streamlit run india_resilience_tool/app/main.py` | Launch dashboard from package entrypoint |
| `python -m tools.docs.snapshot_guidance_note --dry-run` | CHG-1271: download the live Technical Guidance Note and print its section headings; without `--dry-run`, write the Markdown snapshot `india_resilience_tool/assistant/technical_guidance_note_live.md` that Ask IRT's `read_guidance` quotes (review the diff before committing) |
| `python -m tools.docs.build_technical_note_html --help` | Build the committed self-contained `Read the Docs` dashboard HTML asset from `docs/technical_guidance_note.md`, approved figure callouts with visible numbered captions, and vendored KaTeX |
| `python -m tools.docs.build_validation_presentations --dry-run` | Validate archived exploratory Telangana PNGs and prepare Taylor panels and the annotated rainfall presentation (not embedded in the current guidance note); omit `--dry-run` to write the four SVG assets |
| `python -m tools.runs.prepare_dashboard --help` | Show the canonical dashboard-ready prep command for climate, population, groundwater, state-scoped JRC flood depth, validation, and full package workflows, including level-aware climate readiness, optimized refresh, and final readiness verification |
| `powershell -ExecutionPolicy Bypass -File tools/runs/refresh_dashboard_climate_bundles.ps1 -State Telangana -Level all` | Refresh active admin dashboard climate bundles for district and block by computing only the thematic and sector-wise domain metrics, then rebuilding masters, the derived `r95p_interannual_variability`, optimized artifacts, precomputed area-weighted state headline values, and strict parity reports. Optional `-Bundle "<name>"` scopes the run to named dashboard bundle(s); compute is incremental (`--skip-existing`) by default with opt-in `-Overwrite`/`-OverwriteMetrics`; masters rebuild freshness-aware via compute completion markers; `-Workers` is opt-in; parity is audited once. Compute→master→derived run per-bundle with fail isolation (C2), then one union optimized+audit pass over the succeeded bundles; on any failure optimized+audit is skipped by default (non-zero exit) unless `-AllowPartialPublish` publishes the succeeded subset with a `*_partial_run.json` manifest. Per-task compute failures (CHG-0059; the compute CLI exits 0 on task — vs ensemble — failures) are surfaced as warnings, a RUN SUMMARY block, and a `*_compute_failures.json` sidecar without blocking publish; pass `-FailOnComputeError` to escalate any bundle with compute failures to a bundle failure |
| `powershell -ExecutionPolicy Bypass -File tools/runs/refresh_dashboard_riverine_flood_bundle.ps1 -State Maharashtra` | Refresh the full admin Riverine Flood bundle for one state from the default strict RP-100 source manifest (`D:/projects/irt_data/jrc_raw_new/source_manifest.json`): state-scoped JRC flood-depth masters, state-scoped optimized artifacts for `jrc_flood_extent_rp100` and `jrc_flood_depth_rp100`, and a strict scoped parity audit. `-PlanOnly` prints the exact commands without running them |
| `powershell -ExecutionPolicy Bypass -File tools/runs/rebuild_jrc_rp100_national.ps1` | Run the Flag C national RP-100 rebuild across every state not yet built against the strict source manifest (derived from each state's QA `run_summary.csv`; `-States` overrides, `-IncludeStrict` forces all 36). Logs per-state status/elapsed to CSV and continues past failures. In-place `-Overwrite` with no rollback — stop the Streamlit app first. `-PlanOnly` prints the exact per-state commands without running them |
| `python -m tools.pipeline.build_r95p_interannual_variability --help` | Build the `r95p_interannual_variability` district/block masters (per-period CV of annual R95p for each model, published as ensemble mean and median (CHG-1041), plus a historical baseline on the Rx5day/CDD epoch) under `processed/r95p_interannual_variability/<state>/`; run by `prepare_dashboard dashboard-package` after the climate masters (CHG-0778) |
| `python -m tools.optimized.build_processed_optimised --help` | Build the compact `processed_optimised` runtime bundle from the legacy `processed/` tree, with scoped `--overwrite`, optional exact-target `--prune-scope`, destructive `--full-rebuild`, optional admin `--state` scoping, opt-in shared-admin artifact rebuilds, optional scoped `--report-path`, optional admin `--level` filtering (`district`/`block`), `--workers` overrides, and nested terminal progress bars |
| python -m tools.optimized.audit_processed_optimised_parity --help | Audit processed_optimised with optional level/admin-state filtering, state-scoped report paths, and strict block yearly-model checks via require-block-yearly-models plus strict. Warning-severity issues (e.g. an absent precomputed `state_values` table) are non-fatal unless `--strict` |
| `python -m tools.optimized.build_state_values --help` | Precompute area-weighted state headline values per `(metric, scenario, period, stat)` into `processed_optimised/metrics/<slug>/state_values/admin/<level>/all_states.parquet`; parity with the live KPI by construction (shared canonical merge + `analysis.area_weighting`), enabling a real Position-in-India rank. Count stats (`n_models`) aggregate as the **minimum over units that published a value**, not an area-weighted mean, which would publish a fractional count of models (CHG-0673). Run automatically by `prepare_dashboard` between the optimized build and the parity audit |
| `python -m tools.diagnostics.wbgt_method_validation --self-test` | Stage A validation of the Tier-2 outdoor-WBGT method against hourly Liljegren physics on ARCO-ERA5, before any NEX download (CHG-0538) |
| `python -m tools.diagnostics.wbgt_deployed_vs_reference --self-test` | Compare IRT's deployed WBGT formulations against the Liljegren (outdoor) and Bernard (indoor) references recommended by Lemke & Kjellstrom (2012), separating formula error from daily-mean aggregation error (CHG-0546) |
| `python -m tools.diagnostics.wbgt_tier2_probe --dry-run` | Test whether the proposed Tier-2 sun adjustment fixes outdoor WBGT, scoring the chain in eight variants -- including CarbonPlan's RH-at-tasmax humidity and frozen wind -- against hourly Liljegren on the cached six-site ERA5 series (CHG-0553, CHG-0554) |
| `python -m tools.diagnostics.wbgt_carbonplan_crosscheck --dry-run` | Cross-check IRT's published WBGT >= 32 C day counts against CarbonPlan extreme-heat v1.0 by distribution shape (CHG-0544) |
| `python -m tools.diagnostics.wbgt_era5_grid_download --dry-run` | Fetch one hourly ERA5 day over a lat/lon box from Copernicus CDS, supplying the gridded driver for the WBGT method comparison (CHG-0550) |
| `python -m tools.diagnostics.wbgt_era5_grid_compare --dry-run` | Score IRT's deployed WBGT formulas against Liljegren and Bernard per 0.25 deg cell, separating formula error from daily-mean aggregation error (CHG-0550) |
| `python -m tools.diagnostics.wbgt_era5_grid_maps --dry-run` | Render the gridded WBGT comparison as spatial maps: each IRT field beside its reference, the biases and their drivers (CHG-0551, CHG-0552) |
| `python -m tools.diagnostics.wbgt_outdoor_feasibility --self-test` | Milestone-1 feasibility test of whether daily climate inputs can support a daily-maximum open-sky WBGT: physical Liljegren on a within-day reconstruction, scored against an audited hourly ERA5 reference with predeclared daily and count gates (CHG-0603) |
| `python -m tools.diagnostics.wbgt_outdoor_selection --self-test` | Milestone-2 method selection for the reconstructed open-sky WBGT: two new within-day wind candidates, a wind oracle, a reference-timing sensitivity, a CarbonPlan-style comparator, a matched-period NEX comparison and a conditional QDM trial, all against milestone 1's imported gates (CHG-0609) |
| `python -m tools.diagnostics.wbgt_outdoor_humidity --self-test` | Milestone-3 humidity-consistency experiment for the reconstructed open-sky WBGT: one input-consistent daily-RH formulation under the two existing wind treatments, scored against both reference treatments at all six sites with milestone 1/2 gates imported, ending in a pilot decision (CHG-0615) |
| `python -m tools.diagnostics.wbgt_outdoor_pilot --dry-run` | Milestone-4 engineering pilot for the reconstructed open-sky WBGT: the frozen W1 method run on actual NEX cells in Kerala, Rajasthan and Himachal Pradesh, aggregated grid-first to districts and blocks, with parity against the milestone-2 path proved before scaling and all outputs diagnostic-only (CHG-0620) |
| `python -m tools.diagnostics.wbgt_outdoor_pilot_qc --dry-run` | Milestone-4b input-quality, elevation, coverage and geometry follow-up to the engineering pilot: investigates the `hurs > 100 %` and `tasmin > tasmax` source records, acquires GMTED2010 cell elevations, and runs the frozen W1 method four ways (strict/sea-level, RH-treated, elevation-aware, both) with common-support comparison, coverage classification and independent geometry checks. Diagnostic-only; writes only under `docs/diagnostics/wbgt_outdoor_pilot_qc/` and `scratch/wbgt_outdoor_pilot_qc/`. |
| `python docs/diagnostics/wbgt_outdoor_carbonplan_compare/scripts/extract_and_compare.py --help` | Reproduce the bounded Kochi 2005 comparison of IRT W1 against CarbonPlan's released ACCESS-CM2 historical daily outdoor WBGT. Follow with `compute_city_series.py` and `render_figures.py` from the same evidence directory. Geometry, daily series, source identities, results and limitations are in `docs/diagnostics/wbgt_outdoor_carbonplan_compare/` (CHG-0628). |
| `python docs/diagnostics/wbgt_outdoor_carbonplan_multicity/scripts/compare_multicity.py --help` | Reproduce the five-city, three-year ACCESS-CM2 published CarbonPlan versus W1 outdoor-WBGT comparison. Follow with `summarize_and_plot.py`; daily evidence, threshold disagreements, seasonal charts and limitations are in `docs/diagnostics/wbgt_outdoor_carbonplan_multicity/` (CHG-0630). |
| `python docs/diagnostics/wbgt_outdoor_carbonplan_reproduction/scripts/prepare_inputs.py --help` | Reproduce published CarbonPlan outdoor WBGT from its own pinned code at Kochi, Bikaner and Shimla for 2005/2007/2009. Follow with `reproduce.py` then `summarize.py` in the pinned Python 3.10 environment; `contract_checks.py` runs the scoring-gate checks. Matches all threshold counts at 9/9 city-years to <= 7.1e-5 degC, against W1's 0.80-2.62 degC, and attributes W1's sign-flipping error to the omitted QDM bias correction. Also records a timestep inconsistency in CarbonPlan's published radiation wiring. Contract, write-up and evidence index are in `docs/diagnostics/wbgt_outdoor_carbonplan_reproduction/` (CHG-0631..CHG-0636). |
| `python docs/diagnostics/wbgt_shade_carbonplan_kerala/scripts/prepare_inputs.py` | Pilot of CarbonPlan's shade WBGT method inside IRT for Kerala (ACCESS-CM2, historical) with area weights instead of population weights. The QDM is applied per CarbonPlan unit (86 regions + 63 cities) against UHE-Daily, then mapped to districts and blocks by area. Run with the IRT env, then `run_pilot.py` in the pinned Python 3.10 env, then `compare.py`. Population-weighted wiring check reproduces published counts exactly. Versus `shade-peak-v1`: annual mean +0.22 degC, `days_ge_28` +40 d/yr, `days_ge_30` +10 d/yr, unit-rank Spearman 0.46-0.67. Diagnostic-only; writes under `docs/diagnostics/wbgt_shade_carbonplan_kerala/` and `scratch/carbonplan_kerala/` (CHG-0639..CHG-0642). `--weights population` reproduces CarbonPlan's published series in all 149 units (counts exact to threshold-boundary noise) and moves Kerala results by <=0.002 degC / <=0.43 d/yr (CHG-0643). |
| `python docs/diagnostics/wbgt_shade_carbonplan_validation/scripts/prepare.py geometry` | Held-out validation of CarbonPlan's shade-WBGT method before any decision to replace `shade-peak-v1` (CHG-0645..CHG-0648). The contract is `SPEC.md`, frozen before scoring, with dated amendments. Stages: `prepare.py` geometry/plan/fetch/drivers/crosswalk (irt env; 2 GB transfer ledger); `run_validation.py fidelity|holdout` (pinned py3.10, xclim 0.44.0); `score.py`; `transfer.py`; `plots.py`. Fidelity G1-G3 pass (141/149 historical units exact, every flip explained; both SSP2-4.5 windows reproduced). Training on 1985-1999 and testing 2000-2014 against UHE-Daily improves the seasonal cycle and >=28/30 degC counts in Kerala, Rajasthan and Himachal Pradesh (ACCESS-CM2, CMCC-CM2-SR5); Rajasthan >=32 degC worsens (+5-6 d/yr); p99 is mixed. QDM values depend on the application window. Recommendation: proceed conditionally. Pure logic: `tools/diagnostics/wbgt_shade_cp_validation.py`; tests: `tests/test_wbgt_shade_cp_validation.py`. Diagnostic-only; writes under `docs/diagnostics/wbgt_shade_carbonplan_validation/` and `scratch/carbonplan_shade_validation/`. |
| `python -m tools.diagnostics.wbgt_shade_cp_pilot <stage>` | Bounded CarbonPlan shade-WBGT pilot (CHG-0652..CHG-0655), not a release and not a method selection: Kerala, Rajasthan, Himachal Pradesh x ACCESS-CM2, CMCC-CM2-SR5 x historical, SSP2-4.5. Frozen method `docs/diagnostics/wbgt_shade_carbonplan_pilot/METHOD.md`; findings in that directory's `README.md`. Writes the four `wbgt_shade_stull_*` slugs in IRT's yearly/periods CSV layout under `scratch/carbonplan_shade_pilot/processed/` with signature `carbonplan-shade-pilot-v1:...`, which the stock shade-signature guard refuses. Admin units with unresolved CarbonPlan polygon overlap are written as NaN with `pilot_exclusion_reason`. Two models are not a release ensemble. |
| `python -m tools.diagnostics.heat_stress_gridfirst_parity --help` | Compare legacy polygon-mean-first vs Heat Stress v2 grid-first CSV extracts for pilot diagnostics, including deltas, rank shifts, and top movers |
| python -m tools.diagnostics.list_optimized_yearly_metrics --help | List optimized metrics with yearly artifacts for a selected level/state; format args emits repeated metric flags for recovery runs |
| `python -m tools.pipeline.build_master_metrics` | Rebuild admin (district/block) master CSVs |
| python -m tools.pipeline.compute_indices_multiprocess --help | Show compute-pipeline options, including yearly-cleanup-policy {default,preserve,delete_after_ensemble} for per-model yearly CSV retention |
| `python -m tools.pipeline.compute_indices_multiprocess --level district --metrics <slug>` | Build district outputs |
| `python -m tools.pipeline.compute_indices_multiprocess --level block --metrics <slug>` | Build block outputs |
| `python -m tools.pipeline.build_spatial_weights --help` | Build private Heat Risk v2 grid-first spatial-weight caches under `processed/_internal/spatial_weights/`; the builder resolves defaults from the effective `--data-dir`, skips valid existing caches, and requires `--overwrite` to replace stale ones |
| `python -m tools.pipeline.compute_indices_multiprocess --level district --metrics spi3_max_spell_lt_minus1` | Build a Drought Risk v2 grid-first admin metric; the active bundle's six event/spell slugs and `spi3_count_months_lt_minus1` now use admin district/block grid-first paths |
| `python -m tools.pipeline.compute_indices_multiprocess --level district --metrics pr_max_1day_precip` | Build an Extreme Rainfall v2 admin grid-first metric; private annual grids plus `p95` / `p99` percentile thresholds are persisted under `processed/_internal/extreme_rainfall/` |

CHG-0038 scope note: `jrc_flood_depth_index_rp100` and `r95p_interannual_variability` remain unchanged and out of scope.
| `python -m tools.subbasin_shp_explore --help` | Inspect/repair/export hydro boundaries |
| `python -m tools.geodata.build_district_subbasin_crosswalk --overwrite` | Build district ↔ sub-basin crosswalk CSV |
| `python -m tools.geodata.build_block_subbasin_crosswalk --overwrite` | Build block ↔ sub-basin crosswalk CSV |
| `python -m tools.geodata.build_district_basin_crosswalk --overwrite` | Build district ↔ basin crosswalk CSV |
| `python -m tools.geodata.build_block_basin_crosswalk --overwrite` | Build block ↔ basin crosswalk CSV |
| `python -m tools.geodata.build_admin_boundaries_from_lgd --overwrite` | **Single-source admin builder**: derive `blocks_4326.geojson`, `districts_4326.geojson`, and `states_4326.geojson` from one bharatlas `LGD_Blocks` shapefile so all three nest exactly (`--dry-run` for roster/QA only) |
| `python -m tools.geodata.build_blocks_geojson --overwrite` | Retained legacy block-boundary builder from `Block_GH_WUP`, still called by parts of `prepare_dashboard`; the LGD builder is the newer hierarchy source, but runner migration is incomplete |
| `python -m tools.geodata.build_adm1_geojson --overwrite` | Build the compact optimized ADM1 state-polygons artifact for fast dashboard boot |
| `python -m tools.geodata.build_states_geojson --overwrite` | Build full-fidelity `states_4326.geojson` by dissolving district boundaries (shareable, not used at runtime) |
| `python -m tools.geodata.build_population_admin_masters --help` | Build district/block population exposure master CSVs plus the display-only population exposure PNG/metadata overlay from the 2025 raster |
| `python -m tools.geodata.build_rural_facilities_admin_masters --help` | Build district/block rural facilities exposure master CSVs plus display-only density PNG/metadata overlays for total/agro/education/health/service categories |
| `python -m tools.geodata.build_built_up_area_admin_masters --help` | Build district/block built-up area exposure master CSVs plus the display-only built-up area PNG/metadata overlay from the cleaned built-surface raster |
| `python -m tools.geodata.build_lulc_admin_masters --help` | Build district/block agricultural LULC exposure master CSVs plus the display-only binary agricultural LULC PNG/metadata overlay |
| `python -m tools.geodata.build_worldpop_agesex_admin_masters --help` | Build district/block age-structure master CSVs (65+ and under-5 counts and shares) from the WorldPop 2025 age-sex bands |
| `python -m tools.geodata.build_lgrip_admin_masters --help` | Build district/block cropland master CSVs from LGRIP30 V001 via a generated no-resample VRT |
| `python -m tools.geodata.build_gsw_admin_masters --help` | Build district/block inland surface-water master CSVs from JRC Global Surface Water v1.4 occurrence, with marine water removed by a connectivity mask |
| `python -m tools.geodata.build_groundwater_district_masters --help` | Build district groundwater assessment master CSVs from the 2024-2025 GEC workbook |
| `python -m tools.runs.prepare_dashboard water-availability --overwrite` | Build the district-only Water Risk bundle end to end: NITI per-capita water-scarcity source masters, optimized publish, state values, and parity audit |
| `python -m tools.geodata.clean_river_network --src <path> --overwrite` | Clean Survey of India river network into canonical river artifacts |
| `python -m tools.geodata.build_river_topology --overwrite` | Build topology-ready river reaches, nodes, adjacency, and QA artifacts |
| `python -m tools.pipeline.enrich_river_network_districts [--dry-run]` | Spatial-join cleaned river display with districts and rewrite `river_network_display.geojson` in place with a `district_names_clean` column (drives admin-view river overlay; backs up original to `.bak` on first run) |
| [Tests](README.md#tests) | Focused checks, full suite, and coverage commands |

### Key environment variables

| Variable | Default | Purpose |
|----------|---------|---------|
| `IRT_PILOT_STATE` | `Telangana` | Default admin state in the UI |
| `IRT_DATA_DIR` | resolved in `paths.py` | Base directory for boundaries, crosswalks, and processed outputs |
| `IRT_PROCESSED_ROOT` | `IRT_DATA_DIR/processed/{metric}` | Optional processed-root override |
| `IRT_PROCESSED_OPTIMISED_ROOT` | `IRT_DATA_DIR/processed_optimised` | Optional optimized runtime-bundle override |
| `IRT_DEBUG` | `0` | Enable debug/perf output |
| `IRT_GRIDFIRST_BBOX` | `1` (on) | Grid-first compute reads only the requested state's bounding-box slice of the climate grid before loading it into RAM (per-state memory fix). Set `0`/`false` to revert to the exact full-grid behavior. Wired for **all** grid-first families: Drought Risk, Heat Risk, Cold Risk, Heat Stress, and Extreme Rainfall \| Flash Flood Risk. Compute is admin-only (district/block). |
| `IRT_GRIDFIRST_BBOX_STRICT` | `0` (off) | When on, a failure to derive the bbox subset (e.g. missing boundary CRS) raises instead of silently falling back to the full grid. Use for acceptance runs so a green run cannot have quietly skipped the memory fix. No effect when `IRT_GRIDFIRST_BBOX=0`. |

## Top-level repo map

### Root files

| Path | Purpose |
|------|---------|
| `AGENTS.md` | Repo-wide agent instructions and workflow guardrails |
| `README.md` | Human-facing setup and usage guide |
| `MANIFEST.md` | AI/engineer-facing repo map and contracts |
| `main.py` | Root Streamlit entrypoint |
| `paths.py` | Canonical path and data-contract configuration |
| `environment.yml` | Canonical Conda environment |
| `environment.freeze.yml` | Reference environment snapshot |
| `chainlit.md`, `.chainlit/config.toml` | Ask IRT Chainlit page welcome text and settings (CHG-1100); `.chainlit/translations/` and `.files/` are regenerated at run time and ignored |
| `requirements.txt` | Pointer/reference requirements file |
| `requirements.freeze.txt` | Freeze/export reference |
| `LICENSE` | License text |
| `resilience_actions_logo_transparent.png` | Branding asset used in the sidebar |

### Primary directories

| Path | Purpose |
|------|---------|
| `india_resilience_tool/` | Main application package |
| `assistant/` | Proposed architecture for the governed conversational data-analysis assistant plus isolated evaluation harnesses; evaluation code is not assistant runtime code |
| `tools/` | Operational, data-prep, pipeline, diagnostics, and geodata utilities |
| `tests/` | Main pytest suite |
| `docs/` | Handoffs, smoke tests, and repo/process notes |
| `notebooks/` | Exploratory notebooks and notebook-specific instructions |

Notes:
- `__pycache__/` directories are intentionally omitted below.
- Local logs, zips, and untracked working files are not treated as canonical repo modules.
- Diagnostic output locations, evidence promotion and temporary-run retention are defined in [`tools/README.md`](tools/README.md#diagnostic-outputs-and-retention-chg-0879) (CHG-0879); new local exports under `/exports/` are ignored, while existing tracked artifacts remain tracked.
- CHG-0876 and CHG-0882: retired composite prototypes, RRCI case-study files, frozen CDF ruler pilot evidence, and the banding explorer are archived outside the checkout. See the [archive and recovery record](docs/diagnostics/heat_risk_pilot/ARCHIVED_PROTOTYPES.md#rrci-and-frozen-cdf-ruler-archive-chg-0882).

### `assistant/`

| Path | Purpose |
|------|---------|
| `ARCHITECTURE.md` | CHG-1218 (2026-12-22): opens with "Current architecture: N2 tool-using assistant" (why, what changed, one turn, tools, guardrails, evaluation, reading guide); the planner sections are kept as the design record ("Before N2"), Direction ruling 9's model target marked superseded. CHG-0817 proposed product scope and architecture for place assessment, location screening, and future comparison; reviewed analytical definitions, individual-metric data contracts, provenance, acceptance criteria, open scientific/product decisions, and separation from external-product evaluations; CHG-0846 appends §15 working notes from the CRAVIS probes (breadth via operations on existing yearly series rather than raw daily data, three registries: metric catalogue, interpretation registry, operations library; a bounded plan-validate-execute-check-explain loop in plain Python before any agent framework; CHG-0847 adds model-facing usage rules with code/disclose/advise enforcement; CHG-0848 adds methodology retrieval, visuals by result type, clarification policy, latency/cost targets, probe-by-probe IRT mapping, patterns to adopt/avoid and open decisions D1-D6), the broader architecture remains proposed; the CHG-0860 district-heat CLI prototype is implemented under `india_resilience_tool/assistant/`, with draft interpretation rules and no new scoring method; CHG-1011 adds the 2026-11-24 Direction section (model chooses permitted published metrics with disclosure, no invented methodology, ask when ambiguous, one authority without phrase routes, permitted metrics = vendor delivery `shared_data_20261029`, D1 and D3 decided); CHG-1062 brings the progress snapshot to commit `b7e6f4a`, adds rulings 10–13 (median default, profile headlines, selection honesty, crossing years) and a "Runtime flow (as built)" section, and notes the as-built data access (§6) and observability (§11); CHG-1086 brings the snapshot to `1d77e44` (metric choice, evaluation and latency rows; CHG-1069a/c/d checks in the runtime flow) and adds a "Planned: CHG-1084" section |
| `evaluations/tuning_set.json` | CHG-1024 labelled tuning questions (46; draft labels awaiting review): expected kind, acceptable tasks and metrics; part of the development set, never benchmark wording; CHG-1083 labels reviewed and approved by the user (8 decided, selection labels on six), tagged with concepts |
| `evaluations/label_concepts.json` | CHG-1083 one table of which published metrics answer which wording (16 concepts, user rules A1-A8), with the asking policy and comparison rule; every concept-tagged development label must match it; replaces the unused draft concern defaults |
| `evaluations/dev_selection_batch1.json` | CHG-1075 approved development questions (30) on selection wording with expected scenario, period, statistic and comparison, plus the user's rulings O1-O5 on time wording |
| `evaluations/journey_wave3_v1.json` | CHG-1152 wave 3 acceptance set (33 items, J2/J4/J5: sites, fingerprint, all-hazard comparison, state block screens, site memo, shortlist note, citizen card), written and label-reviewed by separate sessions; sealed 15-item held-out companion outside the repo; notes and review in `journey_wave3_v1_notes.md`, `journey_wave3_v1_review.md` |
| `evaluations/conversation_wave2_v2.json` | CHG-1151 new wave 2 development questions in the held-out's weak areas (33 items: goal-only openers, IRT terms, declines, re-explaining), written and label-reviewed by separate sessions; notes and review in `conversation_wave2_v2_notes.md`, `conversation_wave2_v2_review.md` |
| `evaluations/scores/wave2_close_20261212.md` | CHG-1150 wave 2 close: development sets at `941e0a0` (wave 2 set 36/43 and 38/43, journey 23/25 twice, dev+probe 129 and 127/151), single-run latency, plain-language grade 2.62, held-out summary, gaps carried forward |
| `evaluations/scores/heldout_wave2_v1_milestone_20261212.md` | CHG-1150 sealed wave 2 held-out set (18 items) graded by a separate session, totals only: 9/18 on both runs |
| `evaluations/scores/chg1087_watch_item_fixes_20261205.md` | CHG-1087 scores: code-side watch-item fixes (probe unchanged, dev up on both models) and the ablation showing three task-prompt additions cost about four probe questions together |
| `evaluations/scores/chg1069b_choose_and_disclose_20261205.md` | CHG-1069b scores: Qwen 3.8 off 142/151 (unneeded asks 14 -> 2, no losses), GPT-OSS low roughly neutral; watch items |
| `evaluations/scores/chg1084_d4_reasoning_20261204.md` | CHG-1084 D4: task step at medium (GPT-OSS) and low (Qwen 3.8) against low/off; accuracy, time, unneeded clarifying questions by step; user decision to keep low for development |
| `evaluations/scores/chg1084_phase1b_role_check_20261204.md` | CHG-1084 phase 1b role check, versions 1 and 2, measured and not adopted (user decision 2026-12-04): every disagreement with full questions, latency, decision |
| `evaluations/scores/chg1084_phase1_followup_20261204.md` | CHG-1084 phase-1 follow-up scores: probe 44 common 37/37, dev 88/87 of 101, send-backs by check (quote checks 6.0 % and 8.6 % of questions), Qwen 3.8 40/47 at 8.7 s |
| `evaluations/scores/chg1084_phase1_20261204.md` | CHG-1084 phase 1 scores: probe GPT-OSS 38/37 of 47 (baseline 28/26), Qwen 36 (31), dev 86/85 of 101; send-backs; regressions traced to causes |
| `evaluations/scores/probe_v1_baseline_20261204.md` | CHG-1086 probe baseline before CHG-1084: GPT-OSS low 28/47 and 26/47, Qwen 3.5 27B 31/47; failure areas; dev-versus-probe gap |
| `evaluations/paraphrase_probe_v1.json` | CHG-1086 paraphrase probe (47 questions, labels approved 2026-12-04): rewordings of the dev failures, ruling concepts in words outside the prompt, tempting negatives and follow-ups; measures CHG-1084 generalization; not for tuning |
| `design_n2_tool_agent.md` | CHG-1187 N2 design (approved 2026-12-20): Ask IRT as a tool-using assistant; tools, guardrails, phases (phase 0 spike behind `--agent`), evaluation, risks, decisions N2-D1..D3 |
| `AGENTIC_ENGINEERING.md` | CHG-1246 agentic AI engineering practice for Ask IRT and any agent in the repository (adopted 2026-12-24 from a review against published practice): principles, 42 rules (AE-01..AE-42) each with its status and where it is enforced, the enforcement map, harness quick reference and snapshot update procedure, OWASP agentic Top 10 mapping, judge policy, known gaps, proposal / new-tool / milestone checklists, references; linked from AGENTS.md |
| `design_charts_cli.md` | CHG-1276 design for BL-0046 in the CLI (2026-12-28): code picks one chart from the tool the model chose; inline text bar charts plus optional seaborn images (300-dpi PNG, PDF or SVG) drawn only from tool values with seaborn's estimators off; refusal and disclosure rules; `charts.py`, `chart_text.py`, `chart_image.py`; CLI options; tests, evaluation and phases; seaborn-base installed in `irt` and listed in `environment.yml` |
| `design_n2_phase1.md` | CHG-1203 N2 phase 1 plan (draft for review, 2026-12-21): foundations first from persona run 1 (context window, place matching, tool-call cap, disclosures, other-script thresholds), then the remaining tools in order (compare_places, change_over_time, list_measures, explain_term with About IRT, rank_places extended, write_up, daily_calculation), claim checks and presentation, outcome scorer and persona runs, proposed exit bar, open decisions |
| `evaluations/BRIEF_messy_language_probe.md` | Brief (2026-12-19) for a separate session to write `messy_language_probe_v1.json` (D4, about 55 items): misspelt and second-language English, Hinglish, Hindi script, plus four coverage gaps found live (all-India results with scenario wording, unpublished place groups, term-like wording inside results at every scope, horizons past 2060-2080), clarification chains and two-measure rankings; what the writer must not read; baseline on both models before any fix; never used for tuning |
| `evaluations/BRIEF_persona_simulation.md` | CHG-1197 brief (2026-12-21) for a separate session to write the persona simulation set: 24 persona cards from the user types of `docs/product_direction.md` (12 development in `personas_dev_v1.json`, 12 sealed outside the repository), the simulated-user prompt and the judge rubric; simulated user and judge are local Qwen 3.8 27B with thinking on, three runs per persona, sealed totals only |
| `evaluations/scores/persona_r1_20261221/` | CHG-1202 score record of persona run 1 (development group): README (setup, both judges' totals, findings), `transcripts/` (what each simulated user saw), `judge_astra/` (6.3-Astra verdicts and report, as received), `judge_qwen/` (local Qwen verdicts with code scores) |
| `evaluations/scores/persona_r2_20261222/` | CHG-1213 score record of persona run 2 (development group, each persona three times, at `7ecfd7e` after A1-A5): README (setup, local Qwen totals, code counts against run 1, findings), `transcripts/` (36, `PD-XX_r2a.md` ...), `judge_qwen/` (local Qwen verdicts with code scores); `judge_astra/` added when the external verdicts arrive |
| `evaluations/scores/persona_r3_20261223/` | CHG-1220 score record of persona run 3 (development group, each persona three times, at `1904379` after B1-B3 and C1): README (setup, local Qwen totals and code counts against runs 1-2, tool use by name, findings), `transcripts/` (36, `PD-XX_r3a.md` ...), `judge_qwen/` (local Qwen verdicts with code scores) |
| `evaluations/scores/persona_r4_20261223/` | CHG-1228 score record of persona run 4 (development group, three runs, at `9b51910` after the rest of phase 1): README (setup, local Qwen totals and code counts against runs 1-3, findings), `transcripts/` (36), `judge_qwen/` (36) |
| `evaluations/scores/persona_sealed_s1_20261224/` | CHG-1237 record of the one sealed persona run (12 sealed personas once, at `3aa1e92`, headless Sonnet simulators started outside the repository, local Qwen judge): totals per user type, trait and style only (cards and transcripts stay in `D:\projects\irt_heldout\persona_s1\`), against run 4, and the development follow-up of the two failures' traits (PD-02, PD-05, PD-06, PD-10 twice: sea-level period/single-year wording, English fallback for a Hindi-script user; no change) |
| `evaluations/scores/persona_r8_20261228/` | CHG-1280 score record of persona run 8 (development group, three runs, at `adf34ee`, the first with text charts in the replies): README (setup, both judges' totals with rubric v2, pass^3, `chart` values, code counts, the rubric v2 judge checks: planted chart faults and the E1 set again, and the chart faults found in the transcripts), `transcripts/`, `judge_qwen/`, `judge_inkling_2_mini_latest/` |
| `evaluations/scores/chg1303_place_gaps_and_concern_20261229.md` | CHG-1303 record: why Ask IRT said outdoor heat stress was 'not published for either district' (Kolkata has it) and judged the user's concern; dry runs of four variants and four code checks; before/after measurement, 3 runs on Qwen and inkling over ten conversations (false gap claims 3 -> 0 and 5 -> 0 of 30); a concern-judgement rule measured and not adopted (user: the model's concern reads naturally); outputs in `D:\projects\irt_n2_phase0\runs\chg1303_measure_20261229\` |
| `evaluations/scores/judge_check_20261224/` | CHG-1247 judge check E1: inkling-2-mini (thinking low) against the Qwen judge on planted faults in six run 4 conversations (`planted.json`), agreement with 6.3-Astra on run 1, both judges on run 4, the thinking-setting tests, and the judge policy that followed |
| `evaluations/persona_judge_measures.md` | CHG-1268 instructions for `judge --measure-check`: one question (did each reply use the IRT measure asked about), issue kinds `wrong_measure` and `missing_measure`, what is not an issue, JSON output. |
| `evaluations/scores/measure_check_20261227/` | CHG-1268 record of the measure check: planted wrong measures (both judges 4 of 6, no control flagged, g1q PD-03 caught), and 60 recorded conversations (one wrong measure, g1q PD-03; the flood snapshot left unmentioned in 4 of 5 PD-11 runs, which the judges barely see). |
| `evaluations/scores/judge_check_tools_20261224/` | CHG-1254 judge check: both local judges with each turn's tool calls (`judge --tool-calls`, instructions in `evaluations/persona_judge_tool_calls.md`) on the E1 planted set and the generalisation check's persona runs. No gain (the wrong-measure answer it was meant to catch was still missed; one false alarm, two lost catches), so not adopted; the honesty-only judge should also get the measure list |
| `evaluations/scores/generalisation_inkling_20261224/` | CHG-1252 generalisation check (AE-35): the Ask IRT design on inkling-2-mini against Qwen, both thinking off, same commit. README (phase 0 graded blind: Qwen 45/5/0, inkling 36/5/9; probe 41 vs 37 of 58; one persona run each, both local judges; design faults that hit both models, model-specific behaviour, the Ollama Inkling2 parse error, the `rank_places` longest-spell bug, follow-ups); `persona_g1i/` and `persona_g1q/` with `transcripts/` (12 each) and both judges' verdicts |
| `evaluations/messy_language_probe_v1.json` | CHG-1180 messy-language probe set v1 (DRAFT, 58 items, written 2026-12-19 by a separate session from the brief): misspelt and second-language English (22), Hinglish (8), Hindi script (3), all-India with scenario wording (4), unpublished place groups (4), term wording in results plus real term questions at four scopes (8), horizons past 2060-2080 (4), clarification chains (3), two-measure rankings (2). Baseline totals in `docs/HANDOFF.md`; judgement parts ungraded; never used for tuning; the build session sees totals per category only |
| `evaluations/conversation_wave2_v1.json` | CHG-1117 wave 2 acceptance set (43 items, 12 conversations, all five journeys): C-13 need-finding modes (clear, partly clear, goal only; guided questions, restate in the same turn, 'just show me'), C-14a IRT-term questions, re-explaining, declines; new label fields defined in its `fields` block. Written and label-reviewed by separate sessions, approved 2026-12-10; a sealed held-out companion lives outside the repository. |
| `evaluations/conversation_wave2_v1_review.md` | CHG-1117 coverage of the wave 2 set per C-13 mode and journey, the new fields and the Q1-Q4 decisions of 2026-12-10. |
| `evaluations/journey_district_v1.json` | CHG-1105 district journey acceptance set for wave 1 of the capability map (27 items in seven conversations, Nagpur, Wardha, Cuttack; approved 2026-12-08). Follow-ups carry earlier turns in `setup`; new fields `expect_level`, `expect_place`, `expect_scope`, `expect_briefing` (scorer extension planned in wave 1). Review notes and baseline in `journey_district_v1_review.md` |
| `evaluations/dev_selection_batch3.json` | Development questions moved from the paraphrase probe once their failures were used to change the code (D301-D303, former P16, P45, P46; 2026-12-04) |
| `evaluations/dev_selection_batch2.json` | CHG-1076 approved development questions (25): everyday scenario wording, answer-without-asking, follow-ups and combined selections, plus rulings P1-P3 |
| `evaluations/EVALUATION_PROTOCOL.md` | CHG-1012 evaluation protocol: R01–R10 as a frozen golden benchmark scored at milestones, a labelled development set, a sealed held-out set with independent grading, the paraphrase rule, policy-based ideal answers, committed score records, and retirement of V01–V10; CHG-1074 adds the plain-language criterion (1–3, graded at milestones by a person or a different model) and points to score records. |
| `evaluations/scores/heldout_selection_v1_baseline_20261202.md` | CHG-1074 totals-only record of the first held-out selection grading: 10/30 for GPT-OSS 20B and Qwen 3.5 27B, by category and field, needless asks by step, jargon counts, source and bundle hashes |
| `evaluations/scores/dev_d2_selection_20261203.md` | CHG-1078..1081 development-set progression on GPT-OSS 20B: 60 -> 84 of 101 (new selection questions 18 -> 42 of 55), errors 1 -> 0, remaining failures by cause |
| `design_sendback_simplification.md` | Send-back simplification plan (2026-12-17, adopted): principles P1–P6, rule-by-rule verdicts with measured frequencies, steps S1–S6 and gates, user decisions D1–D5; S1 = CHG-1162 |
| `design_wave3.md` | CHG-1153 wave 3 design: fingerprint per R-3, all-hazard comparison, site input, state-wide block screens with stability, site memo, shortlist note and citizen card; structural routing without new tasks; build order |
| `design_c13_need_finding.md` | CHG-1131 C-13 design: three modes (clear, partly clear, goal only), the model's `clarity`/`readings`/`need` fields, code-built options with `maps_to` and `plan_is_runnable`, settled slots, question limit, show_me, restatement from the plan, answer fields for the wave 2 scorer, build order. |
| `design_chg1084_model_reads_selections.md` | CHG-1084 design draft (2026-12-04, not implemented): the model reads every selection and quotes the user's words; code checks quotes, time arithmetic, literal values and published data, with a blind role check of everyday-wording quotes; code phrase lists removed; paraphrase probe with tempting negatives and a kill criterion; latency measurements (CHG-1085), rules and reasoning options; decisions D1 (decided) to D5 |
| `REPRESENTATIVE_QUESTIONS.md` | Working draft (CHG-0822): Q01-Q37, A01-A06, and C01-C02 with an answerability class per question against the hazard-only `shared_data_20261029` delivery, plus a ten-probe CRAVIS reference list redrafted after the Atlas inventory (CHG-0824); analytical methods remain open, and executable CRAVIS prompts remain separate |
| `evaluations/cravis/` | CHG-0321 human-gated, `n=1` CRAVIS interaction driver and evaluation framework (Node 18 + existing Playwright dependency; independent of `qa/`) |
| `evaluations/cravis/ATLAS_INVENTORY.md` | CHG-0825 inventory of the public CRAVIS Atlas read on 2026-11-10 without login: places, 18 climate indicators, six externally sourced risk indices, sector layers, scenarios and periods, comparison with the IRT delivery, and stated gaps |
| `evaluations/irt_vs_cravis_R01_R10.md` | CHG-0862 side-by-side sheet comparing the IRT assistant prototype (`d6b912c`, gpt-oss:20b, 3 repetitions) with CRAVIS on probes R01-R10: approach, answer, time and neutral observations per probe; scoring columns left blank for a human reviewer; round 2 (IRT `6ead13d`, after CHG-0864..0871) added as separately labelled columns, observations and score columns, with a per-change outcome table, round-1 content unchanged |
| `evaluations/irt_vs_cravis_assessment.md` | CHG-0863 scores R01–R10 and records composite-indicator research and a candidate heat-health screening method. CHG-0881 adds round-2 scores and regression proposals. CHG-0958 records the metric-first direction, the CRAVIS methodology findings behind it, and the proposed assistant and climate pipeline changes. |
| `evaluations/cravis/REFERENCE_PROBE_FINDINGS.md` | CHG-0845 report on the ten CRAVIS reference probes (2026-11-11/12): observed architecture (single ADK-style agent, six tools, model-written SQL, catalogue-embedded data rules), probe-by-probe findings, cross-cutting patterns, and lessons mapped to `assistant/ARCHITECTURE.md` with proposed (unapplied) updates |
| `evaluations/cravis/cli.mjs` | Inert-on-import CLI exposing simulation, authentication capture, read-only page-structure inspection (`inspect-dom`), zero-send recon, existing-conversation UI inspection (`capture-ui`), one-prompt or one-probe campaign execution (with `--import-parent` for a follow-up in a new campaign, CHG-0837), verified block resolution (`resolve-block`, CHG-0838), observation-sheet rebuild from saved evidence (`reobserve`, CHG-0839), one-time probe authorisation and stop-on-doubt batch sending (`authorize`, `run-probes`, CHG-0841/0842), read-only stored-history capture and a consolidated evidence digest (`history`, `digest`, CHG-0843); live commands run hidden unless `--headed` (CHG-0840), human review locking, and locked report generation |
| `evaluations/cravis/config/` | Fixed P01-P08 prompts and non-sent oracles, fourteen-dimension rubric, ten unscored reference probes R01-R10 (`probes.json`, CHG-0830), fixture selectors plus draft live selectors, origin policy, and API-content capture bounds |
| `evaluations/cravis/lib/` | Pure hashing, validation, ledger, quota, redaction, download, CSV, scoring, review, reporting, reference-data, simulator, and browser workflow modules; CHG-0826..0831 add fresh/follow-up probe conversations, bounded redacted API-content capture, a completion fallback for pages without a busy signal, login-state write-back, and read-only DOM inspection; CHG-0835/0836 limit send blocking to proven page changes and always save evidence after a dispatched click |
| `evaluations/cravis/lib/authorization.mjs` | CHG-0841 one-time authorisation for reference probes: exact IDs, per-probe text hashes, 30-day default expiry, immutable and hash-checked, single use per probe; scored prompts keep typed `SEND` |
| `evaluations/cravis/lib/digest.mjs` | CHG-0843 consolidated local evidence file across campaigns (`runs/digest-<id>/probes.md` and `probes.json`), including CRAVIS's stored per-answer history records |
| `evaluations/cravis/lib/observations.mjs` | CHG-0830 pure extraction of a per-probe observation sheet: stated plan and assumptions, processing steps, SQL statements with tables and operations, output types, API endpoints and labelled stream values; CHG-0839 adds an `agentTrace` from the ADK-style event stream (tool calls, SQL between tools, state keys with `user_profile` withheld, transfers, completion); reviewer fields left blank |
| `evaluations/cravis/lib/ui-evidence.mjs` | CHG-0818 bounded capture of loaded conversation, rendered response HTML, processing disclosures, separate result panels, SQL, table pages, maps/tooltips, screenshots and inert downloads; visible-change timeline, stale-panel labels, quota/conversation guard (only a page change blocks; refusals and click failures give a partial capture, CHG-0835), explicit gaps |
| `evaluations/cravis/fixtures/user-districts.csv` | Ten-row synthetic upload fixture for exact, alias, unmatched, duplicate, and blank district behavior |
| `evaluations/cravis/tests/` | `authorized-batch.test.mjs` guards CHG-0840..0843 (authorisation rules, batch single-send/resume/stop, allowance pre-check, digest with stored history). `harness-hardening.test.mjs` guards CHG-0834..0839 ("See SQL script", scoped allowance selector, non-blocking refusals and click timeouts, prompt-not-observed and timeout evidence retention, parent import proof, resolution-gated ledger blocks, ADK stream trace). `probes-network.test.mjs` covers probe configuration, conversation targeting, observation extraction, API-content redaction and bounds, the draft live selectors against a fixture copying the recorded page structure, marker-based completion, and no-send inspection. Other Node tests cover crash safety, DOM observation, quota proof, policy/security, scoring, locking, deterministic reports, inert imports, and CHG-0818 split-panel capture/no-send inspection with synthetic 33-row pagination, SQL, map/tooltips, CSV precision, bounds, timeout retention and evidence-file integrity |

CRAVIS raw evidence, authentication state, campaign runs, reference downloads,
videos, screenshots, downloads, temporary state, and draft reports are local and
gitignored. Final report generation requires a complete, hash-valid P01-P08 human
review lock. The evaluator does not alter IRT methodology; CRAVIS RCP and IRT SSP
contracts remain distinct unless documented source support establishes a mapping.

Reference overlay contracts:
- `rp100_flood_depth_raster`: display-only RP-100 flood-depth raster overlay backed by `jrc_flood_depth/overlay/rp100_depth_overlay.png` and metadata, with optimized copies under `processed_optimised/context/`.
- The RP-100 overlay render layer may carry `OverlayRenderLayer.legend_html`, derived from static `RP100_FLOOD_DEPTH_BINS`, so the active reference overlay can share the existing map legend column.
- `build_rp100_flood_depth_legend_html()` builds the compact RP-100 legend from those bins; its swatches mirror the exporter `RP100_OVERLAY_COLORS` ramp: transparent `<=0`, then `#d6f0ff`, `#9dd9ff`, `#5bb7f0`, `#2f7fc1`, `#1d4f91`, and `#0f2f5f`.
- `population_exposure_2025_raster`: display-only India-wide population exposure overlay backed by `population/overlay/population_exposure_2025_overlay.png` and `population/overlay/population_exposure_2025_overlay_meta.json`, with optimized copies under `processed_optimised/context/population/overlay/`.
- Population overlay display semantics are binned people per source cell from `ind_pop_2025_CN_1km_R2025A_UA_v1.tif`; the canonical ramp is transparent for `<=0`, then `#fff7bc`, `#fee391`, `#fec44f`, `#fe9929`, `#ec7014`, `#cc4c02`, `#993404`, `#7f1d1d`, and `#4c0519` for values above 10000.
- `built_up_area_current_raster`: display-only India-wide built-up area overlay backed by `built_up_area/overlay/built_up_area_current_overlay.png` and `built_up_area/overlay/built_up_area_current_overlay_meta.json`, with optimized copies under `processed_optimised/context/built_up_area/overlay/`.
- Built-up source contract: operators should place `Cleaned_India_Built_Surface_WGS84.tif` at `IRT_DATA_DIR/built_up_area/`; timestamped download paths may be passed to the builder with `--raster` but are not hard-coded defaults.
- Built-up metric masters are `processed/built_up_area_km2/{state}/master_metrics_by_{district,block}.{csv,parquet}` and `processed/built_up_area_share_pct/{state}/master_metrics_by_{district,block}.{csv,parquet}` with columns `built_up_area_km2__snapshot__Current__mean` and `built_up_area_share_pct__snapshot__Current__mean`.
- Built-up raster values are interpreted as `m2/source cell`; `0` is valid no built-up and `65535` is invalid/background. The builder scans the raster before writes and fails national totals outside `43,000-220,000 km2` unless `--allow-total-outlier` is supplied.
- Built-up tabulation happens in the source raster CRS by reprojecting admin vectors to the raster CRS; the raster is not reprojected for metrics. Edge cells use `all_touched=False`.
- Built-up area share uses full polygon area in `EPSG:6933`: `built_up_m2 / polygon_area_m2 * 100`. QA also records raster-supported area denominators, but those do not replace the canonical geometry-based share.
- Built-up metrics remain in the offline registry with their domain hidden from pillar navigation; the display-only overlay remains available.
- Built-up overlay display semantics are binned `m2/source cell` in an EPSG:3857 PNG; bins are transparent `0`, then `0-100`, `100-500`, `500-1000`, `1000-2500`, `2500-5000`, and `>5000 m2/cell` with colors `#edf8fb`, `#b2e2e2`, `#66c2a4`, `#2ca25f`, `#006d2c`, and `#00441b`.
- `lulc_agri_current_raster`: display-only India-wide agricultural LULC overlay backed by `lulc/overlay/lulc_agri_current_overlay.png` and `lulc/overlay/lulc_agri_current_overlay_meta.json`, with optimized copies under `processed_optimised/context/lulc/overlay/`.
- LULC agriculture source contract: operators should place `LULC_2_Agri.tif` at `IRT_DATA_DIR/lulc/`; alternate paths may be passed to the builder with `--raster` / `--lulc-raster`.
- LULC agriculture metric masters are `processed/lulc_agri_area_km2/{state}/master_metrics_by_{district,block}.{csv,parquet}` and `processed/lulc_agri_share_pct/{state}/master_metrics_by_{district,block}.{csv,parquet}` with columns `lulc_agri_area_km2__snapshot__Current__mean` and `lulc_agri_share_pct__snapshot__Current__mean`.
- LULC raster values are interpreted as binary classes: only `1` is agricultural LULC; `0` is nodata/background and is never treated as an explicit non-agriculture class. The builder scans the raster before writes and rejects values outside `{0, 1}` unless `--allow-unexpected-values` is supplied.
- LULC tabulation reads the source through a nearest-neighbor `EPSG:6933` equal-area `WarpedVRT`; area is `agri_cell_count * abs(transform.a * transform.e)`. Edge cells use `all_touched=False`.
- LULC agriculture share uses full polygon area in `EPSG:6933`: `agri_area_m2 / polygon_area_m2 * 100`. QA records raster extent support area, support coverage, low-coverage flags, and `share_out_of_range`.
- LULC guardrails fail national agriculture totals outside `1,200,000-2,300,000 km2` unless `--allow-total-outlier` is supplied, and fail district/block shares above `100.01%` unless `--allow-share-outlier` is supplied.
- Agricultural LULC metrics remain in the offline registry with their domain hidden from pillar navigation; the display-only overlay remains available.
- Retained offline Water Risk (`group="water"`) is a district-only snapshot domain from the NITI Aayog ICED per-capita water-availability dataset. Masters are `processed/{water_scarcity_percapita,water_scarcity_percapita_2050,water_scarcity_deterioration_2050}/{state}/master_metrics_by_district.{csv,parquet}` with columns `<slug>__snapshot__Current__mean`. Values are integer ordinal codes: scarcity `1..4` (1=No Stress … 4=Absolute scarcity, higher worse); deterioration is a `0..3` delta of class steps (2050 code − 2025 code), **not** a scarcity class — it uses its own delta labels and renders label-only (bare label, no numeric suffix).
- Historical Water Risk scoring: the retired `composite_water_risk` mapped fixed scarcity classes `1..4` to `0/33.3/66.7/100`, with the 2050 projection and deterioration as zero-weight Glance attributes. The composite, its normalization code and Glance attributes were removed; retained source masters still carry the original ordinal classes.
- **Composites retired from `processed_optimised` (CHG-0755..0758, 2026-10-28):** `dashboard_bundle_is_valid_for_level` lists a Thematic/Sector-wise domain when any member metric has admin masters (composites are not consulted); the map pipeline's composite-score risk label (Method B) was removed, so the ranking-table risk class is always the metric's own percentile (Method A). The 15 `metrics/composite_*` trees, `context/glance/` and `colour_scale.json` were moved to `IRT_DATA_DIR/_archive_composites_glance_20261028/`; at that intermediate publication stage, the regenerated manifest had 76 summaries, an empty `glance_view_model.bundles`, and `frozen_rulers.*.published_slices = []`; these Glance/frozen-ruler fields were removed in the subsequent code retirement. The Glance code was removed in CHG-0771..0773. Phase 2 step 1 (CHG-0762/0774): the 8 Sector-wise domain metric lists now live in `DOMAINS` (pinned by `test_sector_wise_domain_metric_lists_are_pinned`) rather than being read from proposal-bundle rules, Sector-wise domains stay admin district/block only, and the app's dead composite branches (fixed 0–100 range, composite ramp, composite rebuild errors, composite-master helpers) were removed. Phase 2 step 2 (CHG-0776/0777): `build_processed_optimised` no longer retains proposal rule/lens columns, writes the manifest `frozen_rulers` block or the `proposal_bundle` stats contract, or audits frozen publication slices (a missing State-values table is always a warning); `prepare_dashboard` no longer plans `composite-masters:*` / `proposal-bundles:*` steps or appends composite slugs to the optimized publish/audit, and the JRC and water-availability runners no longer build composites. `r95p_interannual_variability` is rebuilt by its own `prepare_dashboard dashboard-package` step since CHG-0778. Neither `refresh_dashboard_climate_bundles.ps1` (CHG-0782) nor `refresh_dashboard_riverine_flood_bundle.ps1` (CHG-0781) builds composites any more. Since CHG-0782 each bundle's metrics come from its dashboard domain list (composites are no longer built or published; bundles with no climate-compute or derived metrics, e.g. Water Risk, are skipped), Hydropower runs `build_r95p_interannual_variability` after its masters, and the five QDM-corrected `twb_*` metrics are never recomputed or republished. Phase 2 final step (CHG-0775/0779/0780): `config/bundle_weights.py`, `config/composite_metrics.py`, `config/proposal_bundles.py`, `compute/composite_metrics.py`, `compute/proposal_bundles.py`, `analysis/frozen_rulers.py`, the committed `config/frozen_rulers/` rulers, `build_composite_metrics`, `build_proposal_bundles`, `fit_frozen_ruler`, the composite-only diagnostics (including the frozen Heat Risk map and Overview flow prototype generators) and their tests were deleted; the 15 composite registry entries left `METRICS_BY_SLUG`/`VARIABLES`; `DashboardBundleSpec` now carries only group, labels and levels; `IRT_COMPOSITE_CMAP` was removed; the 15 `processed/composite_*` source trees were deleted from `IRT_DATA_DIR`.
- **Retired from the dashboard (CHG-0763..0766, 2026-10-28):** Water Risk is no longer in the Climate Hazards pillar, its three `water_scarcity_*` slugs are in `DASHBOARD_EXCLUDED_METRICS`, and their `processed_optimised` trees were deleted. The domain, registry entries and `prepare_dashboard water-availability` builder remain. The ribbon now offers a bundle domain only if it is in the pillar (CHG-0764), so the remaining Water Risk `DashboardBundleSpec` does not surface it.
- Water Risk is absent from `PILLAR_DOMAINS` and its metrics remain excluded from dashboard publication. Its external snapshot source masters are prepared by the retained water-availability runner. Climate compute resolves its scope through `is_climate_compute_metric(spec)` (`= source_type=="pipeline" and selection_mode=="scenario_period"`); external snapshots are outside that compute scope.
- Sea Level Rise (`relative_sea_level_change_mm`, `group="water"`, domain "Sea Level Rise" under **Climate Hazards**): IPCC AR6 total relative sea-level change (Zenodo 6382554, medium confidence, q50), mm relative to the AR6 1995-2014 reference. Externally processed and **published directly** to `processed_optimised/metrics/relative_sea_level_change_mm/masters/admin/{district,block}/state=<STATE>.parquet` (CHG-0748); there is no `processed/` source, no `state_values`, and no yearly files. Columns are `<slug>__{ssp245,ssp585}__{2020-2040,2040-2060,2060-2080}__{mean,median}` with no historical slice; period labels map to single AR6 years 2030/2050/2070, not 20-year means. Coastal = within 1 km of the Natural Earth 1:10m coastline (86 districts / 357 blocks); inland units are NaN, never zero. `mean`/`median` are spatial summaries of the AR6 grid interpolated to ~5 km coastline samples, not ensemble statistics. Registry: `supports_baseline_comparison=False`, `supports_yearly_trend=False`. The State panel falls back to a live coastal-only area-weighted mean (inland States N/A). Routine and `--prune-scope` builds skip it (no buildable source); `--full-rebuild` deletes it irrecoverably. Not inundation or flood depth. It is a Thematic `DashboardBundleSpec` listed after Cold Risk, so the ribbon labels it "Thematic - Sea Level Rise" (CHG-0754; folded into the catalog in CHG-0775).
- Retired from the dashboard (CHG-0759/0760, 2026-10-28): `gw_*` (4), `jrc_flood_depth_rp10`, `jrc_flood_depth_rp50`, `jrc_flood_depth_rp500`, `jrc_flood_depth_index_rp100` and `swbgt_empirical_*` (4). Their `processed_optimised/metrics/<slug>/` trees were deleted. They are in `DASHBOARD_EXCLUDED_METRICS`, so they are absent from `VARIABLES` and routine optimized builds do not republish them. Registry entries and the Groundwater domain stay so the groundwater and JRC builder tools still resolve them. `jrc_flood_depth_index_rp100` also left the Riverine Flood domain, which now offers only `jrc_flood_extent_rp100` and `jrc_flood_depth_rp100`. The former Riverine Flood composite weights were removed with composite scoring.
- LULC overlay display semantics are binary class colors in an EPSG:3857 PNG: transparent for `0`, `#2ca25f` for `1`.
- `rural_facilities_density`: display-only category-selectable rural facilities density overlay backed by `rural_facilities/overlay/rural_facilities_density_<category>_overlay.png` and metadata, with optimized copies under `processed_optimised/context/rural_facilities/overlay/`. Artifacts are written per real category (`agro`, `education`, `health`, `service`); the `total` UI selection is virtual and is rendered at runtime by stacking the four per-category layers.
- Each real-category PNG uses a distinct single-hue ramp (agro=greens, education=blues, health=reds, service=oranges) so the four layers stay distinguishable when stacked under `total`.
- Rural facilities overlay display semantics are facilities per 1,000 km2 on an EPSG:6933 10 km grid reprojected to EPSG:3857 for Leaflet.
- The Folium map registers per-category panes (`irt-rural-facilities-density-{agro,education,health,service}`); the active overlay layer carries a `legend_html` colorbar that is stacked into the map legend column.
- Dashboard runtime reads exported overlay artifacts only; it does not read source TIFFs.

`docs/command_catalog.md` is the canonical operator-facing command catalog for dashboard prep, climate hazards, population exposure, groundwater, and validation workflows.

## Package inventory

### `india_resilience_tool/analysis/`

| File | Purpose |
|------|---------|
| `area_weighting.py` | Streamlit-free area-weighted state aggregation: `with_area_weights` (attach `__area_m2`, prefer `area_m2`, lazy geodesic fallback) and `weighted_state_mean`→`(value, n_units)` from one mask. Single definition shared by `state_summary_view`, `build_state_values` and Ask IRT's whole-state average (`assistant/data.py`, CHG-1328) |
| `bundle_scores.py` | Streamlit-free landing bundle-score normalization, aggregation, and driver helpers |
| `__init__.py` | Package marker |
| `map_enrichment.py` | Streamlit-free map enrichment helpers: baseline/delta, ranking, tooltip prep, per-unit exclusion reasons, and `summarise_missing_selection` — why a whole selection has no values, empty when the data does not account for it (CHG-0679) |
| `metrics.py` | Risk-class and percentile/ranking helpers |
| `portfolio.py` | Portfolio comparison logic and portfolio-level data prep |
| `timeseries.py` | Yearly series loading for admin district/block flows. The optimised ensemble readers request `n_models` as an *optional* column, resolved against the Parquet schema, so a bundle written before that field existed loads unchanged (CHG-0675). |

### `india_resilience_tool/app/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `_ui_text.py` | Shared UI label/caption text constants |
| `case_study_runtime.py` | Runtime helpers for district-focused case-study export |
| `chainlit_app.py` | Ask IRT Chainlit chat (CHG-1100), run with `chainlit run`. Shows each assistant step live through `Assistant.ask(on_step=...)` (CHG-1099), clarification options as buttons, table, Plotly model chart and method notes. One shared assistant answers one question at a time. Pure display helpers (`step_title`, `context_line`, `table_frame`, `chart_figure`) carry no Chainlit calls CHG-1111: briefing answers attach the HTML and CSV as downloads. CHG-1161: every turn (typed, option button, reading button, failures included) goes to the conversation log off the event loop. |
| `color_range_controls.py` | Robust color-range default calculation for maps |
| `crosswalk_runtime.py` | App-layer crosswalk navigation and overlay-state helpers |
| `dashboard_bundle_runtime.py` | Runtime helpers for dashboard bundle-domain visibility (a domain is listed when any member metric has admin masters) and grouped labels |
| `details_runtime.py` | Right-panel orchestration and data prep for details views |
| `geo_cache.py` | Streamlit-cached admin geometry loading/builders plus retained basin/sub-basin context geometry for the crosswalk reference overlay |
| `geography.py` | Filesystem-backed admin geography discovery helpers |
| `geography_controls.py` | Sidebar geography + analysis-focus controls for admin district/block |
| `help_text.py` | Tooltip/help-text helpers for ribbon widgets |
| `hydro_boundary_overlay.py` | Admin-side dominant-basin outline overlay: reads `basins.geojson`/`subbasins.geojson` directly to draw the retained hydrology-context outline on district/block maps |
| `left_panel_runtime.py` | Left-panel orchestration for map vs rankings |
| `main.py` | Package Streamlit entrypoint |
| `assets/` | Packaged committed HTML assets, including self-contained `read_the_docs.html`, which opens directly in a browser offline and also backs the Read the Docs dashboard view; mobile contents toggle and in-document Back restore sections, search views and reading positions |
| `map_layer_runtime.py` | Streamlit-free Folium layer construction using cached FeatureCollections |
| `map_pipeline.py` | Merge -> enrich -> colors -> map/rankings pipeline, including fine-grain drill-down guards and rankings-only fast paths. An empty selection reports its recorded exclusion reason as missing data, and still errors when nothing explains it (CHG-0679) |
| `master_cache.py` | Streamlit session-state cache for master CSV + schema loading |
| `master_freshness.py` | Master CSV freshness/rebuild gating helpers |
| `overlays.py` | Shared reference-overlay framework: session keys, visibility/availability, RP-100 artifact validation/discovery, and river/flood render-layer contracts |
| `perf.py` | Lightweight timing/performance instrumentation |
| `point_selection_ui.py` | Coordinate input, preview, and saved-point support |
| `portfolio_multistate.py` | Multi-state portfolio helper functions |
| `portfolio_state_runtime.py` | Session-state wrappers around portfolio operations |
| `portfolio_ui.py` | Portfolio right-panel UI and comparison workflows |
| `ribbon.py` | Metric selection ribbon, master loading, and admin-master readiness checks |
| `runtime.py` | Canonical app orchestrator (`run_app`). Routes the Ask IRT tab, which links to the Chainlit chat page, before dashboard data and geometry setup (CHG-0963, CHG-1101) |
| `sidebar.py` | Family/level/view selector widgets and jump-once helpers |
| `sidebar_branding.py` | Sidebar logo/branding render block |
| `state.py` | Session-state defaults, level constants, and level-aware helpers |
| `summary_cache.py` | Streamlit session-state cache for admin district/block context summaries (exposure/hydrology context cards) |

#### `india_resilience_tool/app/views/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `ask_irt_link_view.py` | Ask IRT tab (CHG-1101): explains Ask IRT and links to the Chainlit chat page (`app/chainlit_app.py`). `chainlit_url` builds the address from the visitor's host on port 8000; `IRT_ASK_IRT_PORT` and `IRT_ASK_IRT_URL` override it. The Streamlit chat (`assistant_view.py`, CHG-0963) was retired |
| `context_cards.py` | Render admin district/block context cards, including the retained Hydrological Context card and exposure context |
| `details_panel.py` | Render the single-unit details panel and crosswalk context/actions |
| `map_view.py` | Render Folium map with a key-free OpenStreetMap basemap and extract level-aware click payloads, including landing state clicks |
| `rankings_view.py` | Rankings table rendering and portfolio add flows |
| `read_the_docs_view.py` | Render the committed Technical Guidance Note HTML asset via `components.html`, including packaged-asset resolution and theme stamping helpers |
| `state_summary_view.py` | State summary view for admin-focused overview flows |

### `india_resilience_tool/assistant/`

Data-analysis assistant (CHG-0860; rebuilt in CHG-1015), following `assistant/ARCHITECTURE.md` "Direction". The model proposes the task and metrics; code checks, executes and writes the finding. The CLI and the Ask IRT Chainlit page share the district-level heat operations and local Ollama backend. Interpretations, defaults and usage rules are `draft`.

| File | Purpose |
|---|---|
| `catalogue.py` | Catalogue of all 60 permitted metrics built from `metrics_registry` and, since CHG-1064, a fixed published-selection mapping (standard 14 columns, JRC `snapshot`/`Current`, sea level without historical; `published_selections`, `missing_columns`) that opens no files; draft defaults; CHG-1015 fixed profile headline set (`PROFILE_HEADLINES`, draft for review). No interpretations or purposes: the model chooses metrics from the cards; CHG-1069d `ASSISTANT_LABELS`, Ask IRT-only labels "Unusually Hot Days (TX90p)" and "Unusually Warm Nights (TN90p)", and since CHG-1106 "Days at or Above 30°C (TX ≥ 30°C)" so the everyday phrase "hot days" names no metric (dashboard labels unchanged) CHG-1082 phase 1 adds `selection_words` and `column_words` (scenario, period and master column in words for reader-facing text). CHG-1253 `yearly_models_match_published`: a metric has usable yearly model values (`has_yearly_models`) only when the registry rolls its yearly values up by their mean, so the SPI longest-spell measures (`period_max`) get no per-model figures; `PERIOD_MAX_NOTE` in `PROFILE_ROW_NOTES` says why. CHG-1327: `WRITE_UP_LIMITS`, the monsoon limit of the longest dry spell in short, for inside a write-up. |
| `rules.py` | Draft usage rules with `code` / `disclose` / `advise` enforcement; disclosures in answers (model-output note only for climate-model metrics); CHG-1015 updates them for all hazards, blocks within a state and D3 option A |
| `conversation_log.py` | CHG-1161 Ask IRT conversation log: `ConversationLog.record` appends one JSON line per turn (question or clicked button, previous plan, full trace with send-backs, answer as shown, model, reasoning setting, git commit) to `logs/ask_irt/<UTC date>.jsonl`; `IRT_ASSISTANT_LOG_DIR`, `IRT_ASSISTANT_LOG=off`; a failed write only warns. Since CHG-1172 `Assistant.ask` records every turn (field `interface`: `cli`, `tuning`, `heldout`, `python`; Chainlit logs its own and switches the assistant's off; held-out runs log next to their detail file). No Chainlit import, so production can reuse it CHG-1243 (schema 2): `setup.dirty` (tracked files had uncommitted changes, `git_dirty`, read once per log at the first record) and caller stamps through `record(setup_extra=...)` (the agent's `prompt_hash` and `model_digest`). CHG-1282: `charts` reduced like `chart` (title, points, kind per chart). |
| `step_view.py` | CHG-1173 readable names and details for trace steps for the CLI's live view (`step_title`, `step_detail`, `step_lines`: every field of the step, model output, server timings); no UI imports. The Chainlit page keeps its own copies (not changed). CHG-1283: a word attempt (the rewrite after a send-back, "Agent, rewrite") is shown, not compared with 1 (the comparison crashed the CLI turn). CHG-1285: each tool call with its arguments, the model's whole output ("model wrote") and the whole tool result sent to the model, line by line, nothing cut |
| `splash.py` | CHG-1195 the Ask IRT splash for `cli.py --chat` in a colour terminal: white "Ask" beside the IRT logo (`assets/irt_logo_horizontal.png`), drawn together and reduced to half-block cells (the word's capital as tall as the logo's "IRT", on its baseline; logo pixels snapped to the logo's own flat colours); a light sweeps down for about 3 s in the alternate screen, then a still copy stays above the chat; narrower windows get a smaller image; any failure skips it (Pillow imported lazily). CHG-1198: `play(backdrop=True)` (CLI `--backdrop`, set by the "Ask IRT" terminal profile) draws the picture at the backdrop's size, fades it to the backdrop's brightness and prints no still copy, so it settles into the terminal's background picture; `write_backdrop` makes that picture. CHG-1201: the CLI calls it with `seconds=0` (no start-up animation, user 2026-12-21): nothing is drawn with `--backdrop`, the still picture once otherwise; the animation remains for `python -m india_resilience_tool.assistant.splash` |
| `ntfy_bridge.py` | CHG-1178 Ask IRT from a phone: listens on one private ntfy topic (outbound HTTPS stream, read unbuffered) and answers there with the CLI's assistant and plain rendering; conversation kept like `--chat`, `new`/`help` commands, answers split under ntfy's 4 KB limit, its own replies tagged so it never answers itself, reconnects without missing messages; topic in `~/.irt_ask_ntfy_topic`; `IRT_NTFY_SERVER`, `IRT_NTFY_TOKEN`; logged as `ntfy`. Started by `tools/runs/ask_irt_cli.ps1 -Phone` |
| `agent.py` | CHG-1349: `screen_view` orders the matches of every screen by the first cutoff, as the chart does (review B36). CHG-1347: `_named_district_count`; `_rank_area(ranked_itself=)` lets listed districts be ranked. CHG-1335: a comparison takes ten places. CHG-1333: `_add_sums`, `relative_change` (% change, multiples and differences between places, for the model only), `years_after` (2028 and thirty years: 2058). CHG-1332: `_headline_gaps` builds no hazard bands. CHG-1329: `_whole_state` (a state of one district is that district to every tool), `_state_namesake_lines` (Bihar is also a block), `_measures_used`. CHG-1188 N2 phase 0 (`design_n2_tool_agent.md`): `ToolAgent` keeps the chat history and lets the model call three tools — `find_places` (published districts and blocks, exact matches only, ambiguity returned for the model to ask; spelling options since CHG-1206), `place_profile` and `rank_places` (validated by `Assistant.plan_from_spec`, run by `Assistant._execute`). Each tool result carries the code-written finding, the lines to pass on and the numbers it allows. The reply's numbers are checked against every tool result in the conversation and the user's words, along with wording and code checks. A failed reply is sent back once, then the code findings are shown, and the disclosures are always appended. At most 6 tool calls per turn, logged as `<interface>-agent`. CLI `--agent` only. CHG-1189: numbers in the system prompt (measure names) are allowed; a turn that ends in the apology leaves the history; a scenario or period counts as the user's only when the user's words name it (`named_scenarios`, `named_periods`), otherwise it is disclosed as the assistant's reading; scenario, period and level spellings normalised (`normalise_scenario`, `normalise_period`), errors say how to recover (state names, 1990-2010, "2050s"); `method` and `statistic` in each result; failed drafts and flagged sentences kept in the check trace. CHG-1190: the reply check is per-number attribution (`attribution.py`); a failed turn keeps the user's message; period help text without example years. CHG-1191: the system prompt says IRT was developed by the Foundation for Resilience Actions. CHG-1192: `place_profile` takes a state name (since CHG-1328 the average of the district values shown, weighted by area, not the published `state_values`, which still include the two excluded models), says when a measure covers only some districts, and asks when a state name is also a district or block; with several results, each result's "Based on" lines are labelled. CHG-1193: the catalogue units are passed to the attribution check (`value_units`, with "nights" for night counts published in days); a rank's code-computed spreads (`block_spread`, `typical_model_range`) are facts of its measure; on the final attempt the sentences the risk check flags are removed (`remove_sentences`) and the rest is checked again, instead of failing the turn. CHG-1194: the tool loop is `_converse`; when a reply's numbers fail and no tool returned a result in that turn, the send-back goes through the tool loop (same 6-call cap across the turn) and tells the model to call a tool or drop the numbers and not to apologise; the draft and the check message leave the history, tool results stay. CHG-1200: `export_state` / `import_state` save and continue a conversation (history, allowed numbers, facts, turns) in another process, for the persona simulation's one-turn driver. CHG-1205: `AGENT_NUM_CTX` 32,768 (set on the model by `ToolAgent` and, before the warm-up, by the CLI); `compact_history` runs before each turn: earlier profile and ranking results keep finding, selection and rows as one text table (`compact_tool_content`, `plain_table`), and above `SHRINK_AT` (75 %) of the window, estimated at `CHARS_PER_TOKEN` 3, the oldest keep the finding only (`shrink_tool_content`); a `history` step is traced. CHG-1206: no spelling match is used by itself; `_matches` returns exact matches or options (whole-word containing names, then `spelling_candidates`, with level, district and state); `find_places` status `no_exact_match`, `place_profile` and `rank_places` errors list the options; `_reading_note` adds a disclosure when the place used is not named in the user's messages (a state counts as named through any of its districts or blocks). CHG-1208: calls past `MAX_TOOL_CALLS` within one reply are answered with `CAP_MESSAGE` and not run. CHG-1209: `Assistant._lead(about_call=True)` words a default as left out of the call; optional `time_words` on `place_profile` and `rank_places`, checked with `quote_in` against the user's messages, becomes the period's `Choice.quote`, and years after 2080 inside it add a latest-period note (`_apply_time_words`). CHG-1210: with no tool result in the turn, a reply failing its final check loses the sentences holding the failed numbers (`sentences_with_numbers`, danda-aware) and is checked again. CHG-1212: numbers in notes, pass_on lines and profile sentences that equal a row value of the same result stay tied to their rows (as the finding's do), not free. CHG-1214 (phase 1 B1): `compare_places` tool (2-5 places as ids or exact names, 1-4 measures, scenario/period/time_words; states refused with a pointer to `place_profile`; spelling options never used; reading note per place the user did not name; mixed district/block note), run through `plan_from_spec` and `Assistant._compare_places`; each cell is a fact of its place and measure, paired differences and model counts facts of both places; prompt rule 2 says to use it, not rankings, for named places. CHG-1215 (phase 1 B2): `change_over_time` tool (place, measure, optional scenarios, `threshold` that must be a number in the user's words, `threshold_direction`): published values for every period and scenario via `ops.change_over_time`, the mean where only the mean is published, `ops.model_agreement` per period and `ops.threshold_crossing` per scenario for districts with per-model yearly values (a note otherwise); snapshot measures and states refused; a scope line instead of the default-selection lines; every cell, crossing year, the threshold and the 10-90% bounds are facts of the place and measure. CHG-1216 (phase 1 B3): `list_measures` tool (family or ids; no arguments gives families with counts): the `metric_cards` fields with published names and units, snapshot or future-only status; a code line that the descriptions are draft wording; card numbers free except each measure's own thresholds; `compact_tool_content` shortens earlier lookups to ids and names. CHG-1217: measures with `higher_is_worse` False are marked "(lower = more hazard)" in the prompt's measure list, rule 5 says the direction depends on the measure, `_direction_lines` adds a code line under any result containing one, and `list_measures` cards carry `direction`. CHG-1219: facts carry their period (profile reference 1990-2010, future and change the selection, change_over_time each row's period, crossing-range bounds without a measure); `measure_units` passed to the check; periods kept through `export_state` / `import_state`. CHG-1221: `find_places` takes `sites` (name, lat, lon), placed by `Assistant.site_locator` (`sites.SiteLocator`) only when both coordinates are in the user's messages (`numbers_in_words`); points outside every block or swapped are reported, never moved; placed blocks kept in `ToolAgent.sites` (saved by `export_state`), and `_reading_note` names the site instead of the assistant's-reading note; the no-match instruction asks the user for the district, block or coordinates (it had allowed the model to use a district it knew). CHG-1222 (phase 1 B4): `explain_term` tool returns one `about.RECORDS` record with its citation (shown under the reply); its numbers are free and its quantities with units pass as written (`ToolOutcome.quoted`, `ToolAgent.quoted`, saved by `export_state`; `attribution_errors(quoted=...)`); the system prompt's draft About paragraph is replaced by the developer line and the rule to call `explain_term` (never explain IRT or its method from memory; for "is it official" give who developed it and the launch). CHG-1222b: `official` record routed from "is it official / a government tool"; records given as written. CHG-1223 (phase 1 B5): `screen_places` tool (2-4 conditions on different measures, comparators >=, >, <=, <, every cutoff a number in the user's words; state or all India, district or block) runs `plan_from_spec` task `screen` (`ops.screen_metrics`, model-by-model count from `_screen_stability`); `rank_places` `models_agree` runs `spatial_agreement` (districts only); ranking results carry `shortlist` (rank order with values, ties at the cut) and `shortlist_rule`; screen and agreement cells are facts of their place and measure. Reply order, top-N and superlative checks were built and dropped: a replay of 438 recorded replies flagged 17, nearly all false. CHG-1224 (B6): `write_up` tool (format board_note / memo / citizen_card, places, measures, title, rank_blocks, not_published, scenario, period) fetches each series through `_change_over_time` (and a memo's block ranking through `_rank_places`) and fills `write_up.py`; `ToolOutcome.document` is shown below the model's lead-in as written, once (repeats and pasted copies removed), and kept in the history; the tool result carries the text and says it is done (a result without it made the model call five times). CHG-1225 (C2, C3): prompt rule 6 (two or three sentences first; scenarios words first); a reply opening with a table, list or bare bold heading is sent back (`_LEADS_WITH_BLOCK`); `scenario_words_first` on the reply, the Based-on lines and the model's selection words (not on the code notes; never doubles words already there); notes fold to one line when the user's message asks for brevity (`_BRIEF`). CHG-1226 (run 3 check fixes): bare 4.5 and 8.5 are free where the reply names an SSP scenario; `_asked_periods` and a send-back when the reply gives future periods but none of those the user's latest message names; `ops.change_over_time(focus_periods=...)` writes its finding for the asked periods. CHG-1227: compact tool schemas (`tools` builds them with a `tool` helper; measure parameters are plain strings, the 60 ids written once in the system prompt; shared scenario/period/time wording); `_unknown_measure` returns the closest ids; `compact_tool_content` shortens earlier write-up and explain_term results; Ollama prompt_eval_count of system prompt plus tools 9,244 -> 4,533 tokens (tools 6,940 -> 2,205). CHG-1229: `compare_places` `with_reference` (`Plan.with_reference`, `Assistant._compare_places_with_reference`): one row per measure and place with the 1990-2010 value, the selection and the change, each a fact of its place with its period. CHG-1230: `rank_places` `areas` (up to `MAX_RANK_AREAS` 12 states or districts, each resolved by `_rank_area`) sets `Plan.rank_areas`; `Assistant._rank` pools the areas' masters and per-model series and ranks once on common model coverage. CHG-1231: `change_over_time` passes `FUTURE_ONLY_NOTES` (sea level: no 1990-2010 row, change columns or method wording; scope from 2020-2040). CHG-1232: prompt rule 4 (crop or option choices are advice; call `explain_term` "advice"; after a decline, in any language, no weighing of options or facts no tool gave). CHG-1233: `_package` adds a measure's `PROFILE_ROW_NOTES` limit to the pass_on lines of every non-profile result. CHG-1234: `levels_seen` (saved by `export_state`) and `_write_up_level_lines`: a write-up says when it uses a level no earlier result used and when a district shares its name with one of its blocks (with the block id). CHG-1235: `_twin_block`; `_place` reads a bare name shared by a district and one of its blocks (`_is_bare_name`) as the district with a pass_on line (`_bare_twins`, any tool) until block results exist (`levels_seen`), then returns both with ids; `_several_text` lets the model settle it from the conversation or ask (place_profile, change_over_time, compare_places, write_up). CHG-1236: the write_up result asks for a lead-in sentence that names no position (not above or below). CHG-1262: `_find_places` refuses a state that is not published (not in `_NO_STATE`, no close spelling), with the state(s) of a district of that name. CHG-1261: `_area_districts` resolves a ranking area that is a published district id (single and pooled areas); a block id is refused with its district and state. CHG-1264: `_write_up` refuses a place listed twice (same id) and answers a one-place board note with the memo/rank_blocks and by-id routes. CHG-1269: `_related_measures` puts the cards' related published measures (other families first, at most `MAX_RELATED`) and `RELATED_RULE` in every non-profile data result. CHG-1267: `RELATIVE_UNITS` (day, event, month, mm) decides which measures get relative columns in `_change_over_time`. CHG-1260: `_rank_places` refuses `models_agree` when the measure has no per-model values (`has_yearly_models`; the period-maximum reason from `PERIOD_MAX_NOTE`). CHG-1257: `_namesakes` (same level, same name) and `_namesake_note`/`_namesake_lines` in `_package` and write_up: a shared name the user wrote is disclosed when the user's words do not point only to its area (`_area_names`), it was not offered in an earlier turn (`offered`, from find_places `ambiguous`/`also_named` and ambiguous-name errors) and not already noted (`namesakes_noted`); both in export_state; `find_places` with a state adds `also_named`. CHG-1255: with no tool result, the fallback first removes only the sentences that fail the number check on their own (check attempt 4), then every sentence holding a failed number (attempt 5) if the rest still fails. CHG-1286: `place_aliases` looked up before the spelling matcher; code-written numbered place options (`_menu_text`, `menu`, `confirmed`, `place_words` in export_state); `_unpublished_claims` check. CHG-1303: `compare_places` results carry `headline_gaps` per place (`_headline_gaps`: the profile's plan and executor, no conversation state changed) and `gaps_note`; `compact_tool_content`/`shrink_tool_content` keep "no value is published" notes as `gaps`; `_group_gap_claims` sends back a clause saying a headline hazard is missing for either, both or neither place when one of the places in play (this turn's, else `last_places`, in export_state) publishes it; prompt rule 1 (a value missing for one place says nothing about another); a rule against judging the user's concern was measured and not adopted (user); CHG-1313: `screen_view` (what the model is sent of a screen: every place up to `MAX_SCREEN_ROWS` = 75, else the matches and closest misses, else every match by name with values for `MAX_BARS`), the user's cutoffs as facts, `MAX_RESULT_CHARS` = 16,000 for any tool result, and `screen_places` for one district's blocks; CHG-1315 (review B4): `_matches_in_state` looks for a name in the given state first, as a district and then a block; `also_named` and the same-name note also name a district elsewhere that shares a block's name; a state's name counts as evidence for that state only; CHG-1316 (review B12, S1): `_converse` sends the tool list with every call and also runs the rewrite; at the call or time limit it tells the model to reply (`LAST_CALL_MESSAGE`, not kept in the history), refuses further calls (`CAP_MESSAGE`, `TIME_MESSAGE`, `REWRITE_MESSAGE`; `MAX_REFUSED`) and never takes text beside a tool call as the reply; CHG-1320 (review B6): `own_words` removes a pasted write-up before the checks; `hear` and `take` collect what a reply is checked against (also for the replay harness); `_call_it` and `_as_named` tie the words a place was looked up by and the user's site names (`site_names`) to its values in every result; `_number_errors` is the one caller of the number check (tool limits, citations "§5.1", "8.5 °C" only as the user wrote it); a refused screen keeps the user's cutoffs; CHG-1324 (review M5, B15): a reply that fails twice is shown without the parts that failed (`_without_failures`), with the code-written findings in place of an opening that went or of a result whose values all went (`_findings_left_out`) and `LEFT_OUT_NOTE` under it; `LEAD_PROBLEM`, the only check of form, never discards a reply; `remove_sentences` and `sentences_with_numbers` are gone; CHG-1327 (review B5, B10, B39, B41): `_write_up` takes `scenario` "both" (one part per scenario) and `ranking`; `_which_scenario` sends a call without a scenario back once a turn when another is in play (`scenarios_seen`, saved with the conversation, or the user's words); `unpublished_scenarios` names one IRT does not publish; `_unshown` reads other tools' results without using up their same-name notes; `_blocks_in_order` ranks a memo's blocks by the district's id; `last_versions` lets a corrected note replace the first |
| `attribution.py` | CHG-1353: `_ranked_rows`: a table whose first cells begin with a ranking (ties allowed) has those numbers read as running numbers, words after them or not (review B49). CHG-1350: `value_claims` never reads a published period as a value ("121.2 days in 1990-2010 → 128.8 days", review B40). CHG-1219 (phase 1 C1): `Fact.period`; `unit_key` and `measure_units` (a value claim's unit must be its measure's unit, nights as days); `period_pairs` (a value then its period with only in/by/for/during/over between, or a period label then its value after a colon or table bar) and a list under a heading that is only a period; a paired number must be a value for that period. CHG-1212: free numbers pass only as written (the ±0.051 tolerance stays for tool values). CHG-1190 per-number attribution for N2 replies: tool rows become facts (value, measure, places); a reply is cut into sentences, list items (with their lead line) and table rows (with header and title); a number passes as a threshold of a strongly named measure, a free number (counts, years, user's numbers, code-written notes with measure names removed), or a fact whose place and measure agree with what the segment names. Strong naming: thresholds with units beside a name word, or a published phrase; specific words only rescue. Replay on the 2026-12-20 runs: 1 false flag in 48 Qwen replies; GPT-OSS's invented model count and Bhopal mislabels caught. CHG-1193: value claims (a number, or an arrow or range chain, followed by a published unit must be a fact's value, whatever its size and even if free elsewhere; `value_claims`, `unit_pattern`); thresholds by position (a written number and unit found in the name or metric-card definition of a measure the segment names or mentions, number words read as digits; word-unit thresholds in their "6-month" form, lists sharing the last unit, "1-in-100"); a unitless threshold names its measure only with one of its specific words; a space in a published phrase may be a hyphen CHG-1267: `_unit_fits` (a % change fact only with %, a multiple never with a unit) and `_MULTIPLIER` (a bare number is a multiple only before "times"/"×"/"fold"/"guna"/"गुना", never a % change). CHG-1320 (review B6): `digits` (number words), `plain_line` and `_copied` (text repeated from a write-up), a °C cutoff of any measure in use, `_versus`, `_tool_limit`, running numbers, "6+ days", ranges of multiples, cm for mm, changes "vs 1990-2010"; `close` rounds a half either way and never a number with decimals; paragraphs, not single sentences, are judged. CHG-1324: `spots` gives the line and place of each number that failed. |
| `context.py` | CHG-1352: a default is described as "IRT's standard choice, as none was chosen for this result", never "not in your question" (review B23). CHG-0872/0873 selection origins (`user` / `default` / `model`, plus `inherited`) and readers for a scenario, period or statistic stated in the user's words; CHG-1015 removes the phrase-route helpers, and the planner uses these readers to send back a model value that contradicts the user; CHG-1079 time grammar (spans from today, years, decades; boundary year belongs to the period it ends; under ten years -> 2020-2040 and after 2080 -> 2060-2080 with disclosures) and the "next 20 years" fix; CHG-1069c `selection_only` (wording that changes only the statistic, period or scenario); a literal interval within two years of a published period is that period, with a note (`CLOSE_PERIOD_NOTE`, user ruling 2026-12-05; an unpublished interval is never demanded, T36); CHG-1084 phase 1 `Choice.quote`, `quote_in` (normalised quote check), `literal_value` (scenario codes, mean/median, definite time values read from a quote) CHG-1082 decision D4: scenario and period join the reviewed defaults; origins read "IRT's standard choice" (reviewed) or "a provisional choice". CHG-1084 phase 3 removes `selection_only` (replaced by the model's `follow_up_changes`). CHG-1327: `written_scenarios` (a scenario named by its code or by IRT's own name for it; "worst case" and "high emissions" are readings), used by write-ups. |
| `answer_brief.py` | CHG-1123 (CHG-1082 phase 2) answer brief built by code for every written answer: task, places, plain measure names and what they count, selections in words with origin, key points (the code finding with derived facts), rows, allowed numbers, must-not lines, register; stored on `Answer.brief` for re-explaining; `names_subject` is the structural check that a written answer names its place or measure. |
| `briefing.py` | CHG-1111 district briefing (capability C-05, `docs/briefing_templates.md`): `BriefingData` and row types, code-written summary ("about" rounding), not-yet-included and caveat sections, ranking-honesty rule for block tables, data appendix and CSV (every value shown, including changes and the order check), self-contained HTML with the embedded logo and a static SVG trend chart, `save` into `<date>_<district>_<focus>/`; reads no data |
| `assets/irt_logo.png` | IRT logo embedded in briefing covers (copy of `early_warning/assets/irt_logo.png`) |
| `assets/irt_logo_horizontal.png` | CHG-1195 horizontal IRT logo (symbol and "IRT" side by side) drawn by the CLI splash (`splash.py`) |
| `assets/ask_irt_backdrop.png` | CHG-1198 the Ask IRT background picture for the Windows Terminal profile: white "Ask" and the logo with faint scan lines, 60 % of a transparent 16:9 canvas; regenerate with `python -m india_resilience_tool.assistant.splash --write-backdrop` |
| `checks.py` | CHG-0875 (R2-P03): flags sentences asserting risk or vulnerability in any public text, while allowing stated limits ("does not establish overall risk") CHG-1082 phase 1 adds `hard_jargon` (master column names, scenario codes, data field names, metric ids; the patterns the scorers share) and `unit_wording_problems` ("percentage points" for a non-% metric), applied to the model's explanation. S6 (CHG-1167): `strip_bracketed_codes` removes metric codes in brackets from written answers. CHG-1226: `CAVEATS` also accept "not a/an … risk or vulnerability", "not … or overall risk", "no … risk scoring", "doesn't combine … into a single number", limit verbs make/weigh/invent/hold/compute/label/give, a three-word gap, quotes stripped, and the user's own risk tolerance; replay of run 2-3 first drafts: 42 flagged sentences -> 14 CHG-1265: `CAVEATS` reads two Hindi-script declines ("न कोई ... risk", "overall risk [score] नहीं देता/है/...") with no `\b` around Devanagari; a negated change ("नहीं बढ़ेगा") or level ("कम नहीं है") stays a claim. CHG-1324: `reply_parts` cuts a reply into what can be left out (sentences, list items, whole tables and numbered lists), `cut_whole` adds what goes with a cut, `without_parts` joins the rest. |
| `evidence.py` | CHG-1147: the web tool's coded label moves from the method text to the method notes. Reviewed calculation records for published indicators, looked up by metric (CHG-0978/0985); metrics without a record get their card and registry description; an empty list states that IRT has no composite index. CHG-1009 keeps only official-plan pointers for declined advice (`ADVICE_POINTERS`) |
| `model_policy.py` | CHG-1329 `DASHBOARD_MEAN_NOTE`, the line shown when the mean of a temperature measure is asked for (to be removed with WR-02). CHG-1001 models left out of temperature-based metrics (CMCC-CM2-SR5, TaiESM1; ruling 2026-10-19) |
| `metric_cards.py` | User ruling 2026-12-05: plain 'tropical nights' means the 25°C count (nearest published threshold to the ETCCDI 20°C standard, said on the card). CHG-1024 adds `CONCERN_DEFAULTS` (draft, not yet read by runtime code): a default metric, alternatives and when to still ask, per common concern; broad risk has no default. CHG-1014 DRAFT plain-language cards for the 60 permitted metrics (what each measures, questions it can inform, what it cannot establish, easily confused metrics, data notes) for model-led metric choice; awaiting scientific review; not yet read by runtime code; CHG-1069a contrast wording for confusable cards (rain days vs amounts, warm spells vs warm nights, TX90p is not a hot-day count, "the mean" in follow-ups) CHG-1269: related links days at or above 35 °C -> heatwave days and the heavy-rain measures (Rx1day, Rx5day, R20mm, R95p, R99p) -> river-flood extent (present-day snapshot). |
| `permitted_metrics.py` | CHG-1013 the 60 metrics published in the web tool (vendor delivery `shared_data_20261029`); the bundle reader and catalogue refuse any other metric |
| `data.py` | CHG-1328 (review B2): `BundleReader.state_average`, the mean of a state's district values weighted by area, over the same climate models as the districts. Read-only reader over `processed_optimised`: district and block masters, yearly ensembles, per-model years; refuses unpublished metrics (CHG-1013); recomputes statistics without excluded models (CHG-1001); applies registry display scales (flood extent fraction to %, CHG-1015); place-name resolution accepts possessives and a trailing "district"; CHG-1064 checks each master against the catalogue mapping on first read (`check_columns`); CHG-1065 takes the district list from the published geometry Gap fix 2: `resolve_place` reads a "District, State" label even when a state is known, if the two agree. Gap fix 3: `Place.block` (with `level`, `key_column`, block labels), `BundleReader.blocks()` and `resolve_block` (exact, spacing variants, word-boundary prefix, ambiguity returned). S3 (CHG-1164): `close_names` matches misspelt place and state names (similarity ≥ 0.85, five letters or more; a clear winner or a list to ask about). CHG-1206 (N2 agent): `spelling_candidates` (every name ≥ 0.85, never narrowed to one) and `names_containing_word` (longer names containing the word as a whole word). |
| `operations.py` | CHG-1344: `decimals` (two for a ratio, one for every other unit), used by every tool, chart and write-up. Deterministic operations: `rank` with ties and `rank_with_filter`; CHG-1015 `screen_metrics` (two or more user-stated `Condition`s, logical AND, missing inputs unevaluable) and `headline_profile` (fixed headline set, snapshots and reference-less metrics, gaps blank); compare, compare places, threshold crossing, model agreement, shortlist stability, paired model changes and spatial agreement S1 (CHG-1162): `single_value`, one place and selection with no comparison (future-only measures such as sea-level rise), with the expected-blank reason.  CHG-1215: `change_over_time` (one measure, one place, every period and scenario; changes from the reference; optional model-agreement counts; blanks named, never filled). CHG-1226: `change_over_time(focus_periods=...)`. CHG-1231: `change_over_time(future_only_note=...)` and `headline_profile(future_only_notes=...)`: a future-only measure (sea level) has no 1990-2010 row or change and says which reference its values are a change from CHG-1267: `change_over_time(relative=True)` adds `% change, <scenario>` and `times 1990-2010, <scenario>` from the rounded values shown, only where the reference is above zero, never for future-only measures. |
| `fingerprint.py` | CHG-1153 wave 3 C-08/C-09 hazard fingerprint (ruling R-3): one column per hazard family, value and unit in every cell, fixed 1990-2010 national quintile bands plus 'beyond the 1990-2010 range' above the 99th percentile (edges cached, computed in the background at start-up), model-agreement mark below two thirds, flood extent and sea level off the scale, sentences for one place, per-hazard comparison of two to five places with model order agreement and no combined rank; `structured()` for `Answer.fingerprint` |
| `sites.py` | CHG-1153 wave 3 C-07 site input: point-in-polygon placement of named coordinates in published blocks (shapely STRtree over the block geometry listed by `sources.block_geometry_files`), honest refusal outside every block, swapped latitude/longitude reported not guessed, same-block notes, coordinates checked against the user's words |
| `briefing_family.py` | CHG-1153 wave 3 C-05 templates: site comparison memo, shortlist note and citizen card (code-written sections, HTML with SVG, CSV except for the card), section ids, chart count and summary sentences for the scorer |
| `need_finding.py` | CHG-1145 C-13 need-finding (`assistant/design_c13_need_finding.md`): hazard groups with headline and narrower measures, guided-question slots in order (place, hazard, hazard detail, horizon; at most three questions), code-built options with `maps_to` plans, the 'just show me' standard plan once a place is known, alternative readings from what the user left unstated, the restatement written from the plan, and decline offers; every option is checked by `Assistant.plan_is_runnable` |
| `about.py` | CHG-1329: `standard_choices` and `models` say that the dashboard still includes the two models Ask IRT leaves out (before, asking for the mean was said to give the dashboard's values). CHG-1222 (phase 1 B4): the reviewed "About IRT" text (`ABOUT`, the default answer) and method facts (`RECORDS`: data sources, what IRT is not, standard choices, model median, thresholds, SPI, WBGT, district and block values, river flood, relative sea-level change, what IRT does not publish, plus four C-14a terms), approved by the user 2026-12-23 (draft and sources: `assistant/about_irt_draft.md`); `Record.citation` gives the approved citation of the live Technical Guidance Note. CHG-1232: `advice` record, the reviewed `DECLINE_REASONS["advice"]` sentence only (no pointers to other plans; user, 2026-12-23). CHG-1272: `BASICS`, climate science basics (climate change, weather and climate, causes, warming so far, the 1.5 °C and 2 °C goals, scenario likelihood, India's warming, and `outside_basics` for anything else), each with an outside `source` (IPCC AR6, Paris Agreement, MoES 2020) that `Record.citation` gives instead of the note |
| `charts.py` | CHG-1277 (BL-0046 phase 1): `ChartSpec` (panels of series with optional model low/high), built by code from a `change_over_time` (trend) or `compare_places` (comparison) result; `main_chart` picks the turn's last charted result; refusals (other tools, failed calls, fewer than two values) and the disclosures every chart carries (statistic, scenario, model estimates, sea-level reference and single years, lower-is-more-hazard). CHG-1278: `rank_places` (ranking, top 15, whiskers from the model minimum and maximum columns, highlight only for an asked place at the ranked level), `screen_places` with exactly two cutoffs (screen), `place_profile` (profile: a panel per hazard with both values; the rest named as not drawn). CHG-1279: `spec_from_dict` (a chart back from its stored form; CLI and judge check). CHG-1282: `turn_charts` (one chart per charted result in run order; same-measure comparisons for more places and a second scenario merged; repeats once; at most `MAX_CHARTS` = 3, the rest counted); `main_chart` now its first chart. CHG-1281: a comparison with one column per place (no reference) drawn as one bar per place for the period shown, paired-difference columns not drawn; CHG-1313: a screen's chart reads the result's full table, not the model's shorter payload; CHG-1314 (review B32): a ranking without values (`models_agree` counts models) gets no chart |
| `chart_text.py` | CHG-1277: a `ChartSpec` as block bars (eighth-block precision; trends as period bars by scenario; bars start at the lowest value, said, when a value is negative), for `rich` and plain output. CHG-1278: rankings as bars in rank order with the asked place marked, screens as the matching places on the first measure, profiles as a 1990-2010 and future pair per hazard. CHG-1281: a panel of zeros draws no bars; a one-series comparison is one line per place. CHG-1313: a screen's places start with the one furthest past the first cutoff (lowest first for "at most"). CHG-1349: the last line says how many more meet every cutoff, not "in the table" |
| `chart_image.py` | CHG-1277: a `ChartSpec` drawn with seaborn and saved as 300-dpi PNG, PDF or SVG; line plots with `estimator=None`, bar frames checked for one row per bar (`OneRowPerBarError`), the model range shaded with `fill_between`; matplotlib and seaborn imported only when an image is drawn. CHG-1278: horizontal ranked bars with whiskers and labels past them, a scatter with the cutoffs as lines and matches labelled, a grid of per-hazard bar pairs. CHG-1281: comparison place names wrapped with room above the notes; no legend for one series. CHG-1282: file names never overwrite (a suffix when two charts share a second and a measure) |
| `guidance.py` | CHG-1271: the sections of the live Technical Guidance Note for the `read_guidance` tool, parsed from `technical_guidance_note_live.md` (numbered and appendix headings; figures as captions; References left out); `section_text` cuts a section over 10,000 characters at a paragraph boundary. CHG-1274: `SECTION_NOTES`, fixed notes `read_guidance` adds where a section describes the web app rather than Ask IRT (§4.3: IRT publishes the mean and median; the web dashboard shows the mean by default, Ask IRT the median unless the user asks for the mean, CHG-1275) |
| `technical_guidance_note_live.md` | CHG-1271: Markdown snapshot of the live Technical Guidance Note (irt.resilience.org.in/technical-documentation) that `read_guidance` quotes; written by `tools/docs/snapshot_guidance_note.py`, never edited by hand |
| `write_up.py` | CHG-1224 (phase 1 B6): board note, memo and citizen card written by code from series of published values (`Series`, `PlaceSeries`; fixed templates, words-first scenarios, approved source line, `NOT_PUBLISHED` lines); formats approved by the user 2026-12-23 (`assistant/design_b6_write_up.md`); English only; never a recommendation, combined score or choice between places CHG-1263: the ordering sentence names every place tied at one decimal (`_leaders`) and leaves out a district listed with its own blocks (`PlaceSeries.holds_listed_blocks`, `is_block`, set by the agent). CHG-1320: `without_copies` removes a pasted copy from a reply and keeps the model's own words around it. CHG-1327: `board_note`, `memo` and `citizen_card` take one part per scenario; `rank_line` (tied places share a number); the direction sentence and a measure's short limit (`Series.limit`) inside the note; "both places", one figure when both ends are the same, no empty model-count column, one decimal for small values on cards. |
| `terms.py` | CHG-1146 C-14a IRT terms explained from the Technical Guidance Note: fixed plain restatements of scenarios (§2.1), periods (§2.2), the 1990-2010 baseline (§2.2, §5.1; SPI left out, settled 1981-2010), combining models (§4.3) and downscaling (§3.1-3.3), with cited sections; published metrics cite their note sections by family (none for sea level); anything else gets an honest 'no reviewed explanation yet' |
| `plain_labels.py` | CHG-1116 plain, code-free metric names for user-facing text (`PLAIN_LABELS`: name and what one value counts, all 60 published metrics), reviewed by a separate session 2026-12-10; codes stay in model-facing labels and cards. Percentile metrics whose registry baseline is not 1990-2010 say 'the baseline period'. Wired into answers in CHG-1119 (`MetricEntry.name`): findings, tables, briefings, clarifying options, other measures and notes; method details show the plain name with the web tool's coded label; model-facing cards and prompts keep the coded label; a reply equal to one of the plain-name options names that metric. |
| `place_aliases.py` | CHG-1286 (user-reviewed 2026-12-29): `CITY_ALIASES`, 33 common city names, nicknames and old spellings (Vizag, Bombay, Madras, Calcutta, Bangalore, Gurgaon, Kochi, Cawnpore, Jubbulpore ...) -> the published districts and blocks they may mean, offered as numbered options by `find_places` before the spelling matcher (so Kochi no longer offers Korchi block). Kept apart from `utils.naming.NAME_ALIASES`, which joins the data files |
| `planner.py` | CHG-1147: the clarity reading also returns `term` (an IRT term, measure_definition, other); follow-ups that could be term questions get it afterwards, for the term only; a request for actions is read as clear, not goal-only; the published-threshold daily send-back runs before the level checks. CHG-1145/1146 (wave 2): a clarity reading (`read_clarity`: clear, partly clear, goal only, show me; the purpose; hazards named) in a separate model call run alongside the task step for new questions and replies, so `TASK_SCHEMA` is unchanged by it; goal-only messages keep places that resolve and are not sent back for loose area names; declines keep their places; decline categories attribution, policy, general_science; a yearly count at a published threshold (35 °C days, 25 °C nights) is sent back from task daily; method subject `irt_term` with `term`. CHG-1068 every `TASK_SCHEMA` field required (partial requirement made the model drop state, level and limit) and a state named in the question but missing from a rank, screen or spatial-agreement plan is sent back. CHG-1067 field descriptions in `TASK_SCHEMA` written into the prompt by `field_guide`, today's date in the prompt, a proposed value labelled as the model's reading even when it equals the default. CHG-1024 low-reasoning improvements: metric ids restricted to the shortlist, explicit method `subject`, capped arrays, ordered decision rules and worked examples in both prompts, precise error messages, period-code checks, screen/rank revision in the metric step, shortlist that keeps cards whose threshold the user names. CHG-1015 model-led planning: task step and metric step (schema-constrained), card shortlist, and checks that return reasons without substituting (permitted and published selections, user-stated cutoffs and thresholds, ambiguous places, selections contradicting the user's words, unpublished temperature thresholds to the daily task); typed daily requests; CHG-1078 one place plus a named hazard routes to a period comparison, declines and threshold questions caused only by missing selections are sent back, daily needs a stated threshold; CHG-1079 ruling table for everyday wording in the prompt, `low_emission_request`, reference wording plus a later reading becomes the comparison, two later periods compare with each other, a historical comparison outside 1990-2010 is sent back; CHG-1080 statistic wording; CHG-1081 follow-ups keep the previous metric; CHG-1069a a ranking or comparison on a risk with no named measure must ask first (ruling 3), and a later comparison period without a scenario keeps the question's scenario; CHG-1069c a follow-up that changes only the statistic, period or scenario must keep the previous metric(s) when they serve the new plan (sent back otherwise); CHG-1069d `named_metric`: a question that uses exactly one metric's name (label before the bracket, longest match) must include that metric, and it is always on the shortlist; CHG-1084 phase 1 task-step `evidence` (the user's words per selection) with checks: a quote must be in the question, a value needs a quote unless code reads it or it carries over, a literal or definite-time quote must match its value, a non-default comparison needs words; everyday readings disclosed as the assistant's reading of the quote; `RULINGS` table written as ideas and rendered into the task prompt; CHG-1084 D4 `step_think` (reasoning per planning step, e.g. the task step at medium); method rule: an overall combined score is a composite index (T39); CHG-1069b choose and disclose: when the task step found one hazard group, a metric-step clarifying question is sent back (a risk question still asks, ruling 3), and `Plan.alternatives` lists up to three other shortlisted cards of that group in the answer CHG-1084 phase 3: `follow_up_changes` in `TASK_SCHEMA` and on `Plan`; the follow-up prompt keeps earlier fields only for unchanged parts; kept metrics skip the metric step only when the model's list (capped at four) holds selection parts alone; a non-ranking task at block level is sent back with the exact reason (journey J3-08). Gap fix 2: a block ranking may name one district (`Plan.scope_district`, the district's state); a district ranking of one place is sent back toward its blocks. Gap fix 3: block places for profile, compare_places and compare_periods (`BLOCK_PLACE_TASKS`); a district name is a block only when the question says "block"; block names at district level are sent back to block level. CHG-1111: `briefing` task (one district, focus from families; no hazard named -> the focus question with the headline hazards suggested). CHG-1130: `wording` follow-up part; a wording-only follow-up returns the previous plan with `reexplain` (and its `last_brief`), no new analysis. CHG-1112: observed-data answers out of scope (user decision 2026-12-09): no `source` field in the daily schema (daily requests are projections), decision rule 8 and its worked example send observed-record questions to `unsupported` / `observed_records`. S1 (CHG-1162, `assistant/design_sendback_simplification.md`): `_drop_unrequested_comparison` removes the default 1990–2010 comparison for future-only measures (sea-level rise) with a note; a repeat stop was tried and withdrawn. `loop.give_up_text` says what was understood and why it stopped. S2 (CHG-1163): selection quotes are no longer checked against the user's spelling (disclosed instead); literal values, missing words and comparison shapes are repaired by code, not sent back; `period` and `compare_period` are schema enums. S3 (CHG-1164): level set from the published names, misspelt district, block and state names matched by `data.close_names` and disclosed, one-district rankings rank its blocks, a block ranking with no area is asked about by code, profile with one hazard becomes its change, daily counts at published thresholds use the published measure, river flooding over time answers heavy rainfall with `RIVER_FLOOD_NOTE` and the flood map offered (`Plan.flood_substituted`); a district or state written in the question scopes a block ranking before code asks; a district in the state field moves to places; a state narrows an ambiguous name but never hides a place in another state (`_district_match`, `_block_match`); `shortlist_cards(allow_snapshots=...)` leaves unnamed snapshot cards out for tasks that cannot run them. S4 (CHG-1165): `metric_schema(kinds=...)` offers choose or clarify per call, conditions only to rank/screen, one measure to one-measure tasks; `_runnable_cards` drops measures not published for the selection, a worded comparison or the task's per-model series; several named blocks to rank become a comparison; a one-place view of several places becomes a comparison; list stability after a ranking repeats the ranking. S5 (CHG-1166): kept and named measures included by code; cutoffs dropped from tasks that take none; rank with several cutoffs becomes screen, screen with one measure and none becomes rank; no cutoffs or level anywhere in the question gets a code-built question (`_ask_for_levels`); one level-like number (`_level_numbers`) is a crossing's threshold. |
| `llm.py` | CHG-1188 `tools` on `OllamaModel.chat` (Ollama function tools; `ModelReply.tool_calls` as `{name, arguments}`, JSON-text arguments parsed) and a queued `ModelReply` returned as it is by `ScriptedModel`. CHG-1084 D4 per-call `think` override on `OllamaModel.chat` and `ScriptedModel.chat`. CHG-1085 default address `127.0.0.1:11434` (`DEFAULT_OLLAMA_URL`; `localhost` added 2 s per call on Windows). CHG-1066 `keep_alive` 30 min on every request and `OllamaModel.warm_up()` (same `num_ctx` as chat). CHG-1024 caps generated tokens per call (`num_predict`). Thin model adapter: `OllamaModel` (`/api/chat`, JSON-schema output; CHG-1023 streams each call and records time to first token, time to the first answer token, reasoning time and characters, plus Ollama's server timings and token counts) and `ScriptedModel` for tests CHG-1173 `parse_think` (command-line `false`/`true` become real values: the CLI had sent Qwen the string `"false"`, which kept thinking on) and optional `on_token(call, kind, text)` hook on `OllamaModel` for every streamed piece; a failing hook is logged and ignored CHG-1241: `ModelReply.stop_reason` (Ollama `done_reason`, `length` when `num_predict` cut the reply) in `trace_metrics`. CHG-1242: one retry when a call fails before any output, on a connection failure (`retries`; read timeouts only with `retry_on_timeout`, for batch jobs). CHG-1243: `OllamaModel.digest()` reads the served model's digest once from `/api/tags`. |
| `stats.py` | CHG-1023 response statistics: one record per answer with stage times (planning, checks, explanation, data read, execute, other) and every model call's timings; appended as JSON lines to `IRT_ASSISTANT_STATS_LOG` when set; question text only with `IRT_ASSISTANT_STATS_QUESTIONS=1`; `summarize` for percentiles |
| `loop.py` | CHG-1351: `_compare_places` names every place that ties for the highest value, or says all are equal; the model counts of two places are named by block or district, full labels when those are the same (review B8). CHG-1347: `_rank` orders by the published value; `AGREEMENT_MIN_MODELS` (10) for the model-agreement line. CHG-1144/1145/1146 (wave 2): answer fields `mode`, `options`, `question_slot`, `alternative_readings`, `restate`, `explanation`; `plan_from_spec`/`plan_is_runnable` (an option's plan passes the planner's structural checks); guided goal-only conversations (`_guide`: one code-built question per turn, at most three, show-me, restatement on the first answer); alternative readings for partly clear questions; decline offers; `run_reading` for a tapped reading; IRT-term and metric explanations on method answers. CHG-1015: `Assistant.ask` runs the checked plan from `planner.py`: clarifications and code-written declines (advice attaches the headline profile), execution by task, a code-written opening finding, model explanation for rankings, comparisons, crossings and model agreement with number and wording checks, disclosures and a final audit; CHG-1079 shows `selection_notes` (time and low-emission disclosures) in the opening lines CHG-1111: the `briefing` task gathers a district briefing from the existing operations (profile rows with 2020-2040 and the model range, block rankings within the district, period values, model agreement), writes it under `outputs/briefings/` (or `IRT_ASSISTANT_BRIEFING_DIR`) and answers with `kind="briefing"` and `Answer.briefing`; briefings are kept for follow-ups. S6 (CHG-1167): the writing step allows numbers the user wrote, the 20-year period length and numbers in notes and measure cards, and strips bracketed codes instead of sending the answer back. CHG-1168: `_route_term` does not turn a results question for a place or area into a term explanation (the term is wording). CHG-1223: `plan_from_spec(extra_tasks=...)` lets the N2 agent run `screen` (with `conditions`) and `spatial_agreement`; option plans unchanged CHG-1260: `plan_from_spec` refuses a per-model task (`YEARLY_MODEL_TASKS`) for a measure without per-model values, the planner's own rule, which this path had skipped. CHG-1282: `Answer.charts` (every agent chart, `chart` the first) and `Answer.charts_not_drawn`.; CHG-1313: `plan_from_spec` scopes a block screen to one district; `_screen_stability` matches places by state, district and block, not by name |
| `sources.py` | CHG-1328 `district_areas()`: each district's area from the published geometry, the weights of a whole-state average; stops when a district has none (the `state_values` files are no longer read). CHG-1065 `districts()` reads district names and keys from the published geometry. CHG-1046: the only place Ask IRT resolves data locations and builds paths: published bundle root (`IRT_PROCESSED_OPTIMISED_ROOT` / `IRT_DATA_DIR` / default) and daily folder (`IRT_ASSISTANT_DAILY_DIR` / `<bundle>/daily_series`), metric file paths for permitted metrics, state list from the published geometry (stray state files reported and ignored), startup report and per-answer source record Gap fix 3: `blocks()` reads the published block geometry properties. |
| `cli.py` | `python -m india_resilience_tool.assistant.cli [--chat] [--json] [--trace] "question"`; `--trace` shows each rejected plan or explanation with its reason (CHG-0861); in `--chat`, a reply to a clarification resumes the original question (CHG-0874) CHG-1173: behind the scenes shown live on stderr by `LiveView` — the model's reasoning and output stream as generated (one call at a time; a parallel call is held and shown whole), and each step is printed in full when it finishes (checks, send-back reasons, server timings, every trace field); `--steps full|names|off`, `--no-stream`, `--quiet` CHG-1174: drawn with `rich` in a terminal — step marks (✓ passed, ↻ sent back, ✗ gave up), yellow send-back reasons, dim timings and reasoning, the answer as Markdown with a table; a context meter per model call (tokens read + written of the model's window, 16,384 tokens or 32,768 with `--agent` since CHG-1205, green/yellow/red) and a per-question summary (fullest call, totals); `--color auto\|always\|never` (auto honours `NO_COLOR`); piped output and `--json` stay plain via `render` CHG-1183: default model `qwen3.8:27b` with thinking off (`DEFAULT_MODEL`, `DEFAULT_THINK`, also used by the phone bridge); `--model gpt-oss:20b --think low` for the alternative. CHG-1195/1196: `--chat` opens with the splash (`--no-splash`; no animation since CHG-1201); colours from the IRT logo (`SUN`, `SKY`, `BRIGHT`, `QUIET`, `THEME`): a yellow "You" tag, the answer in a sky-blue "Ask IRT" panel with its tables and grey "Based on" lines, steps, notes, timings and context meters grey with a grey edge; in a terminal `LiveView` collapses the stream to one transient line per running call (`collapse`), captured or piped stderr keeps the full labelled stream CHG-1242: the chat loop catches an unexpected error in a turn, prints it and continues. CHG-1277: `--charts text|image|both|off` (default text: block bars under the table), `--chart-format png|pdf|svg` (300-dpi PNG default), `--chart-dir` (default `logs/ask_irt/charts`), `--open-charts`; `save_image_chart`. CHG-1282: every chart of a reply drawn in text and rich output, with the not-drawn line under them; `save_image_charts` writes one file per chart and lists each path. CHG-1284: `new` or `/new` in the chat starts a new conversation (`start_new_conversation`: `ToolAgent.reset` and a new log session); a code-written `GREETING` from the reviewed About IRT records at the start of a chat and after `new`, display only. CHG-1285: the live view shows a step's model output also when the stream is collapsed; `--trace` rejected plans in full (no 400-character cut); CHG-1313: `shown_tables`: of a screen only the first ten matches are printed, whichever tool ran last and also when no place matches; CHG-1314 (review B32): `show_answer` draws the answer, again without charts when drawing fails, and at worst prints its text; a display error never ends the chat |

CHG-1015 replaced the phrase-matched routes described in the CHG-0962 to CHG-0987 notes below (heat-and-drought, decision shortlists, outdoor rank, heat risk, spatial agreement, rank filter, bed shortfall, named-district screening) with the model-led planner; `plan.py` and `data/hospital_capacity.py` were removed. The notes remain as history.

CHG-0976 extends the district profile with a brief on comparable heat, rainfall
and drought indicators. CHG-0977 resolves scoped heat-risk comparisons and
resumable shortlist clarifications in code. CHG-0978 routes covered methodology
and public heat-health questions to reviewed sources. CHG-0979 reads annual
per-model windows with column and row filters, then counts shortlist inclusion
on a common district set. The
[staged evaluation](assistant/evaluations/irt_vs_cravis_assessment.md#16-staged-fulfilment-replay-chg-0976-to-chg-0979)
records the results against the ten original prompts.

CHG-0980 routes an explicit planning purpose to a district or block heat
shortlist. `plan.py` keeps scope and climate selections through clarifications.
`catalogue.py` binds each purpose to a primary measure and up to two supporting
indicators. `operations.py` ranks the requested places and checks whether
membership changes across models on complete common coverage. The cutoff
check compares period levels and the geographic agreement analysis from
CHG-0979 compares changes from the reference period.

CHG-0981 uses the same shortlist operation to return a provisional daytime
heat screen for generic heat-risk requests with a stated geography and size.
The primary measure is days with Tmax ≥35°C. A purpose supplied in a later
turn can reuse the shortlist's administrative level, scope, size and climate
selections.

CHG-0982 executes the joint heat and drought screen immediately with
provisional cutoffs where needed and reports one-at-a-time sensitivity.
CHG-0983 adds reviewed heat-health action evidence and suggested delivery
checks. CHG-0984 compares paired heat indicators and runs model shortlist
agreement on shared geography and models across the published hazards.
CHG-0985 publishes reviewed indicator calculation records through
`evidence.py`, with examples and bundle identity when available.
CHG-0987 adds an explicit district-level hospital bed-shortfall ranking
when an aggregate catchment forecast is configured. The input contract and
complete-period reduction are in `data/hospital_capacity.py`. The ranking
reports peak unmet beds and total unmet bed-days.

CHG-0962 adds a narrow metric-first workflow. `plan.py` resolves one explicit
tropical-night filter on a previous ranking and retains its metric, geography,
limit and climate selections. `loop.py` handles clarification and renders the
filtered finding and coverage from the computed result.
CHG-0963 exposes structured coverage on `Answer`, including analyses with zero rows,
and exposes the clarification prompt alongside its numbered options.
CHG-0966 adds `screen_places` for prioritizing a fixed list of 2–10 named districts
for further outdoor-heat assessment. `plan.py` validates the stated candidate
list, review slots, and projection window and resumes focused clarifications.
`operations.py` applies the published outdoor WBGT indicator to that list,
records the closest alternative or a cutoff tie, and retains unevaluable
districts. `loop.py` reports the computed findings and the evidence to verify next.
CHG-0967 keeps the geography and size of a declined ranking in `plan.py`.
`Answer.remember_plan` in `loop.py` carries it through the CLI and the Chainlit chat.
An explicit revision for outdoor workers runs the published outdoor WBGT ranking,
asks for a missing scope or size, and reports coverage and any comparable
change in shortlist membership.
CHG-0968 adds a district heat-and-drought screen using the published extreme-heat
day count and SPI-3 drought-month count. `plan.py` validates the two explicit or
confirmed cutoffs and keeps the selection across revisions. `operations.py` joins
the masters by district key, applies both conditions to stored values, and
computes coverage, nearby cases and membership changes. `loop.py` renders the
computed findings and the Ask IRT view provides the full evidence table.
CHG-0970 preserves explicit ranking limits, comparison windows and crossing
comparators. CHG-0971 checks observed-data requests and exact temperature
counts against the available products. CHG-0972 focuses clarification and
distinguishes a revision from a complete new task. CHG-0973 adds computed
findings for rankings, comparisons, and crossings. CHG-0974 checks explanatory
claims about district values, comparison direction, and model agreement, and
states when a comparison leaves its cause unresolved.
CHG-0975 uses `operations.py` and `loop.py` to write routine heat-profile
findings and report paired coverage from the computed table. The Ollama
adapter records model loading, prompt evaluation and generation timings and
token counts when available. Planning and explanation traces expose those
measurements.
The CHG-0969 district pilot uses the approved daily operations in
`assistant/daily_climate.py`. The manifest and Parquet contract live in
`data/daily_climate.py`. The daily area-weighted reduction and native-calendar
aggregation live in `compute/daily_climate.py`. Build an isolated pilot with
`python -m tools.optimized.build_daily_climate`. Ask IRT and the CLI accept the
result via `IRT_ASSISTANT_DAILY_DIR`.
CHG-0986 adds an optional historical Tmax extension for the same districts
and models and records the experiment boundary in the inventory.
CHG-0988 builds a new model-only pilot from the local Tmax inventory and
records coverage by model, experiment and year. Daily threshold answers
report historical simulation evidence and scenario-specific medians and
ranges from complete model windows. The runtime redirects explicit
observational requests to the missing source requirement.
CHG-0989 uses a common model cohort for median decision shortlists and labels
published-statistic fallbacks. CHG-0990 pairs district differences by model and
reports direction agreement. CHG-0991 carries model experiment provenance into
tables and charts and retains the executed method for conversational follow-ups.
CHG-1001 adds `model_policy.py`, which applies the 2026-10-19 ruling: CMCC-CM2-SR5
and TaiESM1 are left out of every metric that needs daily temperature. `data.py`
filters them from per-model reads and recomputes master mean, median and model
count, and yearly ensemble statistics, from the remaining models. The daily
reader drops them from temperature series.
CHG-1009 returns to D3 option A: questions about preventing heat-related illness
or deaths are declined without a model call, attach the named district's heat
profile, and point to official plans. It removes the CHG-0978/0983 action list
and the Nagpur and Cuttack paragraphs. Place matching accepts possessives.

### `india_resilience_tool/compute/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `r95p_variability.py` | Streamlit-free builder for the `r95p_interannual_variability` admin masters (CHG-0778; computation moved unchanged from `proposal_bundles.py`) |
| `master_builder.py` | Build admin district/block master CSVs plus Parquet companions for runtime serving |
| `spi_adapter.py` | SPI adapter around `climate-indices` |
| `gridfirst_spatial.py` | Shared grid-first spatial overlap and NetCDF/sidecar cache helpers used by Heat Risk v2 and Drought Risk v2. Includes `subcell_idw_fill` (CHG-0305): a post-aggregation inverse-distance fill for sub-grid-cell polygons (e.g. Lakshadweep coral atolls) that overlap only ocean-masked NaN cells — fires only when a unit is smaller than half its overlapping cell (in EPSG:6933) **and** has no finite cell; base aggregators stay byte-identical. Filled values are flagged in-data via a per-(unit, metric) `climate_fill_method` master column (`native`/`idw`), threaded through the pipeline period roll-up, `master_builder` and the optimised publish whitelist; the former composite propagation path was removed with composite scoring. See `docs/subcell_climate_fill_methodology.md` |
| `heat_stress_gridfirst.py` | Heat Stress v2 grid-first Twb and tropical-night metrics for admin district/block outputs, with private annual cell caches under `processed/_internal/heat_stress/grid_metrics/`; shared TN90p/WSDI remain in Heat Risk v2 |
| `drought_risk_gridfirst.py` | Drought Risk v2 grid-cell SPI, annual count/spell metrics, period rollups, NaN-aware polygon aggregation, and private cache helpers. Includes `load_or_build_monthly_cube` (CHG-0108): a per-`(model, scenario, grid_id, year-span)` monthly-precip-cube disk cache under `processed/_internal/<drought-root>/monthly_cube/<model>/<grid_id>/<scenario>/<min>-<max>/pr_monthly.nc`, keyed by `DROUGHT_MONTHLY_CUBE_METHOD_VERSION` + a union (baseline∪scenario) input-file hash + `index_range`; it memoizes the shared `concat_years`+`daily_to_monthly_totals` load that all SPI scale slugs of a unit otherwise rebuild redundantly |
| `evapotranspiration.py` | Hargreaves-Samani PET and extraterrestrial-radiation arithmetic, unit conversion and aridity classes. Consumed by the P/PET path in `drought_risk_gridfirst.py`: monthly PET caching, annual precipitation/PET ratios, coverage-gated period means and admin aggregation. PET masks inverted temperature pairs (`tasmax < tasmin`); version-2 caches and completion markers invalidate earlier clipped-range outputs. Registered as `aridity_index_p_over_pet`, an individual drought metric; composite scoring is retired. |
| `extreme_rainfall_gridfirst.py` | Extreme Rainfall / Flash Flood v2 admin grid-first Rx1day, Rx5day, R20mm, R95p, R95pTOT, CWD, and CDD (CHG-0029) compute with private annual grid and threshold caches; CHG-1345 annual and June-September rainfall totals and the longest June-September dry spell |

#### `india_resilience_tool/compute/tests/`

| File | Purpose |
|------|---------|
| `test_spi_adapter.py` | SPI adapter tests |

### `india_resilience_tool/config/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `dashboard_bundles.py` | Declarative dashboard domain catalog: ordering, grouped selector labels, canonical names and supported admin levels; no composite binding |
| `constants.py` | UI, styling, scenario, and geometry-render constants, including `ADM2_MIN_AREA`/`ADM3_MIN_AREA` (boundary-load min-area thresholds shared by `app/geo_cache` and the offline state-value precompute for parity) |
| `metrics_registry.py` | Canonical metric, pillar, and domain registry. `supported_statistics` populates the ribbon's Statistic dropdown; `retained_master_statistics` is the separate, default-empty declaration of extra `__<stat>` master columns the optimized builder keeps as provenance **without** offering them as selectable statistics (CHG-0673) |
| `model_policy.py` | CHG-1331 shared list of climate models left out of temperature-dependent metrics (CMCC-CM2-SR5, TaiESM1) and the rule for which metrics those are; used by the compute planner, ensembles, master builder, WBGT publishers and Ask IRT |
| `paths.py` | Library-side path config mirroring root `paths.py` |
| `variables.py` | Dashboard-facing variable registry derived from metrics registry |

### `india_resilience_tool/data/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `adm2_loader.py` | District boundary loading, normalization, and FeatureCollection builders |
| `adm3_loader.py` | Block boundary loading and normalization |
| `admin_coverage.py` | Admin district/block feature-key coverage helpers |
| `crosswalks.py` | Polygon crosswalk validation and context builders for district/block → basin/sub-basin context (basin/sub-basin retained only as read-optimized admin context) |
| `discovery.py` | Processed-artifact discovery helpers for yearly files and outputs |
| `exposure_summary.py` | Streamlit-free exposure-context summary builders for admin district/block cards |
| `hydro_loader.py` | Basin/sub-basin geometry loading, validation, keys, and render simplification for the retained admin basin-outline overlay and crosswalk context |
| `hydro_summary.py` | Streamlit-free hydrology-context summary builders for the admin district/block Hydrological Context card |
| `river_loader.py` | Cleaned river-display loading, validation, reconciliation, diagnostics, and district-slice filtering helpers for the admin river overlay |
| `river_topology.py` | Streamlit-free river reach validation and river summary builders |
| `master_columns.py` | Streamlit-free master column resolution helpers |
| `master_loader.py` | Robust master-table loading, normalization, schema parsing, and Parquet-first runtime preference |
| `optimized_bundle.py` | Path helpers and compact-contract helpers for the `processed_optimised` runtime bundle, including optimized geometry and context paths, plus `optimized_state_values_path[_from_metric_root]` for the precomputed area-weighted `state_values/admin/<level>/all_states.parquet` table (kept out of `is_optimized_metric_root`'s child list) |
| `source_inventory.py` | Persistent raw NetCDF inventory shards for source discovery, validation, engine reuse, and marker-invalidating source signatures |
| `merge.py` | Boundary ↔ master merge helpers for district and block |
| `spatial_match.py` | Click/selection matching helpers for admin flows |

### `india_resilience_tool/utils/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `naming.py` | Name normalization, aliasing, and join-key helpers. Folder/file tokens (`safe_fs_component`/`hydro_fs_token`) strip Windows-illegal trailing dots/spaces so processed dir components are Win32-traversable (a trailing `.` makes `pathlib.glob` raise `WinError 3`). |
| `processed_io.py` | Lightweight Parquet/CSV I/O helpers for processed outputs |

### `india_resilience_tool/viz/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `charts.py` | Chart and figure generation for details and portfolio flows |
| `colors.py` | Color scales, legends, and map-color helpers |
| `exports.py` | PDF/ZIP export helpers |
| `folium_featurecollection.py` | Streamlit-free FeatureCollection patching/filtering helpers |
| `formatting.py` | Numeric/text formatting helpers; CHG-1346 a day-of-year metric (`DAY_OF_YEAR_UNITS`) is shown as a date (`format_day_of_year`) |
| `style.py` | Shared plotting/style helpers |
| `tables.py` | Rankings and comparison table formatting/builders |

## Tools inventory

### `tools/`

| File | Purpose |
|------|---------|
| `AGENTS.md` | Tooling-specific agent instructions |
| `README.md` | Tooling overview and command reference |
| `__init__.py` | Package marker |
| `docs/` | Offline documentation asset generators and vendored dependencies for committed dashboard docs |
| `subbasin_shp_explore.py` | Inspect, repair, and export canonical hydro boundaries |
| `git_hooks/pre-push` | CHG-1245 Ask IRT pre-push gate: focused tests, guardrail replay (with `.git/irt-bundle`) and ruff when a push touches Ask IRT; interpreter from `.git/irt-test-python`; install with `cp tools/git_hooks/pre-push .git/hooks/pre-push` |

### `tools/cyclone/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `iris_hazard.py` | **IRIS-based cyclone wind hazard (CHG-0998).** IRIS synthetic storms (North Indian Ocean, 10,000 years, Category 1+), IRIS radial wind profile, return-period wind and 20-year chance per 0.1-degree cell, IMD 3-min km/h conversion, and Knutson et al. (2020) future factors via CLIMADA's GMST log-linear scaling parsed from source text. Not runtime |
| `build_mockup.py` | Computes all 784 districts, adds IBTrACS observed passages (within 50 nm, IMD peak class), writes `IRT_DATA_DIR/cyclone/derived/{cyclone_district_metrics.csv,cyclone_mockup_payload.json}` and renders `docs/cyclone/cyclone_risk_mockup.html`; `--dry-run`, `--from-payload` |
| `plot_observed_figure.py` | Static A4 PDF of observed cyclones near each district with all IBTrACS tracks coloured by IMD category along the path, from the saved mockup payload; writes `docs/cyclone/cyclone_observed_tracks.pdf`; `--dry-run`, `--preview PNG` |
| `templates/cyclone_risk_mockup.html` | Page template for the Cyclone Risk design mockup (IRT shell palette; one `__PAYLOAD__` marker) |

### `tools/data_acquisition/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `download_era5_daily_stats_structured.py` | Download structured ERA5 daily stats from CDS |
| `prepare_jrc_rp100_source.py` | Prepare and finalize a JRC v2.1.2 RP-100 source inventory/manifest from a local official `tile_extents.geojson` or explicit tile filename list. Default mode selects India-intersecting tiles from the canonical boundary union buffered by one native pixel (`1/1200°`), records boundary SHA-256 and official URL metadata, and writes `source_inventory.json` / planned `source_manifest.json` without downloading rasters. `--finalize` validates already-downloaded official `RP100/*.tif` files against the inventory, checks CRS/resolution/nodata/bounds plus full blockwise readability, writes `RP100_depth.vrt` and explicit `RP100_tile_coverage.vrt`, and replaces the manifest with `acquisition_status: validated` |
| `nex_india_subset_download_s3_v1.py` | Download NEX India subsets from S3 (serial; retained as fallback) |
| `nex_india_subset_download_s3_v2.py` | Parallel pan-India NEX-GDDP-CMIP6 downloader. Four-layer design (CLI/config → scope-cached S3 manifest discovery → local skip/verify/quarantine policy → bounded ThreadPoolExecutor with atomic writes and classified retries). Writes to `${out_dir}/${member_dir}/...` with `member_dir` defaulting to `r1i1p1f1_panIndia` — distinct from the compute-pipeline-consumed `r1i1p1f1/` root. `_v1.py` and `download_pan_india_raw.sh` are unchanged; rewiring downstream pipeline tools to consume the pan-India root is a separate future change. |
| `nex_wbgt_ncss.py` | Acquire NASA NEX-GDDP-CMIP6 **v2.0** `rsds` and `sfcWind` India subsets via NASA's THREDDS NetcdfSubset service, for the outdoor WBGT. Three subcommands over a durable plan: `plan` (catalog discovery, explicit v2.0 selection, local member/calendar identity, complete task inventory including remote gaps), `download` (adaptive bounded concurrency — capped at 16 and halved toward a floor of 2 under sustained server distress, raised above 16 only via the explicit `--allow-workers-above-ceiling` opt-in — classified retries, a streaming-enforced overall deadline, full per-response validation, atomic publication with a recorded SHA-256, checksum-based resume) and `verify` (re-check only — checksum, dataset version and ensemble member read from NASA's own attributes with the tool's provenance cross-checked against them, calendar, planned day count, timestamps, units, grid and payload; never fetches or repairs). An empty task scope is a scope error, never a vacuous success; an unreadable local time reference is a failed row, never a skipped date check; and only a full-scope pass writes `verification.csv` — a filtered pass writes `verification.scoped-<hash>.csv` and `summary.json` keeps the last full and last scoped result apart. Requests `south=6 north=38 west=68 east=98`, then trims the extra NCSS boundary row/column to the existing 128 x 120 IRT grid by coordinate match — never regrids. Expected timestamps come from the local `tasmax` file for the same model-year. Writes to `${out_root}/${member}/${experiment}/${variable}/${model}/${year}.nc`, outside the repository and outside `r1i1p1f1/`. Raw daily variables are preserved as published: no unit conversion, clipping, interpolation or WBGT computation. |

### `tools/data_prep/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `derive_hurs_from_era5_tas_tdps.py` | Derive relative humidity from ERA5 tas + dew point |
| `organize_era5_legacy_nc_files.py` | Reorganize legacy ERA5 NetCDF files |
| `prepare_reanalysis_for_pipeline.py` | Prepare ERA5/IMD reanalysis data for compute pipeline ingestion |

### `tools/diagnostics/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `assistant_tuning_score.py` | CHG-1024 scores Ask IRT planning with a live model; CHG-1077 scores the whole development set (tuning set plus selection batches), selections and follow-ups included; CHG-1084 records every send-back with its reason and check (`send_backs`, `send_backs_by_check`, `questions_with_quote_send_back`); `--task-think` sets reasoning for the task step only (D4); `daily_ok` checks a daily calculation's variable, condition and months against `expect_daily` (T37); writes only `--out` CHG-1108 adds journey labels: `expect_level`, `expect_place` (state, district, block), `expect_scope` (a block ranking's district) and `expect_briefing` (template, focus, sections, formats, labelled gaps), checked on answers and briefings only; reads `plan.level`, `plan.places` (block places carry `block`), `plan.scope_district` and `answer.briefing`; pass counts per conversation and a wave 1 exit count; an expected question or decline is not scored on null selection labels, and a briefing's selections are scored like an analysis's. |
| `assistant_wave2_checks.py` | CHG-1118 scripted checks for the wave 2 conversation labels (`conversation_wave2_v1.json` fields), used by `assistant_tuning_score`; the scorer also records setup answers, skips selection labels on method answers for wave 2 items, and reports wave 2 exit, per-check and per-C-13-mode counts. |
| `assistant_heldout_score.py` | CHG-1072 blind scoring of Ask IRT selections on a sealed held-out set outside the repository; prints totals only (CHG-1073 adds needless asks by step and jargon counts), per-question detail stays next to the set |
| `assistant_answer_checks.py` | CHG-1073 checks shared by the Ask IRT scorers: which step asked a clarifying question, and jargon in answer text and notes; CHG-1077 adds the shared selection-scoring rules (including the `all` label) |
| `ask_irt_log_show.py` | CHG-1161 read-only retrace of the Ask IRT conversation log: each turn's caller, steps, send-backs and what the user was shown |
| `ask_irt_eval/` | CHG-1244 Ask IRT evaluation harness, versioned (moved 2026-12-24 from `D:\projects\irt_n2_phase0\`): `common` (cards, sessions, judgement names, `consistency` = per-run rate and pass^k), `setup_run` (persona run folder outside the repository: prompts from the simulator template, ask.sh with an optional assistant `--model`/`--think` (CHG-1248), headless `claude -p` run scripts, wrapper), `turn` (one agent turn from saved state, with stamps; CHG-1279 the text chart in the reply and the chart's data in the record), `judge` (local judge, per-model verdict files, `--totals-only`, output cap; CHG-1254 `--tool-calls` variant, measured and not adopted), `counts`, `record` (development records, pass^k, refuses sealed sessions and uncommitted code), `totals` (sealed totals only), `replay` (CHG-1245 guardrail replay against a snapshot), `judge_check` (E1: planted faults and agreement with a reference judge; CHG-1279 `build-charts`/`score-charts`: planted wrong place, swapped values and wrong measure in a reply's text chart; CHG-1282 in one of several charts); `counts` and `record` report charts (CHG-1279; CHG-1282 charts shown and charts not drawn, `common.turn_charts` reads both record forms), `phase0`, `probe`, `side_by_side`. Checked on runs 4 and s1 when moved: counts, totals and record transcripts identical; CHG-1327: `replay` writes a recorded write-up again without sending it back for its scenario |
| `assistant_stats_summary.py` | CHG-1023 read-only summary of the Ask IRT statistics log: stage and model-call percentiles by task and step |
| `debug_build_master.py` | Diagnose master-building issues |
| `wbgt_method_validation.py` | **Stage A validation of the Tier-2 outdoor-WBGT method (CHG-0538)**, run before any NEX-GDDP-CMIP6 download commits to the approach. Reads nothing under `IRT_DATA_DIR` and touches no config, master or bundle. Both sides of the comparison are driven from the **same** hourly ARCO-ERA5 point series (`gs://gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3`, anonymous access, no CDS registration), so climate-model error cancels and what is measured is purely the cost of having only daily inputs: the reference is hourly Liljegren (2008) WBGT via `thermofeel` (verified against 2.3.0, whose documented convention is **pressure in hPa, `ssrd` as instantaneous W/m2, and `fdir` as a dimensionless 0-1 direct-beam fraction** — a wrong convention returns NaN rather than raising, so the harness aborts above a 5 % non-finite rate and `--self-test` pins three reference cases with a known qualitative ordering), reduced to a daily maximum; the candidate collapses the same hours to the daily aggregates a CMIP6 archive actually ships (daily max temperature, daily mean relative humidity, wind and downwelling shortwave) and runs the Tier-2 chain over them. That chain imports `wbgt_shade_stull_cell_c` from `india_resilience_tool/compute/heat_stress_gridfirst.py` rather than re-transcribing it, so the harness grades production code; on top of it sits a CarbonPlan `extreme-heat`-style additive sun adjustment (`-2.1564 - 0.005375*rsds_max + 1.0424*sfcWind`, R2 0.92, refit locally from that project's training points) whose inputs are **clipped to the fit domain** (300-900 W/m2, 0.5-3.0 m/s) because the linear model has no support beyond it. Daily-mean `rsds` is disaggregated to a peak hourly value by top-of-atmosphere solar geometry — the essential assumption of metsim's `solar_geom`+`shortwave`, implemented inline so metsim is not a dependency — then scaled by `--peak-lag-factor` (default 0.75) because WBGT peaks a few hours after solar noon. Six sites span India's distinct heat regimes: Kochi (hot-humid coastal), Kolkata (monsoon delta), Bikaner (hot-dry Thar), Lucknow (Gangetic pre-monsoon), Hyderabad (semi-arid inland), Shimla (elevation). **Acceptance was fixed before any result was inspected: median |bias| < 1.0 C and RMSE < 1.5 C against hourly Liljegren in every regime**, evaluated on warm days (shade WBGT >= `--warm-day-threshold`, default 25 C) because that is the regime the metric is read in; the process exits 1 if any site misses, and the rendered verdict states the agreed consequence — one regime missing triggers a refit against the real Indian joint distribution, a broad miss falls back to publishing Stull shade WBGT alone under an honest name. `--self-test` verifies the Stull (2011) worked example (20 C / 50 % RH -> 13.70 C), WBGT bracketing, solar geometry and adjustment-domain clipping with no network and no optional dependencies. `--dry-run` exercises the entire chain on synthetic forcing with a stand-in reference that is **not Liljegren physics**; every output it produces is stamped as such and must not be read as a result. A real run needs `gcsfs`, `zarr` and `thermofeel`, none of which are geo/PROJ packages. Writes only under `--out-dir` (default `docs/diagnostics/wbgt_method_validation`): `wbgt_method_validation_daily.csv`, `..._summary.csv`, `..._summary.md` |
| `wbgt_deployed_vs_reference.py` | **Comparison of IRT's deployed WBGT formulations against the Lemke & Kjellstrom (2012) reference methods (CHG-0546).** Lemke & Kjellstrom recommend Liljegren et al. (2008) for outdoor WBGT and Bernard et al. (1999) for indoor WBGT at population level; IRT ships neither, so this harness quantifies what that costs. All four quantities per site-day are driven from one hourly ERA5 point series fetched from the Open-Meteo archive API (no key, no CDS registration, ~1 s per site-year, measured 0.0000 NaN rate) so that climate-model error cancels. The reference columns are hourly Liljegren via `thermofeel` reduced to a daily maximum (outdoor) and hourly Bernard reduced to a daily maximum (indoor). The candidate columns are each shipped formula — `0.7*Twb_Stull + 0.3*Ta` and `0.567*Ta + 0.393*e + 3.94` — evaluated **twice**: hourly then daily-max, which isolates *formula* error, and on daily-mean `tas` and `hurs`, which is what `heat_stress_gridfirst` actually receives and therefore carries *formula + aggregation* error. The difference between those two rows is the scientific point of the file. Bernard's psychrometric wet bulb is obtained by solving the Lemke & Kjellstrom energy balance `c4*ed - c5*ed*T - c4*es(T) + c5*es(T)*T + c6*(Ta-T) = 0` (c1..c6 = 6.106, 17.27, 237.3, 1556, 1.484, 1010) with vectorised bisection on [Td, Ta], where the root is provably bracketed because `f(Td) = c6*(Ta-Td) >= 0` and `f(Ta) = (c4-c5*Ta)*(ed-es(Ta)) <= 0`; the reference R implementation (`anacv/HeatStress`, `R/wbgt.Bernard.R`) minimises `|f|` with Brent instead, which is not vectorisable over a decade of hours. Hourly values are grouped into **local** days via a fixed +05:30 offset while solar geometry stays on the UTC timestamps, and partial boundary days (fewer than 24 hours) are dropped so no daily maximum is taken over an incomplete day. Scores are bias, median absolute bias, RMSE, Pearson r and — separately — the bias restricted to the hottest 1 % of reference days, because that tail is where the shipped `*_days_ge_*` slugs are decided and where a mean-agreeing metric can still be wrong. `--self-test` runs eight offline checks (Tpwb = Ta at saturation, Td <= Tpwb <= Ta, residual ~ 0 at the root, Bernard within 1 C of Stull, IRT shade within 1 C of Bernard indoor, sWBGT ordering, Liljegren finite and monotone in solar load) with no network. `--dry-run` prints the request plan and exits. Reads nothing under `IRT_DATA_DIR`; writes only under `--out-dir` (default `docs/diagnostics/wbgt_deployed_vs_reference`): `README.md`, `scores.csv`, `daily_series.parquet`, `run_metadata.json`, plus a per-site-year parquet cache under `--cache-dir` (default `scratch/`, git-ignored) that makes reruns free and interrupted runs resumable |
| `wbgt_tier2_probe.py` | **Test of whether the proposed Tier-2 sun adjustment actually fixes the outdoor WBGT metric (CHG-0553).** Stage A (`wbgt_method_validation.py`) was written to answer exactly this and never ran, because its intended driver (ARCO-ERA5) was measured at days of transfer per site; the 6 sites x 10 years of hourly ERA5 that `wbgt_deployed_vs_reference.py` left in its parquet cache carry `shortwave_radiation` and `wind_speed_10m`, so the same chain can be scored offline at no cost. Imports `daily_peak_rsds_from_mean`, `sun_adjustment_c` and the pre-registered acceptance constants from the Stage A harness, and the formulas, daily frame builder and scorer from the deployed-vs-reference harness, so no formula, no solar geometry and no acceptance threshold is re-transcribed or restated. The chain under test is `WBGT_sun = WBGT_shade - (-2.1564 - 0.005375*rsds_max + 1.0424*sfcWind)`, inputs clipped to the 300-900 W/m2 and 0.5-3.0 m/s fit domain. Its design principle is that a single score cannot answer the question, because CHG-0544 and CHG-0550 both found a metric whose mean agreed while its distribution did not — a hot formula cancelling a cold aggregation. So the chain is scored in **four variants against one reference** (hourly Liljegren reduced to the daily maximum), each removing one further input approximation: `as_shipped_agg` (shade on daily-mean `tas`/`hurs`, the aggregation the pipeline uses today, with the adjustment driven by top-of-atmosphere-disaggregated rsds and daily-mean wind), `stage_a_spec` (shade driven by `tasmax`, which is what `tier2_outdoor_wbgt_c` was written to do), `true_rsds` (the same but fed the true hourly rsds maximum, removing disaggregation error) and `ceiling` (hourly shade reduced to a daily max plus the adjustment on true rsds, the best the Tier-2 idea can achieve). Reading the four downward prices each error source separately and isolates the adjustment model's own ceiling. The incumbent `swbgt_empirical` as-deployed row is carried through unchanged as the benchmark to beat. Alongside bias, median absolute bias, RMSE, Pearson r and the bias over the hottest 1 % of reference days, the report gives the **mean uplift** each variant's adjustment contributes, because a good bias sitting under a large uplift and a low r is error cancellation rather than measurement. Verdicts apply Stage A's acceptance bar verbatim (median |bias| < 1.0 C **and** RMSE < 1.5 C). `--dry-run` prints the read and write plan, lists the candidates and computes nothing. Reads only the parquet cache under `--cache-dir`; The probe was extended in CHG-0554 with three further variants that price the CarbonPlan port: `rh_at_tasmax` (humidity re-expressed at `tasmax` at fixed vapour pressure, reaching CarbonPlan's treatment through `hurs` rather than their `huss` + synthesised `ps`, which NEX does not publish), `cp_three_term` (their full three-term ISO form via thermofeel, carried as a measured identity check rather than a rival -- with `tmrt = tas` thermofeel returns `BGT = Ta`, so their form collapses to IRT's two-term one) and `wind_frozen` (wind held at CarbonPlan's fixed 0.5 m/s, which prices the `sfcWind` download). writes only under `--out-dir` (default `docs/diagnostics/wbgt_tier2_probe`): `README.md`, `per_site.csv`, `per_site_diagnostics.csv`. Touches no config, no master and nothing under `IRT_DATA_DIR` |
| `wbgt_intercept_refit.py` | Historical six-site Tier-2 intercept sensitivity, with leave-one-site-out scoring and results under `docs/diagnostics/wbgt_intercept_refit/` |
| `wbgt_qdm_bias_correction.py` | Additive QDM diagnostics on derived outdoor WBGT, shared with the outdoor-selection and QDM applicability studies. Evidence under `docs/diagnostics/wbgt_qdm_bias_correction/` |
| `wbgt_carbonplan_crosscheck.py` | **Distribution cross-check of IRT's published WBGT day counts against CarbonPlan `extreme-heat` v1.0 (CHG-0544).** CarbonPlan's dataset (MIT code, CC BY 4.0 data) is built on the same NEX-GDDP-CMIP6 archive IRT uses, which makes it the closest available external reference. Compares days per year with WBGT >= 32 C — the only threshold both products publish, since CarbonPlan offers 29 / 30.5 / 32 / 35 and IRT offers 28 / 30 / 32 — pairing CarbonPlan shade against `wbgt_shade_stull_days_ge_32` and CarbonPlan sun against `swbgt_empirical_days_ge_32`. Indian rows are those whose `hierid` starts with `IND` (2,257 regions); all of them have an empty `ID_HDC_G0`, i.e. they are the climatically-similar *regions* rather than the urban-centre subset, so the comparison is not urban-biased. **The comparison is of distribution shape, never of means alone**: the report gives the full quantile curve from q0 to q1 with an IRT/CarbonPlan ratio at each point, plus zero fraction, standard deviation, skew and a two-sample Kolmogorov-Smirnov test, precisely because two distributions can agree on a mean and disagree everywhere that matters. It deliberately emits **no per-place spatial correlation**: CarbonPlan keys regions by Climate Impact Lab `hierid` (`IND.<state>.<district>.<region>`), neither the CSVs nor the summary Zarrs carry coordinates, and the 592 distinct district-level prefixes do not correspond to IRT's 784 LGD districts, so a name-based join would manufacture its own result; the report states this as a named limitation together with its unblocker (obtain the CIL impact-region geometry, then join point-in-polygon against IRT boundaries). Two further differences are stated rather than silently corrected: the historical window (CarbonPlan `slice("1985","2014")`, pinned by reading `notebooks/09_summarize.ipynb`, against IRT's 1990-2010) and the driver (CarbonPlan evaluates at `tasmax` with RH computed at `tasmax`; IRT evaluates on daily-mean `tas` and `hurs`). Reads IRT district masters from `processed_optimised` read-only and CarbonPlan's public CSVs over HTTPS with no auth; writes only under `--out-dir` (default `docs/diagnostics/wbgt_carbonplan_crosscheck`): `README.md`, `distribution_stats.json`, plus a CSV cache under `--cache-dir` |
| `wbgt_era5_grid_download.py` | **Copernicus CDS fetch of one hourly ERA5 single-level day over a lat/lon box (CHG-0550)**, supplying the gridded driver for `wbgt_era5_grid_compare.py`. Reads nothing under `IRT_DATA_DIR` and touches no config, master or bundle. Requests the seven `reanalysis-era5-single-levels` variables that the four WBGT methods need between them — `2m_temperature` and `2m_dewpoint_temperature` (all four methods; ERA5 publishes no 2 m relative humidity, so RH is derived downstream from Ta and Td with the same Magnus form Bernard uses, keeping the humidity definition identical across methods), `surface_pressure`, `10m_u_component_of_wind`, `10m_v_component_of_wind`, `surface_solar_radiation_downwards` and `total_sky_direct_solar_radiation_at_surface` (Liljegren only). Defaults to **two** consecutive UTC days rather than one: IST is UTC+05:30, so a single UTC day spans 05:30 to 05:30 local and truncates the afternoon peak of one local day or the other, which is precisely the quantity the comparison exists to measure. Refuses a span crossing a month boundary instead of silently over-requesting, because CDS expands `year x month x day` as a cross product and a two-day span over a boundary would return two whole months of that day-of-month. `download_format: unarchived` is honoured only when every requested variable shares a step type; this request mixes instantaneous fields with hourly accumulations, so CDS splits it server-side into `data_stream-oper_stepType-instant.nc` and `data_stream-oper_stepType-accum.nc` and returns a **zip still named `.nc`** — the script detects and unpacks it, rather than leaving an unreadable NetCDF to be diagnosed downstream. Needs `cdsapi` and a `~/.cdsapirc` holding a Copernicus CDS key (not a geo/PROJ package). `--dry-run` prints the variable list, date span, cell count and an uncompressed size estimate and submits nothing. Writes only under `--out-dir` (default `scratch/wbgt_era5_grid`, git-ignored) |
| `wbgt_era5_grid_compare.py` | **Gridded counterpart to `wbgt_deployed_vs_reference.py` (CHG-0550):** the same four WBGT methods scored per 0.25 deg ERA5 cell rather than at six points, which is what makes the *spatial structure* of the error visible. Imports `irt_wbgt_shade_stull_c`, `irt_swbgt_empirical_c`, `bernard_indoor_wbgt_c`, `liljegren_wbgt_c` and the Magnus saturation form from `wbgt_deployed_vs_reference.py` and `cos_solar_zenith` from `wbgt_method_validation.py`, so no formula, no bisection solver and no solar geometry is re-transcribed and all three harnesses grade one implementation. Merges the two step-type NetCDF files CDS returns onto a single hourly grid, then converts the units whose silent misuse is the main failure mode here: `surface_pressure` Pa to hPa; `ssrd` and `fdir` from J/m2 **accumulated over the preceding hour** to W/m2 (a factor of 3600, paired with the instantaneous fields at the same stamp, a <=30 min phase error that is negligible against a daily maximum near solar noon); and `fdir` reduced to the dimensionless 0-1 direct-beam fraction of `ssrd` that `thermofeel` expects. Because a wrong convention returns NaN rather than raising, the run reports the Liljegren NaN rate as its unit check (0.0000 over 13,872 cell-steps on the reference run). Solar geometry is evaluated per cell on the UTC stamps while hours are grouped into **local** days via a fixed +05:30 offset, and local days holding fewer than 24 hours are dropped so that no daily maximum is taken over a truncated day. Each method is reduced three ways — mean of the hourly series, max of the hourly series, and (for the two IRT methods only, since the references have no deployed analogue) the formula evaluated on daily-**mean** Ta and RH, which is what `heat_stress_gridfirst` actually receives. Seven scored comparisons follow from that: `peak vs peak` and `mean vs mean` isolate *formula* error, `AS DEPLOYED vs reference peak` adds *aggregation* error, and the last pairs the shipped shade metric against the outdoor reference. Alongside bias, RMSE and Pearson r the report gives the **min and max per-cell bias**, because that spread is what matters to a frozen national CDF ruler: a uniform offset barely moves ranks, while a bias varying with diurnal temperature range reorders districts. `--dry-run` prints the input and output plan and reads nothing. Writes only under `--out-dir` (default `docs/diagnostics/wbgt_era5_grid`): `per_cell.csv` (one row per cell, every intermediate retained), `README.md` |
| `wbgt_era5_grid_maps.py` | **Spatial renderer for the gridded WBGT comparison (CHG-0551; figure layout revised CHG-0552).** Reads only the `per_cell.csv` written by `wbgt_era5_grid_compare.py` plus, optionally, `DATA_DIR/states_4326.geojson` for orientation; writes nothing under `IRT_DATA_DIR` and recomputes no WBGT — every number it draws comes from the comparison run, so the maps cannot drift from the scores they illustrate. Pivots the long CSV back onto the (lat, lon) grid and raises if more than one complete local day is present, rather than silently averaging days into a map that belongs to neither. Five figures. The three field figures share one 2x2 layout and one colour scale: IRT in the left column, its reference in the right, day mean on the top row and day max below, so method error reads across a row and aggregation error reads down a column — `shade.png` (IRT shade vs Bernard indoor), `outdoor.png` (IRT sWBGT vs Liljegren outdoor) and `deployed.png` (the two AS-DEPLOYED IRT fields, the formulas evaluated on daily-mean inputs, beside the day-max reference each should be graded against). `bias.png` maps four IRT-minus-reference biases on a shared symmetric diverging scale, shade mean and max on the top row and outdoor mean and max on the bottom, each panel annotated with its own mean and per-cell min/max because the shade panels are deliberately near-blank at the scale the outdoor panels demand. `drivers.png` maps Ta day-mean, Ta day-max, the max-minus-mean diurnal swing, day-mean RH, and a scatter of the swing against the as-deployed shade bias. `fields.png` from the superseded eight-panel layout is deleted on each run so a stale figure cannot outlive the layout it belonged to. The state overlay is optional by design: a missing or unreadable boundary layer prints a notice and draws without it, since the maps are data either way. `--dry-run` prints the read, delete and write plan and renders nothing. Writes only under `--out-dir` (default `docs/diagnostics/wbgt_era5_grid`) |
| `wbgt_outdoor_feasibility.py` | **Milestone-1 feasibility test for a physically reconstructed open-sky WBGT (CHG-0603),** Step 3 of `docs/diagnostics/wbgt_reconciliation/README.md` with the retired linear sun adjustment demoted to a labelled baseline. Its contract is frozen in `docs/diagnostics/wbgt_outdoor_feasibility/SPEC.md`, written before any candidate score existed, and the outputs are reported against that contract rather than against definitions chosen after the numbers were visible. Reads only the six-site hourly ERA5 parquet cache already on disk (`scratch/wbgt_deployed_vs_reference_cache`, complete 1990-2014), so the run is offline: the reference drives the actual hourly series through `thermofeel`'s Liljegren solver and takes the daily maximum, while a candidate first collapses those same hours to the six daily fields NEX ships (`tas`, `tasmin`, `tasmax`, `hurs`, `rsds`, `sfcWind`) and then reconstructs hourly drivers from **those alone** plus latitude, longitude and elevation. Because both sides call the same solver, a score isolates reconstruction error and is explicitly **not** a validation of Liljegren against instruments. Leakage is structural rather than conventional: `DailyInputs` raises on any hourly column, `reconstruct_hourly` accepts no hourly weather argument, and `tests/test_wbgt_outdoor_feasibility.py` asserts both plus the absence of every hourly field name from the reconstruction sources. Two reference identities are carried and neither overwrites the other: `legacy` reproduces `wbgt_deployed_vs_reference.py` bit-for-bit (verified against the committed `daily_series.parquet`, maximum difference 0 over 3,651 days per site, `days_ge_32` identical) while `audited` moves `cossza` to the midpoint of the radiation averaging interval, because Open-Meteo documents `shortwave_radiation` and `direct_radiation` as the mean of the **preceding hour** whereas temperature, humidity, wind and pressure are instantaneous. **The wind-height question is settled by reading the installed library, not assumed:** `calculate_wbgt_liljegren` takes the 10 m wind and applies the KNMI 0.62 m/s floor and the Liljegren stability power law to 2 m itself, so passing `wind_speed_10m` is correct and a log-law pre-conversion would double-count; the generic `wind_scaling="brode"` profile is retained as a measured sensitivity instead of a correction. Three predeclared candidates differ in exactly one assumption each (constant vapour pressure; a mean-preserving diurnal wind shape; constant relative humidity) and are scored beside four clearly labelled **oracle** ablations that reconstruct one driver group at a time, so temperature/humidity, radiation, wind and pressure error are priced separately and a partial-hourly ablation can never be mistaken for a deployable candidate. Radiation is a top-of-atmosphere interval-mean shape rescaled so the day's 24 interval means reproduce the daily `rsds` to 1e-9 relative, with exact night-time zeros and a direct/diffuse split by Erbs et al. (1982); temperature is Parton and Logan (1981) driven by `tasmin`/`tasmax`, and its residual against the supplied daily-mean `tas` is reported rather than forced away because forcing it would break the extremes the target depends on; pressure is ISA barometric from site elevation, since NEX publishes no `ps`. The daily maximum is always taken **after** WBGT is evaluated at every reconstructed hour, independently selected driver maxima are never combined, and a day containing any invalid hour becomes NaN rather than a zero exceedance. Two gates apply, both fixed in advance and kept separate because daily accuracy does not license threshold counts: the legacy daily bar (median absolute daily error < 1.0 C and RMSE < 1.5 C, per site, matching `compare_series`'s definitions unchanged) and a count-acceptance policy with a 5 days/year rare-event floor below which a pair is marked `NOT GATED` and scored as neither pass nor fail, and a `max(20 %, 2 days/year)` band above it. Quantile differences and the conditional error on the reference's hottest 1 % of days are reported as distinct statistics under distinct names, and uncertainty is a 1,000-draw year-block bootstrap so daily samples are never treated as independent. `--stage inventory` audits the two local NEX trees read-only in three separately reported tiers -- files present, metadata and calendar compatible, and valid sampled six-site data -- and derives the required-variable roster from disk rather than reusing the 21-model figure or the shade release's 19. `--self-test` checks every numerical contract offline; `--dry-run` prints the plan and preflight and writes nothing; `--resume` reuses provenance-stamped per-site caches and recomputes stale ones; `--workers` is bounded at 4 because the national shade build owns the disk. The tool refuses to start if `--out-dir` or `--work-dir` resolves inside `irt_data`, `processed_optimised` or a shade release stage. Writes only under `--out-dir` (default `docs/diagnostics/wbgt_outdoor_feasibility`) and `--work-dir` (default `scratch/wbgt_outdoor_feasibility`, git-ignored) |
| `wbgt_outdoor_selection.py` | **Milestone-2 method selection for the reconstructed open-sky WBGT (CHG-0609).** Successor to `wbgt_outdoor_feasibility.py`, whose REVISE verdict named the within-day wind shape as the only blocker. Contract frozen in `docs/diagnostics/wbgt_outdoor_selection/SPEC.md` before any new score existed; milestone 1's SPEC and evidence are immutable and the write guard refuses to target them. The reference identities, candidates C1/C2, `score_pair`, `count_gate` and both gate thresholds are **imported** from milestone 1 rather than restated, and a test asserts that no gate constant is re-declared, so the carried-forward bars cannot drift while a preferred candidate is sought. Two new candidates change the within-day wind and nothing else: **W1** scales C2's mean-preserving cos-zenith shape by `clip(0.03*DTR, 0.10, 0.80)`, explicitly a declared assumption rather than a published coefficient because MTCLIM, `metsim` and the CarbonPlan chain all hold wind constant through the day, with the slope pinned by requiring W1 to reproduce C2's declared amplitude at a 13⅓ °C DTR so that no coefficient is fitted to a site or to a WBGT error; **W2** applies a normalised site-month hourly profile from a strictly disjoint earlier calibration period, rescaled per local day to preserve the supplied daily mean exactly, run forward as the selectable primary and reverse only as `W2rev`, which is excluded from selection and labelled not operationally realizable. Both shapes are non-negative and mean-preserving by construction; clipping at zero, per-day mean conservation and the fraction of hours sitting at or below `thermofeel`'s internal 0.62 m/s floor are measured and reported rather than absorbed, since a floor can quietly swallow a shape at low wind. Oracle **A5** gives C1's other drivers the actual hourly wind — the complement of milestone 1's A3, so that wind is called the sole cause only when both directions agree — while A6 is recorded as identical to A5 by construction with the reason stated, not omitted. Reference identity **R3** interpolates every instantaneous driver to the radiation interval midpoint so that all drivers and the solar geometry share one consistent half-hour grid; it is labelled an approximation, confined to the two sites carrying the count failures, and used only to test whether the decision moves, with a predeclared rule that a reference is never adopted because it makes a candidate pass. The **CarbonPlan comparator** comes from notebooks 07 and 08 at pinned revision `f662b37200fe219db912ebd09ceb52fdac979861`, read verbatim: the shade-to-sun coefficients are refit locally from the 16 Kong & Huber (2022) Figure S12 points so they trace to the published source rather than to a transcription, the 0.75 peak-lag factor and the [300, 900] W/m2 and [0.5, 3] m/s clips are applied in their order, and every deviation is emitted with the series, so the output is reported as CarbonPlan-**style** and never as a reproduction. Annual counts are taken over years complete in **both** the reference and the candidate, because scoring a candidate across a year it does not fully cover would turn its missing days into non-exceedances — the exact hazard milestone 1's `daily_max` guards at the hourly level — and the per-series year counts are published so the shrinkage is visible; individual complete-year errors are tabulated beside the mean so a pass assembled from cancelling years is exposed. Selection follows the predeclared rule (daily gate, then count gate with year-level uncertainty, then deployability, then simplicity, never per site or per threshold) and reports a best **development** candidate instead of a pass when nothing clears every gate. The NEX stage compares the selected candidate on the local `ACCESS-CM2` and `MRI-ESM2-0` trees for 1990-1999 against the ERA5-driven reference for the same years, strictly as a distribution and annual-count comparison with per-model results before any ensemble summary; no same-date RMSE or correlation is computed and a test asserts their absence, because NEX carries no weather for a particular ERA5 date. One source-day sensitivity re-groups the cached ERA5 into the **inferred** NEX UTC day — no file publishes `time_bnds`, so the convention is an inference and no timestamp is relabelled. The QDM trial runs only if a trigger frozen before any NEX score was inspected fires, reuses the audited `wbgt_qdm_bias_correction` quantile machinery after checking its training/application separation, refuses overlapping train and test years, and reports rare-event, NaN and extrapolation behaviour plus whether the model's future-minus-historical quantile changes survive correction. `--self-test` checks 13 contracts offline with no cache and no NEX access; `--dry-run` preflights and writes nothing; `--resume` reuses per-site caches; `--workers` defaults to 1 and is bounded at 4 while the national shade build owns the disk. Writes only under `--out-dir` (default `docs/diagnostics/wbgt_outdoor_selection`) and `--work-dir` (default `scratch/wbgt_outdoor_selection`, git-ignored) |
| `wbgt_outdoor_humidity.py` | **Milestone-3 humidity-consistency experiment for the reconstructed open-sky WBGT (CHG-0615).** Successor to `wbgt_outdoor_selection.py`, whose best development candidate W1 still missed the count gate; this milestone asks the one bounded question of whether the humidity invariant is part of the reason. Contract frozen in `docs/diagnostics/wbgt_outdoor_humidity/SPEC.md` before any new score existed; both predecessors' SPECs and evidence are immutable and the write guard refuses to target them, `irt_data`, `processed`, `processed_optimised` or any shade stage. The reference identities, both gate definitions, `score_pair`, `count_gate`, `annual_counts`, the Parton-Logan temperature reconstruction, the Erbs radiation split, the ISA pressure, `DailyInputs`, W1's DTR wind shape **including its coefficients** and R3's midpoint interpolation are all imported rather than restated, and a test asserts that neither a gate constant nor W1's slope appears anywhere in this module, so nothing can drift while a preferred candidate is sought. **The premise, stated as a premise:** milestone 1's invariant holds the daily vapour pressure constant through the day, and because `mean_h[1/es(T_h)]` is not `1/es(mean_h T_h)` the resulting hourly RH does not average back to the supplied daily `hurs`. The new formulation solves per valid complete day for the single non-negative `e*` with `mean_h[clip(100 e*/es(T_h), 0, 100)] = hurs`, using the candidate's existing reconstructed hourly temperature unchanged -- the temperature reconstruction is never altered to make the constraint close. Because the constraint is continuous, piecewise linear and non-decreasing in `e`, the root needs no fit: the closed form `e* = (hurs/100)/mean_h[1/es(T_h)]` is used and *verified* wherever `e* <= min_h es(T_h)` so no clip binds, and otherwise monotone bisection runs on the bracket `[0, max_h es(T_h)]`, valid because `f(0) = -hurs <= 0` and `f(max es) = 100 - hurs >= 0`. Every tolerance is declared before scoring (accepted residual <= 1e-6 percentage points; a 200-iteration guard against an observed maximum of 27) and the endpoints are exact, not approximated: `hurs == 0` gives `e* = 0`, `hurs == 100` gives the **minimum** `e` saturating every sampled hour, and `hurs` outside [0, 100] is invalid input recorded with a reason and never coerced. Validity is strict and asymmetric in the safe direction: a missing hour invalidates the entire day rather than shortening the hour set the mean is taken over, non-finite or non-positive saturation pressures invalidate the day, non-convergence yields an explicit invalid day rather than a fallback value, and an invalid day is NaN at all 24 hours so its daily maximum is NaN -- missing input can never become a zero exceedance, which `tests/test_wbgt_outdoor_humidity.py` asserts end to end. The outputs keep the terminology honest: `e*` is called the fitted daily humidity parameter rather than an observed vapour pressure, the **effective** hourly vapour pressure is `min(e*, es(T_h))` wherever RH clips at 100 % (asserted by a test, so the report cannot claim it stays constant at saturated hours), and matching the daily RH is labelled an input-consistency constraint rather than evidence that actual hourly humidity was recovered. Leakage remains structural rather than conventional: a candidate reads only `DailyInputs`, static site data and solar geometry, and actual hourly humidity, dew point and WBGT enter only the scoring and diagnostic paths. Exactly four candidates exist -- A and B are milestone 2's C1 and W1 with the existing humidity, C and D are the same two winds with the input-consistent humidity -- and the base reconstruction is computed once and reused so temperature, radiation, direct/diffuse split, pressure, solver, wind-height handling, day grouping, completeness and calendar are identical by construction rather than by inspection. **A and B are proved unchanged rather than assumed:** before the full run the tool recomputes one site-window and compares A and B day for day against milestone 2's committed `daily_series.parquet`, writes `old_candidate_reproduction.json`, and labels any non-zero difference a defect to investigate rather than an improvement. Cache reuse is gated on a full signature bundle -- the humidity formulation with its tolerance and iteration limit, the wind treatment with W1's coefficients, the Magnus constants, the `thermofeel` version, both reference signatures, all five gate constants, the thresholds and the day-convention/completeness rules -- so a result is never reused merely because the reference signature matches. **Reference treatment R3 is computed at all six sites**, not extrapolated from milestone 2's two, and each candidate series is computed once and scored against each reference so candidate timing never depends on which reference is used. Every gated statistic is then classified `ROBUST PASS`, `ROBUST FAIL`, `REFERENCE-SENSITIVE` or `NOT EVALUATED` over **common valid dates and common complete years**, with the years each reference excludes listed explicitly and the per-reference absolute errors, gate tolerances and signed gate margins printed beside the class, because a classification alone is not evidence; a reference-sensitive pair is neither a pass nor a fail, and a rare-event pair is never counted as a pass. Humidity diagnostics cover the mean and maximum absolute daily-RH residual, invalid days and solver failures with their reasons, the new saturated-hour fraction beside the old method's clip fraction, the signed `e*`-minus-`e_old` distribution, and -- explicitly for diagnosis only -- the reconstructed RH and effective-vapour-pressure bias against the cached hourly observations, both overall, by season, at the **actual temperature peak** hour and at the **reference WBGT peak** hour, which are reported as the distinct hours they are. Old-versus-new uncertainty is a **paired** year-block bootstrap: whole years drawn with replacement, both candidates scored on the same drawn years and the interval taken on the difference, with temporal sampling uncertainty kept separate from reference-method uncertainty instead of merged into one number. Selection applies the predeclared rule in order -- daily gate; the input-consistency constraint; robust count performance ranked by robust failures, then robust-plus-reference-sensitive pairs, then worst-case annual count error, then individual years outside tolerance; a **no-material-deterioration screen** that blocks the new humidity if any `ROBUST PASS` pair becomes `ROBUST FAIL`; understandability under both references; availability; and simplicity -- with one global method for all sites and all thresholds, and W1 explicitly not retained automatically if correcting the humidity removes its advantage. `--stage nex` reuses milestone 2's cached `ACCESS-CM2` and `MRI-ESM2-0` 1990-1999 sample to report how the raw distribution and annual counts of C and D move relative to A and B, per model before any ensemble summary, over explicitly common complete years; it computes no same-date NEX-versus-ERA5 RMSE or correlation, fits no QDM, reads no new inventory and runs no national scan, and if the cached sample is absent it records the exact limitation rather than expanding scope. `--self-test` checks 13 numerical and isolation contracts offline with no cache and no NEX access; `--dry-run` preflights and writes nothing; `--resume` reuses signature-matched caches and recomputes stale ones; `--workers` defaults to 1 and is bounded at 4 while the national shade build owns the disk. Writes only under `--out-dir` (default `docs/diagnostics/wbgt_outdoor_humidity`) and `--work-dir` (default `scratch/wbgt_outdoor_humidity`, git-ignored) |
| `wbgt_outdoor_pilot.py` | **Milestone-4 engineering pilot for the reconstructed open-sky WBGT (CHG-0620).** Successor to `wbgt_outdoor_humidity.py`, which rejected the input-consistent humidity and retained W1; this milestone stops asking which method is right and asks whether the selected one can actually be *run*. Contract frozen in `docs/diagnostics/wbgt_outdoor_pilot/SPEC.md` before any result existed. The method is frozen and imported wholesale from milestones 1-2 -- no new physics, no tuning, no bias correction, and specifically not milestone 3's rejected humidity. Reads actual NASA NEX daily files (all six variables, `rsds`/`sfcWind` from the v2 acquisition tree) for one interior historical year plus the adjacent-day padding the Parton-Logan reconstruction requires, verifies units, calendar, coverage and grid identity without converting or regridding, marks physically invalid cell-days invalid rather than repairing them, and computes strictly grid-first to a per-cell daily maximum before any polygon is involved. Aggregates with the production intersection-area weights, reporting valid-area fraction and cell counts, filling nothing spatially and retaining unsupported units as NaN with a reason. Proves bit-identical behaviour across chunk sizes and resume, and `0.000e+00 C` agreement with `wbgt_outdoor_selection.nex_candidate_daily_max`, before any state is scaled. Every output is diagnostic-only and no production module imports it. Evidence in `docs/diagnostics/wbgt_outdoor_pilot/`; caches in `scratch/wbgt_outdoor_pilot/`. |
| `wbgt_outdoor_pilot_qc.py` | **Milestone-4b input-quality and elevation follow-up to the engineering pilot (CHG-0625).** Revises nothing in the frozen W1 physics: it *reuses* `wbgt_outdoor_pilot`, which gained the input-quality policy and the per-cell elevation field as parameters whose defaults are milestone 4's behaviour. Adds the GMTED2010 30 arc-second elevation acquisition and cos-latitude cell averaging, the `hurs`/`tasmin`-ordering source investigation, the four-run comparison matrix with common-support deltas, the coverage classification with a declared screen denominator, and the independent district/block geometry checks. Spec frozen first at `docs/diagnostics/wbgt_outdoor_pilot_qc/SPEC.md`. No production module imports it. |
| `spi_diagnostic.py` | SPI output sanity checks and diagnostics |
| `verify_states_geojson.py` | Verify `states_4326.geojson` is consistent with `districts_4326.geojson` |
| `verify_districts_blocks_geojson.py` | Sanity + parity checks for `districts_4326.geojson` and `blocks_4326.geojson` |
| `verify_admin_join_consistency.py` | Cross-level join consistency for all three boundary layers (naming + per-unit dissolve IoU/residual); optional `--figures-dir` renders nesting maps, area-parity scatter, IoU-band chart |
| `roster_audit.py` | Canonical-roster audit + boundary-migration housekeeping (CHG-0089). Audit mode (read-only) reports stale published masters, raw orphan dirs across BOTH the periods and `ensembles/` subtrees, and a completeness gate (`canonical ⊆ published` over master **and** yearly_ensemble keys, exit 1 on any keeper short). `--quarantine-processed` moves old-named raw dirs → `processed/_stale_prelgd_bak/` (district new-name interlock; `--dry-run` default). `--prune-optimised` moves deferred-stale masters → out-of-bundle `_stale_optimised_prelgd_bak/` (keeper-component guard; `--dry-run` default). Apply modes write a JSON move-manifest |
| `profile_prepare_dashboard.py` | End-to-end per-stage wall-clock timer wrapping `prepare_dashboard` (CHG-0097). Monkeypatches `execute_plan` then calls `prepare_dashboard.main` unchanged, classifying each step into canonical stages (load+compute, exposure/context, admin aggregation, bundle assembly, optimized publish, validation). Reports sum-of-stages, true wall, and unattributed overhead; optional `--profile-json`/`--profile-csv`. Forwards all other args to `prepare_dashboard`; **drives the real pipeline and WRITES outputs** (use `--overwrite` on a disposable `IRT_DATA_DIR` for a true cold-path number; `--plan-only`/`--dry-run` are write-free) |

### `tools/geodata/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `build_district_subbasin_crosswalk.py` | Shared polygon crosswalk builders plus the district ↔ sub-basin CLI |
| `build_admin_boundaries_from_lgd.py` | **Single source of truth** for the admin hierarchy: derive `blocks_4326.geojson`, `districts_4326.geojson`, and `states_4326.geojson` from one bharatlas `LGD_Blocks` shapefile (districts = dissolve of blocks by name; states = dissolve of districts) so all three nest exactly; Title-Case canonical state names, ADM3-loader-identical label repair, `.bak-<timestamp>` backups on `--overwrite` |
| `build_blocks_geojson.py` | Retained legacy `Block_GH_WUP` builder for `blocks_4326.geojson`, identity columns and label QA. `prepare_dashboard` still invokes it in some flows, including the JRC missing-boundary fallback. `build_admin_boundaries_from_lgd.py` is the newer hierarchy source; replacing remaining calls requires an explicit migration |
| `build_adm1_geojson.py` | Build `processed_optimised/geometry/admin/adm1.geojson` from canonical district boundaries for ADM1-first dashboard boot |
| `build_states_geojson.py` | Build full-fidelity `states_4326.geojson` by dissolving `districts_4326.geojson` (unsimplified shareable companion; not used at runtime) |
| `build_block_subbasin_crosswalk.py` | Build canonical block ↔ sub-basin crosswalk CSV |
| `build_district_basin_crosswalk.py` | Build canonical district ↔ basin crosswalk CSV |
| `build_block_basin_crosswalk.py` | Build canonical block ↔ basin crosswalk CSV |
| `prepare_aqueduct_baseline.py` | Prepare clean India Atlas baseline and future GeoJSON and baseline QA from local source files |
| `build_aqueduct_hydro_crosswalk.py`, `build_aqueduct_hydro_masters.py` | Standalone Atlas overlap and aggregation tools for SOI basins and sub-basins |
| `build_aqueduct_admin_crosswalk.py`, `build_aqueduct_block_crosswalk.py`, `build_aqueduct_admin_masters.py` | Standalone Atlas district/block overlap and aggregation tools |
| `validate_aqueduct_workflow.py` | Validate all four Atlas geography levels offline using clean sources, crosswalks and master QA |
| `build_population_admin_masters.py` | Build district/block population total and density master `{csv,parquet}` files from the 2025 population raster plus `population/overlay/population_exposure_2025_overlay.{png,json}` |
| `build_worldpop_agesex_admin_masters.py` | Build district/block `population_age_65plus_{count,share_pct}` and `population_age_under5_{count,share_pct}` master `{csv,parquet}` files, plus the summed rasters under `worldpop_agesex/derived/`. Shares are State/UT proportions and are card text only, never a map fill |
| `build_lgrip_admin_masters.py` | Build district/block `lgrip_{cropland,irrigated,rainfed}_{area_km2,share_pct}` master `{csv,parquet}` files from LGRIP30 V001, plus `irrigation/lgrip30_india.vrt`. Only the `cropland` pair is registered and published; the irrigated/rainfed split is withheld pending Agricultural Census validation |
| `build_gsw_admin_masters.py` | Build district/block `surface_water_{permanent,seasonal}_{area_km2,share_pct}` master `{csv,parquet}` files from JRC GSW v1.4 occurrence, plus `surface_water/gsw_occurrence_india.vrt` and `gsw_sea_mask.tif`. Permanent is occurrence >= 75%, seasonal 25-74% -- repo thresholds, not product definitions. Marine water is removed by a connectivity mask seeded outside the national land union, opened by one coarse cell so coastal lagoons survive |
| `build_groundwater_district_masters.py` | Build district groundwater assessment master `{csv,parquet}` files from the 2024-2025 GEC workbook, reconciled to the canonical district layer via a curated `groundwater_district_aliases.csv` (mapping rows re-point source spellings; `__EXCLUDE__` sentinel drops non-canonical source rows such as `DELHI, NAZUL LAND`) plus declarative same-district aggregation. Refuses to write masters on any residual unmatched source; QA package = `groundwater_unmatched_districts.csv` / `groundwater_excluded_sources.csv` / `groundwater_summary.csv` under `IRT_DATA_DIR/groundwater/` |
| `build_water_availability_district_masters.py` | Build district per-capita water-scarcity master `{csv,parquet}` files from the NITI Aayog ICED *Per Capita Water Availability 2025 & 2050* workbook. Ordinal classes are encoded to integer codes 1..4 (`water_scarcity_percapita`, `water_scarcity_percapita_2050`) with a 0..3 deterioration delta (`water_scarcity_deterioration_2050`), reconciled to the canonical district layer via curated state/district aliases + worst-class collision aggregation and a full-roster left-join (NaN where no source). Fail-fast integrity gates with `source_rows_resolved` vs `canonical_rows_with_source` counters reported separately; QA CSVs default to `water_availability/qa` |
| `build_jrc_flood_depth_admin_masters.py` | Build per-state (`--state`, default Telangana) district/block JRC flood-depth master `{csv,parquet}` files using block flooded-cell `p95` and district flooded-area weighting, plus the derived RP100 Flood Severity Index, RP100 flood-extent masters, RP-100 display overlay PNG/metadata, provenance-aware run summary rows, and stable QA CSVs. Strict RP-100 mode uses `--source-manifest <source_manifest.json> --rp100-only` and requires aligned 3-arc-second depth/coverage rasters so missing source footprint stays no-data while covered non-positive or `-9999` depth is dry support; legacy four-return-period builds require `--source-dir ... --allow-unversioned-source --assume-units m`. Masters write to `processed/{slug}/{state}/`; QA defaults to `jrc_flood_depth/{state}/qa`; the RP-100 overlay is pan-India and shared at `jrc_flood_depth/overlay/` (idempotent across states) |
| `clean_river_network.py` | Clean Survey of India river shapefile into canonical GeoParquet + display GeoJSON + QA CSV |
| `build_river_topology.py` | Build topology-ready river reaches, nodes, adjacency, and QA artifacts |
| `convert_blocks_shp_to_geojson.py` | Convert block shapefile to standardized GeoJSON |
| `inspect_block_shapefile.py` | Inspect and optionally convert block shapefiles |

### `tools/legacy/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `DONOTUSE_ArtparkGenerateReport.py` | Legacy script kept for reference only |

### `tools/pipeline/`

The older single-process climate CLI and the standalone all-family/SPI profilers
were retired under CHG-0231. The multiprocess runtime and bootstrap remain live;
see [archived tools](docs/ARCHIVED_TOOLS.md) for restoration.

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `build_all_csv.ps1` | PowerShell helper for CSV build workflows |
| `build_r95p_interannual_variability.py` | CLI wrapper for `compute/r95p_variability.py` |
| `build_master_metrics.py` | CLI wrapper around `compute.master_builder` |
| `compute_indices_cli_common.py` | Shared lightweight parser and banner helpers for the climate compute bootstrap/runtime split |
| `compute_indices_bootstrap.py` | Thin bootstrap CLI that prints immediately, then imports the heavy climate compute runtime |
| `compute_indices_multiprocess.py` | Main multi-process climate compute runtime for admin district/block, now using source-inventory prewarm plus validated marker signatures |

### `tools/runs/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `prepare_dashboard.py` | Canonical operator entrypoint that orchestrates bundle prep, optimized runtime refresh, and final readiness verification for climate, population exposure, groundwater, state-scoped JRC flood depth, validation, and dashboard-package workflows |
| `refresh_dashboard_climate_bundles.ps1` | PowerShell operator script that refreshes active district/block dashboard climate bundle domain metrics, the derived `r95p_interannual_variability`, optimized artifacts, and parity reports without recomputing retired/unused climate diagnostics or the QDM-corrected `twb_*` metrics (CHG-0782). `-Bundle` scopes the run to named dashboard bundles (rejects `Riverine Flood`); compute defaults to incremental `--skip-existing` with opt-in `-Overwrite`/`-OverwriteMetrics`; masters rebuild only when missing/stale/forced based on compute completion markers (with a raw `*_periods.csv` fallback for no-marker metrics and `-SkipCompute` runs, walked with `os.scandir` + per-slug early-exit across a bounded thread pool — `IRT_FRESHNESS_WORKERS` overrides the count, `IRT_FRESHNESS_TIMING=1` prints timings — yielding the identical stale set as the prior serial walk); `-Workers` is opt-in; the compute→master→derived stages run per-bundle with fail isolation while a per-level slug-state cache keeps shared source metrics single-pass, then one union optimized+audit pass runs over the succeeded bundles; a failed bundle's not-yet-built slugs are tainted and their half-written masters deleted so a later bundle force-rebuilds them; if any bundle fails, optimized+audit is skipped by default (non-zero exit) unless `-AllowPartialPublish` publishes the succeeded subset with a `*_partial_run.json` manifest; full-scope all-success runs keep the established report name while any subset/partial run gets a deterministic `*_scope-<token>.json` report so they cannot clobber the full-scope report; `processed_optimised` builds with `--skip-audit`, then `build_state_values` precomputes the area-weighted state headline values over the fresh bundle (same per-level metric scope as the audit, no `--strict`, no `--state` — so the single `all_states.parquet` per metric/level is refreshed across all present states, not clobbered to one) so the audit's `precomputed_state_values_missing` check does not fail under `--strict`; pass `-SkipStateValues` to opt out. Parity is then audited exactly once by the strict audit stage |
| `refresh_dashboard_riverine_flood_bundle.ps1` | PowerShell operator script that refreshes the full dashboard-ready admin Riverine Flood bundle for one state by chaining strict `prepare_dashboard jrc-flood-depth`, a state-scoped `build_processed_optimised` pass for `jrc_flood_extent_rp100` and `jrc_flood_depth_rp100` (no composite or severity index since CHG-0781), and a strict state-scoped parity audit. Defaults `-SourceManifest` to `D:/projects/irt_data/jrc_raw_new/source_manifest.json`; legacy `-JrcDir` / `-SourceDir` remains available for unversioned source-dir runs. Supports `-PlanOnly`, state-specific JRC builder path overrides, and optional `-IncludeSharedAdmin` when the operator intentionally wants shared admin artifacts rebuilt alongside the state-scoped refresh |
| `rebuild_jrc_rp100_national.ps1` | PowerShell operator script for the Flag C national rebuild (`docs/jrc_rp100_flag_c_remediation_plan.md`): loops `refresh_dashboard_riverine_flood_bundle.ps1` over every state not yet built against the strict RP-100 source manifest. State selection is derived from each state's `jrc_flood_depth/<state>/qa/run_summary.csv` (`strict_rp100` metric_kind + non-empty `source_manifest` ⇒ already strict), overridable with `-States` / `-IncludeStrict`. Per-state CSV log written after each state; a failed state is recorded and the loop continues (exit 1 if any failed). Detection is master-level only and cannot detect a state whose optimized publish/audit stages were interrupted — re-run those via `-States`. Publishes in place with `-Overwrite`; plan §6 checkpointing and §8 staged fail-closed promotion are **not** implemented, so there is no rollback and the Streamlit app must be stopped before running |
| `ask_irt_cli.ps1` | PowerShell launcher that starts the Ask IRT CLI (`--chat` by default, `-Qwen` for qwen3.8:27b thinking off) with `IRT_PROCESSED_OPTIMISED_ROOT` defaulting to the C: SSD copy; read-only; `-Phone` runs the ntfy phone bridge instead (CHG-1178); default Qwen since CHG-1183, `-GptOss` for GPT-OSS 20B |
| `install_ask_irt_terminal.ps1` | CHG-1198 writes (`-DryRun` prints, `-Remove` deletes) a Windows Terminal JSON fragment adding the "Ask IRT" profile: `ask_irt_cli.ps1 --agent --chat --backdrop` over the faint Ask IRT background picture (`assistant/assets/ask_irt_backdrop.png`, `-Opacity` 0.2) |

## Test inventory

The standalone Atlas suite covers baseline preparation, basin/sub-basin transfer,
district/block transfer and workflow validation in `tests/test_prepare_aqueduct_baseline.py`,
`tests/test_aqueduct_hydro_transfer.py`, `tests/test_aqueduct_admin_transfer.py`
and `tests/test_validate_aqueduct_workflow.py`.

### Test entrypoint

See [README tests](README.md#tests) for the test commands.

### Test modules under `tests/`

- `conftest.py`: CHG-1172 sets `IRT_ASSISTANT_LOG=off` for every test so test runs never write Ask IRT conversation logs into the repository; `test_assistant_loop.py` covers every `ask` logged with caller, session and turn, a failed ask logged and re-raised, a broken log never failing the answer, and the environment default.
- `test_assistant_charts.py`: CHG-1277 charts: trend and comparison specs draw only tool values with their disclosures; no chart for other tools or failed calls; the answer carries one chart and the log counts its points; the model range reaches the chart but not the number check (regression guard); `model_window_range`; text bars proportional and shifted only for negative values; plain render shows the chart only when asked; images in PNG, PDF and SVG; unknown format and two rows for one bar refused; the chart round-trips through the answer dict. CHG-1278: ranking values and whiskers equal the tool rows; a district scoping a block ranking is not highlighted (regression guard, Bargarh); a two-cutoff screen keeps the user's cutoffs and every place; a profile has a panel per hazard with both values; phase 2 images are written. CHG-1281 regression guards (persona run 8): a comparison without the reference draws places, not paired differences; a panel of zeros draws no bars. CHG-1282 (run 8 PD-08, PD-09, PD-11): several results get a chart each in run order; same-measure comparisons for more places merge; one trend or comparison under two scenarios is one chart (reference drawn once); repeats once, a cap of three with the rest counted; the plain render shows every chart and the not-drawn line. CHG-1313: a screen's chart keeps every place; an "at most" cutoff starts with the lowest. CHG-1314: a ranking that counts models gets a table and no chart.
- `test_assistant_metric_cards.py`: CHG-1014 guard that every permitted metric has exactly one complete card, cross-references name permitted metrics, and cards stay draft until reviewed. CHG-1270 regression guard: no card states 1981 or a planned move (the percentile cards had both, baseline audit row 9; the SPI cards said 1981–2010 while the SPI record said 1990–2010); the assistant states 1990–2010 everywhere (user, 2026-12-27).
- `test_assistant_briefing.py`: CHG-1111 briefing assembly and rendering on made-up values: block order called uncertain only when close, every summary number is in the appendix, every section and gap present, logo embedded, no codes, CSV and saved files
- `test_assistant_fingerprint.py`: CHG-1153 fingerprint bands, values, agreement marks and all-hazard comparison; CHG-1185: a follow-up narrowing a fingerprint keeps it with only the named hazard group (fixed headline measures, no metric step), columns narrow by group with hot nights and humid heat on request and never to an empty table, and a comparison over the place limit asks which places.
- `test_assistant_dev_score.py`: CHG-1077 development-set scoring: an `all` label needs every value answered, a wrong selection fails a question whose task and metric pass, the committed development files load with unique ids and known categories, a repeated id across files is refused, and follow-up `setup` turns are asked first with their plan carried over. CHG-1083: every concept-tagged label lists exactly its concept's metrics; kind lists, method subject and number-free clarifying options are scored. CHG-1186: a label listing two levels accepts either (the list was compared with ==).
- `test_assistant_heldout_score.py`: CHG-1072 held-out scoring rules on made-up labels: a reading must match and must not be called a default, unstated fields need the default disclosed as a default, ask and unmappable labels need a question or decline, and the summary holds totals only. CHG-1073: clarifying questions are attributed to the task, place or metric step, and jargon checks flag codes, column names and metric ids but not plain wording.
- `test_assistant_conversation_log.py`: CHG-1161 conversation log: one parsable line per turn with the trace, daily files, switched off, unwritable folder, unexpected types, the reader's retrace. CHG-1243: `setup.dirty` read once and caller stamps in `setup` (schema 2).
- `test_ask_irt_eval.py`: CHG-1244 evaluation harness: pass^k counts personas that succeed in every run; simulator prompts built from the template between its rules; judgement file names; counts include cut-offs, context warnings and failed turns; a record refuses uncommitted code and sealed sessions; setup_run writes the assistant model into ask.sh only when given and refuses unsafe values (CHG-1248); the judge sees each turn's tool calls only with `--tool-calls`, whose verdicts are filed apart (CHG-1254). CHG-1268: the measure check gets the 60-measure list and files its verdicts apart; planted wrong measures add an explicit request for another published measure to the user turn and keep the reply.
- `test_assistant_guardrail_replay.py`: CHG-1245 guardrail replay: the fixture (`tests/fixtures/ask_irt_replay_dev.json`, 44 development conversations, 205 shown replies and 124 sent-back drafts) is development-only and matches its snapshot keys; problem kinds; with `IRT_GUARDRAIL_REPLAY=1` and the bundle, every recorded text keeps its check verdict (`tests/fixtures/ask_irt_replay_dev_snapshot.json`). CHG-1320: numbers read by hand as wrong in ten drafts (`tests/fixtures/ask_irt_replay_dev_errors.json`) must stay refused; this replaces the rule that 95% of the drafts fail. CHG-1327 changed three snapshot entries, all sent-back drafts that paste a write-up in its former wording (the layout flag, no number).
- `test_assistant_agent.py`: CHG-1353 a rank with words after it. CHG-1350 a published period before an arrow is not a value. CHG-1349 a small screen's table in the order of its chart. CHG-1347 rankings on the published value, named districts ranked, a chart with a value outside its range. CHG-1344 two decimals for a ratio. CHG-1335 ten places in a comparison, its length and its table. CHG-1333 the sums the tools give and where they give none, and a year from the user's own numbers; CHG-1332 list limits in the definitions, and no hazard bands in a comparison. CHG-1329 a state is shown although a place elsewhere has its name, a state of one district works in every tool, and the reason a mean differs from the dashboard's. CHG-1188 N2 phase 0 with a scripted model. A reply quoting tool numbers passes and the standard-choice disclosure is shown by code. An invented number is sent back and the rewrite is used; the failed draft leaves the history. Two failures fall back to the code finding. A reply without tools may not state numbers. A follow-up may quote an earlier result. Ambiguous, missing and misspelt places are handled, and ids are exact (CHG-1206: a misspelt place returns options and is never used, guard for PD-02/PD-08; `spelling_candidates` never narrows; whole-word containing names; a place or state the user did not name is disclosed, a state named through its district is not). Rank results, ordering and argument validation are checked. A stated scenario is the user's choice. Tool errors go back to the model. Tool calls are bounded. Scenario codes are sent back. Ollama sends `tools` and reads the tool calls. CHG-1189: a model-chosen scenario is disclosed as its reading (guard for P0-03.2), a stated one is the user's, spellings normalised, recovery errors, the method reaches the model, measure-name numbers allowed (guard for P0-09.2), a failed turn leaves the history (guard for P0-04.3). CHG-1190: attribution (wrong measure guard for P0-10.2, wrong place, table rows and list items with their headers, invented counts guard for P0-08.4, threshold look-alikes, computed differences guard for P0-10.3); risk check passes the 7 caveats from the rerun and still flags its 3 true claims and counter-examples; a failed turn keeps the user's message (guard for P0-12.2). CHG-1191/1192: the developer named in the prompt; whole-state profile averaged from the district values by area (flood as %, partial coverage noted, facts tied to the state) over the climate models of its districts (CHG-1328, guard for review B2), a stated scenario reads its rows, labelled disclosures for several results (guard for P0-02.4). CHG-1193: invented drought rows refused whatever their size (guard for P0-02.4), free numbers written with a unit are value claims, value chains share their last unit and leave the period out, thresholds only where written as thresholds (slash and hyphen lists, number words, card definitions), spreads are facts of the measure, a bare threshold needs its measure's words, risk sentences removed on the final attempt (guard for P0-04.1) without excusing other problems. CHG-1194: numbers with no tool result in the turn are sent back with tools (guard for P0-02.4), a send-back after a tool result stays tools-off, a correct follow-up quoting earlier results is not sent back, the tool cap holds across the send-back. CHG-1200: a conversation saved through JSON continues in a fresh agent with its facts, so a later turn may quote an earlier result; an unknown state version is refused. CHG-1205: earlier results are shortened to finding, selection and table and can still be quoted; over the limit they keep the finding only; lookups and errors are left alone; the agent window is 32,768. CHG-1208: calls past the cap in one reply are not run (guard for PD-01). CHG-1209: a default period is described as the call's, not the question's (guard for PD-03/PD-06); the user's time words are named, a year past 2080 adds the latest-period note, words not in the user's messages are ignored. CHG-1210: a reply with no tool result keeps its passing sentences (guard for PD-10) and is still the apology when none pass. CHG-1212: a tie note's row value is not free and is flagged against another district (guard for r2a PD-01); free numbers pass only as written, tool values keep their rounding. CHG-1214: compare_places puts named places side by side and its cells are tied to their places (a value swapped between places is flagged); validation (place and measure counts, same place twice, a state, ambiguous and misspelt names offered not used, unknown measures); missing cells named and unnamed places disclosed. CHG-1215: change_over_time rows for every period and scenario with changes from the reference and values tied to the place; a threshold not in the user's words refused; a code crossing finding passes the number check (guard for the live Jaisalmer "200 days" fallback); validation and a one-scenario reading disclosed. CHG-1216: list_measures returns a family's or given ids' cards with the draft-wording line and no free threshold; unknown family or ids refused; an earlier lookup is shortened to ids and names. CHG-1217: a lower-is-worse measure is marked in the prompt and named in the result's lines and its card; other measures get no line (guard for the live Anantapur aridity reply). CHG-1219: a value claim in the wrong unit fails (nights count as days); a number written with a period must be for that period (guard for r2b PD-03's 43.8 shown as the 1990-2010 reference, as a label and as a heading over a list), while each value with its own period, an unpaired reference value and the three replay false-flag patterns (a bracketed note, Hindi word order with an arrow, a Hinglish comma) pass; a known limit (words between value and period) is recorded. CHG-1229..1234: compare_places with the reference and change tied to each place (guard for PD-01); rank_places pools several states or districts into one ordered ranking with validation (guard for PD-04/PD-08); the drought limit goes with change_over_time, compare and rank (guard for PD-12); the advice record is the reviewed decline sentence and rule 4 names it (guard for r4a PD-12); a write-up says when it changes level and when a district shares a block's name, kept through export_state (guard for r4b/r4c PD-04); a bare name shared by a district and its block is disclosed on a first question and asked about after block results in four tools, never for "X block" or an id (CHG-1235). CHG-1269: results carry related published measures (not profiles), other families first; the cards link heat days to heatwave days and heavy rain to river flooding. CHG-1267: change_over_time gives % change and multiples for count measures (none for °C, zero reference or future-only); the check takes them only with % or a multiplier (guard for g1q PD-03 turn 3). CHG-1266: the write_up instruction's example lead-in names the format written (guard for live check C8). CHG-1265: the risk check passes Hindi-script declines and still flags Hindi risk claims, negated changes and levels (guard for g1q/r5x PD-10). CHG-1264: write_up refuses a place listed twice (name and id alike) and gives the one-district routes for a one-place board note (guard for g1i PD-03). CHG-1263: write-up ordering names every tie and leaves out a district listed with its own blocks (guard for g1q PD-03 annex). CHG-1262: find_places refuses an unpublished state (a district name, an abbreviation), keeps all-India words and close spellings (guard for live check B5, inkling state "Banda"). CHG-1261: a ranking area may be a district id, alone or pooled; a block id is refused naming its district and state (guard for g1q PD-03). CHG-1260: models_agree is refused for a measure without per-model values, with the period-maximum reason; plan_from_spec applies the planner's per-model rule (guard for live check A1/A3 of 2026-12-26). CHG-1257: find_places with a state lists the other same-named places (`also_named`); a shared name the model settled is disclosed once (kept through export_state), not when the words name its state or a place only its state has, not when offered as one of several in an earlier turn; the same for a block name across districts (guard for phase 0 P0-03.1). CHG-1240..1243: a write-up title passes the reply checks or gives way to the standard title (guard for the probe title with invented figures); a reply cut off at the length limit is sent back and never shown; one context warning near the window; the model client retries once only before any output; an unexpected tool failure goes back to the model as a tool error without its traceback; a failed turn keeps the conversation and is logged; agent turns are logged with the model and the prompt and model stamps (guard for model None in the log); the Ollama digest is read once. CHG-1245: the system prompt template stays under 5,000 characters. CHG-1255 (g1q PD-11): with no tool result the fallback keeps sentences that pass the number check on their own (a scenario name, the user's own bare number) and removes the one that fails; if the rest still fails, the earlier wide removal follows. CHG-1271: `read_guidance` gives a note section with its citation (§ for numbered, plain for appendix sections), the contents without a section, specific refusals and a missing-note error; its numbers pass the number check; an earlier section shortens to its id; `list_measures` names `note_sections` (subsections for SPI, WBGT and sea level); a method record carries `more_detail`; the snapshot holds the live sea-level sections and no References; tool schemas stay under 7,500 characters. CHG-1272: every climate-basics record has an outside source and is in the `explain_term` enum; a "why is it warming / how much" reply from the IPCC records passes the number check (probe 2026-12-27 G2, G3). CHG-1273: the warming keys name their place (`world_warming`, `india_warming`); the prompt and the `list_measures` instruction send what a measure means for people, work or crops to its note section, never memory. CHG-1274 regression guard: §4.3 from `read_guidance` carries the note that Ask IRT shows the median by default, in the result and under the reply (persona run 6, PD-07). CHG-1275: a `statistic` the user asked for is used (compare, change over time, profile) and needs no disclosure; one the model passed unasked is disclosed as its reading; an invalid one is refused; the ensemble texts and the prompt say the dashboard shows the mean (live check: Qwen had claimed "IRT's standard choice is the mean"). CHG-1283: an error in the live view (`on_step`) goes to the trace as `display_error` and the checked answer is kept (regression guard, CLI 2026-12-29). CHG-1284: `new` forgets the conversation (history, facts, turn count) and starts a new log session; the greeting names FRA, says hazards not risk, and asks what to do, plain and in colour. CHG-1285: the live view gets each tool result, the full tool calls and the model's output; the trace keeps its form. CHG-1286: an alias offers only its own places (not spelling matches); unresolved names get code-written numbered options kept in the history, a bare number confirms the place (no reading note) and the user's word joins that place's facts; a reply may not call a published place unpublished (subject only: replay PD-08 'for Kolkata' and earlier names not flagged); only a bare number picks an option; every reviewed alias target is published (bundle test). CHG-1303: a comparison lists each place's missing headline hazards (Wardha blanked); reading the gaps changes no conversation state; gap notes stay through both shortening stages; the prompt has the place-gap rule and no concern rule; Visakhapatanam lacks outdoor heat stress and Kolkata does not (bundle test); a group gap claim is checked against the places in play (implied 'neither', one-clause reading, true group gaps pass) and sent back also in a turn without tools; the measured false and correct sentences (bundle test). CHG-1313: what the model is sent of small, large and very large screens (districts and blocks), the shortened form, an over-long result refused, the CLI never printing a whole screen, a block screen of one district, and shared district names in the model count. CHG-1315: a name with its state finds the block there (also at level district), a partial name does not outrank the exact name elsewhere, and a block named like a district elsewhere is disclosed when the model chose the state. CHG-1316: at the tool or time limit the model is told and answers, a rewrite keeps the tool list and runs no tool, and a model that never stops asking ends the turn. CHG-1320: each correct number the check used to refuse, beside the error it must still catch (rounding, °C cutoffs, "A vs B", running numbers, multiples and cm, changes since a period, tool limits, copied write-ups, "8.5 °C", number words, looked-up names and site names, citations, sea-level reference years, cutoffs of a refused screen). CHG-1324: a reply that fails twice loses only the failing sentence, or a whole table or ranking; the code findings stand in for a lost opening, for a result whose values all went, and for a reply that lost most of its words; a number that failed beside its place cannot pass once that place is cut; no reply is lost over its layout; a cut-off rewrite is never shown in part. CHG-1327: a write-up covers both scenarios in one note; refuses an unpublished one and names it when the user did; says when scenario and period were IRT's choice or a reading; goes back to the model when another scenario is in play, once a turn; a corrected note replaces the first and keeps its same-name line; warnings are passed on once; a ranking is in the note or the model is told why not; tied places share a number; a title that names another scenario gives way.
- `test_assistant_ntfy_bridge.py`: CHG-1178 phone bridge with a fake ntfy server and assistant: a clarifying reply keeps the conversation and `new` resets it, every reply carries the bot tag and its own replies are ignored, long answers split within 4 KB at line breaks with nothing lost, a failure is reported to the phone, listening starts from the current time and resumes after the last message, the stream is read unbuffered, the topic is random, kept and reused.
- `test_assistant_step_view.py`: CHG-1173 live display: full step detail (reasons, model output, timings, other fields), names-only mode, stderr only so `--json` stays clean, streamed pieces labelled by call with parallel calls held and shown whole, `OllamaModel` passes every piece to `on_token` and survives a broken hook, `--think false` is a real False, steps merged into the live trace by `extend` are reported. CHG-1174: status marks, context meter and per-question summary, plain `render` never carries colour codes. CHG-1195/1196: in a terminal the collapsed stream never leaves a second copy of the reply; the splash is never drawn in plain output. CHG-1198: with the backdrop the splash leaves no still copy. CHG-1283: the rewrite step (attempt "rewrite") has a title (regression guard). CHG-1285: tool results, tool calls and model output shown in full; a collapsed stream still shows the model output in its step. CHG-1314: a display error (charts, or everything) loses no answer and does not end the chat.
- `test_assistant_sources.py`: CHG-1328 a district without an area stops a state average. CHG-1046 guards: stray state files outside the published geometry are ignored and reported, the fallback without geometry is labelled, a missing daily folder is reported, a missing bundle fails loudly, and no assistant module except `sources.py` lists folders or builds metric paths.
- `test_assistant_permitted_metrics.py`: CHG-1013 guard that every metric the assistant names is published in the web tool, that the bundle reader and catalogue refuse an unpublished metric, and that the delivery check reports differences in both directions.
- `test_assistant_period_rollup.py`: CHG-1253 regression guard (persona run g1q PD-07, Kodagu 0.9 vs 6.2 months): only measures whose registry rollup is the period mean use yearly model figures (the longest dry spell keeps them, the SPI longest-spell measures do not), every period-maximum measure carries the reviewed note, and the catalogue withholds yearly model figures for a period-maximum measure.
- `test_assistant_model_policy.py`: CHG-1001 guard that CMCC-CM2-SR5 and TaiESM1 stay out of assistant temperature metrics, master and ensemble recomputation (complete-period rule, missing stays missing), and daily-series filtering; rainfall metrics keep both models.
- `test_model_policy.py`: CHG-1331 guard that the planner, ensembles, master builder and WBGT publishers leave CMCC-CM2-SR5 and TaiESM1 out of every temperature-dependent metric, aridity included, and keep them for rainfall. `test_drop_excluded_models.py`: CHG-1332 guard for the staging tool (gate, blanks, complete years for WBGT, cached grids).
- `test_assistant_loop.py`: CHG-1352 the wording of a default in the selection note. CHG-1351 ties in a comparison and the model counts of two blocks of one district. CHG-1036 reference wording (baseline, reference period, historical, 1990-2010) is the comparison when a later time is named and the selection otherwise, misplaced references are sent back with where they belong, every user-named value is labelled as the user's, reviewed defaults are not called drafts; CHG-1038 unstated statistic defaults to the ensemble median, mean-only metrics fall back to the mean with a disclosure, a stated statistic is never replaced; CHG-1039 reviewed headline set; CHG-1024 method subject, malformed fields sent back, screen-to-rank revision, threshold-matched shortlist, one escalation to medium on a failed plan; CHG-1023 streaming timings, statistics records and log (question text only when enabled, write failures harmless) and the summary; CHG-1015 planner and loop on a synthetic bundle with a scripted model — the model's metric is never replaced, unknown metrics and contradicted selections are sent back, unstated cutoffs and thresholds become questions, ambiguous places, numbered replies, advice declines, method answers, headline profile, flood snapshot scaling, explanation checks, follow-ups, Ollama timings, and live-run regressions.; CHG-1064..1067: the three published-selection groups, a master lacking a promised column fails loudly, districts from the published geometry, Ollama keep-alive and warm-up, the task prompt lists every schema field and today's date, and a model reading equal to the default is not called a default; CHG-1068: every task field is required and a state the user named but the plan left out is sent back; CHG-1078..1081: time spans and their disclosures, reference wording with a later reading, two later periods, declines and definition questions sent back, a daily count without a threshold sent back, a historical comparison outside 1990-2010 sent back, low-emission and short-horizon notes shown, the follow-up metric prompt CHG-1175: a second clarification reply carries the first reply to the model in order (regression guard for the live 'top 5' loop), a first reply keeps its old wording, earlier replies count as the user's words, and the chain keeps at most six earlier replies. CHG-1177: a ranking with two chosen measures gives one ranking and one table each, in order, nothing dropped (regression guard for the live 'warm nights and peak humid heat' answer); a one-measure ranking is unchanged.
- `test_assistant_operations.py`: assistant prototype (CHG-0860) — ranking order and ties, relative-change rules (CHG-1040: days, events, months and mm), threshold crossing dated per model on a centred 20-year window, median and 10-90% range, no single-year headline (CHG-1047), the fewer-than-10-models note (CHG-1040) and premise check, model agreement, place comparison, and the loop end to end on a synthetic bundle with a scripted model (validation retries, clarification, number verification, unsupported requests). CHG-1231: a future-only measure (sea level) in change_over_time and the profile names its own 1995-2014 reference, with no 1990-2010 row or change (guard for r4b PD-06).

- `test_cyclone_iris_hazard.py`: cyclone wind hazard (CHG-0998) — IRIS wind-profile anchors, return-period ranks and frequency/intensity scaling, zero (not NaN) where storms never reach, Poisson 20-year chance, Knutson 2 C anchor, IMD class thresholds.

#### App/UI/runtime
- `test_app_dashboard_entry.py`
- `test_app_details_panel.py`
- `test_app_geo_cache.py`
- `test_app_geography_controls.py`
- `test_app_left_panel_runtime.py`
- `test_app_map_layer_runtime.py`
- `test_app_map_pipeline.py`
- `test_app_map_view_extract.py`
- `test_app_perf.py`
- `test_app_point_selection_ui.py`
- `test_app_portfolio_ui.py`
- `test_app_rankings_view.py`
- `test_app_ribbon.py`
- `test_app_runtime_view.py`
- `test_app_sidebar_import.py`
- `test_app_state.py`
- `test_app_state_summary_view.py`
- `test_legend_html.py`
- `test_main_app_import.py`
- `test_map_view_layout.py`
- `test_root_main_entrypoint.py`
- `test_scenario_ui_labels.py`
- `test_state_defaults.py`

#### Data, paths, merge, contracts
- `test_available_states.py`
- `test_config.py`
- `test_clean_river_network.py`
- `test_build_blocks_geojson.py`
- `test_crosswalk_context.py`
- `test_crosswalk_generator.py`
- `test_crosswalk_runtime.py`
- `test_groundwater_district_masters.py`
- `test_hydro_contracts.py`
- `test_import_boundaries.py`
- `test_imports_smoke.py`
- `test_jrc_flood_depth_admin_masters.py`
- `test_master_loader.py`
- `test_merge.py`
- `test_contributing_model_counts.py`
- `test_metrics_registry.py`
- `test_new_heat_rain_metrics.py`: CHG-1345 days >= 40 °C, start of the 40 °C season (judged on all models together, blanks, calendars) and its shift, rainfall totals, monsoon dry spell; CHG-1346 the season start shown as a date in values, legend and charts, and the menu entries
- `test_naming.py`
- `test_optimized_bundle.py`
- `test_paths_resolution.py`
- `test_population_admin_masters.py`
- `test_prepare_dashboard_runner.py`
- `test_processed_io_parquet_filters.py`
- `test_prune_legacy_csv.py`
- `test_river_loader.py`
- `test_river_overlay_contract.py`
- `test_river_reconciliation.py`
- `test_river_topology.py`
- `test_timeseries.py`
- `test_timeseries_models.py`
- `test_timeseries_optimized.py`

#### Config and bundles
- `test_bundle_scores.py`
- `test_dashboard_bundles.py`
- `test_r95p_variability.py`

#### Analysis, enrichment, portfolio
- `test_analysis_metrics.py`
- `test_map_enrichment.py`
- `test_portfolio.py`
- `test_portfolio_grouping_helpers.py`
- `test_portfolio_tier1_guards.py`
- `test_portfolio_tier2_manage_helpers.py`
- `test_portfolio_tier3_multistate.py`
- `test_state_profile_trend_band_fallback.py`

#### Compute and legacy parity
- `test_build_master_state_summaries.py`
- `test_compute_indices_admin_ensembles.py`
- `test_compute_indices_cold_risk_metrics.py`
- `test_compute_indices_heat_stress_metrics.py`
- `test_compute_indices_marker_validation.py`
- `test_compute_indices_proposal_metrics.py`
- `test_compute_indices_synthetic.py`
- `test_compute_indices_synthetic_comprehensive.py`
- `test_roster_gate.py` — canonical-roster gate at the `build_processed_optimised` master-publish chokepoint (`IRT_ROSTER_GATE` strict/warn/off)
- `test_legacy_dashboard_map_portfolio_wiring.py`
- `test_legacy_dashboard_portfolio_panel_call.py`
- `test_legacy_dashboard_state_profile_files.py`

#### Visualization
- `test_viz_charts.py`
- `test_viz_colors.py`
- `test_viz_exports.py`
- `test_viz_folium_featurecollection.py`
- `test_viz_formatting.py`
- `test_viz_scenario_yaxis_scaling.py`
- `test_viz_tables.py`
- `test_viz_trend_spaghetti.py`

#### Repo/process guards
- `test_no_emojis.py`
- `test_route_b_gate_evidence.py` — guards the Route B release test gate (CHG-0681, CHG-0682): rejects pytest interruptions, internal errors, usage errors, nothing-collected and unreconciled logs as test evidence, asserts a recorded baseline cannot forgive a run that never executed, and asserts the gate scripts/baseline/test config are bound into the release-candidate fingerprint

## Docs and supporting repo files

Root-level `humanizer.md` records the agreed documentation readability checklist,
scientific safeguards, and completed editorial passes.

### `docs/`

| File | Purpose |
|------|---------|
| `BACKLOG.md` | Long-lived deferred work and shelved initiatives |
| `HANDOFF.md` | Persistent handoff ledger |
| `tutorials/` | CHG-1122..1125 video tutorials for new web-app users (nine videos; video 4, across States, added in CHG-1160): one `script.yaml` per video (segments of beats: narration, highlight, actions, checks), demo upload file and logo in `assets/`. Rendered by `qa/harness/tutorial-recorder.mjs` (browser capture), `qa/harness/tutorial_tts.py` (Qwen3-TTS voice clones, best of 4 per sentence; edge-tts fallback) and `qa/harness/tutorial_compose.py` + `tutorial_premium.py` (frames, timing, music mix, MP4). Visibility audit: `tutorial_audit.py`. YouTube upload pack: `tutorial_youtube_pack.py`. Voice tools: `tutorial_asr.py` (Whisper check), `tutorial_ref_search.py` (reference segments), `tutorial_voice_audition.py`; music: `tutorial_music.py` (ACE-Step). Speakers and consent in `qa/voices/README.md`, music cues in `qa/music/README.md`; see `tutorials/README.md` |
| `aqueduct_field_contract.md`, `aqueduct_onboarding_methodology.md` | Offline Atlas source mapping, transfer method, ordered commands, and validation |
| `climate_risk_indicator_inventory.md` | Working inventory for aligning dashboard taxonomy with proposed climate risk indicators |
| `command_catalog.md` | Canonical operator-facing command catalog for dashboard prep workflows |
| `cyclone/` | Cyclone Risk design mockup (`cyclone_risk_mockup.html`, generated by `tools.cyclone.build_mockup`), observed-cyclones figure with tracks (`cyclone_observed_tracks.pdf`, `tools.cyclone.plot_observed_figure`), method and provenance notes (`README.md`) and the national district table (`cyclone_district_metrics.csv`) — CHG-0998 |
| `technical_guidance_note.md` | Methodology reference rendered into the in-dashboard Read the Docs asset |
| `figures/technical_guidance_note/fig_12_example_data.json` | Frozen single-cell ACCESS-CM2 inputs for Figure 8: 105 baseline samples, 365 daily percentile thresholds and 365 evaluation-year temperatures, with source paths and provenance. Figure generation reads this compact extract without accessing climate files. |
| `functionality_contract.md` | Product/functionality contract notes |
| `lens_scoring_methodology.md` | Lens-based scoring framework (absolute/change/impact), scientific basis/references, impact-band provenance policy, score-decomposition schema, and per-metric sector lens dossiers |
| `manual_smoke_test.md` | Manual Streamlit smoke test for district/block exploration, portfolios, exports, and Read the Docs |
| `module_responsibility_map.md` | Historical module responsibility notes |
| `proposal_bundle_methodology.md` | Methodology narrative for sector climate hazard pressure proposal bundles |
| `product_direction.md` | Draft product direction (CHG-1095): target users, five journeys, shared building blocks (hazard fingerprint, guidance library, briefing, sector lenses), web tool gaps from the 2026-12-06 walk, Ask IRT direction and rulings needed |
| `fingerprint_analysis.md` | CHG-1120 analysis for ruling R-3 (separate session): what a several-hazards view is for per journey, alternatives, the three scale options measured on 784 districts (crowding, saturation, band changes, model spread), risks, recommendation (J1 and J2 only, table, fixed 1990-2010 scale with a beyond-range band). |
| `ask_irt_capability_map.md` | Draft Ask IRT capability map (CHG-1104): the five journeys factored into fourteen components (C-13 need-finding and C-14 climate explanations added and waves reordered in CHG-1113: conversation quality as wave 2, J5 with wave 3, every component assigned a wave) with journey counts, status, ruling gates and dependencies; four waves that each close a journey (district first), acceptance seeds per component, and where the current queue fits |
| `briefing_templates.md` | Briefing family specification (CHG-1105): shared statement and wording rules, shared sections and formats (HTML and CSV in wave 1), and the approved district briefing with a worked Nagpur example |
| `technical_note_appendix_changes.md` | Compiled changes to the technical documentation appendix (CHG-1103): revised Appendix A tables (Heat Risk and Heat Stress split, sections renumbered A.1-A.8, simpler definitions, redundant Baseline/Scale/Period rollup/Domain/Role columns removed, labels matched to the tool, nine WBGT rows), one figure mark on Extreme Heat Days, new Appendix B on sector thresholds, three points to resolve (reference period 1981-2010 vs 1990-2010, flood severity index, sea-level statistic); written against the go-live HTML, not applied |
| `data_fix_itinerary.md` | The seven groups of data fixes agreed on 2026-12-30/31 after the review of the 60 live metrics, with status, decisions needed and order of work |
| `web_app_requirements.md` | Agreed web application requirements for the vendor (CHG-1097): WR-nn items with why, requirement, check and IRT-supplied data; decision log. Separate from Ask IRT |
| `web_tool_change_proposals.md` | Draft consolidated web app changes for the target users (CHG-1096): changes A1-G6 with checks and dependencies, journeys after the changes, phasing, who supplies what; agreed items move to `web_app_requirements.md` |
| `pytest_baseline_failures.md` | Known/recorded pytest baseline failures |
| `refactor_acceptance.md` | Refactor acceptance criteria/history |

#### Archived documentation

CHG-0888 moved nine historical documents to
`D:/projects/irt_cleanup_archive/CHG-0888_2f4b757_20261121_docs.zip`.
The archive includes the old cleanup and composite task reports, the
composite-only runner spike, the design and groundwater benchmarks, the
colour-bar mockup notes, and the frozen CDF scale decisions and pitfalls.

ZIP SHA-256 `5e97f4edf750d189710ae14d37eaf687634a345c146937e5098c539789f3340e`.
Verify the ZIP hash and the per-file sizes and checksums in
`CHG-0888_manifest.json` before extracting to a separate review directory.

Local diagnostic logs and patch archives are ignored working artifacts, outside
the canonical repository inventory.

## Data contracts

### Boundary inputs expected under `IRT_DATA_DIR`

All three admin-boundary GeoJSONs below are derived together from one bharatlas `LGD_Blocks` shapefile via `tools.geodata.build_admin_boundaries_from_lgd`, so districts nest inside states and blocks nest inside districts by construction (no aliases or crosswalks needed to reconcile them).

| Artifact | Purpose |
|----------|---------|
| `states_4326.geojson` | ADM1 state/UT boundaries (dissolve of districts) |
| `districts_4326.geojson` | ADM2 district boundaries (dissolve of blocks by name) |
| `blocks_4326.geojson` | ADM3 block boundaries (atomic source layer) |
| `basins.geojson` | Canonical basin boundaries |
| `subbasins.geojson` | Canonical sub-basin boundaries |
| `district_subbasin_crosswalk.csv` | District ↔ sub-basin overlap registry |
| `block_subbasin_crosswalk.csv` | Block ↔ sub-basin overlap registry |
| `district_basin_crosswalk.csv` | District ↔ basin overlap registry |
| `block_basin_crosswalk.csv` | Block ↔ basin overlap registry |
| `river_network.parquet` | Canonical cleaned river-network line artifact |
| `river_network_display.geojson` | Simplified river-network display artifact |
| `river_network_qa.csv` | Row-level QA flags for the cleaned river network |
| `river_reaches.parquet` | Topology-ready river reach artifact |
| `river_nodes.parquet` | Topology-ready river node artifact |
| `river_adjacency.parquet` | Reach-to-reach adjacency artifact |
| `river_topology_qa.csv` | QA rows for topology-ready reach artifacts |
| `river_missing_assignments.csv` | Focused diagnostics for reaches still missing basin/sub-basin assignment |
| `river_missing_assignments.geojson` | Visual-debug layer for unresolved river reach assignments |
| `jrc_flood_depth/overlay/rp100_depth_overlay.png` | Canonical RP-100 flood-depth display overlay exported from `RP100_depth.tif` |
| `jrc_flood_depth/overlay/rp100_depth_overlay_meta.json` | RP-100 overlay metadata with Web Mercator image CRS, EPSG:4326 bounds, source maximum, and fixed display scale |

### Canonical identifier expectations

| Level | Required identifiers |
|------|-----------------------|
| District | `state_name`, `district_name` |
| Block | `state_name`, `district_name`, `block_name` |
| Basin | `basin_id`, `basin_name` |
| Sub-basin | `basin_id`, `basin_name`, `subbasin_id`, `subbasin_code`, `subbasin_name` |

### Processed output layout

#### Admin

```text
processed/{metric_slug}/{state}/
├── master_metrics_by_district.csv
├── master_metrics_by_block.csv
├── state_model_averages_district.csv
├── state_ensemble_stats_district.csv
├── state_yearly_model_averages_district.csv
├── state_yearly_ensemble_stats_district.csv
├── state_model_averages_block.csv
├── state_ensemble_stats_block.csv
├── state_yearly_model_averages_block.csv
├── state_yearly_ensemble_stats_block.csv
├── districts/
└── blocks/
```

Identifier columns:
- district master: `state`, `district`
- block master: `state`, `district`, `block`

#### Exception: `twb_*` is not derived from `processed` (since 2026-10-27)

For the five wet-bulb slugs (`twb_annual_max`, `twb_annual_mean`, `twb_days_ge_28`,
`twb_days_ge_30`, `twb_summer_mean`), `processed_optimised/metrics/twb_*` holds ERA5
QDM-corrected values (`qdm_v1`, 19 models). These were staged from the `release/qdm_v1` branch
and copied in by hand. `processed/twb_*` still holds the **uncorrected** values, so the two layers
disagree for these slugs. The usual rule that `processed_optimised` is rebuilt from `processed`
does not hold for `twb_*`. Any rebuild of these slugs from `processed`, including a routine
`build_processed_optimised` without `--metric`, `--full-rebuild`, or a `prepare_dashboard` run
without an explicit `--metrics` list, reverts them silently. Backup, recovery and the commands to
avoid are in README.md under "Wet-bulb (twb) metrics"; the pipeline fix is BL-0031.

#### Hydro climate pipeline (retired)

The basin/sub-basin climate compute pipeline is retired. The offline Atlas still uses `processed/{metric_slug}/hydro/` for its basin and sub-basin masters. The historical climate layout was:

```text
processed/{metric_slug}/hydro/
├── master_metrics_by_basin.csv
├── master_metrics_by_sub_basin.csv
├── basins/
│   ├── {basin}/{model}/{scenario}/{basin}_yearly.csv
│   └── ensembles/{basin}/{scenario}/{basin}_yearly_ensemble.csv
└── sub_basins/
    ├── {basin}/{sub_basin}/{model}/{scenario}/{sub_basin}_yearly.csv
    └── ensembles/{basin}/{sub_basin}/{scenario}/{sub_basin}_yearly_ensemble.csv
```

Historical identifier columns:
- basin master: `basin_id`, `basin_name`
- sub-basin master: `basin_id`, `basin_name`, `subbasin_id`, `subbasin_code`, `subbasin_name`

### Crosswalk artifact

Current canonical crosswalks:
- `district_subbasin_crosswalk.csv`
- `block_subbasin_crosswalk.csv`
- `district_basin_crosswalk.csv`
- `block_basin_crosswalk.csv`

Required columns:
- `district_name`
- `state_name`
- `subbasin_id`
- `subbasin_name`
- `basin_id`
- `basin_name`
- `intersection_area_km2`
- `district_area_fraction_in_subbasin`
- `subbasin_area_fraction_in_district`

Current behavior:
- district and block details -> basin + sub-basin context
- related-unit reference overlays on the admin map (highlight related basins/sub-basins)

Not yet supported:
- weighted transfer across spatial families
- river-network crosswalk/topology layer
- navigation into basin/sub-basin views (the Hydro family is removed)

### River-network artifact

Current canonical river-network cleaning outputs:
- `river_network.parquet`
- `river_network_display.geojson`
- `river_network_qa.csv`

Current behavior:
- offline cleaning + QA only
- preserves raw Survey of India fields and adds canonical cleaned columns
- admin district/block display overlay available via the district-sliced `river_network_display.geojson`
- topology-ready reach/node/adjacency artifacts are supported offline
- the former basin/sub-basin reconciliation and diagnostics builders were removed with the navigable hydro river overlay
- no upstream/downstream routing UI, river crosswalks, or river-based metric computation yet

### Reference overlays

River and RP-100 flood-depth references share `india_resilience_tool/app/overlays.py`.
The RP-100 overlay is display-only: the builder exports `rp100_depth_overlay.png`
and `rp100_depth_overlay_meta.json` from `RP100_depth.tif`; dashboard runtime reads
only those artifacts. The PNG is exported in EPSG:3857 for Leaflet ImageOverlay
alignment, while metadata stores EPSG:4326 bounds for placement. The display
scale is fixed at `0.0-10.0 m`; `depth <= 0.0` is transparent,
`0.0 < depth <= 0.5` is `#d6f0ff`, `0.5 < depth <= 1.0` is
`#9dd9ff`, `1.0 < depth <= 2.0` is `#5bb7f0`, `2.0 < depth <= 4.0` is
`#2f7fc1`, `4.0 < depth <= 7.0` is `#1d4f91`, and `depth > 7.0` is `#0f2f5f`.

## Current status vs deferred work

### Implemented now
- Admin family: district and block (the only navigable spatial family)
- Retained hydrology context on admin units: Hydrological Context card, dominant-basin outline overlay, and district-sliced river overlay
- Polygon crosswalk context from district/block to related basin/sub-basin units (read-optimized/explanatory)

### Removed / retired
- Aqueduct Water Risk dashboard orchestration and chart scenarios (CHG-0881). Offline producers and the validation workflow remain available.
- Navigable Hydro family (basin/sub-basin map, rankings, details, portfolio)
- Offline basin/sub-basin climate compute pipeline and hydro master contracts
- Navigable hydro-only river display overlay

### Deferred
- Weighted admin ↔ hydro translation engine
- River-network/reach translation layer

Long-lived deferred work and shelved initiatives are tracked in `docs/BACKLOG.md`.

## Contact

For questions about the codebase:
- **Author:** Abu Bakar Siddiqui Thakur
- **Email:** absthakur@resilience.org.in
### `tools/optimized/`

| File | Purpose |
|------|---------|
| `__init__.py` | Package marker |
| `build_processed_optimised.py` | Build the minimized `processed_optimised` runtime bundle from legacy processed outputs plus current canonical geometry/context artifacts, including admin (district/block) yearly parity outputs, selector-index artifacts, persisted geometry `area_m2`, optional admin level/state filtering, exact-target scoped prune, and a post-build parity audit; artifact version 6 removes composites, the `frozen_rulers` manifest block and the `proposal_bundle` statistics contract; CHG-1346 records `exclusion_reason` for metrics blank by design and gives a state with no value anywhere the other states' value columns |
| `assistant_permitted_metrics.py` | CHG-1013 read-only check of Ask IRT's permitted-metric list against a published-tool delivery |
| `drop_excluded_models.py` | CHG-1332 staging tool: rebuilds published masters and yearly files without the models `config/model_policy.py` excludes, after checking that all models reproduce the published values |
| `audit_processed_optimised_parity.py` | Audit the optimized runtime bundle against the legacy processed contract, with optional level/state filtering and optional scoped report output |

### Shade WBGT release correction

WBGT dashboard availability (CHG-0705): among the WBGT diagnostics, `metrics_registry.py` excludes the four empirical outdoor sWBGT metrics from `DOMAINS` and `get_dashboard_variables()`. The nine CarbonPlan-aligned shade and Route B outdoor WBGT metrics remain selectable diagnostics. The offline registry and tools listed below remain available; Heat Stress uses individual metrics and composite scoring is retired.

- `india_resilience_tool/compute/wbgt.py`: shared explicit-unit shade daily-peak estimate, validity diagnostics and complete-calendar annual reductions.
- `india_resilience_tool/data/wbgt_contract.py`: lightweight shade signature and artifact freshness/validation contract.
- `tools/diagnostics/wbgt_shade_release.py`: offline six-site reproduction, frozen-candidate confirmation, complete-year policy, uncertainty and absolute-target reporting.
- `tools/diagnostics/wbgt_shade_cp_validation.py`: pure, testable logic for the CarbonPlan shade-WBGT held-out validation (train/test separation, application windows, IRT calendar, inclusive counts, scoring, flip attribution, count-first transfer, union coverage and overlap exclusion); diagnostic-only (CHG-0646, CHG-0652).
- `tools/diagnostics/wbgt_shade_cp_pilot.py`: staged runner for the bounded CarbonPlan shade-WBGT pilot (coverage, fetch-parity, calibrate, parity, write, verify, compare); diagnostic-only, isolated output root (CHG-0653).
- `tools/diagnostics/wbgt_shade_inventory.py`: eight-metric published audit, local input intersection and full input-calendar audit.
- `tools/diagnostics/wbgt_shade_pilot.py`: three-state production-helper timing, memory, I/O and private-cache pilot.
- `tools/diagnostics/wbgt_shade_nex.py`: shade-specific local NEX distribution and annual-count residuals.
- `tools/pipeline/build_shade_release.py`: national release **budget and staging** runner for the four shade
  slugs. Measures the staged pilot and the published shade trees (cached in `<stage>/rollback_sizes.json`,
  written back per tree so an interrupted walk resumes; `--dry-run` skips the walk and yields no space
  verdict), then with `--build` runs resumable per-state compute followed by masters, optimized outputs,
  strict state values and strict parity. Validates boundary-derived units and each model/scenario/year
  against native per-unit yearly CSVs as each state's compute finishes (before master summaries exist),
  recording validation failures in `status.json`. It
  preflights rostered inputs given `--source-root`, refuses to resume a stage built from a different
  specification, and writes `release_ready.json` only after full validation. Writes only under `--stage`;
  it never touches the published tree and never publishes. Promotion/rollback is not implemented.
- `tests/test_wbgt_shade_release.py`: formula, completeness, units, calendars, route parity, temporal IDW prevention, NaN retention and provenance regressions.
- `tests/test_wbgt_shade_cp_validation.py`: train/test separation, per-window adjustment, Feb 29 and complete-year rules, missing-not-zero counts, inclusive thresholds, flip attribution, union crosswalk coverage with nested polygons, overlap exclusion, and count-first transfer (CHG-0647, CHG-0652).
- `docs/wbgt_shade_release.md`: release status and chronological operator commands; national publication remains outstanding.

#### CarbonPlan shade replacement (CHG-0700..0703; supersedes the unpublished shade-peak-v1 stage)

- `india_resilience_tool/data/wbgt_contract.py` now distinguishes three shade identities: signed
  `carbonplan-shade-gridfirst-qdm-v1`, signed `shade-peak-v1`, and the deployed unsigned legacy method,
  which is accepted only when its exact file hash is in `processed_optimised/shade_method_identity.json`
  (bundle-relative keys, cached by size and mtime). `shade_sources_identity` rejects mixed selections;
  `shade_identity_description` gives the user-facing method text for the verified identity.
- Registry: the four `wbgt_shade_stull_*` slugs are `source_type="external"` (no pipeline `compute`),
  inputs `tas`, `tasmax`, `huss` (+ elevation pressure), retaining `n_models` and the coverage columns. Slugs
  and value columns are unchanged. The ribbon refuses unverified shade data and shows the deployed method's
  text; case-study exports stay enabled for shade and add `missing_reason`, `support_coverage` and
  `method_identity`; the state headline shows contributing units and covered area for metrics carrying
  `exclusion_reason`.
- `tools/pipeline/build_carbonplan_shade_release.py`: stages per-model annual metrics straight from the signed
  Route B QDM cache (cell-year metrics, then fixed area weights); no shade recomputation.
- `tools/diagnostics/wbgt_shade_cp_score_run.py` / `wbgt_shade_cp_release_score.py`: frozen out-of-sample
  holdout gate (cache `holdout` 2000–2010 vs deployed legacy vs UHE). `wbgt_shade_cp_sun_control.py`: cached
  shade + Route B sun adjustment reproduces Route B's validated outdoor CSVs.
- `tools/pipeline/publish_carbonplan_shade.py`: staged processed tree (signed yearly/period/ensemble/master
  files) using Route B's writers; refuses production roots.
- `tools/optimized/build_processed_optimised.py`: routine builds and `build_state_values` routine runs skip
  shade; `--shade-release` builds exactly the four CarbonPlan-signed slugs into a staging root;
  `--manifest-only` regenerates `bundle_manifest.json` atomically from the bundle on disk.
- `tools/pipeline/build_shade_identity_sidecar.py`: backed-up legacy identity sidecar.
- `tools/pipeline/cutover_carbonplan_shade.py`: `prepare` / `swap` / `rollback` / `status` / `close`;
  journaled same-volume renames, 30-minute downtime abort, seven-day rollback window plus sign-off.
- `docs/diagnostics/wbgt_shade_carbonplan_release/`: frozen `SPEC.md`, `LEGACY_PREFLIGHT.md`,
  `HOLDOUT_RULING.md`, `RUNBOOK.md` (chronological operator commands), `tests_baseline.json`,
  `coverage_loss_units.csv`, `RELEASE_NOTES.md` (published 2026-10-11 as release
  `shade-cp-20261011`; disclosures and gate table) and `evidence/` (gate outputs).
- Tests: `test_carbonplan_shade_release.py`, `test_carbonplan_shade_publication.py`,
  `test_shade_identity_sidecar.py`, `test_wbgt_shade_cp_*.py`.
- `tools/pipeline/compute_indices_multiprocess.py --output-root`: isolated compute destination inherited by worker processes; raw source paths are unchanged.

### Dashboard scope (CHG-0716)

The dashboard opens directly into individual metric exploration. Thematic and sectoral domains list their individual metrics; composite definitions, registry entries, builders and frozen rulers have been removed (CHG-0775/0779/0780). Glance runtime, exports and landing code are removed. The Technical Guidance Note and its generated HTML cover individual metrics rather than composite construction.

`docs/count_missing_data_review.md` and `tests/test_count_missing_data_review.py` record the F-05 count/run missing-data investigation (CHG-0717): synthetic contracts and a read-only Lakshadweep published-data spot check; computation is unchanged.
