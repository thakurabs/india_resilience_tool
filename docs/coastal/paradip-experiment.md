# Real-data Paradip sensitivity pilot — CHG-0799

> **Status (6 November 2026, CHG-0814): benchmark evidence.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This document's SFINCS outputs are retained as that method's calibration benchmark; no further experiments of this kind are planned.

This experiment builds actual HydroMT-SFINCS inputs from the acquired open data,
runs the pinned SFINCS 2.3 solver, exports depth/extent COGs and block/district
tables, and compares maps qualitatively with the recorded Climate Central view.
It closes the functional real-data workflow. **It does not resolve every source
datum convention or establish scientific/publication readiness.** The original
CHG-0792 study and its unresolved scientific audit remain preserved.

## Model and source decisions

- **Physical grid:** a 24 km square around 86.65°E, 20.27°N in EPSG:32645,
  initially 200 m cells. The 15 km reporting square is separate from the model
  boundary. Model cells are four-neighbour connected below the configured 15 m
  ceiling from marine perimeter seeds; administrative polygons never define
  flow boundaries. A 20 km envelope and 100 m grid are explicit comparison cases.
- **Terrain:** GEDTM30 v1.2 predicted bare-earth EGM2008 terrain. Native provider
  water pixels are excluded before averaging land terrain. Finite water-surface
  heights are not used as channel-bed elevations. Negative valid land heights
  are retained. Local terrain accuracy has not been established.
- **Existing marine water:** coast-connected union of GEDTM provider water and
  WorldCover permanent-water fractions, with a configured 0.25 cell-fraction
  threshold. Supported negative GEBCO perimeter cells seed the water connectivity.
  Disconnected water is excluded as unknown bed rather than called dry land.
  Fraction-based coarse cells can overstate channel width; grid sensitivity
  assesses this representation, not the precision of observed channel geometry.
- **Bathymetry:** negative GEBCO2026 elevations with nonland TID support are
  shifted through the nominal mean-surface bridge. The nearest native GEBCO
  negative/nonland classification controls support; bilinear interpolation is
  not allowed to manufacture support across land-coded channel gaps.
  Unsupported connected water uses **assumed 2, 5 or 10 m beds below nominal
  MSL**. These are stress-test parameterizations, not surveyed/calibrated depths.
- **Roughness:** the published HydroMT-SFINCS 1.2.1 WorldCover-to-Manning table
  is copied explicitly into configuration; marine n is 0.02 s m^-1/3. This is
  an attributable starting mapping, not locally calibrated friction.
- **Initial state:** `coast_connected` initialization floods only cells reachable
  from the sea below the starting water surface. Low basins behind higher ground
  start dry. The SLR increment is applied consistently to boundary and initial
  water levels. This avoids the uniform-initial-level assumption pre-flooding
  hydraulically disconnected inland depressions.

## A complete design event, not a renamed historical peak

An independent source for the COAST-RP return levels was retrieved from the
[authors' HGRAPHER repository](https://github.com/jobdullaart/HGRAPHER/tree/629ef2850b8371d0bfe862bbbf0bbef2d62cf2a1).
Its 4.6 MB `COAST-RP.pkl` and coordinate table are pinned by SHA256 and revision.
The authoritative [dataset DOI](https://doi.org/10.4121/13392314) declares CC BY 4.0.
The legacy tables are converted with a hash guard and restricted data constructors;
the downloaded Python scripts are inspected as source evidence, not executed.

At index/station 18320 (86.704°E, 20.288°N), the author table's RP100 level is
**1.534 m above SLR-free local MSL**. The table supplies a magnitude, not an event.
The repository's master defaults to RP1000; this experiment explicitly selects
RP100. Station indices are joined using the authors' coordinate table and checked
against the CDS location; no time-series array index is reused as a station ID.

The event is constructed as follows:

1. Read the complete 26 October 18:00–31 October 18:00, 1999 ten-minute total
   water-level window at station 18320. This window excludes its missing sample.
2. Linearly interpolate the downloaded hourly surge residual to ten-minute
   times, then subtract it and the source's 1999 annual mean. This produces a
   **tide-dominated estimate**; temporal interpolation and residual tide/surge
   interactions are not an independently validated astronomical tide model.
3. Add a prescribed compact cosine surge. The baseline has 36-hour support,
   zero surge at both event ends, and a peak aligned with the largest high tide
   in the middle half of the simulation. Scale only this surge so the total
   maximum is exactly the COAST-RP level. The tide is not scaled.
4. Test 18/72-hour support and a six-hour phase shift. Every design variant has
   the same specified total peak; surge duration/volume/phase remain assumptions.
   This is an HGRAPHER-inspired peak/tide decomposition, **not a reproduction
   of the published COAST-HG hydrographs or their multi-event shape estimation**.
5. Shift the waveform to an arbitrary 2020 simulation clock. That clock does
   not assign a 2020 sea-level reference or make the historical event RP100.

The stationary-future-storm assumption is explicit: future water levels add
regional SLR while retaining the design-event statistics. Rainfall, river
discharge, atmospheric forcing inside the local model, waves and compound
flooding are absent. The small-domain boundary uses one spatially uniform
coastal signal. The model's default latitude/Coriolis setting is retained;
these experiments are not a regional ocean circulation simulation.

## Reference reconciliation and its remaining limit

The adopted *experimental relationship* is:

`H_boundary(t,2050) = tide_and_design_surge_without_source_SLR(t)`

`  + (DTU21_MSS_1993–2012_ellipsoidal − EGM2008_geoid)`

`  + (model_MSL_1995–2014 − model_MSL_1993–2012)`

`  + AR6_RSL_2050_relative_to_1995–2014 + datum_stress_offset`.

The model annual-mean epoch difference is +3.9 mm at the selected point.
The nominal MSS/geoid term is sampled at its model cell, so its discretization
can vary slightly with grid resolution; effective peaks are retained per case.
The baseline offset is about +0.6542 m. The median AR6 SSP585 increment at
location 1161 is **+0.189 m**, added exactly once. The baseline future peak
is therefore approximately **2.3811 m in the assumed EGM2008 frame**.

**Unresolved:** the inspected global DTU21 metadata do not establish its permanent-
tide convention, GEBCO's local MSL/chart-reference residuals are not measured,
and a locally calibrated subsidence/land-motion correction is unavailable.
Older DTU16 Baltic tide-free documentation does not establish the global DTU21
convention. The ±0.20 m cases are explicit perturbations, **not confidence bounds
or proof that the true reference error lies inside that range**.

The core validator requires `references.status: unresolved_sensitivity`, a
nonempty unresolved-transformation list and rationale, an explicit numerical
offset, and `experiment_purpose: reference_sensitivity`. Omitting that purpose
or claiming the unresolved transformations are resolved fails validation.
The assumed common EGM2008 labels describe the experimental coordinate frame;
they are not substituted for a resolved datum audit. The mandatory unresolved-
reference flag travels into COG tags, provenance and administrative rows.

## Solver maxima, dry land and missing shallow depths

Inspection of the exact [SFINCS 2.3 release source](https://github.com/Deltares/SFINCS/tree/v2.3.0_mt_Faber_release)
showed that its NetCDF writer suppresses maxima at depths below `huthresh`
(0.01 m in this setup). Hourly zeros do not prove that a cell stayed dry between
snapshots. Preparation now enables per-step wet-duration accumulation with
`storetwet=1` and `twet_threshold=0`.

- Never-wet land, confirmed by zero all-step wet duration and no positive stored
  depths, is valid dry land and exports as **zero**.
- Shallow wet land whose exact maximum was censored by the solver exports as
  **NoData**, with `SHALLOW_SOLVER_MAXIMA_CENSORED_NODATA`. No hourly snapshot or
  guessed sub-centimetre value is substituted for a true event maximum.
- `depth_validity.tif` identifies 0 = outside valid reporting land, 1 = valid
  depth, 2 = censored shallow maximum. Coverage and valid land area exclude class 2.
  Censored depths are bounded below the native recording threshold, below the
  main 0.10 m inundation threshold; their exact depth is still unavailable.
- Other missing maxima, failed solver status, mismatched grids, unknown masks
  or excessive negative depths continue to fail processing.

The real solver produced one raw negative sample of about −29 micrometres in
the initial baseline. The experiment explicitly permits at most **1 mm** of
numerical negative-depth noise, retaining count/minimum diagnostics. The generic
default remains zero tolerance; the validator caps any requested tolerance at
1 mm. Raw data are not rewritten and exported maximum depths remain nonnegative.
This tolerance is separate from the 1 cm output censor and the 10 cm extent rule.

## Reproduce, in order

Use the pinned coastal environment/solver from [the main instructions](README.md).
The example references local acquired files; it deliberately fails when they
are absent or changed. Native acquisition sources and receipts are documented
in the preceding source qualification/retrieval reports. No credentials belong
in this specification.

1. Verify software and source hashes (read-only; no downloads):

   ```bash
   python -c "import hydromt_sfincs; from pyproj import CRS; print(hydromt_sfincs.__version__); print(CRS('EPSG:32645'))"
   python -m tools.coastal.real_pilot check --spec examples/coastal/paradip_experiment.yml
   ```

2. Build all declared cases (writes aligned inputs, physical masks, full admin
   polygons, scenario configs and receipts; refuses an existing experiment directory):

   For a fresh execution in this workspace, first change `work_dir` in the
   specification to a new directory, for example
   `../../scratch/coastal/paradip_replay_20261103`. To inspect the retained run
   instead, keep its current `work_dir`, skip `build`, and use `run` to verify/resume
   its completed stages or `report` to regenerate its assessment. The build
   command never deletes or overwrites the retained experiment.

   ```bash
   python -m tools.coastal.real_pilot build --spec examples/coastal/paradip_experiment.yml
   ```

3. Execute preparation, actual solver and export for the declared cases (writes
   model files, solver NetCDFs, logs, COGs and CSVs; resumes completed verified stages):

   ```bash
   python -m tools.coastal.real_pilot run --spec examples/coastal/paradip_experiment.yml
   ```

   Each generated `config.json` also works with the original independent
   `pipeline validate`, `prepare`, `run --executable ...` and `postprocess` commands.
   The solver root in the specification supplies its matching loader/libraries;
   it does not modify PROJ/GDAL environment variables.

4. Assess outputs and write the comparison (reads completed outputs; writes
   `assessment/` CSV/JSON, map and local HTML):

   ```bash
   python -m tools.coastal.real_pilot report --spec examples/coastal/paradip_experiment.yml
   ```

The COAST-RP converter can be run separately after obtaining the exact pinned
author files (writes a coordinate-joined CSV and provenance, refuses overwrite):

```bash
python -m tools.coastal.real_pilot normalize-coast-rp --levels scratch/coastal/pilot_completion_20261103/COAST-RP.pkl --coordinates scratch/coastal/pilot_completion_20261103/pxyn_coastal_points.xyn --output scratch/coastal/coast_rp_normalized.csv
```

## Assessment and interpretation

The ten declared cases vary channel depth (2/5/10 m), datum offset (−0.20/0/+0.20 m),
surge support (18/36/72 hours), phase (+6 hours), grid (100/200 m) and envelope
(20/24 km), one assumption at a time relative to the baseline. The predeclared
reporting-area wet-area-change checks are 10% for grid refinement and 5% for the
smaller envelope. They are numerical/domain sensitivity checks, not observational
accuracy criteria. Failure of these checks is reported, not hidden by retuning
the limits or relabelled as scientific validation.

Outputs include exact polygon/pixel-intersection administrative statistics.
The full block/district polygons are retained, so their coverage is partial;
their percentages describe **valid land inside the pilot support**, not whole
district/block flood percentages. District percentages use direct raster areas,
never an average of block percentages. The separate reporting-square summary
uses exact fractional-pixel areas and a consistent threshold.

The Climate Central comparison retains its original public screenshot and
attribution. Both panels use the same nominal scenario/year/quantile/RP, but
the screenshot is not a georeferenced raster and framing differs. Terrain,
marine classification, MHHW conventions and connected screening versus dynamic
flow also differ. The comparison supports **qualitative map/extent review only**;
no overlap score, reference area/depth accuracy or observational validation is
claimed. Future validation follows [pilot-validation.md](pilot-validation.md).

## Measured results and retained deliverables

**All ten real-data cases completed. 134 tests passed**, including three real
synthetic solver executions; **161 real-output checks passed**. A further 16
checks verified the retained candidate package's COG metadata, flags, units,
nonnegative depths, dry/NoData behaviour, extent threshold and table ratios.

Within the separate **15 × 15 km reporting square**, at the 0.10 m threshold:

| Case | Inundated land km² | Change from 200 m baseline |
|---|---:|---:|
| Baseline, 200 m grid | 13.48 | — |
| Assumed channels 2 m | 5.30 | −60.68% |
| Assumed channels 10 m | 13.82 | +2.52% |
| Datum offset −0.20 m | 5.02 | −62.76% |
| Datum offset +0.20 m | 18.56 | +37.69% |
| Short surge | 12.30 | −8.75% |
| Long surge | 13.80 | +2.37% |
| Phase shifted +6 hours | 13.36 | −0.89% |
| Finest tested grid, 100 m | **7.27** | **−46.07%** |
| Smaller 20 km envelope | 14.00 | +3.86% |

The envelope check met its predeclared 5% limit. **The grid-refinement check
failed its 10% limit.** The finest tested output is packaged separately, with
`GRID_NOT_CONVERGED` in the raster tags, provenance and every administrative row.
It is selected for review, not because convergence or accuracy was established.
It contains 99.09 km² of valid land inside the reporting square; 7.27 km² is
7.337% of that valid support. There is no justified single validated flood-area
estimate from these experiments.

The same-terrain connected peak-level screening diagnostic at 100 m gives
**20.06 km²** in that square, versus the dynamic 7.27 km². This controls for
changing the model method while retaining our terrain/reference assumptions;
it is not a Climate Central measurement. Visual review shows more widespread
inland risk in the reference screenshot than in the dynamic model. Agreement
with Climate Central **has not been established**, and the available screenshot
cannot supply a quantitative overlap/accuracy score.

Retained review artifacts:

- [Comparison HTML](evidence/paradip_experiment_20261103/comparison.html),
  [finest-tested map](evidence/paradip_experiment_20261103/pilot_extent_depth.png)
  and [sensitivity CSV](evidence/paradip_experiment_20261103/sensitivity_summary.csv).
- [Candidate maximum-depth COG](evidence/paradip_experiment_20261103/candidate_outputs/max_depth_m.tif),
  [extent COG](evidence/paradip_experiment_20261103/candidate_outputs/inundation_extent.tif),
  [validity/QC COG](evidence/paradip_experiment_20261103/candidate_outputs/depth_validity.tif).
- [Block CSV](evidence/paradip_experiment_20261103/candidate_outputs/blocks.csv),
  [district CSV](evidence/paradip_experiment_20261103/candidate_outputs/districts.csv)
  and [candidate provenance](evidence/paradip_experiment_20261103/candidate_outputs/provenance.json).
- [Output checks](evidence/paradip_experiment_20261103/quality_checks.json),
  [candidate checks](evidence/paradip_experiment_20261103/candidate_output_checks.json),
  [administrative area accounting](evidence/paradip_experiment_20261103/administrative_area_accounting.json)
  and [test log](evidence/paradip_experiment_20261103/tests.log).

Administrative CSVs describe valid pixels across the **24 km physical model
support**, not only the 15 km comparison square. Their totals therefore differ
from the reporting-square figures. Exact polygon intersections also exclude
small coastal portions of land-classified raster pixels outside the canonical
administrative polygons; the accounting JSON reports this difference explicitly.
No artificial administrative ID is used to hide it.

Per-case configs, prepared/executed receipts, solver input/logs and table
provenance are retained under the evidence `cases/` directory. Complete model
NetCDFs and native acquired inputs remain in ignored scratch. No new geospatial
dependencies were installed; SciPy/Matplotlib were already in the frozen lock.
The requested graph update was attempted, but its slow filesystem scan was
interrupted and a final bounded retry timed out. The graph refresh is incomplete;
README/MANIFEST and source-code hashes record the new workflow directly.

### Manual review checklist

1. Open the candidate COGs in GIS: verify EPSG:32645, metre depths, zero dry land,
   NoData and validity class 2, and the unresolved/grid-refinement flags.
2. Check the block/district IDs, partial-coverage labels, direct wet/valid area
   percentages and area-accounting residuals; do not read them as full-district
   percentages or confuse model-wide and reporting-square totals.
3. Review the complete forcing curve, source/datum terms and all ten sensitivity
   results; a matched peak alone does not qualify event duration or joint risk.
4. Compare the two displayed maps qualitatively, retaining attribution and
   recognizing different framing, terrain and method. Do not measure the UI image
   as a flood raster.

Functional execution/export work is complete. Before scientific use, the failed
grid-refinement check needs a finer/adaptive/subgrid conveyance study, the
datum convention needs a resolved or validated bridge, and channel-bed and
hydrograph assumptions need stronger constraints/calibration. Observational
validation follows the separate procedure. No claim of national execution or
IRT dashboard publication is made.
