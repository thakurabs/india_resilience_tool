# HydroMT–SFINCS coastal pilot (CHG-0785)

> **Direction changed on 6 November 2026 (CHG-0811).** The national coastal map
> will use the static method in [national-bathtub-method.md](national-bathtub-method.md).
> SFINCS, documented below, is now its calibration benchmark rather than the
> production engine.

This offline pipeline prepares a regular-grid HydroMT-SFINCS model, runs the
real SFINCS solver and exports land inundation COGs and administrative CSVs.
It does not publish a dashboard metric. Functional acceptance uses artificial
inputs near Paradip, Odisha; **no real Paradip flood estimate is supplied**.

The subsequent [Paradip map/extent study](paradip-map-pilot.md) stages real terrain,
admin boundaries and a verified Climate Central reference. It records unresolved
scientific inputs explicitly; its real SFINCS simulation has not yet run (CHG-0792).

The [bounded source qualification](paradip-source-qualification.md) records actual
regional WorldCover, GEBCO, reference-surface and AR6 checks (CHG-0794). COAST-HG
and DeltaDTM file access, reference reconciliation and model preparation remain
outstanding; the initial study configuration has not been populated from these sources.

The [terrain/reference continuation](paradip-input-reconciliation.md) retrieves
GEDTM30 terrain (CHG-0795). The [hydrograph alternatives assessment](paradip-hydrograph-alternatives.md)
tests independent access routes and downloads GTSM RP100 candidates (CHG-0796).
4TU is optional; full time-resolved forcing and reference adoption remain outstanding.
The [CDS retrieval preparation](paradip-cds-retrieval.md) provides validated
historical-event requests and account/client instructions (CHG-0797).
The [CDS retrieval results](paradip-cds-retrieval-results.md) contain actual
source hydrographs and baseline-field diagnostics (CHG-0798); these are not
yet approved RP100, terrain-referenced model boundaries.
The [real-data sensitivity pilot](paradip-experiment.md) subsequently constructs
and runs ten cases (CHG-0799). The finest tested output is packaged with explicit
unresolved-reference and failed-grid-refinement labels; it is not a validated hazard layer.
The subsequent [controlled grid assessment](paradip-grid-diagnostics.md)
holds coarse input surfaces fixed during refinement and accounts separately
for support changes and flood changes on shared land (CHG-0800).
The [scientific validation execution record](paradip-scientific-validation.md)
records qualified observation-access leads, unresolved gates and tested
observation-scoring helpers (CHG-0801). No historical validation pass is claimed.
The [matched reference experiment](paradip-reference-cases.md) adds no-added-SLR
RP100, tide-only and RP1 cases on frozen baseline geometry (CHG-0803).
Outputs explicitly identify `sea_level_mode` and `forcing_kind`; the tide-only
case has no return period. Existing design configurations retain projected SLR
by default. No-added-SLR requires `experiment_purpose: reference_sensitivity`
and `event_slr_reference_year: '1995-2014'`. The retained SSP/year/quantile fields
identify the parent projection selection; they do not make a reference case a
2050 or present-day prediction. `event.return_level_m` remains the raw waveform
peak in the model datum, including for the tide-only reference; its null return
period explicitly prevents interpreting that peak as a frequency estimate.
The subsequent [priority follow-up](paradip-priority-followup.md) executes
single-ingredient forcing, terrain and assumed-bed experiments (CHG-0804–0806).
`event.kind: water_level_sensitivity` requires null scenario/event return periods,
`sea_level_mode: no_added_slr` and `experiment_purpose: reference_sensitivity`.
The raw waveform peak is still recorded by the legacy `event.return_level_m`
field; that field name does not make a numerical sensitivity level a frequency
estimate. Original storm-tide/tide-only contracts and defaults remain unchanged.
The [domain diagnostic](paradip-domain-diagnostics.md) extends physical support
to 32/40 km with genuine native data while preserving all inner 24 km inputs
and the original reporting square (CHG-0807). It tests sensitivity to relocating
the prescribed ocean boundary; no rain/river flux or new boundary methodology
is introduced, and wet land-edge cells remain a separate physical concern.

## Reproduce the functional test (Linux AMD64 / Windows WSL2)

Run commands from the repository root, in this order. Keep this environment
separate from `irt`; all geo packages must come from conda-forge. Do not set
`PROJ_LIB` or `PROJ_DATA`. The exact Linux package lock is provided alongside
the portable top-level specification in `examples/coastal/`.

1. Install the isolated, pinned software environment (downloads packages).

   ```bash
   conda create -n irt-coastal --file examples/coastal/conda-linux-64.lock
   conda activate irt-coastal
   python -c "from pyproj import CRS; import hydromt_sfincs; print(CRS('EPSG:4326')); print(hydromt_sfincs.__version__)"
   ```

   `conda env create -f examples/coastal/environment.yml` is the human-readable
   alternative; the explicit Linux lock also pins native libraries and builds.
   Other platforms require a new tested lock; do not claim equivalent validation.

2. Obtain the pinned official solver (downloads approximately 212 MB, checks
   layer and executable hashes, writes only a **new** directory). No Docker,
   root privileges or changes to the IRT environment are needed.

   ```bash
   python -m tools.coastal.fetch_solver --directory scratch/coastal/solver
   export IRT_SFINCS_EXECUTABLE="$PWD/scratch/coastal/solver/usr/local/bin/sfincs"
   export IRT_SFINCS_LOADER="$PWD/scratch/coastal/solver/usr/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2"
   export IRT_SFINCS_LIBRARY_PATH="$PWD/scratch/coastal/solver/usr/lib/x86_64-linux-gnu:$PWD/scratch/coastal/solver/usr/local/lib:$PWD/scratch/coastal/solver/lib/x86_64-linux-gnu"
   test -x "$IRT_SFINCS_EXECUTABLE"
   sha256sum "$IRT_SFINCS_EXECUTABLE"
   ```

   Expected executable SHA-256:
   `7919d50399900fba8358cdf52f3ddd163309eb796953beb72437ae125a5ef850`.
   Source is the official `deltares/sfincs-cpu:sfincs-v2.3.0-mt-Faber-Release`;
   the bootstrap refuses a changed image config/layer list. Library paths are
   applied to the solver child process only. The matching extracted glibc loader
   is essential: mixing a host loader with container libc can crash before startup.
   An independently installed binary
   can be used if its exact SHA-256 is pinned in the configuration. The test
   records that binary's hash; it is the operator's responsibility to select
   the intended model version.

3. Run contract tests **and actual solver execution**, including raster and
   administrative checks. Without `IRT_SFINCS_EXECUTABLE` the integration test
   skips, which is **not** sufficient for release acceptance.

   ```bash
   python -m pytest -q tests/test_coastal_pipeline.py
   ```

4. Create a persistent small example (writes artificial inputs), verify it
   (read-only), prepare (writes model), execute (writes solver output), then
   post-process (writes COGs, CSVs and provenance).

   ```bash
   python -m tools.coastal.synthetic --directory scratch/coastal/smoke --executable "$IRT_SFINCS_EXECUTABLE"
   test -f scratch/coastal/smoke/config.json
   python -m tools.coastal.pipeline validate --config scratch/coastal/smoke/config.json
   python -m tools.coastal.pipeline prepare --config scratch/coastal/smoke/config.json
   test -f scratch/coastal/smoke/run/model/sfincs.inp
   python -m tools.coastal.pipeline run --config scratch/coastal/smoke/config.json --executable "$IRT_SFINCS_EXECUTABLE"
   test -f scratch/coastal/smoke/run/executed.json
   python -m tools.coastal.pipeline postprocess --config scratch/coastal/smoke/config.json
   ```

Each stage is a fresh-process command. Preparation, execution and export refuse
existing artifacts; choose a new `work_dir` for each scenario or retry. Failed
stages keep their partial files and logs for diagnosis. They never count as a
successful execution. Configuration/source hashes and prepared-file hashes
must match before a downstream stage can run; a completion marker and verified
NetCDF hash are required before export. Solver timeout defaults are explicit
in each configuration. Preparation and post-processing should have one writer
per work directory; concurrent execution of the same work directory is unsupported.

`map_interval_seconds` must divide the event duration exactly. For example,
300, 900 and 3600 seconds are supported for a 3600-second event; 700 seconds is
rejected during validation, before a model directory is created. This ensures
the final depth map is available for the full-event output checks (CHG-0788).

## Physical domain and source contract

`examples/coastal/paradip.yml` targets **SSP5-8.5, 2050, median, RP100**, but
intentionally fails until production sources and datum evidence are supplied.
Administrative boundaries are used only for reporting. The engineer-provided
physical polygon should include offshore bathymetry, Paradip's connected
coast/estuaries, floodplain and a buffer sufficient to avoid edge effects.
Within that polygon, cells with finite terrain below the configurable elevation
ceiling are retained only if four-neighbour connected to open marine seeds.
This is a model-domain heuristic, not a simulation of flood connectivity; the
solver still computes inundation dynamically. Diagonal-only connections and
missing terrain do not connect components. Levees, culverts, narrow channels
and barriers require adequate terrain resolution; they are not inferred.

Prepare these input files explicitly; the pipeline performs no silent alignment,
filling, regridding or vertical transformation:

| Input | Required content |
|---|---|
| Terrain/bathymetry | Single-band north-up GeoTIFF; projected EPSG CRS with metre axes; elevations in metres; documented vertical datum. Finite source gaps are represented using declared raster NoData. Offshore terrain is required too. |
| Roughness | Same CRS, affine transform and dimensions; Manning n in `s m-1/3`, finite `0 < n <= 1` at every candidate cell. No fallback over missing roughness. |
| Existing marine mask | Same grid; `1` marine/estuary existing water, `0` land. Every valid domain-terrain cell must be classified. NoData may remain outside the model. Not inferred from negative elevation. |
| Domain | Valid non-empty polygon GeoJSON with CRS and physical-domain rationale. |
| Boundary | Valid point GeoJSON, unique string `boundary_id`; each point occupies a candidate marine cell on the open perimeter. Supply all required ocean-edge cells, not land boundaries. |
| Hydrograph | CSV `time,<boundary_id>,...`; explicit UTC timestamps at every boundary; >=3 ordered unique samples; exactly covers event start/stop; finite metres; maximum gap enforced. Peak must equal the documented return level. |
| Blocks | Valid non-overlapping polygons with unique string `admin_id`, parent `district_id`. |
| Districts | Valid non-overlapping polygons with unique string `admin_id`; every block must lie in its declared parent. Vector CRS is explicitly transformed to the model CRS. |
| AR6 RSL | Normalized CSV described below, with source citation and extraction audit. |

Initial conditions support `uniform` (legacy default) or `coast_connected`.
The latter starts only submerged cells reachable from the sea wet; low basins
behind higher barriers remain dry. Both match the common starting boundary
level and apply the same SLR increment. Arbitrary user-supplied spatial initial
surfaces and spatially varying SLR are not supported. Boundary signals may
differ after their common start. See the [real-data experiment](paradip-experiment.md).

Required citations, datum declarations/evidence, event descriptions and domain
rationale must be non-empty strings. YAML `null`, numbers, booleans and containers
are rejected; matching null declarations do not establish a shared vertical
reference. Datum placeholders such as `unknown`, `null` and `None` are unresolved
and fail validation (CHG-0786).

Terrain and roughness band units and dataset/band `unit`, `units` and `UNITTYPE`
tags are checked when present. Every declaration must agree with the configured
unit; a metre declaration cannot override a terrain raster tagged in feet. No
conversion is applied. Supported metre aliases are `m`, `meter(s)` and `metre(s)`;
Manning n supports `s m-1/3`, `s.m-1/3`, `s m^-1/3`, `s m^(-1/3)` and `s/m^(1/3)`
(case and whitespace are ignored). Untagged rasters still require the explicit
configuration unit declaration and its source audit (CHG-0787).

Terrain, forcing, initialization and model must explicitly declare the same
resolved vertical datum and provide evidence of common referencing. A matching
label is an operator assertion, not an inferred datum transformation. Unknown
or differing datums fail. If conversions are required, obtain the geoid/tidal
benchmark transformations, apply them externally, and preserve the processing
audit in the source citation. Do not simply relabel them. Survey uncertainty,
DEM bias/vegetation, estuary bathymetry and the validity of the marine mask
remain scientific responsibilities.

CHG-0799 adds a separately labelled `reference_sensitivity` experiment mode.
It requires `references.status: unresolved_sensitivity`, descriptions, rationale
and an explicit offset; mandatory unresolved-reference flags propagate into
outputs. It permits testing documented assumptions without declaring the datum
resolved or clearing the original Paradip scientific-readiness audit.

## AR6 baseline and event construction

NASA's [AR6 projection tool](https://sealevel.nasa.gov/ipcc-ar6-sea-level-projection-tool)
describes regional sea level relative to **1995–2014**. Use **total regional
relative sea-level change**, with its vertical-land-motion contribution, from
the [AR6 dataset](https://doi.org/10.5281/zenodo.6382554), retaining confidence
class, regional point, quantile and source version. Do not substitute the
dashboard's spatial `mean`/`median` summaries for projection quantiles.

The local-file adapter supports the published `sea_level_change` NetCDF variable
in mm, dimensions `quantiles, years, locations`, coordinates `lon, lat`.
It extracts an exact location ID; global means, missing values, unknown units
and unexpected layouts fail. The adapter's scenario and baseline arguments are
explicit assertions about the downloaded file; verify its filename and metadata
before use. Other archive layouts require an explicit adapter, not silent guesses.

After downloading the regional file and inspecting its location IDs, normalize it
(writes CSV plus original-file hash/provenance; replace paths/ID with the selected
regional record):

```bash
python -c "import xarray as xr; d=xr.open_dataset('examples/coastal/inputs/total_ssp585_medium_confidence_values.nc'); print(d); print(d.locations.values); print(d.sea_level_change.attrs)"
python -m tools.coastal.ar6 --source examples/coastal/inputs/total_ssp585_medium_confidence_values.nc --output examples/coastal/inputs/paradip_ar6_total_rsl_ssp585.csv --scenario ssp585 --location-id 1234 --baseline 1995-2014 --citation "IPCC AR6 total regional RSL medium confidence; doi:10.5281/zenodo.6382554; replace 1234 with the inspected regional ID"
```

The normalized schema is:
`scenario,year,quantile,relative_sea_level_mm,location_id,longitude,latitude`.
`quantile` uses fractions (`0.5` is the projection median). Supported scenarios
are `ssp245` and `ssp585`; representative years 2030/2050/2070 correspond to
IRT's 2020–2040/2040–2060/2060–2080 periods, **not period means**. Exact target
and event-reference-year records are required. No implicit temporal interpolation
or extrapolation occurs. The selected point must be within the configured maximum
distance of a boundary point; suitability across the domain needs review.

The applied increment is:

`SLR_increment_m = (AR6_RSL(target_year, scenario, quantile) - AR6_RSL(event_reference_year, scenario, quantile)) / 1000`.

If the event is genuinely referenced to the AR6 1995–2014 baseline, set
`event_slr_reference_year: '1995-2014'` and the second term is zero. Do not use
the simulated event date as a proxy for the reference epoch of an extreme-value
study. A study using a different multi-year mean needs an externally justified
rebaselining, documented in provenance. The template's 2020 is provisional.

Supply a full total coastal water-level hydrograph: specify return-level study,
extreme-value method and baseline, tide/surge convention, shape, rise/recession,
duration, spinup and recession tail. A scalar return level fails input validation.
The only supported future-storm assumption is **stationary design event; additive
relative SLR only**. It does not project changes in cyclone intensity, frequency,
track, waves or tide/surge dependence. Label RP100 as the source present-design
forcing class; additive SLR does not establish a future 100-year flood probability.
The synthetic pulse is a 1-hour sin-squared wave with a fabricated 1.5 m peak;
its RP100 label tests metadata plumbing only.

## Outputs and interpretation

Under `<work_dir>/outputs/`:

| Artifact | Meaning |
|---|---|
| `max_depth_m.tif` | Float32 COG, maximum water surface over **all solver maximum-output intervals** minus ground elevation, clipped to >=0. Metres above ground. All-step wet duration confirms dry zeros. Marine/inactive/missing terrain is -9999 NoData. Explicitly permitted shallow solver-censored maxima remain flagged NoData; other missing maxima fail. |
| `inundation_extent.tif` | UInt8 COG: depth **>=** configurable threshold is 1; other valid land 0; invalid/marine 255. Default threshold 0.10 m. |
| `depth_validity.tif` | UInt8 QC COG: 0 outside valid reporting land, 1 valid maximum, 2 shallow wet maximum censored by SFINCS. Class 2 is excluded from primary depth and extent statistics rather than silently called dry. |
| `blocks.csv`, `districts.csv` | IDs, scenario, representative year, return period, SLR quantile, threshold, potential/valid land area m², inundated area m², inundated land %, wet-area-weighted mean/median/p90/max depth m, coverage and flags. Empty depth statistics/undefined percentages are blank, not zero. |
| `provenance.json` | Source/config/output SHA-256 hashes, stage links and processing semantics; scientifically_validated=false. |

SFINCS 2.3 suppresses maxima below its flow-depth limiter. CHG-0799 records
zero-threshold wet duration at every solver step to distinguish dry land from
shallow wet cells. `allow_shallow_censored_nodata: true` explicitly permits the
latter as NoData with a flag; the default rejects it. Optional
`solver_depth_tolerance_m` defaults to zero and cannot exceed 0.001 m; native
negative-sample counts/minima are retained and exact exported depths remain
nonnegative. Neither option relaxes missing status/grid/reference checks.

`prepared.json`, `prepare.log`, `executed.json` and `solver.log` are in the work
directory. They preserve input paths/citations/hashes, package/model versions,
configuration hash, SLR increment, solver command/return code, times and output
hashes. The source configuration itself must be retained; an edited config or
input invalidates downstream stages. `model/` contains the actual HydroMT-written
SFINCS configuration, bathymetry, roughness, mask, boundary and time-series files.
The [HydroMT forcing API](https://deltares.github.io/hydromt_sfincs/stable/_generated/hydromt_sfincs.SfincsModel.setup_waterlevel_forcing.html)
defines boundary levels in metres relative to the model reference.

For every admin polygon, intersect each raster cell with its geometry. Sum the
intersection area of valid land for the denominator; sum thresholded land area
for inundation. Wet depth means and quantiles use these same area weights;
quantiles are the inverse weighted empirical CDF, without interpolation. Districts
are computed independently from pixels, preserving distributions and valid area;
they are never averages of block percentages or block depth percentiles.

Coverage = valid modelled land / (full admin polygon area minus known existing
marine area). Unknown areas and areas outside the raster remain uncovered land
support, so coverage is conservative. Inundated land % uses **valid land** only;
always read it with coverage. Flags include `PARTIAL_COVERAGE`, `NO_VALID_LAND`,
`NO_INUNDATED_LAND`, and the persistent scientific-validation flag. Low coverage
does not silently suppress the partial-domain measurement. Grid m² are projected
areas, not geodesic area; UTM45N distortion should be assessed for the real domain.
Exact intersections favour pilot accuracy over speed; this is not national-scale
aggregation. Existing marine includes ocean/connected estuary cells supplied by
the operator; inland permanent water needs an explicit future reporting policy.

## Acceptance and remaining work

See [functional evidence](functional-test.md) for executed commands, versions,
logs and results, and [pilot validation](pilot-validation.md) for the required
historical hindcast, observations, metrics and acceptance criteria.

Unavailable production inputs: reviewed Paradip domain/open boundary, bare-earth
terrain merged with bathymetry, resolved survey/tidal vertical references,
roughness map, authoritative admin polygons, reliable existing-water mask,
local RP100 total-level estimate and full hydrograph, regional AR6 extraction and
its event-baseline transformation. No production preparation, simulation,
observational validation or dashboard publication has been performed. The
template is deliberately blocked rather than supplying invented hazard values.

Rainfall and discharge can later be added as explicit forcing adapters through
HydroMT's supported APIs with their own validation, units and baselines; neither
is currently passed to the model. Compound flooding, waves, national execution,
calibration and automatic publication are outside this implementation.
