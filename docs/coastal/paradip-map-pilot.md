# Paradip map/extent pilot — CHG-0792

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

The user selected Paradip, India, with a Climate Central map/extent comparison
first. This stage has initialized a **real-data study**, acquired a source terrain
tile and captured the selected public reference. **No real-region SFINCS run or
completed extent comparison is claimed.** Preflight returns `BLOCKED_INPUTS`.

Follow-on [bounded source qualification](paradip-source-qualification.md), executed
2026-11-03, acquired separate regional samples and tested the real AR6 adapter.
It did not change this initial study/configuration or close its scientific audit.

## Frozen scope and current artifacts

| Item | Staged result |
|---|---|
| Centre | 86.65° E, 20.27° N, near Paradip |
| Reporting footprint | 15 × 15 km; exactly 225 km² in EPSG:32645 |
| Provisional model envelope | 25 × 25 km; 625 km², nominal 250 × 250 cells at 100 m |
| Domain status | Requires physical offshore/estuary review; expand if needed. Neither square is an approved model boundary. |
| Scenario | SSP5-8.5, 2050, q50, RP100 coastal forcing class |
| Blocks | Erasama (3388), Kujang (3390), Mahakalapada (3438) |
| Districts | Jagatsinghapur (355), Kendrapara (360); canonical IRT spelling and LGD IDs retained |
| Admin geometries | Full intersecting polygons; not clipped to the reporting ROI, preserving coverage denominators |
| Source terrain | Native Copernicus GLO-30 N20 E086 DSM, 2021 AWS release, approximately 38.1 MiB downloaded |
| Crop | 816 × 865 native cells; no resampling, filling, bathymetry inference or vertical transformation |
| Reference | Rendered Climate Central public map image, settings/browser versions/hash retained; not a georeferenced flood raster |

Working artifacts are under `scratch/coastal/paradip_extent_20261102/`:

- `inputs/reporting_roi.geojson`, `candidate_envelope.geojson`;
- `inputs/blocks.geojson`, `districts.geojson`;
- `inputs/copdem_source_dsm_egm2008_m.tif`;
- `reference/climate_central.png`, `reference/capture.json`;
- `config.json`, `study.json`, `preflight.json`.

Source DSM SHA-256:
`0c4b6911c594af84a822f8f525197dfcc3f3f868212bce31ec06aaf32aefa765`.
The initializer rejects another file/version until the pin is explicitly reviewed.
It checks coverage and units, preserves source pixel semantics, and records source
and crop hashes. The original source file is unchanged.

## Reference and comparability

The [selected live map](https://coastal.climatecentral.org/coastal-risk-finder?contiguous=true&elevation_model=best_available&forecast_year=2050&mapType=crf_year&pathway=ssp5rcp85&percentile=p50&return_level=return_level_100&rl_model=coast_rp&slr_model=ipcc_2021_med&theme=sea_level_rise&x=86.65&y=20.27&z=12)
was captured on 2026-11-02 after verifying scenario labels, settled URL settings,
loaded map images and absence of a loading overlay. A loading-screen capture was
rejected and retained separately in scratch for diagnosis. The accepted image was
visually inspected; UI, legend and attribution are retained. Raster extent/area
must never be inferred by counting its red screen pixels.

Climate Central's [current documentation](https://docs.google.com/document/d/1lD0PFsw4b7uLKrPoH6W3SYdeEdr6tmnx5xqibypfpbY/edit)
describes an ocean-connectivity screening method with water levels referenced
to local MHHW, using CoastalDEM v3.0 outside the U.S. The public Indian view has
no numerical risk cards. SFINCS instead computes time-dependent inundation, so
the eventual comparison is between model products, not observational validation.
Terrain, water references, duration and water-body classifications must be logged
as potential causes of disagreement. See the [original pilot-validation procedure](pilot-validation.md)
for the separate observational work needed before scientific publication.

The [Copernicus product specification](https://dataspace.copernicus.eu/explore-data/data-collections/copernicus-contributing-missions/collections-description/COP-DEM)
identifies this source as a DSM referenced to EGM2008. Buildings and vegetation
can raise its apparent ground level. The [AWS catalog](https://registry.opendata.aws/copernicus-dem/)
documents the public 2021 COG distribution. This crop is a source asset, not a
CoastalDEM substitute asserted to have identical terrain or vertical referencing.

## Run blockers

1. **Model terrain/bathymetry.** Obtain/review bare-earth topography and offshore/
   estuary bathymetry, then merge and align them to the projected model grid.
   Existing ocean zeroes in Copernicus are not underwater bed elevations.
2. **Vertical and temporal audit.** Resolve EGM2008, local MSL and MHHW, with
   documented offsets, evidence and epochs. No zero-offset equivalence was assumed.
3. **Full coastal forcing.** Obtain the local RP100 return level and a complete
   hydrograph with source, shape, duration, initialization and future-storm assumption.
   [COAST-RP](https://doi.org/10.4121/13392314.v1), identified in Deltares'
   [dataset inventory](https://publicwiki.deltares.nl/spaces/GTSM/pages/201033103/Applications),
   is a candidate return-level source. Its landing-page retrieval timed out here;
   no local value, datum transformation or event shape was obtained from it.
4. **Regional AR6 extraction.** Supply exact target and event-reference records;
   a dashboard aggregate or an invented SLR number cannot replace them.
5. **Domain, marine classification and roughness.** Review connected estuaries,
   open-ocean boundary cells, missing terrain, marine/land mask and Manning n.

These requirements appear as missing model inputs plus unresolved scientific
review in `preflight.json`. No `run/model/`, `executed.json` or inundation output
was produced. Filling the five audit entries is an operator assertion requiring
actual evidence; changing a label does not perform a transformation.

## Reproduction and continuation

Run from the repository root in the separate coastal environment described in
[the main guide](README.md). These steps download or write only explicit paths.
Use a **new** study directory; initialization and capture refuse overwrites.

1. Verify the environment and canonical admin source files (read-only).

   ```bash
   python -c "from pyproj import CRS; import hydromt_sfincs; print(CRS('EPSG:4326')); print(hydromt_sfincs.__version__)"
   test -f /mnt/d/projects/irt_data/blocks_4326.geojson
   test -f /mnt/d/projects/irt_data/districts_4326.geojson
   ```

2. Download the bounded public terrain tile, then verify its checksum.

   ```bash
   mkdir -p scratch/coastal/source_cache
   curl -L --fail --max-filesize 50000000 https://copernicus-dem-30m.s3.amazonaws.com/Copernicus_DSM_COG_10_N20_00_E086_00_DEM/Copernicus_DSM_COG_10_N20_00_E086_00_DEM.tif -o scratch/coastal/source_cache/copdem_n20_e086.tif
   python -c "import hashlib,pathlib; p=pathlib.Path('scratch/coastal/source_cache/copdem_n20_e086.tif'); assert hashlib.sha256(p.read_bytes()).hexdigest()=='0c4b6911c594af84a822f8f525197dfcc3f3f868212bce31ec06aaf32aefa765'; print('Source checksum verified')"
   ```

3. Initialize a new study (writes source crop, polygons, config and provenance).

   ```bash
   python -m tools.coastal.paradip_pilot init --directory scratch/coastal/paradip_extent_new --terrain scratch/coastal/source_cache/copdem_n20_e086.tif --data-dir /mnt/d/projects/irt_data
   test -f scratch/coastal/paradip_extent_new/study.json
   ```

4. Capture the public map. Node uses this repo's `package-lock.json` Playwright
   version. For a fresh Node setup, `npm ci` installs locked dependencies and
   `npx playwright install chromium` downloads the browser. The executed capture
   used the existing Playwright 1.58.2 / Chromium 145.0.7632.6 installation.

   ```bash
   node -e "console.log(require('playwright/package.json').version)"
   node tools/coastal/capture_reference.cjs scratch/coastal/paradip_extent_new
   test -f scratch/coastal/paradip_extent_new/reference/capture.json
   ```

   Inspect the image. Capture failure or changed settings must be resolved before
   accepting a reference. The public page is an external dependency and may change.

5. Run readiness checks (writes an audit result; current expected exit code is **2**).

   ```bash
   python -m tools.coastal.paradip_pilot preflight --directory scratch/coastal/paradip_extent_new
   ```

6. Obtain the missing scientific inputs, preserve their source/processing evidence,
   and prepare the exact files referenced by `config.json`. Copy the audit template
   below, complete it truthfully, and replace the unresolved configuration fields.
   Re-run preflight until it returns **0**. This step has not been completed.

   ```bash
   cp examples/coastal/paradip_scientific_audit.json scratch/coastal/paradip_extent_new/scientific-audit.json
   ```

7. Once preflight returns 0, verify the solver as in the main guide, then run
   the independent core stages. These commands are continuation instructions;
   they were **not executed for the real Paradip study**.

   ```bash
   test -x "$IRT_SFINCS_EXECUTABLE"
   python -m tools.coastal.pipeline validate --config scratch/coastal/paradip_extent_new/config.json
   python -m tools.coastal.pipeline prepare --config scratch/coastal/paradip_extent_new/config.json
   python -m tools.coastal.pipeline run --config scratch/coastal/paradip_extent_new/config.json --executable "$IRT_SFINCS_EXECUTABLE"
   python -m tools.coastal.pipeline postprocess --config scratch/coastal/paradip_extent_new/config.json
   ```

## Extent-review protocol after execution

- Freeze the captured settings and time, approved model domain, reporting ROI,
  marine mask, inundation threshold and all source/datum evidence before review.
- Compare spatial patterns using geographic landmarks and a georeferenced IRT
  output view. Keep the reporting ROI distinct from the larger physical model.
- Record clear wet/dry agreement and disagreement at geolocated land checkpoints,
  marking labels/ambiguous imagery as uncertain. These are model-reference checks,
  not observations. Review ports, low floodplain, channels, barriers and upland.
- Report IRT area/depth summaries with coverage; do not equate partial block or
  district coverage with complete administrative assessment. Explain differences
  in terrain, water references, hydrograph duration and dynamic friction effects.
- Do not report pixel IoU, precision/recall or depth RMSE against a screenshot.
  Such scores require a georeferenced, legitimately available reference layer
  with matched masks, threshold and settings. No agreement scores exist yet.

## Verification and evidence

`tests/test_paradip_pilot.py`: **10 passed**. Tests cover footprint areas, preserved
full admin denominators, source checksum/NaN rejection, staged-source tampering,
reference rendering metadata, scenario mismatch, malformed/unresolved audit fields, no implicit model inputs
and refusal to overwrite. Existing empty/single-point/extreme-depth handling is
covered by the original coastal suite; the core model code was not changed here.

Live initialization and map capture succeeded. CLI preflight returned the expected
exit code 2 and reported no real simulation. Metadata and logs:
[evidence/paradip_pilot/](evidence/paradip_pilot/). Full data/images remain in
scratch rather than being published as a validated hazard product. Python lint,
Node syntax, module help and whitespace checks passed. No dashboard runtime
code, dependencies, HANDOFF or BACKLOG were changed.
