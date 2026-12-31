# Paradip forcing, terrain and assumed-bed follow-up — CHG-0804–0806

> **Status (6 November 2026, CHG-0814): benchmark evidence.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This document's SFINCS outputs are retained as that method's calibration benchmark; no further experiments of this kind are planned.

The subsequent [CHG-0807 domain diagnostic](paradip-domain-diagnostics.md)
tests larger physical envelopes. The earlier results below retain their
24 km domain scope; the new diagnostic records material DeltaDTM sensitivity
and a rejected 32 km output rather than replacing the original evidence.

**Executed:** 5 November 2026. **Starting snapshot:** `add_flood_depth@ec738af`.
Eight new real SFINCS simulations completed: five water-level cases, one terrain
case and two isolated assumed-bed cases. The retained real-data campaign now
contains **22 simulations** (14 earlier plus eight new). No scientific signoff,
observational accuracy claim, national execution or dashboard publication occurs.

The common parent is CHG-0803 `rp100_no_slr`: 200 m grid, 24 × 24 km physical
envelope, 15 × 15 km reporting square, depth ≥0.10 m, unchanged roughness/water
classification and assumed 5 m unsupported-channel beds. Its total coastal peak
is 1.534 m above assumed 1995–2014 reference MSL, or 2.192052 m in the assumed
model datum. All new cases have **no added SLR**. Parent SSP/year/quantile fields
identify projection conditioning, not present-day or 2050 predictions.

## 1. Forcing qualification and ladder — CHG-0804

The [earlier source comparison](paradip-reference-cases.md#forcing-evidence-and-scope)
was checked against the primary sources again. The public evidence still does
not support one reconciled local RP100 level:

| Source | Quantity / reference | Disposition |
| --- | --- | --- |
| [COAST-RP](https://doi.org/10.1038/s43247-021-00204-9), pinned HGRAPHER table | 1.534 m total storm tide above SLR-free MSL at selected station; synthetic tropical cyclones included | Existing design magnitude retained; weak ERA5 reconstruction does not prove COAST-RP omitted tropical cyclones |
| [Unnikrishnan et al. 2004](https://doi.org/10.1029/2003JC002217), Table 1 and §3.3 | 4.88–4.89 m RP100 after including historical extremes; hourly analysis 1974–1988; visual historical values may contain wave effects | Gauge-zero/MSL/epoch compatibility with our boundary remains unestablished; no numerical datum conversion invented |
| [INCOIS 2025 report](https://incois.gov.in/documents/Reports/TechnicalReports/TR_ESSO-INCOIS-OMDA-TR-04%282025%29_20250725114934.pdf), Table 1 / Appendix A | Paradip combined baseline ESL 2.62 m; includes a rough `0.2 × Hs` wave term; component-distribution construction; 2020 MSL relative to 1995–2014, tide/climate baseline 1980–2014 | Different components, reference and construction; not substituted as COAST-RP or added on top of its tide |

The ladder is therefore an explicitly numerical stress experiment, **not a set
of replacement RP100 estimates or a confidence interval**. Levels 2.0, 2.5,
3.0 and 4.0 m were specified before execution. A separate 2.25 m simulation was
withheld from interpolation. Four metres is a computational test ceiling, not
a demonstrated upper hazard bound. The unscaled tide, 36-hour cosine-surge
support, reference offset and geometry stay fixed; only surge amplitude changes
to match each total peak. Waves/rainfall/river discharge are absent.
These cases use `event.kind: water_level_sensitivity` and null return periods.

| Total peak above assumed reference MSL, m | Effective model peak, m | ROI inundation, km² | Wet land cells on physical domain edge |
| ---: | ---: | ---: | ---: |
| 1.534, parent RP100 | 2.192052 | 5.34 | 1 |
| 2.00 | 2.658052 | 19.88 | 14 |
| 2.25, withheld | 2.908052 | 24.71 | 44 |
| 2.50 | 3.158052 | 30.61 | 70 |
| 3.00 | 3.658052 | 48.69 | 106 |
| 4.00 | 4.658052 | 70.53 | 171 |

![Executed water-level sensitivity](evidence/forcing_ladder_20261105/sensitivity.png)

These totals exclude marine water and censored/invalid depths, whose support
varies between cases. Full pairwise partitions separately report shared-land
flooding and lost/gained valid support. The original 20/24 km envelope comparison
does not establish adequacy for these stronger levels. Flooded physical-domain
edge cells are a warning to test a larger domain and appropriate land/river
boundary treatment before interpreting these as hazard estimates.

### Withheld interpolation failed its flooded-area screen

At 2.25 m, on **94.77 km² of land valid in all three bracketing/withheld runs**:

- Directly simulated flooded area is **24.25 km²**.
- Linear interpolation of pixel depths from 2.0/2.5 m produces **27.31 km²**:
  **12.62% area error**, exceeding the predeclared 10% numerical screen.
- Area-weighted p90 absolute depth error on the common wet union is **0.07492 m**,
  within the separately declared 0.15 m depth screen. The combined verdict fails.
- Interpolating the scalar flooded-area totals on the *same common support*
  gives 24.775 km², **2.16% error**. This does not validate an interpolated map.

Do not replace solver rasters with this interpolation. The figure plots total
areas, not interpolated pixel maps; its visually close withheld point must not
be interpreted as a raster pass. One held-out level would not establish
national interpolation validity even if both screens passed.

[Assessment and hashes](evidence/forcing_ladder_20261105/comparison.json) ·
[area table](evidence/forcing_ladder_20261105/area_summary.csv) ·
[build controls](evidence/forcing_ladder_20261105/experiment.json).

## 2. Official DeltaDTM retrieval and matched terrain — CHG-0805

The official 4TU file route now works. The published tile index identifies
`DeltaDTM_v1_1_N20E086.tif` as covering 86–87°E, 20–21°N. Its native tags identify
software/product v1.1.1 inside the dataset advertised as v1.1, DOI
[10.4121/21997565.v4](https://doi.org/10.4121/21997565.v4), **CC BY 4.0**.
The published index MD5 `286333e44b93ba549c8811cef7fd3056` matches the retrieved
index. Strict HTTP ranges fetched **37,068,874 bytes** from the 17.28 GB Asia ZIP
and **1,081,712 bytes** from the mask ZIP. ZIP CRCs, source hashes, ETags,
coordinates and native tags are retained. Continental archives were not downloaded.

The author Earth Engine route was also checked: unauthenticated asset metadata
returns HTTP 401, and this environment has no Earth Engine credentials. The
official archive route avoids that dependency. The [original paper](https://doi.org/10.1038/s41597-024-03091-9)
describes v1 with a 10 m cutoff; the current
[provider README](https://data.4tu.nl/file/1da2e70f-6c4d-4b03-86bd-b53e789cc629/71c77b5f-b340-4fdb-a1b1-1d255b8ddb0f)
documents v1.1's **30 m cutoff**. Those versions are not interchanged.

The README declares EGM2008 heights and compound EPSG:9518; the actual tile embeds
**EPSG:4326 only**. Its source identity and provider-documented EGM2008 reference
are recorded explicitly. No embedded vertical CRS is fabricated, and the existing
unresolved local-reference flag remains. Native water/clipped pixels are excluded
before averaging. Horizontal reprojection uses EPSG:4326; values receive no
implicit vertical transformation. Alternative terrain coverage must exceed 95%
of fixed model land, with every gap explicitly counted and baseline-retained.

DeltaDTM supplies **6,424 of 6,425 active model land cells (99.984%)**. One
200 m cell retains GEDTM30, making this explicitly a nearly complete hybrid
terrain sensitivity. Existing marine beds, water mask, roughness, boundaries,
forcing, active cells and numerical settings remain fixed. Source terrain is
averaged onto the parent grid; water mask differences do not redefine channels.

On covered land in the **whole physical envelope**, DeltaDTM minus GEDTM30 has
mean signed difference **−0.7650 m**, mean absolute difference **0.7805 m**, and
unweighted 5th/50th/95th percentiles **−2.534/−0.412/+0.026 m**. These are product
differences, not independent error statistics or confidence bounds.

| Terrain | ROI valid land, km² | ROI inundation, km² | Wet land domain-edge cells |
| --- | ---: | ---: | ---: |
| GEDTM30 parent | 95.67 | 5.34 | 1 |
| DeltaDTM on covered land; one baseline-retained cell | 94.87 | 27.76 | 5 |

On 93.89 km² common valid land, flooding changes from **5.34 to 26.90 km²**:
21.92 km² becomes wet and 0.36 km² becomes dry. Another **0.86 km²** is wet
gained valid support. The total-area difference is 22.42 km²; its shared-land
net component is 21.56 km². Larger flooding does not establish accuracy; both
products lack independent local validation. Existing datum/bathymetry/convergence
and water-budget gates remain open.

![Matched terrain sensitivity](evidence/terrain_20261105/sensitivity.png)

[Assessment](evidence/terrain_20261105/comparison.json) ·
[native retrieval receipt](evidence/terrain_20261105/retrieval.json) ·
[area table](evidence/terrain_20261105/area_summary.csv).

## 3. Isolated assumed-channel-bed depth — CHG-0806

The original 1,458 marine cells without supported negative GEBCO bathymetry
receive assumed 2/5/10 m beds relative to the **same nominal reference surface**.
Only their bed elevations change. Land elevations, supported bathymetry, marine
classification, roughness, forcing, boundary points and active support stay fixed.
These controls isolate assumed-bed depth. They do **not** isolate creek width,
establish measured bathymetry or test subgrid storage/conveyance.

| Assumed unsupported-water depth | ROI valid land, km² | ROI inundation, km² |
| --- | ---: | ---: |
| 2 m | 96.47 | 1.96 |
| 5 m, parent | 95.67 | 5.34 |
| 10 m | 95.75 | 5.66 |

For 5→2 m beds, 3.12 km² of common valid land becomes dry; another 0.26 km² is
wet lost valid support, accounting for the −3.38 km² total difference. For
5→10 m beds, common-land wet gains/losses are 0.36/0.04 km², a net +0.32 km².
All accounting residuals are zero. This confirms that the arbitrary assumed-bed
treatment materially affects this setup. It does not select an accurate bed depth.

![Isolated bed sensitivity](evidence/channel_beds_20261105/sensitivity.png)

[Assessment](evidence/channel_beds_20261105/comparison.json) ·
[area table](evidence/channel_beds_20261105/area_summary.csv).

## Validation, limitations and next decision

The selected coastal suite passes **226 tests**, including three synthetic
real-solver executions and 22 new controlled-case/acquisition tests. Real
experiment checks pass: **32 build controls and 99 output checks**. Output
verification covers hashes, identical grids, depth units/COG layout, reference
labels/null frequencies, nonnegative land depths, marine/NoData/censored support,
threshold extent and direct block/district statistics. The failed interpolation
screen is preserved separately; a completed solver is not a scientific pass.

Tests include empty, all-NaN, single-point and extreme inputs, missing support,
exact unselected-input preservation, mutation rejection, water/clipped terrain
exclusion, provider-vs-embedded reference handling, ZIP member CRCs, transfer
budgets, truncated responses, archive changes and rejection of servers ignoring
Range before response-body download. Both new CLIs' `--help` and the read-only
parent/source check were exercised. Ruff and `git diff --check` pass.
The full application suite was not run. Existing upstream NumPy/affine warnings,
optional `getfattr` messages and Matplotlib's writable-cache fallback remain in
logs. A pyproj diagnostic confirmed EPSG:4326, existing proj.db and unset global
PROJ_LIB/PROJ_DATA; no dependencies or global geo settings changed.

A required `timeout 30s graphify update .` attempt timed out; the graph is not
confirmed refreshed. README/MANIFEST are updated. HANDOFF/BACKLOG are unchanged.
[Test/validation evidence](evidence/priority_followup_20261105/validation.json)
retains exact commands, results, code/output hashes and gate dispositions.

The next numerical work should test **domain/boundary adequacy for the stronger
levels and lower terrain**, then isolate channel width/barriers using a common
source-scale surface before adopting subgrid conveyance. The source-forcing
reference discrepancy remains unresolved; qualified local water levels and datum
metadata are still needed to choose a defensible design magnitude. No provider
outreach has been sent. No interpolated hazard raster or preferred terrain has
been promoted on the basis of these tests.

## Reproduce in chronological order

Use the pinned coastal conda-forge environment and verified solver from the
[operator guide](README.md). First complete the [real-data parent](paradip-experiment.md)
and [no-added-SLR reference](paradip-reference-cases.md). Commands run from the
repository root. `check` reads source/parent identities; `build` writes only new
case directories; `run` writes solver/output artifacts; `report` writes assessment
JSON/CSV/PNG; `retain` copies selected evidence into a **new** destination.

1. Verify the environment and parent (read-only):

   ```bash
   python -c "from pyproj import CRS; import hydromt_sfincs; print(CRS('EPSG:32645')); print(hydromt_sfincs.__version__)"
   python -m tools.coastal.controlled_cases check --spec examples/coastal/paradip_forcing_ladder.yml
   ```

2. Build/run/assess the fixed forcing ladder (no downloads):

   ```bash
   python -m tools.coastal.controlled_cases build --spec examples/coastal/paradip_forcing_ladder.yml
   python -m tools.coastal.controlled_cases run --spec examples/coastal/paradip_forcing_ladder.yml
   python -m tools.coastal.controlled_cases report --spec examples/coastal/paradip_forcing_ladder.yml
   ```

3. Download the native terrain/mask pair using bounded ranges (writes a new
   directory and receipt), then verify the pinned source hashes:

   ```bash
   python -m tools.coastal.deltadtm --directory scratch/coastal/deltadtm_20261105_v4 --tile N20E086
   python -c "from pathlib import Path; import json; from tools.coastal.pipeline import digest; d=json.loads(Path('scratch/coastal/deltadtm_20261105_v4/retrieval.json').read_text()); assert d['records']['terrain']['sha256']=='fc3a24f96970440f28caf5b6a701e425feef996b79aacb4b4cfd16dd359a1b73'; assert d['records']['mask']['sha256']=='811805cff7011f8706e7ee5021730ebd7d9666a2ac0cc9fc1a565e2d937caf0b'; assert all(digest(Path(r['path']))==r['sha256'] for r in d['records'].values()); print('Native DeltaDTM pair verified')"
   ```

4. Build/run/assess the terrain case, then isolated beds (no downloads):

   ```bash
   python -m tools.coastal.controlled_cases build --spec examples/coastal/paradip_terrain.yml
   python -m tools.coastal.controlled_cases run --spec examples/coastal/paradip_terrain.yml
   python -m tools.coastal.controlled_cases report --spec examples/coastal/paradip_terrain.yml
   python -m tools.coastal.controlled_cases build --spec examples/coastal/paradip_channel_beds.yml
   python -m tools.coastal.controlled_cases run --spec examples/coastal/paradip_channel_beds.yml
   python -m tools.coastal.controlled_cases report --spec examples/coastal/paradip_channel_beds.yml
   ```

5. Run tests with solver environment variables set as in the operator guide:

   ```bash
   python -m pytest -q tests/test_coastal_pipeline.py tests/test_coastal_real_pilot.py tests/test_paradip_pilot.py tests/test_coastal_grid_diagnostics.py tests/test_coastal_validation_metrics.py tests/test_coastal_reference_cases.py tests/test_coastal_controlled_cases.py tests/test_coastal_deltadtm.py
   ```

6. Retain compact outputs (writes new evidence directories):

   ```bash
   python -m tools.coastal.controlled_cases retain --spec examples/coastal/paradip_forcing_ladder.yml --destination docs/coastal/evidence/forcing_ladder_20261105
   python -m tools.coastal.controlled_cases retain --spec examples/coastal/paradip_terrain.yml --destination docs/coastal/evidence/terrain_20261105
   python -m tools.coastal.controlled_cases retain --spec examples/coastal/paradip_channel_beds.yml --destination docs/coastal/evidence/channel_beds_20261105
   ```

For an existing completed work directory, skip `build` and resume `run`/`report`.
For a fresh replay, first change the corresponding `work_dir` to a new path.
For terrain already downloaded, skip downloading and run the hash verification.
For a fresh acquisition directory, update the terrain YAML paths after verifying
the same hashes. Existing native archives/models are not overwritten.

Manual review: compare control identities and unchanged inputs; verify null
frequency for the ladder; check native mask/vertical metadata and the one-cell
fallback; inspect common-land/support partitions and wet domain edges; confirm
the held-out raster interpolation remains failed. Keep all original failed and
incomplete scientific gates. The failed local acquisition/build staging attempts
are retained in ignored scratch; the source tile exceeded the initial 32 MiB
transfer budget, the native CRS differed from the README declaration, and an
initial raster-profile duplication stopped the first bed build before execution.
Successful specifications/receipts identify the final directories.
