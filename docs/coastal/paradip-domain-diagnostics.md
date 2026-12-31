# Paradip domain-expansion tests — CHG-0807

> **Status (6 November 2026, CHG-0814): benchmark evidence.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This document's SFINCS outputs are retained as that method's calibration benchmark; no further experiments of this kind are planned.

**Executed:** 5 November 2026, after committing CHG-0804–0806 as `a27ed1e`.
Four additional real SFINCS runs finished. **Three produced verified output
packages; one was rejected for invalid negative depths.** The campaign now
contains 26 completed real solver executions, including this rejected case;
25 have accepted output packages. Synthetic test executions are counted separately.

The result does not establish domain/boundary adequacy. The high-level condition
meets the two numerical screens for 32→40 km, but the DeltaDTM condition remains
materially sensitive to expansion. No scientific signoff or preferred hazard
map is adopted.

## Results on the fixed reporting square

All inundation totals use the original **15 × 15 km square**, depth ≥0.10 m,
excluding existing marine water and invalid/censored land maxima. Valid support
changes are separated from flood changes on common valid land.

| Condition | Physical domain | Output status | Valid ROI land, km² | ROI inundation, km² | Wet physical-domain land-edge cells |
| --- | ---: | --- | ---: | ---: | ---: |
| GEDTM30, numerical 4.0 m level | 24 km, existing | Verified | 95.73 | 70.53 | 171 |
| Same condition | 32 km | Verified | 95.95 | 69.29 | 154 |
| Same condition | 40 km | Verified | 95.97 | 68.85 | 144 |
| DeltaDTM, existing RP100 level | 24 km, existing | Verified | 94.87 | 27.76 | 5 |
| Same condition | 32 km | **Rejected** | — | — | — |
| Same condition | 40 km | Verified | 94.65 | 17.62 | 85 |

The high numerical level is 4.0 m above assumed 1995–2014 reference MSL;
it has **no assigned return period**. Its prescribed model-datum peak remains
4.658052 m. The DeltaDTM case retains the existing 1.534 m COAST-RP design
level, or 2.192052 m in the assumed model datum. **No added SLR** applies to all
cases. These are conditional design/sensitivity experiments, not historical
hindcasts or present-day predictions.

![Domain sensitivity on fixed reporting support](evidence/domain_diagnostics_20261105/domain_sensitivity.png)

### Predeclared common-land numerical screens

The specification fixes **5%** absolute flooded-area change on common valid land
and **0.15 m** area-weighted p90 absolute pixel-depth change on its wet union.
Both must meet their limits. The depth screen compares *paired pixels*; it is
different from CHG-0800's difference between two overall wet-land p90 summaries.
The original native-grid and observational gates are not replaced or retuned.

| Comparison | Common-land wet-area change | Wet-union p90 absolute depth change | Combined screen |
| --- | ---: | ---: | --- |
| High level, 24→32 km | −1.56% | 0.1992 m | Failed depth |
| High level, 32→40 km | −0.64% | 0.0740 m | Met for this pair |
| High level, 24→40 km | −2.05% | 0.2728 m | Failed depth |
| DeltaDTM, 24→32 / 32→40 km | Not assessed | Not assessed | Rejected 32 km output |
| DeltaDTM, 24→40 km | −34.84% | 0.2072 m | Failed both |

For DeltaDTM 24→40 km, common valid land is **93.71 km²** and wet area falls
from **27.04 to 17.62 km²**. Shared-land wet gains/losses are 0.08/9.50 km²,
a net decrease of **9.42 km²**. A separate 0.72 km² is wet lost valid output
support, accounting for the **10.14 km²** total-area decrease. Accounting
residuals are zero. Source/target valid support is never guessed dry.

The two conditions use different forcings. Do not compare the 40 km DeltaDTM
result with the 24 km GEDTM30 RP100 result to attribute a terrain effect, or
with the high-level result to infer a terrain ranking.

### Rejected 32 km DeltaDTM output

SFINCS reported completion, but postprocessing rejected time-series depths on
active land below the unchanged **−0.001 m** tolerance. There are **158 hourly
samples in two land cells**, with minimum **−0.196975 m**. All samples are finite;
this is not a missing-value substitution. The two cells are on the 32 km eastern
edge and outside the original 24 km core:

| Longitude, latitude | Model bed, m | Minimum native depth, m |
| --- | ---: | ---: |
| 86.802107°E, 20.390421°N | 1.662286 | −0.016693 |
| 86.802111°E, 20.386806°N | 1.548193 | −0.196975 |

Native output, the tolerance and the model inputs were not altered to pass.
No COG/admin package or flooded-area estimate is retained for this rejected
case. Its configuration, preparation/execution receipts, solver log, native
NetCDF hash and failure diagnostics remain available. The 40 km case executed
independently and passed the same export gate. This does not resolve the 32 km
failure or establish boundary adequacy for 40 km.

## Controlled design and interpretation

The two parent conditions are CHG-0804 `level_400` and CHG-0805 `deltadtm_land`.
All runs use 200 m spacing, the same five-day event, stationary storm assumptions
and the original roughness/channel methodology. Forty-kilometre native surfaces
are prepared once; 32 km uses an exact aligned crop. **Every original inner
24 km terrain, roughness and marine value, including NaNs, is frozen exactly.**
The 13,921 inner active cells and all inner initial levels are unchanged in
each expanded build. Boundary cells move to the expanded supported-marine
perimeter; prescribed water levels, initial-condition rule, AR6 reference and
admin selection remain unchanged. Twenty-eight build controls pass.

New outer land uses the same GEDTM30/WorldCover/GEBCO/DTU21/EGM2008 products.
DeltaDTM fills covered outer land in its condition; the shared source surface
retains one explicitly flagged baseline-filled gap. Inner surfaces are copied
from the completed parent, not re-averaged. No invented outer elevations,
bathymetry, roughness, river fluxes or global PROJ overrides are introduced.

This tests **combined sensitivity to domain extent and placement of the imposed
ocean boundary**, not a pure grid-resolution change. Preserving prescribed
boundary values does not guarantee unchanged levels at the reporting coast:
the forcing is applied at different locations and propagates across additional
topobathymetry. A coastal-station waveform is still spatially uniform over
the outer boundary. The tests do not uniquely assign changes to closed land
edges, waveform placement, storage or conveyance.

Land edges remain closed; no discharge or independent stage is assigned to
cut rivers/channels. Wet land-edge cells persist in all accepted conditions.
A numerical pass for one pair therefore cannot establish physical boundary
adequacy. The earlier 20/24 km screen does not cover these stronger levels or
alternative terrain. Original failed native-grid, unresolved-reference,
assumed-bed, observational and water-budget gates remain open.

## Genuine expanded native coverage

The earlier native extracts covered only about 24 km. New bounded windows cover
86.43–86.87°E, 20.06–20.48°N plus native raster halos. Sources are the same
product versions as before:

- GEDTM30 v1.2 terrain and provider water mask from OpenGeoHub.
- ESA WorldCover 2021 v200, native 10 m classes.
- GEBCO2026 elevation/TID through coordinate-constrained CEDA DAP slices.
- DTU21 mean sea surface and the same EGM2008 grid.
- Existing official DeltaDTM v1.1 archive tile/mask and documented EGM2008 heights.

Raster HTTP reads use shared cached 64 KiB pages and a 64 MiB per-source data
budget. Servers ignoring Range are rejected before reading their bodies. DTU
uses a loopback range relay to enforce a transfer ceiling; NetCDF packing is
decoded once. Coordinate-constrained GEBCO reads do not retrieve global fields.
Crop hashes, bounds, ETags and URLs are retained; entire global objects were
not downloaded or fully rehashed. No vertical transformation is applied.

[Native source receipt](evidence/domain_diagnostics_20261105/native_sources.json)
records about **11.92 MB** of raster/DTU range payloads, excluding DAP transfers,
HTTP overhead and one-byte size probes. A fresh replay must qualify matching
sources rather than silently adopting a changed provider product.

## Verification and retained evidence

The coastal suite passes **248 tests**, including three synthetic real-solver
executions and 22 new domain/acquisition tests. Tests cover aligned embedding,
NaN preservation, missing-support accounting, weighted screens, all-NaN/empty/
single/extreme inputs, unsafe acquisition bounds, packed NetCDF decoding,
rejection of nonfinite data, cached range budgets, mutation rejection and
continuation after one independently rejected output. Ruff and whitespace
checks pass. Both CLIs' help and a read-only source/parent check were exercised.
The full application suite was not run.

All 28 build controls and **35 output checks on the five valid source/expanded
packages** pass. These include the two existing parents and three new accepted
packages; they do not turn the rejected case into a pass. Rejected-case status
and raw hashes are retained separately. Source/core input identities, COG units,
depth/extent/marine/censored masks, direct admin statistics and output hashes are
verified. Plots omit rejected outputs and do not interpolate across them.

[Comparison and gate dispositions](evidence/domain_diagnostics_20261105/domain_comparison.json) ·
[area/status table](evidence/domain_diagnostics_20261105/area_summary.csv) ·
[build controls](evidence/domain_diagnostics_20261105/experiment.json) ·
[execution statuses](evidence/domain_diagnostics_20261105/run_status.json) ·
[test/validation receipt](evidence/domain_diagnostics_20261105/validation.json).

Bulk native inputs and model NetCDFs stay in ignored scratch. Compact retained
evidence contains nine accepted COGs and six admin tables, configurations/logs
for all four runs, raw-rejection diagnostics and native source receipts. The
initial run stopped at the rejected export; resume verified completed cases,
preserved that rejection and ran the remaining case without rerunning solvers.

Existing upstream warnings, optional `getfattr` messages and Matplotlib's
writable-cache fallback remain in logs. No dependency or global environment
changes were made. `timeout 30s graphify update .` timed out again; the graph is
not confirmed refreshed. README/MANIFEST were updated; HANDOFF/BACKLOG were not.

## Reproduce in chronological order

Use the pinned coastal conda-forge environment and solver in [README.md](README.md).
Complete the [priority follow-up parents](paradip-priority-followup.md) first.
All commands run from the repository root. Each build/acquisition requires a
**new directory**; for fresh replay change the corresponding YAML paths first.
Existing completed builds can resume without rebuilding.

1. Verify software and completed parent configurations (read-only):

   ```bash
   python -c "from pyproj import CRS; import hydromt_sfincs; print(CRS('EPSG:32645')); print(hydromt_sfincs.__version__)"
   python -c "from pathlib import Path; from tools.coastal.domain_diagnostics import read_spec; from tools.coastal.grid_diagnostics import _verified_case; s=read_spec(Path('examples/coastal/paradip_domain_diagnostics.yml')); [_verified_case(Path(c['config'])) for c in s['conditions'].values()]; print('Parents verified')"
   ```

2. Retrieve genuine native coverage (downloads bounded windows; writes hashes,
   source metadata and native files). Skip downloading if already acquired:

   ```bash
   python -m tools.coastal.domain_sources --directory scratch/coastal/domain_native_20261105_v4
   python -m tools.coastal.domain_diagnostics check --spec examples/coastal/paradip_domain_diagnostics.yml
   ```

3. Build (writes four configurations, aligned surfaces, relocated ocean boundary
   points and unchanged hydrographs; verifies core invariants):

   ```bash
   python -m tools.coastal.domain_diagnostics build --spec examples/coastal/paradip_domain_diagnostics.yml
   ```

4. Execute/resume real solver and postprocessing (writes models, NetCDFs, logs,
   status records and accepted output packages):

   ```bash
   python -m tools.coastal.domain_diagnostics run --spec examples/coastal/paradip_domain_diagnostics.yml
   ```

   For this retained experiment, the command exits nonzero after
   finishing the independent cases because DeltaDTM 32 km failed its export
   gate. Inspect `run_status.json`; require all four solver completions, exactly
   the documented rejected case, and three verified packages before proceeding.
   Other failure patterns require investigation, not automatic acceptance.

   ```bash
   python -c "from pathlib import Path; import json; from tools.coastal.domain_diagnostics import read_spec; s=read_spec(Path('examples/coastal/paradip_domain_diagnostics.yml')); d=json.loads((Path(s['work_dir'])/'run_status.json').read_text()); assert len(d['cases'])==4 and all(c['solver_completed'] for c in d['cases'].values()); assert [n for n,c in d['cases'].items() if c['status']=='OUTPUTS_REJECTED']==['delta_rp100_32km']; assert sum(c['status']=='OUTPUTS_VERIFIED' for c in d['cases'].values())==3; print('Documented execution/rejection pattern verified')"
   ```

5. Report and retain (reads verified results and explicit rejection status;
   writes assessment JSON/CSV/PNG and copies compact evidence into a new directory):

   ```bash
   python -m tools.coastal.domain_diagnostics report --spec examples/coastal/paradip_domain_diagnostics.yml
   python -m tools.coastal.domain_diagnostics retain --spec examples/coastal/paradip_domain_diagnostics.yml --destination docs/coastal/evidence/domain_diagnostics_20261105
   ```

6. Run the selected suite with the solver environment set as in the operator guide:

   ```bash
   python -m pytest -q tests/test_coastal_pipeline.py tests/test_coastal_real_pilot.py tests/test_paradip_pilot.py tests/test_coastal_grid_diagnostics.py tests/test_coastal_validation_metrics.py tests/test_coastal_reference_cases.py tests/test_coastal_controlled_cases.py tests/test_coastal_deltadtm.py tests/test_coastal_domain_diagnostics.py
   ```

Manual review: verify frozen-core checks and unchanged initialization/forcing;
inspect accepted COGs and common-support partitions; retain the failed paired
depth/area screens; verify no rejected output is plotted/scored as valid; inspect
the two negative-depth edge cells and all wet domain edges. Do not substitute
total admin coverage for the fixed ROI or relax the negative-depth tolerance.

## Next scientific tests

Investigate the local edge wetting/drying failure under explicit numerical and
boundary controls, keeping the original rejection. Qualify the physical location
and spatial variation of imposed water levels before assuming further geometric
expansion alone resolves the DeltaDTM response. Further domain sizes need genuine
outer data and comparable controls. Channel-width/barrier and subgrid experiments
should then use a common qualified source-scale surface. Forcing reference ties,
observations and water-budget verification remain required; these tests do not
select an accurate terrain or invent missing river/outflow information.
