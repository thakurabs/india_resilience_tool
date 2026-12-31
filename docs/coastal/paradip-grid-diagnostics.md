# Paradip controlled grid assessment — CHG-0800

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

CHG-0799 was committed as `80c5ca2`. Its native 200 m and 100 m grids produced
13.48 and 7.27 km² of inundation at a 0.10 m threshold in the same 15 km square.
That comparison rebuilds terrain, marine classification, roughness, channel
representation and a grid-sampled coastal reference offset. It is a combined
input-representation/numerical sensitivity test, not a pure discretization test.
The failed original convergence assessment remains in force.

## Controlled design

The new experiment exactly divides each 200 m pixel into four 100 m pixels.
No interpolation adds elevation information. Terrain, roughness, land/water
classification and missing values repeat unchanged; active support and outer
bounds are checked. All original datum, channel-bed, storm-shape and observational
validation limitations remain flagged. The control is not an improved hazard map.

The complete uniform five-day coastal hydrograph, SLR increment, initial-level
method and physical envelope are unchanged. Only outer-edge children of the
original ocean-boundary cells receive water-level conditions. Boundary cell
centres/widths necessarily change with subdivision, so the control includes
discrete boundary and solver-grid effects. No rain, river discharge or waves
are introduced. Seven input invariants are verified before simulation.

The same pinned SFINCS 2.3.0 binary executes a new model. The 10% area-change
screen was specified before execution and is not retuned. Passing this single
control would not prove asymptotic convergence or make the native fine grid
scientifically accepted. It tests whether retaining coarse input information
substantially changes the observed resolution sensitivity.

All three depth rasters are compared on the nested 100 m lattice, repeating
coarse depths without interpolation. Exact fractional ROI pixel areas are used.
The signed flood-area accounting is:

`total change = newly wet shared land − newly dry shared land`

`             + wet gained support − wet lost support`.

Valid support includes only land with a valid maximum depth. Lost/gained support
therefore includes changes in modelling coverage and censored shallow maxima;
it is not automatically a physical shoreline change. Marine-to-land and
land-to-marine input transitions are separately reported. Neither marine water
nor missing/censored depth is treated as dry land. Shared terrain differences
are measured in metres; roughness changes are reported as affected land area.

## Reproduce in chronological order

Use the pinned environment and solver from [README.md](README.md). The source
cases must first be completed using [paradip-experiment.md](paradip-experiment.md).
All commands below run from the repository root; none downloads data.

1. Verify the environment, source files and completed case receipts (read-only):

   ```bash
   python -c "from pyproj import CRS; import hydromt_sfincs; print(CRS('EPSG:32645')); print(hydromt_sfincs.__version__)"
   python -m tools.coastal.real_pilot check --spec examples/coastal/paradip_experiment.yml
   python -c "from pathlib import Path; from tools.coastal.real_pilot import read_spec; from tools.coastal.grid_diagnostics import _verified_case; s=read_spec(Path('examples/coastal/paradip_experiment.yml')); [_verified_case(Path(s['work_dir'])/case/'config.json') for case in ('baseline','grid_100m')]; print('Both completed source cases verified')"
   ```

2. Build the control (writes a new directory; verifies original preparations,
   execution hashes, outputs and nested alignment before writing):

   ```bash
   python -m tools.coastal.grid_diagnostics build --spec examples/coastal/paradip_grid_diagnostic.yml
   ```

   For a fresh replay, set `work_dir` to a new path in the diagnostic YAML first.
   Existing evidence is never overwritten by `build`. To inspect/resume the
   retained case, skip `build` and proceed to the next steps.

3. Execute independent preparation, real SFINCS and postprocessing stages
   (writes model, raw NetCDF, logs, depth/extent/validity COGs and admin tables):

   ```bash
   python -m tools.coastal.grid_diagnostics run --spec examples/coastal/paradip_grid_diagnostic.yml
   ```

   Resume verifies specification, input/configuration and output hashes. The
   inherited Manning, datum/SLR and initial-state rules are unchanged. Solver
   loader/library paths apply to its child process, not the Python geo stack.

4. Generate the assessment (reads verified completed runs; writes JSON/CSV/PNG):

   ```bash
   python -m tools.coastal.grid_diagnostics report --spec examples/coastal/paradip_grid_diagnostic.yml
   ```

The source specification references acquired local native inputs. A fresh
checkout still requires those data and the pinned solver; this is not a claim
of a download-free fresh-checkout simulation. No credentials are versioned.

## Established native-grid accounting

The original native pair shares **92.48 km²** of valid reporting land. On that
support, inundated area falls from **12.16 to 5.88 km²**. Wet lost support is
1.32 km²; wet gained support is 1.39 km². Thus:

`−6.21 km² = (5.88 − 12.16) + (1.39 − 1.32)`.

The main difference is calculated flooding on shared land, rather than a net
loss of valid reporting coverage. Input classifications nevertheless change:
4.27 km² switches from coarse marine to fine land, and 1.34 km² switches in the
opposite direction. These input changes must not be mistaken for physically
observed coastal changes.

## Scientific interpretation and the next model decision

The additional real SFINCS execution completed successfully: approximately
428 seconds inside the solver, 451 seconds for preparation/execution/export.
**All seven control invariants, 15 output checks and 156 selected coastal tests
passed.** The tests include the three existing synthetic solver executions.
The whole repository suite was not run.

| Input representation / solver spacing | ROI inundated area ≥0.10 m |
| --- | ---: |
| Native 200 m inputs / 200 m solver | 13.48 km² |
| Frozen 200 m inputs / 100 m solver | 13.88 km² |
| Native 100 m inputs / 100 m solver | 7.27 km² |

The controlled refinement changes wet area by **+2.97%**, within its predeclared
10% attribution screen. On the *same 100 m solver spacing*, the frozen/native
input comparison changes wet area by **−47.62%**. This implicates input
representation as a major contributor to the original difference. It does not
establish a unique channel effect or resolve the original failed convergence test.
The signed area partitions have zero residuals.

Across 93.64 km² of shared source-classified land, mean absolute bed-level change
is **0.329 m**; unweighted pixel 5th/95th percentiles of fine-minus-coarse bed
change are −0.775/+0.834 m. Roughness changes over **17.64 km²**. These differences
are material relative to a 0.10 m inundation threshold. The native boundary's
effective peak also changes by −0.001065 m because of mean-surface sampling;
that small change is reported rather than silently called identical. The frozen
control itself preserves the original forcing to numerical read/write precision.

[Three-panel map](evidence/grid_attribution_20261103/controlled_refinement.png) ·
[area summary](evidence/grid_attribution_20261103/area_summary.csv) ·
[full diagnostic and checks](evidence/grid_attribution_20261103/grid_attribution.json).

The retained [frozen control outputs](evidence/grid_attribution_20261103/outputs/)
contain depth/extent/validity COGs and block/district tables. They retain
`GRID_NOT_CONVERGED`, `FROZEN_COARSE_INPUT_REFINEMENT` and the inherited scientific
assumption flags. They do not replace the CHG-0799 candidate. Per-case raw
NetCDF/model files remain under the specification's ignored work directory;
receipts, hashes and solver/test logs are retained with the compact evidence.

The control separates one source of ambiguity; it cannot uniquely assign the
native pair's differences to channel width, terrain averaging or roughness.
Fine and coarse grids also have a small recorded coastal reference-sampling
difference. Keeping an inaccurate coarse surface fixed may improve numerical
agreement without improving scientific accuracy.

The relevant model-development option is high-resolution topobathymetry and
roughness used through subgrid storage/conveyance tables, with a computational
grid that resolves channel bends and barriers. SFINCS's
[published subgrid study](https://gmd.copernicus.org/articles/18/843/2025/)
shows benefits but also overestimated discharge where coarse grids miss meanders.
Consequently, subgrid tables are a candidate to test, not an automatic cure or
permission to invent missing channel bathymetry. HydroMT exposes the
[subgrid preparation workflow](https://deltares.github.io/hydromt_sfincs/v1.0.3/_examples/build_from_script.html);
implementation must use the pinned installed API, without a silent library upgrade.

The next experiment should keep a common high-resolution source mosaic and
forcing/reference offset across computational grids; preserve channel widths,
land barriers, water fractions and roughness at source scale; then compare
conveyance, flood area and timing under predeclared checks. It must retain the
assumed-bed flags until measurements or defensible calibrated bed treatment exist.
The separate vertical-reference reconciliation and observational validation
remain required before scientific acceptance. Climate Central's screenshot is
still a qualitative reference; no new overlap/accuracy claim is made.

The operational decision from this assessment is to replace independently
averaged cell-scale input surfaces with a common source-scale representation
before pursuing a more expensive sequence of native regular-grid refinements.
That subgrid/channel implementation and its acceptance tests are the next
model experiment; they have not been executed in CHG-0800.

## Validation and manual review

`tests/test_coastal_grid_diagnostics.py` checks exact subdivision including NaN,
integer-grid/bounds/CRS compatibility, conservative shared/lost/gained-support
accounting, exact threshold inclusion, fractional areas, all-NaN/single-pixel
cases, extreme finite depths, rejected negative/nonfinite values, missing files,
and specification/control/source mutation rejection. JSON integer mapping keys
are normalized consistently when resuming (the parent roughness table uses them).

Manual review: verify all seven control invariants; inspect three maps with
identical extent/orientation; verify the area partition residuals are zero;
check depth/extent units, marine/NoData masks and the inherited uncertainty
flags; inspect the solver completion log; retain the original failed native-grid
assessment and any failed controlled-refinement screen. Administrative tables
are for the whole physical support, not only the reporting ROI.

The initial build-only directory `scratch/coastal/paradip_grid_attribution_20261103/`
is retained as a failed staging attempt: a JSON mapping-key comparison stopped
resume before solver execution. The corrected specification uses `_v2` and
has a regression test for this case. Original CHG-0799 inputs/results are unchanged.

The general `*.tif` ignore rule had excluded the small CHG-0799 candidate COGs
from its Git commit. Narrow exceptions now retain precisely that package and
this diagnostic's selected COGs; native and bulk rasters stay ignored. The older
COGs still match their original CHG-0799 recorded hashes.

Run logs include the missing optional `getfattr` utility and existing dependency
warnings. Raster layout/unit/mask checks still passed; no dependency changes
were made. A bounded `graphify update .` attempt timed out after 30 seconds;
the knowledge graph is not confirmed refreshed, and `MANIFEST.md` was updated.
