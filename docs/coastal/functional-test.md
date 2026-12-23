# Functional acceptance evidence — 2026-10-31

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

Subsequent review fixes and their 108-test verification are recorded separately
in [review-fixes.md](review-fixes.md). The original evidence below is preserved.

CHG-0799 updates the output contract to use all-step wet duration rather than
snapshot zeros for dry classification, and adds explicit shallow-censor QC.
Its [real-data experiment](paradip-experiment.md) records subsequent tests/runs;
older model preparations need rebuilding for the new wet-duration requirement.

CHG-0785 was tested on Linux AMD64/WSL2 against real **SFINCS v2.3.0 mt. Faber
Release**, build date 2025-11-18, with **HydroMT-SFINCS 1.2.1 / HydroMT 0.10.1**.
The working git snapshot was `add_flood_depth@17b8e75` plus the uncommitted
CHG-0785 implementation. These results establish functional execution only.

## Software reproduction

An isolated conda-forge environment was built under `/tmp/irt-coastal-env`.
Its exact package URLs/builds/checksums are frozen in
[`conda-linux-64.lock`](../../examples/coastal/conda-linux-64.lock).
The lock was then used to create **a second environment**:

```bash
/tmp/bin/micromamba create -y -r /tmp/irt-coastal-mamba -p /tmp/irt-coastal-replay -f examples/coastal/conda-linux-64.lock
```

The official solver downloader was executed successfully, verifying each OCI
layer and the binary against the pins in `fetch_solver.py`. Its
[image provenance](evidence/solver-image.json) records those hashes. The extracted
binary is run through its matching glibc loader; library paths are restricted to
the solver subprocess. No dependencies were added to the main IRT environment.

## Automated checks

From repository root, with `IRT_SFINCS_EXECUTABLE`, `IRT_SFINCS_LOADER` and
`IRT_SFINCS_LIBRARY_PATH` set to the verified extraction:

```bash
/tmp/irt-coastal-replay/bin/python -m pytest -q tests/test_coastal_pipeline.py
```

**34 passed; no skips, 11.37 s**, including an actual SFINCS simulation.
Full [pytest log](evidence/pytest.log) is retained. Coverage includes source-file
existence, unknown/mismatched vertical references, unsupported scenario/year and
quantile, incompatible CRS/grid and units, non-finite/invalid values, empty
geometries/all-missing terrain, incomplete event metadata, missing/short/gapped/
duplicate/non-finite forcing, four-neighbour coastal connectivity, AR6 extraction
and baseline subtraction across both SSPs and all three representative years,
fractional pixel/admin intersections, weighted quantiles, threshold equality,
empty wet sets, no-valid-land and single/extreme wet pixels, and stale inputs.

The real-solver test checks output CRS/affine transform/metre units/COG layout,
non-negative depths, actual zeros on dry land, marine and terrain-gap NoData,
extent/raster consistency, raster/admin area reconciliation, direct district
percentages, scientific flags, and refusal to overwrite prior stages.

`ruff check tools/coastal tests/test_coastal_pipeline.py` and `git diff --check`
also passed. The main IRT test suite was not run in this deliberately separate
coastal environment; dashboard/compute runtime code was not changed.

Upstream warnings remain visible in the log: Affine/HydroMT/pandas/xugrid API
deprecations, a NetCDF import-time NumPy structure-size warning, and missing
`getfattr` messages from the native stack. They did not prevent either the
original or recreated environment from completing model/raster tests. This is
a tested pilot environment, not a certification of future upstream compatibility.

## Separate-process stage checks

Synthetic creation, validation, preparation, execution and post-processing each
ran as a separate CLI process and returned **0**. The exact commands and exit
codes are in [cli-commands.json](evidence/cli-commands.json), with `cli-0.log`
through `cli-4.log`. Source inputs and native model output remain under
`scratch/coastal/functional_20261031/`; recreate them with the guide's generator
and stage commands. Frozen evidence includes:

- [Source configuration](evidence/synthetic-config.json), [preparation provenance](evidence/prepared.json), [execution provenance](evidence/executed.json).
- [Actual SFINCS log](evidence/solver.log), [preparation log](evidence/prepare.log).
- [Maximum land depth COG](evidence/outputs/max_depth_m.tif), [extent COG](evidence/outputs/inundation_extent.tif).
- [Block CSV](evidence/outputs/blocks.csv), [district CSV](evidence/outputs/districts.csv), [export provenance](evidence/outputs/provenance.json).
- [Raster checks](evidence/raster-checks.json).

The 20×12 grid uses EPSG:32645 and 100 m cells. Of 240 cells, 36 are existing
marine and one is missing terrain. There are **203 valid land cells**, including
**96 valid dry cells**. SFINCS dry cells have fill-valued water-level maxima but
zero depth throughout the output series; export confirms this together with
status=0, the full event window, active-cell mask and terrain before assigning
zero. Other missing active-land maxima fail export.

At the 0.10 m threshold, valid land area is **2,030,000 m²**, inundated land area
**950,000 m²**, and district inundated percentage **46.7980%**. Block percentages
are 100% and 24.4755%; their simple average, 62.2378%, would be incorrect. Both
block area sums match the independently computed district and raster exactly.
Maximum valid depth is **1.72805 m** and minimum is zero. The artificial AR6
2050-minus-2020 increment is **0.20 m**. These numbers describe only this invented
functional test; none is an estimate of Paradip flood hazard.

## Acceptance limits

The blocked production template was checked: it rejects the missing Paradip
terrain file. Real production terrain/bathymetry, roughness, marine mask, physical
domain, event hydrograph, vertical/baseline audit, regional AR6 records and admin
boundaries are unavailable. The AR6 adapter was exercised on a schema-matched
synthetic NetCDF, not the full production archive. No real pilot preparation,
production-scale simulation, observational skill assessment or publication was
attempted. Apply [the validation procedure](pilot-validation.md) when those inputs
become available.
