# Paradip matched reference experiment — CHG-0803

> **Status (6 November 2026, CHG-0814): benchmark evidence.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This document's SFINCS outputs are retained as that method's calibration benchmark; no further experiments of this kind are planned.

This approved experiment adds three reference simulations to the completed
CHG-0799 **200 m baseline**, holding its spatial inputs fixed. It isolates the
effect of adding +0.189 m of regional SLR and compares two lower forcing cases.
These are screening/sensitivity results, not validated flood-hazard estimates.
The original failed native-grid area-convergence gate remains failed.

## Forcing evidence and scope

The retained author COAST-RP extract at station index 18320 (86.704°E,
20.288°N) gives **1.534 m for RP100** and **1.271 m for RP1**, above SLR-free
MSL. These are total storm-tide levels. Tide must not be added a second time.
COAST-RP explicitly includes synthetic tropical cyclones; a weak ERA5 hindcast
of the 1999 cyclone does not establish their omission from the return-level
product. See [COAST-RP methods](https://doi.org/10.1038/s43247-021-00204-9).
The source extract, station coordinates and revision remain hash-pinned in
`examples/coastal/paradip_experiment.yml`.

[Unnikrishnan et al. (2004)](https://doi.org/10.1029/2003JC002217), Table 1,
reports Paradip RP100 estimates of 4.88–4.89 m after including the 1971 and
1999 historical extremes, versus 4.04–4.10 m without them. The hourly analysis
covers 1974–1988. Section 3.3 cautions that visual historical estimates can
contain surface-wave effects. Gauge-zero/MSL/epoch compatibility with our
boundary has not been established, so these values have not replaced COAST-RP.

The [INCOIS 2025 interim report](https://incois.gov.in/documents/Reports/TechnicalReports/TR_ESSO-INCOIS-OMDA-TR-04%282025%29_20250725114934.pdf),
ESSO-INCOIS-OMDA-TR-04(2025), Table 1, gives Paradip baseline ESL 2.62 m
(2.57–2.68 m), alongside component medians MSL 0.03 m, tidal maximum 1.21 m
and climate extreme 1.37 m. The combined median need not equal the sum of
rounded component medians. Appendix A uses a rough `0.2 × Hs` wave-setup
approximation and samples component distributions. Its climate-extreme
component and joint construction differ from the COAST-RP storm-tide level.
MSL uses a 2020 estimate relative to 1995–2014, while tide/climate-extreme
baseline fields use 1980–2014. Neither the total nor individual components
are directly substituted into this experiment. This report is distinct from
the INCOIS tide-gauge QC paper cited in CHG-0801. Its Appendix B explicitly
distinguishes its coastal vulnerability maps from hydrodynamic flood maps.

The spread between these sources is evidence of a forcing question to resolve,
not a validated local confidence interval. This package introduces no waves,
river discharge, rainfall, subsidence adjustment or revised RP100 magnitude.

## Matched design and output semantics

All three new runs reuse the original terrain, roughness, marine mask,
domain, boundary points, administration and AR6 files **byte for byte**.
The 24 × 24 km envelope, 200 m grid, four-neighbour connectivity, 5 m assumed
unsupported-channel beds, five-day simulation clock and ≥0.10 m inundation
threshold remain fixed. Reporting uses the original 15 × 15 km square.

| Case | Total peak above SLR-free MSL | Added SLR | Return period |
| --- | ---: | ---: | --- |
| Existing baseline | 1.534 m | +0.189 m | 100 years |
| `rp100_no_slr` | 1.534 m | 0 m | 100 years |
| `tide_only_no_slr` | Original tide-dominated maximum | 0 m | None |
| `rp1_no_slr` | 1.271 m | 0 m | 1 year |

The raw RP100 hydrograph is reused unchanged. The pipeline suppresses only
the configured AR6 increment, both in the boundary and coast-connected initial
state. No-added-SLR means the configured **1995–2014 MSL reference**, not
present-day conditions and not a reconstructed 1995–2014 landscape.
Modern terrain/land cover/channels remain unchanged.

The tide-only waveform is the same acquired ten-minute total minus interpolated
hourly surge minus the 1999 annual mean, with the same model-reference offset.
It is a **tide-dominated estimate**, not an independently validated astronomical
tide prediction. The compact cosine surge is absent. RP1 adds a prescribed
36-hour cosine surge to the unscaled tide, adjusting surge amplitude so the
**total** peak is 1.271 m. Event duration/phase are assumptions retained from
the baseline, not empirically established RP1 hydrograph statistics.

New administrative CSVs identify `sea_level_mode` and `forcing_kind`. Tide-only
has a blank/null `return_period_years`. The retained SSP/year/quantile fields
identify the parent projection selection; use the explicit mode to interpret
the experiment. COG tags and provenance record the mode and added increment.
The legacy `event.return_level_m` field records the raw waveform maximum in
the assumed model datum, also for tide-only; it does not assign a return period.
The common reference offset, unresolved-reference flag, assumed-channel flag
and `GRID_NOT_CONVERGED` are retained. Original evidence is unchanged.

Comparisons separately report common valid-land flood changes, wet lost/gained
support, and area-weighted signed depth changes. Shallow censored maxima remain
NoData rather than being guessed dry. Administrative statistics cover physical
model support; they must not be substituted for reporting-square totals.

## Executed results — 4 November 2026

Three new real SFINCS executions completed successfully, bringing the retained
real-data campaign to **14 simulations**. Twelve build invariants and all
**40 output checks** pass. Original CHG-0799/0800 evidence remains unchanged.

| Case | Effective boundary peak in assumed model datum, m | Valid reporting land, km² | Inundated land ≥0.10 m, km² |
| --- | ---: | ---: | ---: |
| RP100 +0.189 m SLR (existing) | 2.381052 | 96.33 | 13.48 |
| RP100, no added SLR | 2.192052 | 95.67 | 5.34 |
| Tide-only, no added SLR | 1.741052 | 96.61 | 0.28 |
| RP1, no added SLR | 1.929052 | 96.45 | 1.38 |

These totals use the 225 km² reporting square, excluding existing marine water
and invalid/censored land depths. The underlying active/input-land geometry is
identical. Valid depth support differs because the solver censors shallow wet
maxima below its 0.01 m recording threshold.

| Comparison (before → after) | Shared valid land, km² | Shared-land wet area before → after, km² | Newly flooded shared land, km² | Wet gained support, km² |
| --- | ---: | ---: | ---: | ---: |
| RP100 no SLR → RP100 +SLR | 95.27 | 5.34 → 12.42 | 7.08 | 1.06 |
| Tide-only → RP100 no SLR | 95.55 | 0.28 → 5.22 | 4.94 | 0.12 |
| RP1 → RP100 no SLR | 95.39 | 1.38 → 5.06 | 3.68 | 0.28 |

No shared-land cells become dry across these comparisons; wet lost support is
zero. The area accounting residual is zero for each comparison. For the matched
SLR pair, the **8.14 km² total-area difference** equals **7.08 km² of newly wet
shared land plus 1.06 km² of wet gained valid support**. Do not label the full
8.14 km² as measured additional flooding on common valid land. On the union of
wet cells within common valid land, area-weighted mean depth rises by **0.1842 m**;
the mean over all common valid land rises by 0.02542 m. The largest individual
common-land depth increase is 0.4544 m. These describe conditional dynamic-model
responses on the existing assumed terrain/reference frame, not observed changes.

The result demonstrates sensitivity to a 0.189 m level increment in this setup.
It neither selects the correct RP100 magnitude nor resolves terrain/channel
uncertainty. The 200 m reference outcomes must not be paired with the native
100 m future result to attribute an SLR effect.

Retained evidence:
[area table](evidence/reference_cases_20261104/area_summary.csv),
[checks, pairwise statistics and output hashes](evidence/reference_cases_20261104/reference_comparison.json),
[source identities and build checks](evidence/reference_cases_20261104/experiment.json).
Each reference case subdirectory contains its configuration, receipt, execution
log, preparation/execution records and COG/admin output package. Raw model NetCDFs
remain in the ignored work directory. The original future baseline is referenced
by its retained hashes rather than copied or rewritten.

## Reproduce in chronological order

Use the pinned conda-forge coastal environment in [README.md](README.md).
First complete the original [source experiment](paradip-experiment.md).
The following commands run from the repository root and download nothing.

1. Verify the environment, solver and completed source inputs (read-only):

   ```bash
   python -c "from pyproj import CRS; import hydromt_sfincs; print(CRS('EPSG:32645')); print(hydromt_sfincs.__version__)"
   python -c "from pathlib import Path; from tools.coastal import real_pilot, pipeline; s=real_pilot.read_spec(Path('examples/coastal/paradip_experiment.yml')); p=Path(s['solver_root'])/'usr/local/bin/sfincs'; assert p.is_file(); print(p, pipeline.digest(p))"
   python -m tools.coastal.reference_cases check --spec examples/coastal/paradip_reference_cases.yml
   ```

   The solver hash must be
   `7919d50399900fba8358cdf52f3ddd163309eb796953beb72437ae125a5ef850`.
   Recreate the environment/solver through the coastal guide if unavailable.
   Do not install or upgrade geo packages through pip.

2. Build the three reference cases (writes a new work directory, configurations,
   hydrographs, checks and immutable source identities):

   ```bash
   python -m tools.coastal.reference_cases build --spec examples/coastal/paradip_reference_cases.yml
   ```

   `build` refuses an existing directory. For a fresh replay, first change
   `work_dir` in the reference YAML to a new directory. To resume an existing
   build, skip this command. Resume rejects specification/source mutations.

3. Run preparation, pinned SFINCS and export (writes three models, raw outputs,
   logs, maximum-depth/extent/validity COGs and block/district CSVs):

   ```bash
   python -m tools.coastal.reference_cases run --spec examples/coastal/paradip_reference_cases.yml
   ```

4. Assess completed cases (verifies hashes, common grids, metadata, nonnegative
   depths, marine/NoData handling, extent thresholds and direct admin statistics;
   writes comparison JSON and area-summary CSV):

   ```bash
   python -m tools.coastal.reference_cases report --spec examples/coastal/paradip_reference_cases.yml
   ```

5. Retain compact evidence in a **new** directory (copies selected COGs, tables,
   identities, receipts and logs; bulk model NetCDFs remain in ignored scratch):

   ```bash
   python -m tools.coastal.reference_cases retain --spec examples/coastal/paradip_reference_cases.yml --destination docs/coastal/evidence/reference_cases_20261104
   ```

## Validation and manual review

`tests/test_coastal_reference_cases.py` checks exact target-increment suppression,
baseline constraints, null tide-only return periods, unchanged tide and static
inputs, the RP1 total peak, uniform complete forcing, mutation rejection, and
common-support depth/area accounting. Empty, all-NaN, single-point and extreme
finite inputs have explicit tests; invalid forcings raise errors.

Run the selected suite with the pinned solver environment configured as in the
coastal guide:

```bash
python -m pytest -q tests/test_coastal_pipeline.py tests/test_coastal_real_pilot.py tests/test_paradip_pilot.py tests/test_coastal_grid_diagnostics.py tests/test_coastal_validation_metrics.py tests/test_coastal_reference_cases.py
```

Manual review: verify all control/output checks; confirm effective RP100 levels
differ by exactly 0.189 m; inspect tide-only CSVs for null return period and
no-added-SLR labels; inspect solver completion logs and common-land/support
partitions; retain the failed native-grid and unresolved-reference flags.
New tests include `test_zero_added_slr_preserves_raw_levels_and_still_validates_ar6`
and `test_reference_waveforms_keep_tide_offset_and_total_rp1_peak`.

The final selected suite passed **204 tests**, including the three existing
synthetic real-solver executions and 21 reference-case tests. The latter include
an assessment regression using partial administrative coverage and a rejected
incorrect reference label. No full application-suite run is claimed. Upstream
NumPy/affine deprecation/runtime warnings and missing optional `getfattr`
messages remain in the logs; functional and raster checks pass. Ruff and
`git diff --check` pass. The required bounded `graphify update .` timed out after
30 seconds; the graph is not confirmed refreshed. README and MANIFEST were
updated; HANDOFF/BACKLOG were not changed.
The [test log](evidence/reference_cases_20261104/tests.log) and
[validation receipt](evidence/reference_cases_20261104/validation.json) retain
the exact commands, results and evidence checks.

Scientific acceptance remains incomplete. These cases quantify conditional
differences on the existing assumed inputs. They do not resolve forcing-source
disagreement, terrain accuracy, channel geometry, datum ties, historical skill,
water-budget closure or national feasibility. The next methodological priority
remains forcing qualification, then accessible terrain and channel experiments.
