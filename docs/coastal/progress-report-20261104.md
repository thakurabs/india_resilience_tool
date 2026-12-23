# IRT coastal inundation pilot: progress and findings

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

**Report date:** 4 November 2026  
**Coverage:** HydroMT–SFINCS work through CHG-0801, with recommendations discussed subsequently  
**Evidence snapshot:** `add_flood_depth@d3cb2b7`  
**Report change:** CHG-0802 — documentation only

**Subsequent CHG-0807 follow-up (5 November 2026):**
The [domain-expansion diagnostic](paradip-domain-diagnostics.md) completes four
new real solver runs, three with accepted outputs and one rejected for invalid
negative depths. The high-level 32→40 km pair meets its numerical screens;
DeltaDTM 24→40 km fails both, and its 32 km output remains rejected. The campaign
now has 26 completed real solver executions and 25 accepted output packages.
Domain/boundary adequacy and scientific validation remain unresolved.

**Subsequent CHG-0804–0806 follow-up (5 November 2026):**
The [priority follow-up](paradip-priority-followup.md) completes eight additional
real simulations (22 retained campaign runs total): a bounded numerical
water-level ladder, a matched DeltaDTM terrain case and isolated assumed-bed
depth tests. The withheld pixel-depth interpolation fails its flooded-area
screen. DeltaDTM and assumed-bed alternatives show substantial sensitivity;
wet physical-domain edges require renewed boundary/domain tests. No replacement
RP100, preferred terrain or scientific signoff is adopted. This dated addition
does not rewrite the original evidence or failed gates below.

**Subsequent CHG-0803 follow-up (4 November 2026):**
The [matched reference experiment](paradip-reference-cases.md) has now completed
three additional real simulations on the original 200 m baseline geometry.
No-added-SLR RP100, tide-only and RP1 inundate 5.34, 0.28 and 1.38 km²,
respectively. The existing +0.189 m RP100 case inundates 13.48 km²; its added
flooding on common valid land is 7.08 km², with a separate 1.06 km² of wet gained
valid output support. The retained campaign now contains 14 real-data runs.
These are screening/sensitivity results. The source-forcing disagreement,
terrain/channel uncertainty and original failed native-grid gate remain open.
The body below and printable CHG-0802 HTML retain their original evidence scope
through CHG-0801; the linked follow-up contains the new results and qualifications.

## 1. Executive assessment

IRT now has an implemented, documented and functionally tested coastal
inundation pipeline. It prepares HydroMT-SFINCS models, executes a pinned real
SFINCS solver, exports maximum land-inundation depth and extent rasters, and
calculates block/district statistics directly from raster pixels. A small
synthetic coast and a bounded real-data Paradip experiment have both executed.

The retained real-data campaign comprises **11 completed SFINCS simulations**:
ten initial sensitivity cases and one controlled refinement case. The latest
selected coastal test suite records **183 passing tests**. These establish
functional behaviour and numerical diagnostics, not observational accuracy.

**Scientific validation is incomplete.** The original native-grid inundation-area
check failed. Absolute vertical references and unsupported channel beds remain
explicit assumptions. No qualified historical observation dataset has yet been
used to score an IRT hindcast, and no scientific signoff has been issued.

The principal finding is actionable: the large change between independently
prepared 200 m and 100 m models is strongly associated with input representation.
Holding the coarse input surfaces fixed while refining the solver changes
inundated area by only **+2.97%**, compared with **−46.07%** when inputs are rebuilt.
This supports improving consistent terrain/channel representation before further
large simulations. It does not establish which model is physically accurate.

## 2. Objective and scope

The original requirement was a reproducible coastal pilot producing an IRT-ready
maximum-depth raster and corresponding block/district tables. Functional testing
with actual SFINCS execution was required; a production-scale simulation and
observational validation were explicitly outside initial acceptance.

The implementation targets Paradip, Odisha, and keeps physical coastal
connectivity separate from administrative reporting boundaries. The initial
future scenario is SSP5-8.5, representative year 2050, median regional relative
sea-level rise and RP100 coastal forcing. Configuration supports SSP2-4.5 and
SSP5-8.5 with representative years 2030, 2050 and 2070. Actual real-data simulation
evidence so far covers the initial SSP5-8.5/2050 scenario; all combinations have
not been run with production inputs.

Rainfall and river discharge remain possible extensions. Compound flooding,
national execution and dashboard publication have not been implemented in this
pilot campaign. The longer-term requirement is freely reusable, practically
available data and a workflow that can scale to the Indian coast.

## 3. Work completed

| Workstream | Delivered work | Current qualification |
| --- | --- | --- |
| Software environment | Isolated conda-forge environment; explicit Linux package lock; verified official solver image/binary | Tested on Linux AMD64/WSL2; fresh native-input procurement is still needed on a new machine |
| Core pipeline | Independent validation, preparation, execution and postprocessing stages | Functional implementation complete |
| Input contracts | File existence, source citations, raster units/grids/CRS, vertical references, forcing timing/completeness and invalid values | Automated checks; unresolved transformations cannot silently become resolved |
| Model preparation | Physical coastal connectivity, terrain/roughness/marine grids, full event forcing and coast-connected initial state | Tested; real geometry and datum assumptions remain flagged |
| Scenario support | Regional AR6 normalization and target-minus-baseline SLR handling | Functional checks across configured scenarios/years; initial real scenario executed |
| Outputs | Depth, extent and validity COGs; block/district CSVs; logs and provenance | Actual solver-to-raster-to-table execution demonstrated |
| Source qualification | Retrieved and inspected native terrain, bathymetry, land cover, mean-surface/geoid, coastal water levels and AR6 inputs | Source identity recorded; download success does not establish local accuracy |
| Paradip experiments | Ten sensitivity simulations and one frozen-input control | Completed as explicitly exploratory experiments |
| Reference comparison | Captured Climate Central settings/screenshot and prepared comparison panels | Qualitative only; no georeferenced reference raster or accuracy score |
| Scientific-validation preparation | Protocol, source-access assessment, scoring functions and unsent data-request draft | No historical observational pass claimed |

Core preparation uses **HydroMT-SFINCS 1.2.1 / HydroMT 0.10.1** and the verified
**SFINCS 2.3.0 mt Faber** solver. Exact native dependencies and executable hashes
are retained. No geo packages were added to the main IRT application environment.

The core commands are `validate`, `prepare`, `run` and `postprocess` in
`tools/coastal/pipeline.py`. The real-data adapter and grid diagnostic add
configuration-driven experiment preparation, execution/resume and reporting.
The pipeline remains an offline workflow; it does not publish an IRT metric.

## 4. Data obtained and preparation decisions

| Input | Source used or investigated | Preparation / remaining limit |
| --- | --- | --- |
| Land terrain | GEDTM30 v1.2 predicted bare-earth terrain | Uses the stated EGM2008 reference; provider water excluded before land averaging; local accuracy unverified |
| Bathymetry | GEBCO2026 elevation and type-identifier windows | Native support checked; unsupported connected water uses assumed 2/5/10 m beds in sensitivity cases |
| Water classification / roughness | GEDTM provider mask and ESA WorldCover 2021 | Coast-connected water classification; published HydroMT WorldCover Manning mapping; no local calibration |
| Mean-surface/geoid bridge | DTU21 mean sea surface and EGM2008 geoid window | Nominal bridge and epoch adjustment documented; permanent-tide and local reference issues unresolved |
| Coastal time series | Copernicus CDS/GTSM total levels, surge residual and annual mean fields | Complete five-day ten-minute source window acquired; historical mean separated explicitly |
| Return level | COAST-RP authors' HGRAPHER repository, pinned revision | RP100 magnitude retrieved independently of 4TU; paired with a prescribed complete event shape |
| Future relative sea level | NASA/IPCC AR6 regional projections | Paradip location 1161; initial median SSP5-8.5/2050 increment is +0.189 m relative to 1995–2014 |
| Administration | IRT canonical LGD block/district polygons | IDs/full polygons retained; partial model coverage reported |
| Independent observations | INCOIS, PSMSL, GESLA, published studies and NRSC/Bhuvan archives assessed | Historical gauge/datum, depth-mark and coastal-extent datasets not yet qualified for scoring |

4TU access difficulties did not become a software dependency. Alternative
retrieval routes supplied the data needed for the exploratory forcing. The
available COAST-RP magnitude at station 18320 is 1.534 m above SLR-free local
MSL; it is not itself a hydrograph.

The complete design event uses a tide-dominated estimate from the acquired
October 1999 total/surge/annual fields plus a prescribed compact cosine surge.
The baseline surge has 36-hour support; duration and phase are varied explicitly.
Only the surge is scaled to the specified total peak. Regional SLR is then
added consistently. Future storm statistics are assumed stationary.

This constructed scenario is neither a reproduction of the published COAST-HG
event shapes nor a historical hindcast. Its arbitrary simulation clock does not
change its future design-scenario interpretation. Numerical datum perturbations
are stress tests, not confidence intervals or a resolved datum transformation.

## 5. Paradip simulation campaign and results

The physical model envelope is approximately **24 × 24 km**, centred on
86.65°E, 20.27°N in EPSG:32645. The comparison uses a separate **15 × 15 km
reporting square**, covering 225 km². Baseline resolution is 200 m; the native
refinement case uses 100 m. Existing marine water is excluded from land statistics.
The inundation threshold is **depth ≥0.10 m**.

All areas below refer to inundated land inside the reporting square.

| Initial sensitivity case | Inundated area, km² | Change from baseline |
| --- | ---: | ---: |
| Baseline, 200 m | 13.48 | — |
| Assumed channels 2 m | 5.30 | −60.68% |
| Assumed channels 10 m | 13.82 | +2.52% |
| Datum perturbation −0.20 m | 5.02 | −62.76% |
| Datum perturbation +0.20 m | 18.56 | +37.69% |
| Short surge, 18-hour support | 12.30 | −8.75% |
| Long surge, 72-hour support | 13.80 | +2.37% |
| Surge phase shifted +6 hours | 13.36 | −0.89% |
| Native input preparation at 100 m | 7.27 | −46.07% |
| Smaller 20 km envelope | 14.00 | +3.86% |

The area refinement criterion of 10% failed. The envelope sensitivity screen
met its separately predeclared 5% limit. The finest-tested candidate therefore
retains `GRID_NOT_CONVERGED` and the unresolved-reference/assumed-bed flags.

At 100 m, reporting-square valid land is **99.09 km²** and inundation is
**7.27 km²**, or **7.337% of valid land**. These are exploratory model results,
not an accepted estimate of Paradip's flood hazard.

### Controlled refinement: the eleventh simulation

Each coarse input pixel was divided into four 100 m pixels without changing
terrain values, roughness, land/water classification or gaps. Effective forcing,
SLR, active support and outer bounds were checked. Discrete boundary-cell centres
and widths necessarily change during refinement.

| Input surfaces / solver grid | Inundated area, km² |
| --- | ---: |
| Native 200 m / 200 m | 13.48 |
| Frozen 200 m / 100 m | 13.88 |
| Native 100 m / 100 m | 7.27 |

The frozen-input control changes area by **+2.97%**, meeting its 10% screen.
Changing the input representation on the same 100 m solver spacing changes
area by **−47.62%**. Shared source-land elevations change by 0.329 m on average
in absolute terms, and roughness changes over 17.64 km². This implicates input
representation as a major contributor; it does not uniquely identify channel
width, terrain averaging or roughness as the cause.

![Controlled refinement comparison](evidence/grid_attribution_20261103/controlled_refinement.png)

Wet-land p90 depths are 0.5702 m at 200 m and 0.5808 m at native 100 m. Their
0.0106 m difference passes the protocol's 0.15 m depth criterion. Stability of
this summary statistic does not establish stability of flood extent or of
individual pixel depths. A complete water-volume budget remains unverified.

## 6. Outputs, statistics and missing-data treatment

The delivered output package contains:

- `max_depth_m.tif`: maximum-over-event inundation depth above ground, metres.
- `inundation_extent.tif`: extent at the configured threshold.
- `depth_validity.tif`: distinguishes valid depth from censored shallow maxima.
- `blocks.csv` and `districts.csv`: identifiers, scenario/year/RP/SLR quantile,
  valid/inundated land area, inundated percentage, and wet-land mean, median,
  p90 and maximum depth, with coverage and quality flags.
- Source/model/software/configuration hashes, processing provenance and run logs.

District statistics use direct raster/polygon intersections. District percentages
are not averages of block percentages. Administrative tables cover the **whole
physical model support**, whereas the area results above cover the reporting
square; the two totals must not be interchanged. Full polygons retain partial-
coverage flags and do not describe complete district exposure.

Valid dry land exports as zero. Invalid/unmodelled land and existing marine
water are excluded from valid land depth statistics. The solver can suppress
maxima below its 0.01 m recording threshold. All-step wet-duration information
distinguishes genuinely dry cells from shallow wet cells with censored maxima;
the latter export as flagged NoData rather than guessed depths. Consequently,
those cells also reduce valid coverage. A bounded, explicitly configured
numerical negative-depth tolerance retains raw diagnostics; exported depths
remain nonnegative.

## 7. Testing and reproducibility evidence

| Verification milestone | Recorded outcome |
| --- | --- |
| Original synthetic functional test | 34 tests; real solver execution; independently runnable stages; environment recreated from lock |
| Review fixes | 108 tests after stricter metadata, units and event-output interval checks |
| Ten-case real-data campaign | 134 tests; 161 output checks; 16 additional retained candidate-package checks |
| Controlled refinement | 156 tests; seven input invariants; 15 diagnostic output checks |
| Latest coastal suite | **183 tests**, including 27 observation-metric tests and three synthetic solver executions |

These are successive test-suite totals and distinct check groups; they must not
be added together as independent test counts. Eleven is the number of retained
real-data campaign runs, not the cumulative number of every solver invocation
during development and testing.

Coverage includes missing/invalid inputs, incompatible units/CRS/references,
incomplete forcing, SLR baseline subtraction, output georeferencing/COG layout,
nonnegative depths, dry/NoData handling, threshold behaviour, direct raster/admin
area reconciliation, frozen-grid invariants, QC/time handling, peak errors and
area-weighted extent metrics. Logs retain upstream warnings. The main IRT
application suite was not run in the isolated coastal environment.

This report compiles existing evidence. No new simulation or scientific scoring
was executed for its preparation. Native archives and full model NetCDFs remain
in ignored scratch; compact selected COGs, tables, source/solver receipts and
logs are retained in the repository. A fresh replay needs the locked environment,
verified solver and acquired native inputs. Previous graph-refresh attempts
timed out; current navigation is documented in README/MANIFEST.

## 8. Climate Central comparison

The reference screenshot records the same nominal SSP5-8.5/2050/median/RP100
settings. Its terrain, MHHW conventions and connected-screening method differ
from this dynamic model, and its framing is not georeferenced to the model grid.
Visual review shows more widespread inland exposure in the reference. Agreement
has not been established; no overlap, reference-area or depth-accuracy metric
has been computed from the screenshot.

A separate connected peak-level screening calculation using **our own terrain
and water level** gives 20.06 km², versus the dynamic native-100 m result of
7.27 km². This illustrates a method difference and is not a measurement of
Climate Central's published map.

## 9. Scientific-validation status

| Gate | Disposition / evidence needed |
| --- | --- |
| Absolute vertical references | Incomplete: permanent-tide conventions, local MSL/chart/geoid ties, epochs and land-motion handling |
| Terrain/channels | Incomplete: independent local accuracy, barrier/channel geometry, bed evidence and historical morphology |
| Native-grid area convergence | Failed: approximately 46% change; frozen-input control does not remove this failure |
| Wet-land p90 depth sensitivity | Passed for the tested design cases; not observational depth validation |
| Domain/boundary adequacy | Partial evidence from 20/24 km comparison; historical boundary suitability not established |
| Water-volume conservation | Complete inflow/outflow/storage budget not verified |
| Historical hindcast | Not implemented/tested; core scenario validation currently supports future design cases |
| Gauge / maximum-depth / extent skill | Incomplete: no qualified independent dataset scored |
| Future assumptions and signoff | Specialist review and written scientific signoff outstanding |

Phailin 2013 is a conditional validation candidate because published local
gauge comparisons used INCOIS records. The public research archives inspected
contain tracks/discharge, while the underlying gauge series and benchmark
history have not been obtained. INCOIS documents request-based access; free
access, redistribution and derived-product terms need confirmation. Monthly
PSMSL records and distant gauges cannot substitute for local event observations.

Regional satellite flood maps also contain rainfall/river effects. A qualified
coastal observation footprint and timing are needed before scoring this
coastal-only model. Modern terrain/WorldCover cannot silently be treated as a
reconstruction of historical channels, dredging or embankments. No observations
were invented by digitizing figures, and no published skill score is attributed
to IRT. A detailed data request is prepared but has not been sent; no fees have
been accepted.

## 10. Recommended continuation

The functional phase is complete. The scientific phase should proceed from
available observations and the claims they can support:

1. Establish actual access, datum/benchmark history and reuse rights for a
   historical event. Screen two or three Indian candidate sites if Paradip
   cannot provide a feasible validation dataset.
2. Select the event/site and freeze observation-quality masks, coastal scope,
   calibration/holdout data and acceptance criteria before scoring.
3. Implement historical-mode forcing/reference handling and observation-point
   extraction; enable diagnostics sufficient to examine a complete water budget.
4. Improve consistent source-scale terrain/channel representation, testing
   subgrid storage/conveyance while preserving barriers and channel bends.
   Repeat numerical/domain checks with common inputs and forcing references.
5. Execute and independently score the historical hindcast. Report water-level,
   extent and depth validation separately. Missing depth marks leave depth
   validation incomplete even if another component performs well.
6. Review future assumptions and uncertainty before returning to operational
   SSP/year/RP products. National use will require evidence across representative
   coastal settings; one pilot does not establish pan-India reliability.

These are recommendations, not completed experiments or an approved change in
site/scope. A separate openly observed international benchmark could help test
the workflow while Indian data access is resolved; it would not establish Indian
site accuracy. The stack remains a candidate; evidence and accessible inputs
should determine its final configuration and suitability.

## 11. Evidence and delivery index

| Material | Location |
| --- | --- |
| Software setup and independent stages | [Coastal operator guide](README.md) |
| Original functional execution | [Functional test](functional-test.md), [review fixes](review-fixes.md) |
| Native-source assessment | [Source qualification](paradip-source-qualification.md), [terrain/reference audit](paradip-input-reconciliation.md) |
| Hydrograph alternatives and actual retrieval | [Alternatives](paradip-hydrograph-alternatives.md), [CDS retrieval results](paradip-cds-retrieval-results.md) |
| Real-data methods and ten simulations | [Experiment](paradip-experiment.md), [sensitivity CSV](evidence/paradip_experiment_20261103/sensitivity_summary.csv) |
| Reference/model map panels | [Comparison HTML](evidence/paradip_experiment_20261103/comparison.html) |
| Selected exploratory outputs | [Depth COG](evidence/paradip_experiment_20261103/candidate_outputs/max_depth_m.tif), [blocks](evidence/paradip_experiment_20261103/candidate_outputs/blocks.csv), [districts](evidence/paradip_experiment_20261103/candidate_outputs/districts.csv) |
| Controlled refinement | [Methods/results](paradip-grid-diagnostics.md), [diagnostic JSON](evidence/grid_attribution_20261103/grid_attribution.json) |
| Scientific assessment | [Execution record](paradip-scientific-validation.md), [gate review](evidence/scientific_validation_20261103/scientific_gate_review.json), [latest test log](evidence/scientific_validation_20261103/tests.log) |
| Data request and validation criteria | [Unsent request](paradip-validation-data-request.md), [validation procedure](pilot-validation.md) |

The latest three delivery commits are `80c5ca2` (real-data pilot), `9ab5f5f`
(controlled grid attribution) and `d3cb2b7` (scientific evidence qualification and
scoring). Report preparation does not change model methods, observations,
acceptance criteria, scientific flags or the status of any historical evidence.
