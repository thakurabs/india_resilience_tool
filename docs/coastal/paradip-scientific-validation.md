# Paradip scientific validation execution — CHG-0801

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

**Scientific validation remains incomplete. No historical observational score
has been computed and no scientifically validated hazard map is available.**
This work qualifies access to independent observations, checks the existing
numerical evidence, implements tested metric functions, and prepares a concrete
data request. It does not substitute a source search or synthetic tests for a
successful historical hindcast. CHG-0799/0800 results and flags remain unchanged.

## Independent evidence actually checked

| Source | Qualification result | Permitted role now |
| --- | --- | --- |
| [Pandey et al. 2021](https://doi.org/10.1029/2020JC016810) | Phailin 2013 Paradip tide and storm-tide comparisons use INCOIS observations. Public linked archives contain cyclone tracks and river discharge; no gauge series was retrieved from them. The paper also demonstrates rainfall/river influence on regional flood extent. | Candidate-event and data-custodian lead; no borrowed skill score. |
| [INCOIS QC study](https://doi.org/10.1007/s10236-025-01760-w) ([provider PDF](https://incois.gov.in/documents/Reports/ResearchPublications/RP_2025_20251226171445.pdf)) | Native PDF retrieved and hashed. Its data-availability statement directs requests to INCOIS. | Confirms archive/custodian; plots are not native validation observations. |
| [Current Paradeep station](https://tsunami.incois.gov.in/TEWS/Link.do?function=tgChartNat&stationName=Paradeep&sensorName=RAD&timePeriod=1&flag=0) | Station `para`, 20.2667°N/86.7°E, reports radar/encoder data; inspected interface offers recent 1/7/30-day charts. Historical event series and absolute datum metadata were not obtained. | Confirms an operating observational source; not qualified historical data. |
| [INCOIS metadata](https://incois.gov.in/essdp/ViewMetadata?fileid=352145d5-ad4e-4472-a9f7-77a8d934ba6e) | Original XML retrieved; this installation's listed coverage starts 23 November 2010. Distribution format is unspecified. | Does not establish an October 1999 record. |
| [INCOIS ERDDAP tide search](https://erddap.incois.gov.in/erddap/search/index.json?page=1&itemsPerPage=1000&searchFor=tide) and earlier GESLA regional query | No matching dataset from the bounded query; earlier nearby GESLA query also returned no station. | Negative query evidence, not proof that no observations exist anywhere. |
| [Mendeley discharge archive](https://doi.org/10.17632/xyd7r5j8df.1) | Actual 15,883-byte XLSX retrieved; daily discharge columns for 1999/2013, units m³/s. The [other linked DOI](https://doi.org/10.17632/mdvzh7prjz.1) identifies cyclone tracks. The paper's reference labels reverse these DOI titles. | Supporting hydrological context, not sea level, channel bathymetry or coastal validation marks. |
| [Bhuvan cyclone observations](https://bhuvan-app1.nrsc.gov.in/disaster/usrtasks/cyclone/cyclone.php?uname=empty) | Phailin date-labelled inundation layers and Fani flood/damage map links found. Some Fani maps are in Puri/Balasore and post-date landfall. No qualified Paradip storm-surge-only observation raster acquired. | Candidate archive; native data, footprint, timing, observation masks and reuse terms need qualification. |
| [PSMSL Paradip](https://psmsl.org/data/obtaining/stations/1161.php) | Monthly data and local RLR/benchmark/chart-datum chain exist. They do not supply event-resolution observations or an ellipsoidal/geoid benchmark tie. | Reference audit context; no guessed absolute correction. |
| [DTU21 original methods](https://essd.copernicus.org/articles/15/4065/2023/) | Confirms mean-surface construction and epoch; inspected global documentation still does not settle the adopted permanent-tide bridge. | Existing unresolved-reference flag retained. |

Phailin is the strongest *conditional* historical candidate found because an
original study explicitly used local observations. It is not yet selected for
scoring: the actual record, datum tie, event coverage and independent inland
observations must qualify first. The published 0.22 m result belongs to that
study, not to IRT. No figure was digitized into invented precision.

The current station coordinates differ from the historic paper's 20.24°N,
86.64°E location. Installation identity, rounding and relocation must be checked;
the current zero must not be copied to a historical record by station name alone.

## Access and free-reuse limit

The [2023–24 INCOIS disclosure](https://incois.gov.in/documents/RTI/RTI%20Applications%20from%20%20April%202023-March%202024.pdf),
page 8, describes tide-gauge supply as request-based and chargeable. That is
historical policy evidence, not a current quotation or proof that a free research
waiver is unavailable. Access and public-tool reuse terms remain unconfirmed.
No purchase, provider outreach or form submission has been made.

The old request/contact URLs cited in the documents now return a missing-page
message with HTTP 200. The [current contact page](https://incois.gov.in/site/contactus.jsp)
has a Data Requests Enquiry route. A verified TLS error stopped direct retrieval
of one TEWS page in this environment; the page could be inspected through the
connected reader. TLS verification was not disabled.

The [ready-to-review request](paradip-validation-data-request.md) specifies event
windows, QC, benchmark/relocation history, nearby holdout stations, survey marks,
channel evidence and reuse terms. User/institutional records may also satisfy
the requirement if their provenance and independence can be checked. Free global
model inputs do not establish free access to local validation observations.

## Numerical and workflow review

The original 200→100 m native-input wet-area difference still fails the 10%
criterion. The frozen-input +2.97% control implicates input representation but
does not establish convergence of the native model or improve source accuracy.
The new numerical review also computes wet-land p90 depths from the exported
rasters using exact ROI area weights and the existing inverse empirical CDF.
See [numerical_review.json](evidence/scientific_validation_20261103/numerical_review.json).
Recompute this review from the verified existing runs (reads native outputs,
writes a new evidence JSON, refuses overwrite; no download or simulation):

```bash
python -m tools.coastal.validation_metrics review-numerics --spec examples/coastal/paradip_experiment.yml --output scratch/coastal/numerical_validation_review.json
```

A complete inflow/outflow/storage budget has not been verified; no volume pass
is claimed from solver completion alone. Full admin polygons still carry
partial-coverage flags; pilot statistics do not represent entire districts.
The inspected baseline has only map NetCDF output with water levels/depths,
not a boundary-flux/storage budget series; see
[available_solver_variables.json](evidence/scientific_validation_20261103/available_solver_variables.json).
Measured ROI wet-land p90 depth is 0.5702 m at 200 m, 0.5808 m at 100 m, and
0.5742 m in the 20 km envelope. The grid/domain differences (0.0106/0.0040 m)
are below the protocol's 0.15 m limit. This depth check passes while the native
grid area check fails; neither conclusion replaces the other.

The current scenario validator supports SSP245/585 for 2030/2050/2070 design
events. **A historical hindcast mode has not yet been implemented/tested.**
After observations qualify, it must preserve observed historical forcing,
historical clock and initial/reference conditions, without a future AR6 increment
or RP100 relabelling. Merely shifting dates on the present 2050 design event
would not constitute a historical validation run.

Source-scale geometry/subgrid development remains necessary for the numerical
issue, but cannot recover missing observations, establish a datum transformation
or by itself satisfy a held-out validation gate.
Historical morphology also needs checking: the present WorldCover layer is
from 2021 and the acquired terrain/channel representation is not established
as a reconstruction of 2013 or 1999. Changed embankments, port dredging, land
cover and channel mouths must be documented or bounded; using modern surfaces
in a historical run is an additional assumption, not an automatic validation.

## Implemented observation-scoring functions

`tools/coastal/validation_metrics.py` provides `gauge_scores`, `depth_scores`,
`extent_scores` and `error_scores`. These are library functions, not automatic
model/observation ingestion or scientific approval. Call them only after fixing
the event, observation quality mask, source/CRS/datum/units, independence,
calibration/holdout split and prediction extraction. A paired CSV alone does
not prove any of those qualifications.

- Gauge inputs use explicit timezones and a fixed regular event grid. Missing
  rows and rejected QC flags reduce coverage. No gap interpolation, offset
  fitting, demeaning or time shifting is performed. Peak comparisons use each
  full valid series so removing unpaired rows cannot hide a simulated peak.
- Depth marks require unique IDs and spatial coordinates, nonnegative depths,
  at least 20 paired samples and representation of wetland, settlement and
  floodplain classes. Datum/ground-level and independence checks remain external.
- Extent inputs must already be aligned 0/1/NaN arrays with exact pixel-area
  weights, excluding permanent water and unreliable observations beforehand.
  NoData is not dry. Scores report hit/miss/false-alarm areas and CSI/POD/FAR.
  Empty/all-dry comparisons remain incomplete. A preselected qualified
  observation mask must be fully modelled for the helper to return PASS;
  otherwise it returns INCOMPLETE alongside the available scores. This is an
  explicit conservative missing-support rule, not a new universal skill standard.
- Gauge/depth/extent thresholds follow [pilot-validation.md](pilot-validation.md).
  A metric PASS is conditional on those inputs and does not grant scientific
  signoff or remove any model quality flag.

Observation-error p90 uses NumPy's linear percentile on paired absolute errors;
the numerical wet-land depth p90 above uses the existing area-weighted inverse
empirical CDF. These summarize different quantities and are documented separately.

For a qualified gauge table with columns `time,observed_m,simulated_m,qc`:

```python
import pandas as pd
from tools.coastal.validation_metrics import gauge_scores

observations_and_predictions = pd.read_csv("qualified_phailin_gauge_pairs.csv")
scores = gauge_scores(
    observations_and_predictions,
    start="2013-10-11T00:00:00Z",
    stop="2013-10-15T00:00:00Z",
    cadence_seconds=3600,
)
print(scores)
```

This example requires actual qualified paired data; that file is **not supplied**.
No example value or synthetic score is presented as an observed Paradip result.
Tests cover known errors, missing/all-NaN/single-point/extreme inputs, invalid
clocks/values, coverage, QC, peak concealment, duplicate depth marks, area-weighted
extent scores and unknown/dry handling. Run:

```bash
python -m pytest -q tests/test_coastal_validation_metrics.py
```

The final selected coastal suite passed **183 tests**, including 27 new metric
tests and the three existing synthetic solver executions. No new real historical
hindcast was executed. Ruff and whitespace checks passed. The original
validation protocol is unchanged; README and MANIFEST were updated. A bounded
knowledge-graph refresh timed out after 30 seconds; MANIFEST supplies the current map.

## Gate disposition and next actions

[Scientific gate review](evidence/scientific_validation_20261103/scientific_gate_review.json)
records the current evidence and outstanding requirements. Observational metric
values are null because no qualified observations or historical prediction
case is available. A failed numerical gate and incomplete observation/reference
gates prevent scientific acceptance. The protocol is unchanged; insufficient
evidence is not relabelled a pass.

1. Obtain existing archived observations and reuse/datum metadata through an
   authorized institutional record or provider request; do not assume free access.
2. Qualify the historical event, independent observation locations and coastal
   observation mask; freeze the calibration/holdout split and scoring windows.
3. Resolve the vertical bridge and observed geometry/uncertainty; improve the
   source-scale representation and demonstrate numerical/domain adequacy.
4. Implement/test the historical mode and observation extraction, then execute
   the actual hindcast and score held-out observations using the frozen gates.
5. Investigate failures, document uncertainty and obtain written coastal-science
   review. Review future assumptions separately before promoting a future map.

Steps 1–5 are not claimed complete. Existing observations may reduce the survey
burden; missing public data must not force an invented correction, a proprietary
model dependency or a silent expansion into compound-flood modelling.
