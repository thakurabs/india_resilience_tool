# Paradip hydrograph alternatives and the gauge-coverage question — CHG-0796

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

Assessed 2026-11-03 after commit `579b694` (CHG-0795). This assessment tests
alternatives to an unavailable distribution service; it does not adopt a new
design event or claim a real Paradip simulation. Compact retrieval evidence is
under [hydrograph_alternatives_20261103](evidence/hydrograph_alternatives_20261103/).
Native files remain in ignored `scratch/coastal/hydrograph_alternatives_20261103/`.

**Follow-up:** [CHG-0797 CDS preparation](paradip-cds-retrieval.md) verifies live
request combinations. The full catalogue exposes four variables, but reanalysis
v3 allows only total water level and surge; tide and annual means require separate
v1 selections. No authenticated time-series retrieval has yet completed.

## Why COAST-HG was considered, and why it is optional

COAST-HG conveniently packages an RP100 level with time-resolved tide/surge
events. That matches the requested deliverable and helps interpret the Climate
Central comparison. **4TU is a distribution service, not a model dependency.**
SFINCS accepts appropriately referenced boundary time series from other sources.
The current investigation does not make another 4TU download attempt.

## Alternatives actually checked

| Route | Result of this assessment | What it can supply |
|---|---|---|
| GTSM-ERA5-E statistics, Zenodo | Downloaded and opened the 9,652,424-byte NetCDF; inspected regional stations, units, references and RP100 | An alternative peak and fit interval, **not a hydrograph** |
| GTSM ERA5 reanalysis, Copernicus CDS | Live catalogue/download form inspected; reanalysis v3 offers 1950–2024, tide, surge, total water level and annual mean sea level; login and licence acceptance required; no local CDS credentials configured | Complete historical event sequences and their mean-level component; strongest next retrieval route |
| GESLA 4.1, UHSLC ERDDAP | Actual API queries succeeded: four Indian stations returned; no matching stations in 19–22°N, 85–88°E | Hourly/subhourly records elsewhere; no local Paradip record in this service |
| IOC sea-level monitoring | Station listing and service documentation inspected; neither Paradip nor Paradeep found in the inspected list; API registration required | Operational relative observations where available; documentation explicitly says vertical datums are unavailable |
| GLOSSIS through BlueEarthData | Provider currently announces that BlueEarthData is unavailable | Operational forecasts would be useful for a forcing trial, but would not establish an RP100 event |
| Deltares public GTSM THREDDS | Catalogue responds; inspected GTSMv4.1 directory contains tidal harmonic constituents | A potential astronomical-tide component; no complete tide-plus-surge event in that directory |

The GESLA Indian records returned were Cochin, Minicoy, Port Blair and
Vishakhapatnam. A distant gauge must not silently replace Paradip. GESLA licences
vary by contributing provider; public accessibility alone is not permission for
every intended use. Its global ERDDAP attributes also contain unspecified datum
information, so they cannot establish a local geoid transformation.

Primary sources:

- [GTSM statistics and CC BY 4.0 licence](https://zenodo.org/records/14671593).
- [GTSM methods, references and usage limitations](https://essd.copernicus.org/articles/18/5759/2026/).
- [CDS time-series download form](https://cds.climate.copernicus.eu/datasets/sis-water-level-change-timeseries-cmip6?tab=download).
- [CDS variables and baseline](https://cds.climate.copernicus.eu/datasets/sis-water-level-change-timeseries-cmip6?tab=overview).
- [GESLA download/API routes](https://gesla787883612.wordpress.com/downloads/),
  [provider licences](https://gesla787883612.wordpress.com/license/), and
  [ERDDAP metadata](https://uhslc.soest.hawaii.edu/erddap/info/global_hourly_gesla/index.json).
- [IOC service and datum limitations](https://www.ioc-sealevelmonitoring.org/service.php).
- [BlueEarthData service announcement](https://blueearthdata.org/).
- [Actual Deltares constituent directory](https://opendap.deltares.nl/thredds/catalog/opendap/deltares/GTSM/GTSMv4.1_tide/catalog.html).

### Downloaded peak: a candidate, not an accepted Paradip design level

The nearest statistics point to the study centre is station **18320** at
86.704°E, 20.288°N, about **5.98 km** away. Its RP100 best fit is
**1.42973 m above the dataset's detrended mean sea level**, with stored 5th–95th
fit estimates of **1.37358–1.44828 m**. These are extreme-value fit bounds, not
AR6 SLR quantiles or a complete error budget. Eight nearby points were retained
for review; nearest distance alone does not approve an offshore boundary location.

The actual file describes annual-mean removal, POT–GPD fitting with a 99th
percentile threshold and maximum likelihood estimation; the paper documents
72-hour declustering. It has no time axis or event duration. Its 75-year ERA5
record and fitted uncertainty do not account adequately for every rare cyclone:
the authors warn about storm-intensity underestimation, complex local coasts
and uncertain bathymetry. This candidate must not be presented as equivalent
to Climate Central's COAST-RP forcing or as a validated Indian cyclone RP100.
Changing peak methodology requires an explicit scenario/source label.

## Is 70% monthly gauge coverage a blocker?

**Not to the pilot as a whole, and not a reason to require a proprietary or
newly surveyed dataset.** It prevents treating the raw available-month means
as unbiased full-period datum/epoch corrections. Monthly observations also
cannot supply an event hydrograph, regardless of completeness.

There is no universal 70% cutoff being imposed here. A seasonal/trend model
could estimate a period difference from incomplete data, provided its sampling,
uncertainty, datum stability and sensitivity were checked. The raw means in
CHG-0795 did none of that and therefore were not adopted.

The actual requirement is a traceable relationship between terrain heights,
the forcing mean surface and the SLR baseline. For a screening pilot this can
use openly available model/altimetry references with documented uncertainty;
a complete local tide-gauge record is not mandatory. GTSM's separate annual
mean-sea-level variable can help distinguish its historical mean component
from the tide/surge event. That does not by itself place MSL above EGM2008.

An alternative offshore epoch-bridge route was tested against the NOAA AOML
DUACS SLA mirror. Smaller single-day and sparse-year requests returned actual
metre-valued data successfully, where the previous annual request had timed
out. A bounded full-period attempt returned four annual point files (1993,
1994, 1995 and 1997); the other 18 annual requests timed out. The retrieved
files contain 1,455 valid daily samples and some gaps. **Neither a complete
epoch difference nor a correction was calculated.** URLs, hashes and failures
are retained in the evidence; this remains a partially retrieved route. Such
geocentric offshore SLA can inform an epoch adjustment, but is **not local
relative sea level** and does not measure vertical land motion. No correction
is adopted just because HTTP succeeded or a numeric mean can be calculated.
[NOAA public product endpoint](https://erddap.aoml.noaa.gov/hdb/erddap/griddap/SEA_SURFACE_HEIGHT_1993_v3.html).

An undocumented vertical offset remains a blocker to an interpretable absolute
flood map. It does not prevent preparation, data retrieval or explicitly labelled
reference-sensitivity experiments. The distinct channel-bed uncertainty also
remains; obtaining a hydrograph will not resolve channel depths.

## Next route and acceptance checks

1. Use a free CDS account and accept this dataset's CC-BY terms locally. Keep
   credentials out of version control, chat and provenance output.
2. Verify the current API request generated by the provider for **reanalysis,
   version 3**, total water level, surge, tide and mean sea level. Confirm archive
   size and geographic download granularity before submitting: the inspected
   form selects months/years and does not expose a regional bounding box.
   Do not assume a one-point request or an inexpensive whole-coast download.
3. Retrieve a bounded event window, retaining source metadata, checksums and
   coordinate/station identifiers. Inspect actual datum/epoch definitions,
   missing samples, UTC timing and spacing. Daily maxima cannot replace a
   time-resolved event; ten-minute data are preferable for peak/shape review.
4. Select and document the design methodology. A historical event is not
   automatically RP100. Using its shape with an independently specified RP100
   magnitude needs explicit assumptions about tide phase, surge scaling,
   duration and representativeness. Alternatively use a documented parametric
   design hydrograph with duration/tide-phase sensitivity. HGRAPHER is an open
   construction method, not an independent provider of missing input records.
5. Reconcile mean-surface/epoch references before adding AR6 target-minus-baseline
   SLR once. Keep future storm statistics fixed only as an explicit assumption.
   Continue channel-treatment sensitivity and domain review independently.

No pipeline code, dependencies, model-ready forcing or scientific audit approval
changed. This is source qualification and retrieval evidence. **20 offline
artifact checks passed**, covering native-file size/hash, coordinates, units,
station identifiers, RP100/fit values and actual API results; no new solver run or
observational validation is claimed.
