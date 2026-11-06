# Paradip CDS retrieval preparation — CHG-0797

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

Prepared 2026-11-03 after committing CHG-0796 as `772351a`. Live public
CDS process, form, constraints and cost metadata were fetched. The isolated
HTTP client is installed; authenticated retrieval awaits local account setup.
**No retrieval job or hydrograph download has occurred.**

**Subsequent results:** [CHG-0798](paradip-cds-retrieval-results.md) records
successful authenticated downloads and regional source checks after the user
completed account configuration. The statements below describe the preflight
state at CHG-0797, not the latest acquisition status.

Evidence and exact candidate request JSON files are retained under
[cds_preparation_20261103](evidence/cds_preparation_20261103/).

## Correct request combinations

The dataset's overall variable list is broader than its reanalysis selection.
The live constraints show:

| Component | Experiment | Dataset version | Aggregation |
|---|---|---|---|
| Total water level and surge | `reanalysis` | `v3` | `hourly`, `10_min`, or `daily_maximum` |
| Tide | `historical` through 2014; `future` from 2015 | `v1` | `10_min` |
| Mean sea level | `historical` through 2014; `future` from 2015 | `v1` | `annual` |

No climate-model selection is used for these candidate requests. The general
form marks some conditional fields as required, but the actual constraints
govern which fields apply. A reanalysis-v3 request containing all four variables
would be invalid. The earlier assessment's broad description is corrected here.

V3 avoids the documented half-hour time shift in deprecated v2 hourly outputs.
The [provider documentation](https://cds.climate.copernicus.eu/datasets/sis-water-level-change-timeseries-cmip6?tab=documentation)
and [product guide](https://confluence.ecmwf.int/x/LiI7E) explain that the total
and tide-only simulations already contain annual sea-level changes referenced
to 1986–2005. Surge is their difference. Do not add AR6 changes to the original
total series without first reconciling this existing contribution. The separate
v1 annual field's compatibility with actual v3 files must be checked on retrieval.

## First window and transfer limits

Use **October 1999** for the first historical-event trial. IMD documents the
super cyclone's Paradip landfall on 29 October 1999 in its
[official cyclone FAQ](https://rsmcnewdelhi.imd.gov.in/images/pdf/faq.pdf).
This window is for retrieval and hydraulic preparation, **not an asserted RP100
event**, and does not replace the SSP585/2050 design-event objective.

Prepared requests include October total water level at hourly and ten-minute
resolution, October hourly surge, and annual 1999 mean sea level. Each matched
the live constraints and received HTTP 200 from the provider's anonymous cost
estimator: cost 1, limit 100. **Those are resource units, not bytes or money.**
They establish neither download size nor authenticated job success. The current
schema exposes no day, station or geographic-area filter, so selecting Paradip
does not make the provider's monthly archive regional.

Start with the hourly total-water-level request, inspect result metadata and
advertised size, and enforce a **256 MiB transfer cap** before downloading. If
the asset exceeds that cap or the size cannot be bounded, inspect supported
range/subset access or change the acquisition method. Do not automatically
download every candidate. Obtain ten-minute data after the first extraction
works and its size is reviewed. Hourly means can damp peaks, so an hourly
trial alone does not qualify a final design hydrograph.

## Account and client setup, in order

1. In the CDS website, log in and manually accept this dataset's CC-BY terms
   at the bottom of its [download form](https://cds.climate.copernicus.eu/datasets/sis-water-level-change-timeseries-cmip6?tab=download).
2. Follow the [official API setup](https://cds.climate.copernicus.eu/how-to-api).
   Save the configuration in the Linux/WSL home used by this repository:
   `/home/absthakur/.cdsapirc`. A Windows-home file does not configure the WSL
   session. Never put the token in chat, the repository or provenance records.
3. Verify configuration presence without printing its contents (read-only):

   ```bash
   python3 -c 'from pathlib import Path; p=Path.home()/".cdsapirc"; print("CDS config exists:", p.is_file()); assert p.is_file(), "Create the WSL CDS configuration first"'
   ```

4. The current session installed `cdsapi==0.7.7` into `/tmp/irt-cds-client`,
   without changing the geospatial environment. `pip check` passes. On a new
   session, create a separate Python 3.11 HTTP-client environment and install
   its recorded dependencies (writes the environment; downloads packages):

   ```bash
   python3.11 -m venv scratch/coastal/cds-client
   scratch/coastal/cds-client/bin/python -m pip install -r docs/coastal/evidence/cds_preparation_20261103/client-requirements.txt
   scratch/coastal/cds-client/bin/python -m pip check
   ```

5. Verify authenticated access and accepted licence; submit only the prepared
   first request. Retain job identifiers privately as needed for resume, but
   never publish API tokens or signed download URLs. Job completion, advertised
   size and capped download are subsequent steps, not results of this preflight.

## After retrieval

- Preserve native files and hashes; verify UTC times, units, masks, references,
  sampling and coordinate/station identifiers. Review nearby ocean-connected
  points; do not assume the statistics station identifier is the same as a
  time-series array index.
- Extract the event with adequate leading/trailing time for initialization and
  drainage. Check edge truncation; obtain an adjacent month only if necessary.
- Inspect annual mean fields and reconcile the event's existing sea-level term,
  DTU21's 1993–2012 surface and AR6's 1995–2014 baseline before adopting offsets.
  The incomplete gauge raw means remain unnecessary for this route. Source
  epoch compatibility and land-motion assumptions still require review.
- Keep the historical replay distinct from a proposed RP100 design event. A
  peak rescaling needs documented tide phase, surge shape, duration and
  sensitivity; it does not establish an observed or validated RP100 event.
- Continue marine-domain and channel-treatment review with the existing terrain,
  water masks and bathymetry. This preflight adopts no guessed channel depth.

**12 request/constraint checks passed**, including invalid all-variable
reanalysis combinations and the absence of a geographic subset field. These
checks plus dependency validation do not constitute a real-event solver test.
No pipeline code or model configuration changed.
