# India Resilience Tool (IRT)

The India Resilience Tool is a Streamlit dashboard for exploring climate-risk metrics across admin geographies:

- **Admin**: district and block

IRT combines processed climate-model outputs, boundary layers, rankings, trends, and details views into a single exploration workflow. The current dashboard supports admin map/rankings/details flows, while retaining hydrology context and related basin/sub-basin highlighting for district/block units.

![Python](https://img.shields.io/badge/python-3.10+-blue.svg)
![Streamlit](https://img.shields.io/badge/streamlit-1.51.0-red.svg)
![License](https://img.shields.io/badge/license-MIT-green.svg)

## Current capabilities

### Core dashboard
- Opens directly into the individual-metric map/rankings/details workflow. Composite scores and their former build machinery are retired.
- A top-level `Read the Docs` view renders the individual-metric Technical Guidance Note.
- Level selector: `District` / `Block`
- Ribbon-driven metric selection:
  - domain
  - metric
  - scenario
  - period
  - statistic
  - map mode
- Top-level taxonomy:
  - a single `Climate Hazards` pillar collects all UI-navigable domains, including the JRC `Riverine Flood` flood-depth domain
  - exposure and groundwater domains (population, rural facilities, built-up, agricultural LULC, groundwater assessment) are retained in the registry so their data-prep pipelines keep resolving, but are hidden from UI pillar navigation
- Retained offline groundwater preparation (excluded from dashboard selection):
  - district-only metrics from the 2024-2025 GEC workbook
  - Stage of Ground Water Extraction
  - Net Annual Ground Water Availability for Future Use
  - Annual Extractable Ground Water Resource
  - Ground Water Extraction for All Uses
  - fixed snapshot semantics: `snapshot`, `2024-2025`
- Population exposure preparation and reference overlay (metric domain hidden from navigation):
  - Total Population on district and block units
  - Population Density on district and block units
  - fixed snapshot semantics: `snapshot`, `2025`
  - optional `Reference overlays` sidebar section in admin district/block views can display a binned `Population exposure (2025)` raster overlay
  - the dashboard runtime reads only exported population overlay PNG/metadata artifacts, not the raw population TIFF
- Rural facilities preparation and reference overlay (metric domain hidden from navigation):
  - Total, agro, education, health, and service rural facility counts on district and block units
  - matching per-100k people rates using the 2025 population denominator masters
  - fixed snapshot semantics: `snapshot`, `2019-2021`
  - optional `Reference overlays` sidebar section in admin district/block views can display category-selectable rural facilities density artifacts
- Built-up area preparation and reference overlay (metric domain hidden from navigation):
  - Built-up Area and Built-up Area Share on district and block units
  - fixed snapshot semantics: `snapshot`, `Current`
  - source raster contract: `IRT_DATA_DIR/built_up_area/Cleaned_India_Built_Surface_WGS84.tif`
  - optional `Reference overlays` sidebar section in admin district/block views can display the display-only built-up area raster overlay
  - the dashboard runtime reads only exported built-up overlay PNG/metadata artifacts, not the raw TIFF
- Agricultural LULC preparation and reference overlay (metric domain hidden from navigation):
  - Agricultural LULC Area and Agricultural LULC Share on district and block units
  - fixed snapshot semantics: `snapshot`, `Current`
  - source raster contract: `IRT_DATA_DIR/lulc/LULC_2_Agri.tif`
  - optional `Reference overlays` sidebar section in admin district/block views can display the display-only agricultural LULC raster overlay
  - the dashboard runtime reads only exported LULC overlay PNG/metadata artifacts, not the raw TIFF
- JRC flood-depth onboarding:
  - state-scoped district and block metrics under `Climate Hazards -> Riverine Flood` for any state whose JRC masters have been built and published
  - RP-100 can be rebuilt from a strict `source_manifest.json` that points to aligned 3-arc-second `RP100_depth.vrt` and `RP100_tile_coverage.vrt` sources; strict mode keeps missing source coverage as no-data while treating covered `-9999`/zero/non-positive depth as dry support
  - selectable dashboard metrics: `RP-100 Flood Depth` and `RP-100 Flood Extent`
  - derived `RP-100 Flood Extent` persisted from the RP-100 depth layer as the share of total polygon area covered by positive depth
  - retained offline builder outputs include RP-10/50/500 depth and `Flood Severity Index (RP-100)`; these metrics are excluded from dashboard selection and routine optimized publication
  - fixed snapshot semantics: `snapshot`, `Current`
  - block depth values use flooded-cell `p95` depth; district depth values use flooded-area-weighted means of child block flooded-cell `p95` depths
  - extent is stored as a `0-1` fraction, displayed as a percent, and uses total-polygon-area semantics at both block and district levels
  - optional `Reference overlays` sidebar section in admin district/block views can display the RP-100 flood-depth raster as a display-only overlay
  - the dashboard runtime reads only exported overlay artifacts, not the raw `RP100_depth.tif`
- The Aqueduct Water Risk Atlas is available as an [offline workflow](docs/aqueduct_onboarding_methodology.md#command-reference)
  for basin/sub-basin and district/block processing. Its metrics are outside dashboard
  selection and the dashboard build (CHG-0881).
- Map view and rankings table for district and block levels
- Fine-grain performance guards:
  - `Admin -> Block` requires a selected state before rendering map or rankings
  - nationwide overview remains available at `District`
- Right-side details panel with:
  - risk or metric summary
  - trend over time (when yearly source files exist)
  - scenario comparison (when the metric supports it)
  - case-study export for admin single-unit flows

### Portfolio support
- Implemented for **district** and **block**

### Hydro context support

The navigable Hydro spatial family (basin/sub-basin map, rankings, details, and portfolio views) has been removed; the dashboard is now **admin-only** (district and block). Hydrology is retained purely as *context* for admin district/block units — a Hydrological Context card, a dominant-basin outline overlay, an optional river overlay, and polygon crosswalk context. The offline basin/sub-basin climate compute pipeline and its `master_metrics_by_basin.csv` / `master_metrics_by_sub_basin.csv` hydro masters have likewise been retired.

- Canonical hydro boundaries (drive the admin basin-outline overlay and crosswalk context):
  - `basins.geojson`
  - `subbasins.geojson`
- Optional river overlay:
  - uses `river_network_display.geojson`
  - available in admin district/block views when a district is selected and the river artifact carries district attribution
  - exposed through the shared `Reference overlays` sidebar section and off by default
- Offline river topology artifacts:
  - `river_reaches.parquet`
  - `river_nodes.parquet`
  - `river_adjacency.parquet`
  - `river_topology_qa.csv`
  - `river_missing_assignments.csv`
  - `river_missing_assignments.geojson`
  - hydro details can use `river_reaches.parquet` for a compact river summary when present

### Crosswalk support
- Canonical crosswalk artifacts:
  - `district_subbasin_crosswalk.csv`
  - `block_subbasin_crosswalk.csv`
  - `district_basin_crosswalk.csv`
  - `block_basin_crosswalk.csv`
- Current dashboard use:
  - district and block details show **Basin context** and **Hydrology context**
  - related-unit highlight overlay on the map
  - hydro admin-context drill-down defaults to districts, with blocks available as an optional drill-down

### Explicitly not implemented yet
- Weighted admin ↔ hydro metric transfer
- River-network crosswalks or topology-aware routing

Long-lived deferred work and shelved follow-ups are tracked in `docs/BACKLOG.md`.

## Standalone early warning pilot

The [consolidated EWS discussion note](early_warning/DISCUSSION_NOTES_20261112.md)
records the three-site demo priority, forecast experiment findings, daily
download estimates and deferred ingestion/retention decisions (CHG-0843).
The demo page (CHG-0844–0849) opens on a Today tab that ranks all 36 active
Re Sustainability units on one current forecast and shows community maps for the
top five; the 2024 replay keeps its three sites. Build steps are in the
[pilot README](early_warning/README.md#dashboard-current-forecast-and-emails).

The separate [rainfall early warning pilot](early_warning/README.md) registers
all six active sites from `IWM_Site_ID.xlsx` (CHG-0832). Its saved historical data
currently cover three sites; the page explicitly marks the remaining forecasts
as unavailable. It runs in its own WSL environment and does not import the IRT
dashboard. The [provider access review](early_warning/PROVIDER_ACCESS.md) records
ECMWF service terms and subset options for rainfall observations and forecasts.
The [qualification results](early_warning/QUALIFICATION_RESULTS.md) record
30 matching NCAR CMORPH point checks, a prepared TIGGE extraction awaiting ECDS
setup, and a separate six-site GFS guidance snapshot (CHG-0833–0835).
Current Forecast reports peak 24-hour rainfall over an explicitly bounded
seven-day display period (CHG-0838). The [combined-alert method review](early_warning/ALERT_METHOD_REVIEW.md)
records 2024 archive checks and proposed probability-based alerts; a combined
alert rule has not been adopted (CHG-0839).
The [executed combined-forecast pilot](early_warning/COMBINED_REPLAY_RESULTS.md)
compares deterministic IFS/GFS, 51-member IFS and coarse 31-member daily GEFS
over 67 common 2024 cycles at the original three sites (CHG-0841). The logistic
combination did not improve on raw ensemble probabilities; its offline report
shows probability accuracy, warning tradeoffs and six held-out cases. This is
an isolated experiment, not a replacement operational rule.

## Ask IRT

The [assistant product scope and architecture](assistant/ARCHITECTURE.md) describes
place assessment, location screening, and future comparison for planning users
(CHG-0817). The **Ask IRT** pilot uses published district heat indicators
(CHG-0963) and supports a joint screen for heat and drought (CHG-0968).

Start the dashboard with `streamlit run main.py` and select **Ask IRT**.
The Streamlit server needs access to the published `processed_optimised` bundle
and a running Ollama instance with `gpt-oss:20b`. It connects to
`localhost:11434` by default and respects `IRT_ASSISTANT_OLLAMA_URL`.
The chat stays available when switching dashboard views in the same session.
Use **New chat** to clear the conversation. Reloading the browser starts a new session.

The UI and CLI share the same assistant in `india_resilience_tool/assistant/`.
The assistant validates the analysis plan, runs the calculation on published data,
and checks numbers quoted in its answers. It discloses draft interpretations and
defaults with the method and provenance. Explicit shortlist sizes, comparison
windows, and threshold operators carry through validation. If a question needs
clarification, reply to the focused question or start a complete new request.
When the required observation series or daily threshold count is unavailable,
the assistant names the gap. Rankings, comparisons, and threshold crossings
include a finding computed from the results.
Routine district heat profiles summarize distinct indicators and coverage from
the computed table after planning (CHG-0975). For model calls, the CLI
`--trace` and `--json` outputs include server timings and token counts when
the backend supplies them.

Ask IRT uses only the 60 metrics published in the web tool, taken from the vendor
delivery `shared_data_20261029` (CHG-1013). Exposure and context metrics in the
local bundle are excluded. When a metric is added to the tool, add it to
`india_resilience_tool/assistant/permitted_metrics.py` and confirm the list with
`python -m tools.optimized.assistant_permitted_metrics`.

Ask IRT leaves CMCC-CM2-SR5 and TaiESM1 out of every metric that needs daily
temperature, following the 2026-10-19 ruling on their defective temperature
files (CHG-1001). The published bundle still includes them, so the assistant
recomputes period means, medians and model counts from the remaining models.
Its values for temperature metrics can therefore differ from the dashboard's.
The first question about a metric and state takes a few seconds longer while
the values are recomputed.

Ask IRT can also compare heat, heavy rainfall and meteorological drought in
a district brief when their published period values are available (CHG-0976).
For heat-risk comparisons between two named districts, it can show a scoped
indicator comparison and identify the local evidence needed to assess impacts.
A broad shortlist with a specified geography and size can ask which heat
condition to prioritize and carry those choices into the next turn (CHG-0977).
Supported indicator-method questions use reviewed references (CHG-0978).
Ask how a published indicator was calculated to see its input variables,
calculation and a worked example (CHG-0985).
Questions asking what to do about heat-related illness or deaths are declined
(CHG-1009). For one named district, the answer attaches its published heat
profile and points to the NCDC national action plan and state or district heat
action plans without summarising them. Guidance quoted from curated official
documents is the long-term goal (BL-0039).

Try “Do models agree which districts in Maharashtra will see the largest
increase in extreme heat days by mid-century?” Ask IRT builds a shortlist
within each model, comparing annual means for the selected window with the
1990–2010 model reference. It reports how many models selected each district
and how many districts had complete annual values in all eligible models
(CHG-0979).
For a broad geographic agreement question, Ask IRT compares heat, heavy
rainfall and meteorological drought on shared model and district coverage.
It reports a separate result per indicator. Broad heat comparisons between
two named districts show daytime heat, hot nights and humid heat where
available (CHG-0984).

### Heat shortlists for planning decisions

Ask IRT can screen published districts or blocks across India or within one
state (CHG-0980). State the decision, geography, and shortlist size. Ask IRT
keeps those selections if it needs to ask about the planning purpose or the
data-centre heat-rejection design.

- “Which ten blocks in Maharashtra should we review for hospital surge
  preparedness by mid-century?” ranks days in sustained hot spells and
  shows warm-night and humid-heat context where available.
- “Which ten districts across India should we shortlist to protect outdoor
  workers?” ranks days when modeled outdoor WBGT reaches 30°C.
- “Which ten districts in India should we shortlist for a data centre with
  dry heat rejection?” ranks from lower to higher March–May dry-bulb
  temperature. Evaporative heat rejection uses wet-bulb temperature.

Each result uses one ranking measure. It includes ties at the cutoff, reports
coverage, and checks whether membership varies across models when there are
enough complete annual series. Estimating hospital bed shortfalls or site
electricity bills requires additional local data.

With a published catchment forecast, Ask IRT can rank districts by peak
daily unmet hospital beds (CHG-0987). Ask “Rank the top five districts in
Maharashtra by projected hospital bed shortfall.” Set
`IRT_ASSISTANT_BED_FORECAST` to the local forecast JSON, or place it at
`health_bed_forecast.json` in the optimized bundle. Use both dates in
`YYYY-MM-DD` form to narrow the forecast window.
[Forecast input contract](#hospital-bed-forecast-contract)

For a broad heat-risk request with a stated geography and shortlist size,
Ask IRT returns a provisional daytime heat screen using days with Tmax
≥35°C (CHG-0981). For example, ask “Which five districts across India have
the highest heat risk?” Then state a purpose, such as “Hospital
preparedness,” to refine the list while keeping the geography, size and
climate selections.

#### Hospital bed forecast contract

The JSON input uses `schema_version: 1` and has a `source`, upstream
`method`, named `scenario`, `as_of`, `start_date`, and `end_date`. Dates
use ISO format. `catchments` maps each non-overlapping reporting catchment ID
to a canonical district key. The `daily` array supplies `catchment`, `date`,
`expected_occupied_beds`, and `staffed_beds`. Both counts represent beds
under the same forecast assumptions. The input uses aggregate data.

For each day, IRT sums positive demand-minus-capacity differences across
catchments in the district. It reports the largest daily shortfall in beds
and the sum of the daily shortfalls in bed-days. A district needs a value
for every listed catchment and every selected date. Missing or null values
leave it unevaluable. The release supplies climate hazard indicators. The
bed-shortfall analysis requires a separate validated forecast input.

### Daily climate pilot

The optional Track 2 dataset lets Ask IRT calculate custom threshold counts,
longest spells, seasonal totals and means, trends, and changes in variability
for a named district. Set `IRT_ASSISTANT_DAILY_DIR` to the published pilot
directory before starting Streamlit or CLI. The runtime also looks in
`daily_series/` inside the optimized bundle. The pilot includes Nagpur, Pune
and Cuttack. The model-only CHG-0988 bundle has daily Tmax from 23
historical simulations (1951–2014) and the same models under SSP2-4.5 and
SSP5-8.5 (2015–2100). Other variables retain the original three-model
SSP2-4.5 coverage. Ask IRT uses climate-model outputs. An observation-only
question needs an observed record.

Decision shortlists use complete, matched models across eligible places where
possible. The labeled published statistic is the fallback for sparse model
coverage. Named-district heat comparisons summarize differences paired within
each model. A follow-up asking how an IRT result was calculated returns the
method used for that result.

Threshold-onset answers distinguish the earliest complete modeled window
from a crossing bracketed by an earlier below-threshold window. Future
period summaries report the median, full range and count across models
with complete years. Scenario comparisons use the same models.
[Build and verification commands](tools/README.md#expand-daily-tmax-chg-0988)

Try “How many nights above 28°C will Cuttack see in June through September,
2040–2050 under SSP2-4.5?” or “How many days above 40°C do the models project
for Pune in 2081–2100 under SSP5-8.5?” Ask IRT shows annual evidence as a chart.
CLI `--json` includes the same chart data. The calculation applies thresholds
to the **district area-average series** for each model and year. It reports
source, calendar coverage and the selected months.

To use the CLI:

```bash
python -m india_resilience_tool.assistant.cli "Which five districts in Maharashtra will see the most extreme-heat days by mid-century?"
python -m india_resilience_tool.assistant.cli --chat
```

Try this two-turn district ranking in **Ask IRT** or CLI chat mode (CHG-0962).

1. Click **Rank Maharashtra districts by extreme-heat days** or ask “What are the five districts in Maharashtra with the most days at or above 35°C under SSP2-4.5 in 2040–2060? Use the ensemble mean.”
2. “Only include districts averaging more than 90 nights a year above 25°C.”

The follow-up applies one explicit tropical-night condition to the full district
pool, then uses the previous ranking order and climate selections. The result
shows both annual indicators and how many published districts could be evaluated.
Open **Method and provenance** to inspect the calculation and climate selections.

To screen for both heat and drought (CHG-0968), ask “Which districts face both
serious heat and drought concerns?” The first reply applies any missing
cutoffs provisionally and shows sensitivity to changing each provisional
minimum separately (CHG-0982). You can confirm them or supply new minimums. The screen
applies both cutoffs to the selected climate window and reports coverage,
qualifying districts, and the districts nearest each cutoff. Open **Full district
evidence** to inspect the results, including districts with missing values.

Try “What if we use 1.75 months?” to change only the drought cutoff and see
which districts enter or leave. An explicit single question also works:

> Screen districts across India for heat and drought using at least 100 heat days
> with Tmax ≥35°C and at least 2 drought months with SPI-3 below −1. Use SSP2-4.5,
> 2040–2060, ensemble mean.

These cutoffs are examples for planning. The indicators summarize annual
conditions over the projection window. Testing same-month heat and drought
events requires time-aligned inputs.

To revise a shortlist for outdoor workers (CHG-0967), ask “Which five districts
across India have the highest heat risk?” and follow up with “I meant humid heat
affecting outdoor workers. Reconsider the shortlist.” The follow-up keeps the
requested geography and shortlist size even after a decline. It ranks annual days
with outdoor WBGT at or above 30°C and reports how many districts had values.

For a decision brief about where to investigate outdoor heat further (CHG-0966),
give 2–10 candidate districts, how many you can review, and the planning window.
For example:

> Our department can assess three of these eight districts for outdoor workers in
> 2040–2060 under SSP2-4.5. Which should we review first? Districts: Akola, Dhule,
> Jalgaon, Nagpur, Nandurbar, Parbhani, Wardha and Yavatmal.

The brief uses projected annual days with outdoor WBGT at or above 30°C. It
identifies the review priorities, the nearest alternative or ties at the cutoff,
the number of candidates with data, and the local evidence needed for a detailed
assessment. Open **Full candidate table** to inspect all named districts. Give
the state in parentheses where a name is shared between districts.

The [representative question set](assistant/REPRESENTATIVE_QUESTIONS.md) is a
working draft (CHG-0822): 43 questions and two conversation sequences, each
question marked for whether the hazard-only data delivery can answer it, plus a
ten-probe list for documenting how the CRAVIS assistant works. Analytical methods
remain open; the probe list is not an executable CRAVIS campaign and does not
authorize live submissions.

The separate [CRAVIS evaluation harness](assistant/evaluations/cravis/README.md)
can capture user-visible processing disclosures, result panels, SQL, paginated
tables, maps, and exports (CHG-0818). It can also run ten unscored reference
probes, each producing an observation sheet and the page's own API responses
(CHG-0826 to CHG-0831). Local fixtures validate capture; the draft signed-in
live selectors still require verification. It is not assistant runtime code.

The [IRT versus CRAVIS assessment](assistant/evaluations/irt_vs_cravis_assessment.md)
scores both saved IRT rounds on R01–R10 against the same CRAVIS responses
(CHG-0863 and round-2 review CHG-0881) and records code and architecture
recommendations. The [metric-first proposal](assistant/evaluations/irt_vs_cravis_assessment.md#11-metric-first-heat-analysis-and-pipeline-proposal)
recommends using published indicators and reviewed operations for specific planning
questions (CHG-0958). As a first step, district rankings and comparisons validate the
exact scenario, period and statistic against the published columns for the requested
states (CHG-0961). The earlier composite proposal provides the research context for
that decision.

## Quick start

The offline HydroMT–SFINCS coastal inundation pilot has a separate pinned
environment and independently runnable validation, preparation, solver and
post-processing stages. See [coastal pilot instructions](docs/coastal/README.md)
for a synthetic real-solver smoke test, the blocked Paradip SSP5-8.5/2050/median/RP100
template, raster/admin output contracts and the real-pilot validation procedure.
Functional testing does not establish observational validation (CHG-0785).
The [Paradip map/extent study](docs/coastal/paradip-map-pilot.md) records staged
real inputs, the Climate Central reference and the remaining run blockers (CHG-0792).
The [bounded Paradip source qualification](docs/coastal/paradip-source-qualification.md)
records real regional extracts, AR6 adapter checks and remaining provider/reference gaps (CHG-0794).
The [input-reconciliation continuation](docs/coastal/paradip-input-reconciliation.md)
adds a retrieved open terrain alternative and channel/baseline diagnostics; hydrograph access remains unresolved (CHG-0795).
The [hydrograph alternatives assessment](docs/coastal/paradip-hydrograph-alternatives.md)
records an actual GTSM return-level download, tests alternative time-series routes,
and explains why incomplete gauge means do not block all reference-reconciliation work (CHG-0796).
The [CDS retrieval preparation](docs/coastal/paradip-cds-retrieval.md) records
validated October-1999 request combinations, isolated client setup and transfer limits;
authenticated retrieval awaits local CDS configuration (CHG-0797).
The [CDS retrieval results](docs/coastal/paradip-cds-retrieval-results.md) record
verified hourly/ten-minute water levels, a complete candidate event window and
annual mean fields; RP100 qualification and absolute-reference adoption remain outstanding (CHG-0798).
The [real-data sensitivity pilot](docs/coastal/paradip-experiment.md) now builds,
runs and exports ten actual Paradip cases, with COGs, administrative tables and
a qualitative Climate Central comparison (CHG-0799). The finest tested output
remains exploratory: the grid-refinement check failed and datum/channel assumptions
remain flagged. Functional execution does not establish scientific readiness.
The [controlled grid assessment](docs/coastal/paradip-grid-diagnostics.md)
separates changes in land support from flooding on shared land, and tests a
100 m solver grid with the original 200 m input surfaces held fixed (CHG-0800).
The [scientific validation execution record](docs/coastal/paradip-scientific-validation.md)
qualifies historical observation access and documents the remaining gates
(CHG-0801). Scientific validation remains incomplete; tested scoring functions
do not substitute for independent observations or a historical hindcast.
The [consolidated progress report](docs/coastal/progress-report-20261104.md)
summarizes the completed work, measured results and remaining scientific gates
through CHG-0801; a [printable HTML version](docs/coastal/progress-report-20261104.html)
includes the comparison figure (CHG-0802).
The [matched reference experiment](docs/coastal/paradip-reference-cases.md)
adds no-added-SLR RP100, tide-only and RP1 cases on identical baseline geometry
(CHG-0803). No-added-SLR refers to 1995–2014 MSL, not present-day conditions;
scientific validation and the original failed native-grid gate remain open.
The [forcing, terrain and assumed-bed follow-up](docs/coastal/paradip-priority-followup.md)
executes a bounded water-level ladder, a withheld interpolation test, an official
DeltaDTM tile comparison and isolated channel-bed cases (CHG-0804–0806).
All results remain conditional sensitivities; no replacement RP100 is adopted.
The [domain-expansion diagnostic](docs/coastal/paradip-domain-diagnostics.md)
tests 24/32/40 km envelopes under stronger forcing and DeltaDTM terrain while
freezing the original inner surfaces and reporting square (CHG-0807).

**Change of direction (CHG-0811, 6 November 2026).** The national coastal product
will use a published static method (connected flooding with a fixed inland drop
in water level) on DeltaDTM terrain, with two bounding water levels: COAST-RP
RP100 (lower) and an INCOIS-2025-anchored upper estimate, each plus AR6 sea-level
rise. The SFINCS runs above become its calibration benchmark. See the
[national method](docs/coastal/national-bathtub-method.md).
The [Odisha pilot](docs/coastal/national-odisha-pilot.md) runs it for the whole
Odisha coast for 7 scenarios × 2 estimates in about 12 minutes (CHG-0812).
A [Kerala test](docs/coastal/national-kerala-test.md) checks it on the west coast (CHG-0813a).

### Prerequisites
- Python 3.10+
- Conda
- Boundary files and processed climate outputs in `IRT_DATA_DIR`

### Installation

```bash
git clone https://github.com/thakurabs/india_resilience_tool.git
cd india_resilience_tool
conda env create -f environment.yml
conda activate irt
```

`pip` / `venv` installs are not supported for this repo; the geospatial stack is expected to come from `conda-forge`.
Keep Arrow/Parquet packages (`pyarrow`, `pyarrow-core`, `libarrow*`) installed by conda, not pip. Mixing pip `pyarrow` with conda GDAL/Arrow DLLs can break Streamlit components and Parquet reads on Windows.

Recommended post-install smoke check:

```bash
python -c "from pyproj import CRS; print(CRS('EPSG:4326'))"
python -c "import pyarrow as pa; import altair, jsonschema; print('pyarrow', pa.__version__, 'altair', altair.__version__)"
python -c "from climate_indices import compute, indices; print('climate-indices OK')"
```

### Geospatial environment troubleshooting

Use this check for `proj.db` errors, an invalid `EPSG:4326` projection,
or GDAL/PROJ library errors. Activate the affected Conda environment and
inspect the installed packages before changing it.

```bash
conda list --show-channel-urls
python -m pip list --format=columns
python -c "import os; print('PROJ_LIB:', os.getenv('PROJ_LIB')); print('PROJ_DATA:', os.getenv('PROJ_DATA')); import pyproj; from pathlib import Path; data = Path(pyproj.datadir.get_data_dir()); print('pyproj:', pyproj.__version__, pyproj.__file__); print('PROJ:', pyproj.proj_version_str); print('Data directory:', data); print('proj.db present:', (data / 'proj.db').is_file()); print(pyproj.CRS('EPSG:4326'))"
```

1. If `PROJ_LIB` or `PROJ_DATA` is set, find the setting in the shell profile,
   Conda activation scripts, or Windows user/system environment. Clear the
   override and retry the projection check in a fresh shell.
2. Confirm the package sources using the Conda channel records and the
   imported module path. Seeing a package in both listings is insufficient to
   identify its installer. If there is a bundled data directory such as
   `site-packages/pyproj/proj_dir` or `gdal_data`, verify its ownership before
   removing any confirmed leftovers.
3. If diagnostics confirm a pip replacement, remove the confirmed pip
   installation and repair the affected packages from conda-forge. If the
   Conda records show a PROJ version mismatch, repair the related packages
   together from conda-forge. For the `pyproj` stack, the repair command is
   `conda install -c conda-forge --force-reinstall pyproj proj proj-data`.
4. Repeat the diagnostic block. Confirm the expected module path and data
   directory, the presence of `proj.db`, and successful `EPSG:4326` lookup.

Use the diagnosed environment repair for this class of failure. Keep
`environment.yml` pins for project requirements.

### Run the dashboard

```bash
streamlit run main.py
```

Alternative entrypoint:

```bash
streamlit run india_resilience_tool/app/main.py
```

Open: `http://localhost:8501`

Use the [manual dashboard smoke test](docs/manual_smoke_test.md) to verify
district and block exploration, portfolios, and exports after a change.

The map uses standard OpenStreetMap tiles (no API key required), with labels
embedded in the basemap beneath the risk polygons. Loading the basemap requires
internet access and follows the [OpenStreetMap tile usage policy](https://operations.osmfoundation.org/policies/tiles/).

R95p interannual variability builder (Asset Risk (Hydropower Plants)):

```bash
python -m tools.pipeline.build_r95p_interannual_variability --help
```

This offline builder writes `r95p_interannual_variability` masters for admin `district` and `block` units under `IRT_DATA_DIR/processed/r95p_interannual_variability/<state>/`: the per-period coefficient of variation of annual R95p (`r95p_very_wet_precip`) plus one historical baseline column on the epoch shared by the Rx5day and CDD masters. `prepare_dashboard dashboard-package` runs it after the climate masters.

Composite indices are retired: Thematic and Sector-wise domains list their individual metrics (Sector-wise lists live in `DOMAINS` in `config/metrics_registry.py`), and no composite, proposal-bundle or frozen-ruler code remains (CHG-0775/0779).

Heat Risk v2 spatial-weight cache builder:

```bash
python -m tools.pipeline.build_spatial_weights --help
```

This optional offline builder writes private grid-first area-overlap caches under `IRT_DATA_DIR/processed/_internal/spatial_weights/`. The climate compute pipeline can build missing caches on demand; dashboard runtime does not import `exactextract`. The builder now resolves default sample NetCDF and boundary inputs from the effective `--data-dir`, skips valid existing caches, and requires `--overwrite` before replacing a stale cache.

Heat Risk v2 compute also persists private annual per-cell metric fields under `IRT_DATA_DIR/processed/_internal/heat_risk/grid_metrics/<metric>/<model>/<scenario>/<year>.nc` with JSON sidecars. District/block use grid-first cellwise compute for `tas_annual_mean`, `tasmax_summer_mean`, `tas_summer_mean`, `txge30_hot_days`, and `tasmin_tropical_nights_gt25` in addition to the earlier percentile/heatwave slugs. These files are inspection and cache artifacts only; public dashboard CSV paths, slugs, units, and columns remain unchanged.

Heat Stress offers individual wet-bulb/threshold metrics (`twb_annual_mean`, `twb_summer_mean`, `twb_annual_max`, `twb_days_ge_28`, `twb_days_ge_30`, and `tasmin_tropical_nights_gt28`), plus TN90p, WSDI, four CarbonPlan-aligned shaded WBGT diagnostics and five Route B outdoor WBGT diagnostics. TN90p and WSDI reuse the Heat Risk v2 grid-first percentile path. Heat Stress-only pipeline metrics use grid-first admin district/block computation and private caches under `IRT_DATA_DIR/processed/_internal/heat_stress/grid_metrics/<metric>/<model>/<grid_id>/<scenario>/<year>.nc`; the five published `twb_*` metrics use the separately supplied QDM-corrected outputs described below. WBD and empirical sWBGT remain legacy diagnostics outside the Heat Stress domain. Composite scoring and the former frozen-CDF headline are retired.

Drought Risk v2 uses `climate-indices==2.2.0` SPI on monthly precipitation totals computed from daily `pr` grids, then derives grid-first admin district/block metrics before polygon aggregation. The active Drought bundle still uses the six event-count and max-spell metrics; `spi3_count_months_lt_minus1` is now also grid-first for admin district/block levels and uses explicit `period_mean` / coverage floors in the registry. Private Drought caches live under `IRT_DATA_DIR/processed/_internal/drought_risk/`; the public processed CSV and optimized bundle contracts remain unchanged.

Extreme Rainfall | Flash Flood Risk v2 computes the active six-metric admin bundle on climate grid cells first for district/block outputs, then applies area-weighted polygon aggregation with retained-cell coverage guards. The additional offline `r99p_extreme_wet_precip` slug reuses the same admin grid-first percentile infrastructure with a locked `1990-2010` baseline, `linear` quantile method, and strict `>` exceedance. Private annual grids and percentile-threshold caches live under `IRT_DATA_DIR/processed/_internal/extreme_rainfall/`; the grid-first computation retains public slugs, CSV paths and metric columns. Composite weights were removed with composite scoring.

CHG-0038 does not change `jrc_flood_depth_index_rp100` or `r95p_interannual_variability`; both remain out of scope and on their existing behavior.

Launch behavior:
- the app opens directly into the ribbon/sidebar metric workflow
- Glance and the Back to Glance action are retired

Performance note:
- the dashboard now reads the compact `processed_optimised/` runtime bundle by default
- runtime tables in that bundle are Parquet-only
- the legacy `processed/` tree is kept as a migration/source workspace and is not modified by the optimized-bundle build

Optimized runtime bundle:

```bash
python -m tools.optimized.build_processed_optimised
```

This builds `IRT_DATA_DIR/processed_optimised/` from the existing legacy `IRT_DATA_DIR/processed/` tree and current canonical geometry/context files. The optimized bundle retains:
- yearly time-series
- per-model yearly overlays
- case-study export inputs
- compact ADM1 state polygons at `processed_optimised/geometry/admin/adm1.geojson` for ADM1-first dashboard boot
- simplified runtime geometry shards plus a compact selector index for block dropdowns
- reference overlay context files, including river display artifacts and exposure/hazard overlay PNG/metadata when present

Glance is removed: the view-model builder, Glance exports and the landing (Overview) code were deleted (CHG-0771..0773), the optimized builder has no Glance stage, and `bundle_manifest.json` no longer carries a `glance_view_model` section.

Composites retired from `processed_optimised` (CHG-0755..0758, 2026-10-28): the dashboard
no longer reads composite scores (domains are listed from their member metrics, and the
ranking-table risk class comes from each metric's own percentile). The 15
`metrics/composite_*` trees, `context/glance/` and `colour_scale.json` were moved to
`IRT_DATA_DIR/_archive_composites_glance_20261028/`. The composite, proposal-bundle,
frozen-ruler builders and definitions were subsequently removed from the repo
(CHG-0775/0779/0780). These archived composite outputs are historical artifacts.

The RRCI case study, frozen CDF ruler pilot evidence, and banding explorer were
archived and removed from the checkout (CHG-0882). See the
[recovery record](docs/diagnostics/heat_risk_pilot/ARCHIVED_PROTOTYPES.md#rrci-and-frozen-cdf-ruler-archive-chg-0882).

JRC RP-100 reference overlay artifacts:
- the existing JRC build command also exports `IRT_DATA_DIR/jrc_flood_depth/overlay/rp100_depth_overlay.png`
- metadata is written to `IRT_DATA_DIR/jrc_flood_depth/overlay/rp100_depth_overlay_meta.json`
- the overlay is a visualization reference only; metrics, rankings, legends, and details continue to use the persisted master tables
- dashboard runtime never reads `RP100_depth.tif`

Population exposure reference overlay artifacts:
- the population build command also exports `IRT_DATA_DIR/population/overlay/population_exposure_2025_overlay.png`
- metadata is written to `IRT_DATA_DIR/population/overlay/population_exposure_2025_overlay_meta.json`
- optimized runtime copies live under `IRT_DATA_DIR/processed_optimised/context/population/overlay/`
- the overlay is a display-only binned people-per-source-cell reference; population metrics, rankings, legends, and details continue to use the persisted master tables
- dashboard runtime never reads `ind_pop_2025_CN_1km_R2025A_UA_v1.tif`

Rural facilities density reference overlay artifacts:
- the rural facilities build command exports five category PNG/metadata pairs under `IRT_DATA_DIR/rural_facilities/overlay/`
- optimized runtime copies live under `IRT_DATA_DIR/processed_optimised/context/rural_facilities/overlay/`
- the overlay is a display-only density reference in facilities per 1,000 km2; rural facilities metrics, rankings, legends, and details continue to use persisted master tables

Built-up area reference overlay artifacts:
- place the canonical TIFF at `IRT_DATA_DIR/built_up_area/Cleaned_India_Built_Surface_WGS84.tif`, or pass a timestamped Drive download path with `--raster` / `--built-up-raster`
- the built-up build command exports `IRT_DATA_DIR/built_up_area/overlay/built_up_area_current_overlay.png`
- metadata is written to `IRT_DATA_DIR/built_up_area/overlay/built_up_area_current_overlay_meta.json`
- optimized runtime copies live under `IRT_DATA_DIR/processed_optimised/context/built_up_area/overlay/`
- the overlay is a display-only binned `m2/source cell` reference; built-up metrics, rankings, legends, and details continue to use persisted master tables
- dashboard runtime never reads `Cleaned_India_Built_Surface_WGS84.tif`

Built-up area operator sequence:

```bash
python -m tools.geodata.build_built_up_area_admin_masters --help
python -m tools.runs.prepare_dashboard built-up-area --built-up-raster "<path-to-Cleaned_India_Built_Surface_WGS84.tif>" --plan-only
```

Agricultural LULC reference overlay artifacts:
- place the canonical TIFF at `IRT_DATA_DIR/lulc/LULC_2_Agri.tif`, or pass a source path with `--raster` / `--lulc-raster`
- the LULC build command exports `IRT_DATA_DIR/lulc/overlay/lulc_agri_current_overlay.png`
- metadata is written to `IRT_DATA_DIR/lulc/overlay/lulc_agri_current_overlay_meta.json`
- optimized runtime copies live under `IRT_DATA_DIR/processed_optimised/context/lulc/overlay/`
- the overlay is a display-only binary-class reference; LULC metrics, rankings, legends, and details continue to use persisted master tables
- dashboard runtime never reads `LULC_2_Agri.tif`

Agricultural LULC operator sequence:

```bash
python -m tools.geodata.build_lulc_admin_masters --help
python -m tools.runs.prepare_dashboard lulc --lulc-raster "<path-to-LULC_2_Agri.tif>" --plan-only
```

By default, the builder now parallelizes yearly-model and yearly-ensemble stages using roughly `80%` of available logical CPUs. Use `--workers 1` to force serial execution, or pass an explicit worker count when you want tighter control.

Block yearly model-member recovery:
- climate compute markers use schema version 5; ensemble markers use schema version 4
- yearly-cleanup-policy default keeps legacy behavior: block per-model yearly CSVs are deleted after ensemble generation, while district yearly CSVs are preserved
- yearly-cleanup-policy preserve keeps block per-model yearly CSVs so optimized yearly_models/admin/block can be rebuilt for model-member trend traces
- yearly-cleanup-policy delete_after_ensemble is accepted only with level block
- preserving block yearly CSVs can require substantial disk space; run a one-metric pilot before a full state recovery

Telangana block recovery pilot:
python -m tools.pipeline.compute_indices_multiprocess --state Telangana --level block --overwrite --yearly-cleanup-policy preserve --metrics tas_annual_mean
python -m tools.optimized.build_processed_optimised --state Telangana --level block --overwrite --prune-scope --skip-geometry --skip-context --metric tas_annual_mean

For a full Telangana block recovery, list optimized yearly metrics and pass the emitted flags to compute and optimized rebuild commands:
python -m tools.diagnostics.list_optimized_yearly_metrics --state Telangana --level block --format args
python -m tools.optimized.audit_processed_optimised_parity --state Telangana --level block --require-block-yearly-models --strict --report-path D:/projects/irt_data/processed_optimised/parity_report_telangana_block_yearly_models.json

The optimized builder also supports level-filtered refreshes and state-scoped admin refreshes:

```bash
python -m tools.optimized.build_processed_optimised --overwrite --prune-scope --level block --metric tas_annual_mean
python -m tools.optimized.build_processed_optimised --level district --metric tas_annual_mean
python -m tools.optimized.build_processed_optimised --metric tas_annual_mean --workers 4 --skip-geometry --skip-context --skip-audit
python -m tools.optimized.build_processed_optimised --metric txx_annual_max --level district --state Telangana --overwrite --prune-scope
```

Flag semantics:
- default runs rewrite planned outputs in place and preserve unrelated bundle contents
- `--overwrite` forces rewrite of the selected targets only
- `--overwrite --prune-scope` deletes only the exact selected output files before rewriting; unrelated files in the same directories are preserved
- `--full-rebuild` is the destructive whole-bundle reset
- `--dry-run` prints the resolved write/delete plan without mutating `processed_optimised/`
- `--state <name>` scopes admin district/block work to the resolved legacy state roots while preserving the discovered root names in output paths
- state-scoped runs leave shared-global admin artifacts such as `adm1.geojson`, `admin_block_index.parquet`, `bundle_manifest.json`, and the global `parity_report.json` untouched by default
- `--include-shared-admin-artifacts` opt-in rebuilds shared-global admin artifacts during a scoped run
- state-scoped audit output is written only when `--report-path <path>` is supplied

while dropping duplicate runtime fields such as:
- `std`
- `p05`
- `p95`
- `n_models`
- `values_per_model`

When run in an interactive terminal, the builder now performs an exact pre-scan and shows nested `tqdm` progress bars for:
- total tasks across the full run
- the current active stage

Use `--no-progress` to suppress the progress bars.

The dashboard prefers optimized runtime assets when they are present:
- Parquet masters and yearly facts from `processed_optimised/metrics/...`
- simplified state-scoped geometry from `processed_optimised/geometry/...`
- compact selector metadata from `processed_optimised/context/admin_block_index.parquet`

Optimized geometry outputs also persist `area_m2`, which the summary views reuse instead of recomputing geodesic area weights on every render.

Parity audit:

```bash
python -m tools.optimized.audit_processed_optimised_parity
```

This validates that every dashboard-visible optimized artifact expected from the legacy `processed/` tree is present under `processed_optimised/` and writes `parity_report.json` into the optimized bundle root for unscoped runs.

The parity audit also supports level-filtered checks:

```bash
python -m tools.optimized.audit_processed_optimised_parity --level block --metric tas_annual_mean
python -m tools.optimized.audit_processed_optimised_parity --level district --state Telangana --report-path IRT_DATA_DIR/processed_optimised/parity_report__admin__Telangana.json
```

## Data setup

IRT reads from `DATA_DIR` in `paths.py`, or from `IRT_DATA_DIR` if the environment variable is set.

### Boundary and crosswalk inputs

Place these in `IRT_DATA_DIR`:

- `districts_4326.geojson`
- `blocks_4326.geojson`
- `basins.geojson`
- `subbasins.geojson`
- `district_subbasin_crosswalk.csv` (optional but required for district/sub-basin context/actions)
- `block_subbasin_crosswalk.csv` (optional but required for block/sub-basin context/actions)
- `district_basin_crosswalk.csv` (optional but required for district/basin context/actions)
- `block_basin_crosswalk.csv` (optional but required for block/basin context/actions)
- `river_network.parquet` (optional canonical cleaned river artifact; not yet used by the dashboard runtime)
- `river_network_display.geojson` (optional derived display artifact for inspection)
- `river_network_qa.csv` (optional QA artifact from river cleaning)
- `river_reaches.parquet` (optional topology-ready reach artifact)
- `river_nodes.parquet` (optional topology-ready node artifact)
- `river_adjacency.parquet` (optional topology-ready reach adjacency artifact)
- `river_topology_qa.csv` (optional topology QA artifact)
- `river_missing_assignments.csv` (optional focused diagnostics for unresolved river hydro assignments)
- `river_missing_assignments.geojson` (optional visual-debug layer for unresolved river hydro assignments)
- `population-*/population/ind_pop_2025_CN_1km_R2025A_UA_v1.tif` (optional source raster for population exposure onboarding)
- `population/overlay/population_exposure_2025_overlay.png` (optional display-only population exposure overlay)
- `population/overlay/population_exposure_2025_overlay_meta.json` (optional population overlay metadata)
- `population/population_district_master_qa.csv` (optional QA for district population masters)
- `population/population_block_master_qa.csv` (optional QA for block population masters)
- `population/population_district_vs_blocks_qa.csv` (optional district vs sum(blocks) consistency QA)
- `population/population_national_summary.csv` (optional national raster-vs-admin population summary)
- `CentralReport1773820094787.xlsx` (optional source workbook for groundwater district onboarding)
- `groundwater/groundwater_summary.csv` (optional QA summary for groundwater onboarding)
- `groundwater/groundwater_source_extract.csv` (optional normalized groundwater source extract)
- `groundwater/groundwater_district_crosswalk.csv` (optional groundwater source-to-canonical district mapping)
- `groundwater/groundwater_unmatched_districts.csv` (optional QA for unmatched groundwater districts)
- `groundwater/groundwater_district_alias_template.csv` (optional template for manual groundwater district alias curation)

All boundary GeoJSONs are expected in `EPSG:4326`.

### Processed outputs layout

Legacy processed outputs live under:

```text
IRT_DATA_DIR/
└── processed/
    └── {metric_slug}/
```

#### Legacy admin layout

```text
processed/{metric_slug}/{state}/
├── master_metrics_by_district.csv
├── master_metrics_by_block.csv
├── state_model_averages_district.csv
├── state_ensemble_stats_district.csv
├── state_yearly_model_averages_district.csv
├── state_yearly_ensemble_stats_district.csv
├── state_model_averages_block.csv
├── state_ensemble_stats_block.csv
├── state_yearly_model_averages_block.csv
├── state_yearly_ensemble_stats_block.csv
├── districts/
└── blocks/
```

#### Legacy hydro climate layout (retired)

The basin/sub-basin climate compute pipeline is retired. The offline Aqueduct Water Risk Atlas workflow still writes scenario-period basin and sub-basin masters under `processed/{metric_slug}/hydro/`. The historical climate layout also held yearly series:

```text
processed/{metric_slug}/hydro/
├── master_metrics_by_basin.csv
├── master_metrics_by_sub_basin.csv
├── basins/
│   ├── {basin}/{model}/{scenario}/{basin}_yearly.csv
│   └── ensembles/{basin}/{scenario}/{basin}_yearly_ensemble.csv
└── sub_basins/
    ├── {basin}/{sub_basin}/{model}/{scenario}/{sub_basin}_yearly.csv
    └── ensembles/{basin}/{sub_basin}/{scenario}/{sub_basin}_yearly_ensemble.csv
```

Population exposure metrics currently support direct admin masters under:

```text
processed/population_total/{state}/master_metrics_by_district.csv
processed/population_total/{state}/master_metrics_by_block.csv
processed/population_density/{state}/master_metrics_by_district.csv
processed/population_density/{state}/master_metrics_by_block.csv
```

Groundwater status metrics currently support direct district masters under:

```text
processed/gw_stage_extraction_pct/{state}/master_metrics_by_district.csv
processed/gw_future_availability_ham/{state}/master_metrics_by_district.csv
processed/gw_extractable_resource_ham/{state}/master_metrics_by_district.csv
processed/gw_total_extraction_ham/{state}/master_metrics_by_district.csv
```

Water Risk (per-capita water scarcity) is a district-only thematic snapshot bundle.
It is retired from the dashboard (CHG-0763..0766); the builder below still works but
its outputs are not offered in the UI.
The retained runner plans district source masters, an optimized refresh, state
values and a parity audit; it has no composite stage. Its excluded metrics remain
outside routine dashboard publication. Preview its current plan before running:

```bash
python -m tools.runs.prepare_dashboard water-availability --state Telangana --overwrite --plan-only
```

Masters land under:

```text
processed/water_scarcity_percapita/{state}/master_metrics_by_district.csv
processed/water_scarcity_percapita_2050/{state}/master_metrics_by_district.csv
processed/water_scarcity_deterioration_2050/{state}/master_metrics_by_district.csv
```

Sea Level Rise (`relative_sea_level_change_mm`) is IPCC AR6 relative sea-level change
(medium confidence, q50, mm relative to 1995-2014) for coastal districts and blocks under
SSP2-4.5 and SSP5-8.5. It was processed outside this repo and published directly as
optimized masters; there is no `processed/` source and no in-repo rebuild:

```text
processed_optimised/metrics/relative_sea_level_change_mm/masters/admin/{district,block}/state={STATE}.parquet
```

Period labels carry single AR6 years (2020-2040 = 2030, 2040-2060 = 2050, 2060-2080 = 2070).
Inland units are blank. `mean`/`median` are spatial summaries over coastline sample points,
not ensemble statistics. A `build_processed_optimised --full-rebuild` deletes this tree and
cannot recreate it; keep a copy of the supplied files before any full rebuild.

## Common commands

The canonical operational runner is now:

```bash
python -m tools.runs.prepare_dashboard --help
```

For a single command reference, see [`docs/command_catalog.md`](docs/command_catalog.md).

The Technical Guidance Note is also a standalone, offline HTML document: open
`india_resilience_tool/app/assets/read_the_docs.html` directly in a browser;
Streamlit is not required. It includes navigation, search, mathematics, and expandable figures with visible numbered captions. On mobile, open **Contents and search** to navigate; the panel closes after selecting a link. **Back** returns to the previous section and reading position, including a previous search view.

Regenerate the committed Technical Guidance Note HTML after editing
`docs/technical_guidance_note.md` or its approved figures:

```bash
python -m tools.docs.build_technical_note_html
```

For prose edits, follow the agreed checklist and scientific safeguards in
[`humanizer.md`](humanizer.md). Its completion record tracks editorial passes.

The note summarises published evaluations over India. The earlier exploratory Telangana plots and notebooks remain in the repository, but their figures are no longer included in the HTML. To rebuild those archived figure presentations, first validate the source images, then write the SVGs. This preserves the original plotted results and does not rerun climate-data analysis:

```bash
python -m tools.docs.build_validation_presentations --dry-run
python -m tools.docs.build_validation_presentations
```

### Prepare climate hazards for the dashboard

```bash
python -m tools.runs.prepare_dashboard climate-hazards
```

Default behavior:
- `--level all` is implied
- resolves the live climate metric set per requested level
- computes only missing runnable climate outputs by default using validated completion markers
- builds only missing admin (district/block) masters
- refreshes only the requested `processed_optimised` levels and metrics
- reruns readiness verification after execution and returns non-zero if the requested bundle is still incomplete
- preserves current outputs unless `--overwrite` is supplied

> **Warning — wet-bulb (`twb_*`) metrics.** Since 27 October 2026 the five published `twb_*`
> metrics in `processed_optimised` are bias-corrected, but `processed/twb_*` still holds the
> uncorrected values. Any run that rebuilds `twb_*` in `processed_optimised` from `processed`
> silently puts the uncorrected values back. Until the correction is part of the pipeline, pass an
> explicit `--metrics` list without `twb_*`. See
> [Wet-bulb metrics: QDM-corrected, published outside the pipeline](#wet-bulb-twb-metrics-qdm-corrected-published-outside-the-pipeline).

The supported `--level` values are `all` (implied), `admin`, `district`, and `block`.

Block-only:

```bash
python -m tools.runs.prepare_dashboard climate-hazards --level block
```

One metric:

```bash
python -m tools.runs.prepare_dashboard climate-hazards --metrics tas_annual_mean
```

One metric, one model, one scenario:

```bash
python -m tools.runs.prepare_dashboard climate-hazards --metrics r95ptot_contribution_pct --models CanESM5 --scenarios historical
```

Plan-only:

```bash
python -m tools.runs.prepare_dashboard climate-hazards --level district --plan-only
```

Audit-only:

```bash
python -m tools.runs.prepare_dashboard climate-hazards --level district --audit-only
```

### Prepare the dashboard package with the canonical runner

The older single-process climate compute CLI and two standalone profilers are
retired (CHG-0231). Use the canonical runner below or
`python -m tools.pipeline.compute_indices_multiprocess`; see
[restoration details](docs/ARCHIVED_TOOLS.md).

```bash
python -m tools.runs.prepare_dashboard dashboard-package
```

The runner contains climate-hazard, exposure and groundwater preparation flows, optional JRC flood-depth preparation,
and optimized refresh/audit stages. Inspect `--plan-only` for the actual scope of a run. Run the
[offline Atlas commands](docs/aqueduct_onboarding_methodology.md#command-reference) separately for Aqueduct Water Risk.
When block-level products are part of the run, the runner now refreshes the canonical
`IRT_DATA_DIR/blocks_4326.geojson` first.

Preview first:

```bash
python -m tools.runs.prepare_dashboard dashboard-package --plan-only
```

Optional JRC flood-depth prep:

```bash
python -m tools.runs.prepare_dashboard jrc-flood-depth --source-manifest D:/projects/irt_data/jrc_raw_new/source_manifest.json --rp100-only --overwrite
python -m tools.runs.prepare_dashboard dashboard-package --include-jrc-flood-depth --jrc-source-manifest D:/projects/irt_data/jrc_raw_new/source_manifest.json --jrc-rp100-only --overwrite
```

For JRC flood-depth prep, runner `--overwrite` refreshes the selected state's JRC masters and QA outputs but does not wipe unrelated
`processed_optimised` metric artifacts.

For the full dashboard-ready Riverine Flood bundle for one state, publishing district and block RP-100 depth and extent:

```powershell
powershell -ExecutionPolicy Bypass -File tools/runs/refresh_dashboard_riverine_flood_bundle.ps1 -State Maharashtra
```

### Build population exposure masters

```bash
python -m tools.runs.prepare_dashboard population-exposure --overwrite
python -m tools.geodata.build_population_admin_masters --overwrite

# Age structure (65+ / under-5) district and block masters
python -m tools.geodata.build_worldpop_agesex_admin_masters --overwrite

# Cropland extent from LGRIP30 (irrigated/rainfed split is built but not published)
python -m tools.geodata.build_lgrip_admin_masters --overwrite

# Inland surface water from JRC GSW (marine water removed by a connectivity mask)
python -m tools.geodata.build_gsw_admin_masters --overwrite
```

This aggregates the 2025 1 km population raster onto canonical district and block polygons and writes:
- `processed/population_total/{state}/master_metrics_by_district.csv`
- `processed/population_total/{state}/master_metrics_by_block.csv`
- `processed/population_density/{state}/master_metrics_by_district.csv`
- `processed/population_density/{state}/master_metrics_by_block.csv`
- `population/overlay/population_exposure_2025_overlay.png`
- `population/overlay/population_exposure_2025_overlay_meta.json`

The overlay is a display-only India raster reference using binned people-per-source-cell colors. Runtime maps use the exported PNG/metadata pair, including the optimized copies under `processed_optimised/context/population/overlay/`, and never read the raw TIFF.

### Build rural facilities exposure masters

```bash
python -m tools.runs.prepare_dashboard rural-facilities --overwrite
python -m tools.runs.prepare_dashboard dashboard-package --include-rural-facilities --overwrite
```

Optional inputs:
- `--rural-facilities-source-dir /path/to/Ruralfacilties_4files`
- `--rural-facilities-qa-dir /path/to/qa`
- `--rural-facilities-overlay-dir /path/to/overlay`

Outputs include `processed/rural_facilities_*/*/master_metrics_by_{district,block}.{csv,parquet}` plus `rural_facilities/overlay/rural_facilities_density_<category>_overlay.{png,json}` for `total`, `agro`, `education`, `health`, and `service`.

### Build groundwater district masters

```bash
python -m tools.runs.prepare_dashboard groundwater --overwrite
python -m tools.geodata.build_groundwater_district_masters --overwrite
```

This parses the 2024-2025 GEC workbook, resolves source districts onto the canonical
district GeoJSON through an explicit alias workflow, and writes:
- `processed/gw_stage_extraction_pct/{state}/master_metrics_by_district.csv`
- `processed/gw_future_availability_ham/{state}/master_metrics_by_district.csv`
- `processed/gw_extractable_resource_ham/{state}/master_metrics_by_district.csv`
- `processed/gw_total_extraction_ham/{state}/master_metrics_by_district.csv`

### Build JRC flood-depth masters for one state

Bootstrap the official JRC RP-100 source files into an empty raw-data folder
before preparing the strict manifest. This manual PowerShell command downloads
the official root metadata, `tile_extents.geojson`, and every non-reclass
`RP100_depth.tif` tile from the official JRC flood-hazard directory. The
download remains a manual operator step; the source finalizer below validates
the downloaded files and writes the strict manifest/VRT contract.

```powershell
$Out="D:\projects\irt_data\jrc_raw_new"; $Base="https://jeodpp.jrc.ec.europa.eu/ftp/jrc-opendata/CEMS-GLOFAS/flood_hazard"; New-Item -ItemType Directory -Force "$Out\RP100" | Out-Null; curl.exe -L --fail -o "$Out\README.txt" "$Base/README.txt"; curl.exe -L --fail -o "$Out\CHANGELOG.txt" "$Base/CHANGELOG.txt"; curl.exe -L --fail -o "$Out\tile_extents.geojson" "$Base/tile_extents.geojson"; $page=(Invoke-WebRequest -UseBasicParsing "$Base/RP100/").Content; $files=[regex]::Matches($page,'href="([^"]+_RP100_depth\.tif)"') | ForEach-Object {$_.Groups[1].Value} | Where-Object {$_ -notmatch '_reclass'} | Sort-Object -Unique; foreach ($f in $files) { curl.exe -L --fail --continue-at - -o "$Out\RP100\$f" "$Base/RP100/$f" }
```

Prepare a planned strict RP-100 source inventory/manifest scaffold without downloading rasters:

```bash
python -m tools.data_acquisition.prepare_jrc_rp100_source --boundary-path /path/to/districts_4326.geojson --tile-extents-path /path/to/tile_extents.geojson --output-dir /path/to/jrc_rp100_v2_1_2 --dry-run
```

After the official `RP100/*.tif` files have been downloaded into the same source folder,
finalize the strict source. This validates filename coverage against `source_inventory.json`,
checks each selected raster's CRS, 3-arc-second resolution, `-9999` nodata, bounds, and full
blockwise readability, then writes `RP100_depth.vrt`, `RP100_tile_coverage.vrt`, and a validated
`source_manifest.json`:

```bash
python -m tools.data_acquisition.prepare_jrc_rp100_source --output-dir /path/to/jrc_rp100_v2_1_2 --finalize --overwrite
```

```bash
python -m tools.runs.prepare_dashboard jrc-flood-depth --state Telangana --source-manifest /path/to/jrc_rp100_v2_1_2/source_manifest.json --rp100-only --overwrite
python -m tools.geodata.build_jrc_flood_depth_admin_masters --state Telangana --source-manifest /path/to/jrc_rp100_v2_1_2/source_manifest.json --rp100-only --overwrite
```

This builds district and block snapshot masters for the selected state. For example, `--state Telangana` writes:
- `processed/jrc_flood_depth_index_rp100/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_depth_index_rp100/Telangana/master_metrics_by_block.csv`
- `processed/jrc_flood_extent_rp100/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_extent_rp100/Telangana/master_metrics_by_block.csv`
- `processed/jrc_flood_depth_rp10/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_depth_rp10/Telangana/master_metrics_by_block.csv`
- `processed/jrc_flood_depth_rp50/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_depth_rp50/Telangana/master_metrics_by_block.csv`
- `processed/jrc_flood_depth_rp100/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_depth_rp100/Telangana/master_metrics_by_block.csv`
- `processed/jrc_flood_depth_rp500/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_depth_rp500/Telangana/master_metrics_by_block.csv`

JRC coverage is interpreted from raster extent overlap for this dataset family: positive values contribute flood depth,
and zero values inside raster extent are treated as dry cells.
The same workflow also writes the derived `jrc_flood_depth_index_rp100` severity-class masters and
`jrc_flood_extent_rp100` extent masters. Flood extent is stored as a fraction, displayed as a percent,
and uses total-polygon-area semantics, with raster-supported area retained in QA outputs. The RP-100 severity
index now combines RP-100 depth and RP-100 extent through the fixed 5x5 severity matrix, and the `run_summary.csv`
records that provenance with a `derived_severity_matrix` row. Rebuild the JRC masters and optimized outputs after
pulling this change because older persisted `jrc_flood_depth_index_rp100` outputs are methodologically incompatible.

### Refresh the full Riverine Flood bundle for one state

```powershell
powershell -ExecutionPolicy Bypass -File tools/runs/refresh_dashboard_riverine_flood_bundle.ps1 -State Maharashtra
```

This script runs the full admin Riverine Flood workflow for the selected state:
1. `prepare_dashboard jrc-flood-depth` to build state-scoped JRC masters
2. `build_processed_optimised` scoped to the selected state and the Riverine Flood metrics (`jrc_flood_extent_rp100`, `jrc_flood_depth_rp100`)
3. `audit_processed_optimised_parity` scoped to the selected state and the same metrics

Use `-PlanOnly` to print the exact commands without running them.

### Rebuild the canonical block boundaries

```bash
python -m tools.geodata.build_blocks_geojson --overwrite
```

This refreshes `IRT_DATA_DIR/blocks_4326.geojson` from the source block shapefile,
repairs canonical block identity columns, and emits QA CSVs for suspicious labels.

### Hydro boundary preparation

```bash
python -m tools.subbasin_shp_explore --help
```

This utility inspects the canonical `waterbasin_goi.shp`, can repair invalid hydro geometries, and exports:
- `basins.geojson`
- `subbasins.geojson`

### Build the district ↔ sub-basin crosswalk

```bash
python -m tools.geodata.build_district_subbasin_crosswalk --overwrite
```

### Build the remaining polygon crosswalks

```bash
python -m tools.geodata.build_block_subbasin_crosswalk --overwrite
python -m tools.geodata.build_district_basin_crosswalk --overwrite
python -m tools.geodata.build_block_basin_crosswalk --overwrite
```

### Clean the Survey of India river network

```bash
python -m tools.geodata.clean_river_network --src /path/to/river_network_goi.shp --overwrite
```

This creates the first canonical river artifacts under `IRT_DATA_DIR`:
- `river_network.parquet`
- `river_network_display.geojson`
- `river_network_qa.csv`

The former `build_river_basin_reconciliation` and `build_river_subbasin_diagnostics` builders drove the retired navigable hydro (basin/sub-basin) river overlay and have been removed along with it; their `river_basin_name_reconciliation.csv` / `river_subbasin_diagnostics.csv` outputs are no longer built or consumed.

### Build river topology and missing-assignment diagnostics

```bash
python -m tools.geodata.build_river_topology --overwrite
```

This writes:
- `river_reaches.parquet`
- `river_nodes.parquet`
- `river_adjacency.parquet`
- `river_topology_qa.csv`
- `river_missing_assignments.csv`
- `river_missing_assignments.geojson`

The admin district/block river overlay is driven directly by the district-sliced river display artifact. Topology-ready river artifacts are supported offline, but upstream/downstream routing and river-based metric computation are still deferred.

## Usage notes

### Admin-only spatial family
- The dashboard operates on governance/action units only: **district** and **block**
- Watershed/process units (basin, sub-basin) are no longer navigable; hydrology is surfaced only as context on admin units

### Current crosswalk behavior
When the polygon crosswalk CSVs are present:
- district and block details expose related basins and sub-basins as **context**
- you can highlight related basin/sub-basin units on the admin map as a reference overlay

### Current limitations
- Crosswalks are **read-optimized and explanatory**, not analytical transfer engines
- Basin/sub-basin metrics are no longer computed or served by the tool

## Development

### Diagnostic outputs and retention

For new diagnostics, keep temporary run outputs under `scratch/<study>/<run>/`
and local shareable reports under `exports/<study>/<run>/`. Retain reviewed
findings and the evidence needed for scientific validation with provenance in
their documented study directories. See the [output and retention policy](tools/README.md#diagnostic-outputs-and-retention-chg-0879)
for locations, promotion and cleanup review. Existing tracked evidence, fixtures
and runtime assets keep their current contracts.

### Tests

Start with a focused test file for the changed feature. This command runs the
configuration tests.

```bash
python -m pytest -q tests/test_config.py
```

Run the full suite when the scope calls for it. Allow time for the full run.

```bash
python -m pytest -q
```

For suite coverage when the coverage plugin is installed, use
`python -m pytest --cov=india_resilience_tool`.

### Formatting and checks

```bash
black india_resilience_tool/
ruff check india_resilience_tool/
mypy india_resilience_tool/
```

### Adding a metric
1. Add the metric to `india_resilience_tool/config/metrics_registry.py`
2. Place the slug in the appropriate domain(s) and pillar
3. Ensure processed artifacts exist for the metric
4. Rebuild or refresh masters as needed

For a detailed repo map and module responsibilities, see [MANIFEST.md](MANIFEST.md).

## License

MIT License — see [LICENSE](LICENSE) for details.

## Contact

**Author:** Abu Bakar Siddiqui Thakur  
**Email:** absthakur@resilience.org.in

WBGT dashboard availability (CHG-0705): among the WBGT diagnostics, the four empirical outdoor sWBGT metrics are excluded from dashboard metric selection, comparison, portfolio, and export options. CarbonPlan-aligned shaded WBGT and Route B outdoor WBGT remain available as diagnostics. Offline registry definitions and data are retained. Heat Stress uses individual metrics; composite scoring is retired.

### Wet-bulb (twb) metrics: QDM-corrected, published outside the pipeline

On 27 October 2026 the five wet-bulb metrics (`twb_annual_max`, `twb_annual_mean`,
`twb_days_ge_28`, `twb_days_ge_30`, `twb_summer_mean`) in `processed_optimised` were replaced
with values bias-corrected against ERA5 (QDM, release `qdm_v1`, 19 models). They were computed
and staged from the `release/qdm_v1` branch and copied into `processed_optimised` by hand. The
routine pipeline on this branch cannot yet produce them.

**What is not corrected.** `IRT_DATA_DIR/processed/twb_*` still holds the uncorrected values. Any
command that rebuilds `twb_*` in `processed_optimised` from `processed` puts the uncorrected values
back without an error. Avoid these commands until the correction is part of the pipeline:

- `python -m tools.optimized.build_processed_optimised` without `--metric`, or with any `twb_*` slug;
- `build_processed_optimised --full-rebuild`;
- `python -m tools.runs.prepare_dashboard climate-hazards` or `dashboard-package` without an
  explicit `--metrics` list that leaves out `twb_*`;
- recomputing `twb_*` in `processed` (`compute_indices_multiprocess`, `build_master_metrics`) and
  then republishing it, because the routine compute reads the uncorrected NEX inputs.

Rebuilding other metrics is safe when the run names them explicitly with `--metric`/`--metrics`.

**Rollback and recovery.** The uncorrected `processed_optimised/metrics/twb_*` directories and the
previous `bundle_manifest.json` are kept in `IRT_DATA_DIR/_backup_twb_pre_qdm_20261027/`. While
staging is kept, the corrected directories can be copied back from
`C:/irt_qdm_s1/processed_optimised/metrics/twb_*`. After copying either way, run
`python -m tools.optimized.build_processed_optimised --manifest-only`.

Closing this gap so one set of commands refreshes everything correctly is backlog item BL-0031
in [docs/BACKLOG.md](docs/BACKLOG.md).

### Shade WBGT: CarbonPlan-aligned method

The CarbonPlan-aligned shade WBGT release was published on 11 October 2026,
replacing the original method based on daily-mean temperature and humidity. It reads CarbonPlan shade WBGT
(`tas`, `tasmax`, `huss`, elevation pressure; per-cell QDM against UHE-Daily, 1985–2014)
straight from the signed Route B QDM cache for the same 18 models, keeping the four slugs and
value columns. Counts are area-weighted cell exceedance days, so values can be fractional.
Units whose area coverage falls below the 0.95 gate show no value, with the reason given.
The unpublished `shade-peak-v1` stage is superseded and kept as evidence.

The dashboard shows shade data only with a verified identity: CarbonPlan-signed, or legacy files
whose exact hashes are recorded in the bundle's identity sidecar. Unknown or mixed files are not
shown. The metric description follows whichever method is actually deployed. Until the release's
rollback window closes, routine optimised builds and routine `build_state_values` runs skip the
four shade slugs. The holdout gate flagged worsened ≥32 °C counts in some states; the owner ruled
to proceed, and the regressions are disclosed. Status, evidence and the ordered operator commands
(staging, gates, cutover, rollback) are in
[docs/diagnostics/wbgt_shade_carbonplan_release/RUNBOOK.md](docs/diagnostics/wbgt_shade_carbonplan_release/RUNBOOK.md).

Outdoor WBGT Route B is an approved **diagnostic programme**, using CarbonPlan's
shade/QDM/sun method. Grid-first ACCESS-CM2 results power the working pilot;
regional-first results remain diagnostic comparisons. UHE-Daily is a provisional
reference; calibration remains 1985–2014 and
IRT reporting remains 1990–2010. Preview reference acquisition without network
access or writes with `python -m tools.data_acquisition.uhe_daily --sample --dry-run`.
See [the programme and ordered acquisition/QC steps](docs/wbgt_outdoor_route_b.md).
The local completion coordinator (`python -m tools.diagnostics.wbgt_route_b_finish`,
plan by default) waits for complete inputs, verifies them, runs bounded pilot
compute and produces diagnostic comparisons; it does not download or publish.
The full 1985–2014 UHE reference is acquired and integrity-verified. A solar
input-precision fix (CHG-0651) retains the radiation conservation gate; see the
programme for the audited recovery of completed QDM calculations.
The working pilot now uses **ACCESS-CM2 grid-first results**; further CMCC
calculations were stopped by user choice (CHG-0654). Open
[`working_pilot/index.html`](docs/diagnostics/wbgt_outdoor_route_b_pilot/working_pilot/index.html)
in a browser to explore district/block annual values and download CSVs. It works
offline. Rebuild from verified completed evidence with
`python -m tools.diagnostics.wbgt_route_b_pilot --build`; no climate recomputation.
The viewer, its `pilot_yearly.csv` and the `ACCESS-CM2/yearly_metrics.csv` it is
built from are **local-only** (git-ignored for size); a fresh clone carries the
builder, the committed evidence JSONs and their hashes, but not the artifacts.
The pilot did not change production outdoor methods. Composite scoring was subsequently retired (CHG-0775/0779).

CarbonPlan's shade-WBGT method has a held-out validation against UHE-Daily: train 1985–1999, test 2000–2014, in Kerala, Rajasthan and Himachal Pradesh. It reproduces CarbonPlan's published series. It improves the seasonal cycle and ≥28/30 °C counts, but worsens Rajasthan ≥32 °C; its verdict is *proceed conditionally* to a national SPEC. See [the validation report](docs/diagnostics/wbgt_shade_carbonplan_validation/README.md). The current method and interpretation are documented in §5.4 of [the Technical Guidance Note](docs/technical_guidance_note.md).
