# Heavy-rainfall early warning pilot

The [12 November discussion note](DISCUSSION_NOTES_20261112.md) consolidates demo
direction, combined-forecast results, daily download budgets and retention
proposals. The immediate priority is polishing the original three-site demo;
native GEFS downloads and methodology/ingestion changes are deferred.

Standalone pilot for all six active waste-management sites in
`/mnt/d/projects/emergency_warning_system/IWM_Site_ID.xlsx` (Sheet1):
Gummidipoondi, Jajpur, Haldia, Mumbai, Bangalore and Adityapur (CHG-0832).
Names, unit sort codes and coordinates in `sites.csv` come from that workbook;
states are added as registry metadata. Existing site IDs are preserved; the new
IDs are `MUM`, `BLR` and `ADP`. The source workbook SHA-256 is
`58a677bc67312e327c598065e578f71db58b23c4601f05dfce00f35774d53e0b`.
It does not import the `india_resilience_tool` package and does not use the `irt`
conda environment.

The saved forecast/replay archives currently cover the original three sites.
The dashboard lists all six, represents missing forecasts as unavailable (never
zero rainfall or an all-clear), and reports the number of sites with forecast
data. Mumbai, Bangalore and Adityapur still require data backfill. GSOD stations
for these sites have not been qualified; the station fetcher warns and skips
unmapped sites. See [provider access review](PROVIDER_ACCESS.md) for subset
routes and the distinction between live forecasts and historical runs.

**Demo page (CHG-0844–0849, 12 November 2026).** `units.csv` lists all 37 Re Sustainability
units from `Unit_1.xlsx` (36 active; states looked up from the IRT state boundaries;
`load_units()` in `sites.py`). CHG-1168 (2026-12-18) added three IWM sites from the site contact
sheet, with coordinates from their Google Maps listings checked against OpenStreetMap and public
records: Virudhunagar (`TNWML_VIRUDHUNAGAR`), Tumakuru (`RSISPL_TUMKUR`) and Maneri
(`IWM_MANERI`), so 40 units, 39 active. The private `contacts.csv` holds every address from that
sheet for its 22 IWM sites, plus monitoring copies; Samba and the BMW units have no contacts and
get no email. The Today tab ranks every active unit on one current
forecast (`priority.py`), and the five highest-priority sites get a community map
(`community.py`). The 2024 replay is unchanged and still covers Gummidipoondi, Jajpur and
Haldia (`sites.csv`). The demo uses the 12 Nov 2026 00 UTC forecast; nothing refreshes
automatically.

Status: hindcast demo built. Site registry, forecast archive, observed-rainfall
archive, replay with ensemble screening, scoring, dashboard, drill emails and a
live snapshot are in place. Not built: withdrawal and change notices, scheduled
running, sending email.

## Environment

ECMWF GRIB2 files use a compression the `irt` environment's GDAL cannot decode,
so this pilot runs from its own virtual environment in WSL:

```bash
python3 -m venv ~/.venvs/ews
~/.venvs/ews/bin/pip install eccodes cfgrib xarray pandas pyarrow requests jinja2 h5netcdf h5py netCDF4 pytest
~/.venvs/ews/bin/pip install rasterio pyproj pyshp   # community maps (CHG-0847); this venv only
```

## Data location

Nothing downloaded is stored in git. Outputs go to `EWS_DATA_DIR`
(default `/mnt/d/projects/emergency_warning_system/data`).

## Forecast archive

### Additional GFS guidance

The [subset-provider qualification results](QUALIFICATION_RESULTS.md) record
the tested NCAR transport, TIGGE access gate and six-site GFS snapshot
(CHG-0833–0835). GFS is a separate deterministic source in Current Forecast;
it does not change IFS scoring or issue notices. Its default leads are 12-hourly
through +192 h (the current forecast now runs to +360 h, CHG-1015). Rainfall uses differences of run-start accumulations; wind/gust
are sampled values in m/s. Brief peaks between samples can be missed.

First verify the intended request without downloading, then fetch the explicit
forecast run (the date below reproduces the saved demo and is not a permanent
latest-run selector). Finally rebuild the page from the saved data:

```bash
~/.venvs/ews/bin/python -m early_warning.gfs --run 2026111100 --dry-run
~/.venvs/ews/bin/python -m early_warning.gfs --run 2026111100
~/.venvs/ews/bin/python -m early_warning.build_page
```

The download writes only small regional GFS extracts under `data/gfs/`, reuses
matching cached leads and observes NOAA's minimum ten-second pacing. The final
command writes the HTML and drill email files; it sends nothing. Use an
available recent run for a fresh snapshot. Historical GFS has not been scored.

### Existing IFS archive

```bash
# from the repo root
~/.venvs/ews/bin/python -m early_warning.fetch_forecasts --stream oper --start 2024-10-01 --end 2024-12-15 --dry-run
~/.venvs/ews/bin/python -m early_warning.fetch_forecasts --stream oper --start 2024-10-01 --end 2024-12-15
~/.venvs/ews/bin/python -m early_warning.fetch_forecasts --stream enfo --start 2024-11-22 --end 2024-12-01 --hours 0
```

Source: the public ECMWF open-data archive (as-issued 00 and 12 UTC runs, 0.25°).
Only the total-precipitation messages are downloaded, sampled at the nearest grid
point to each site, and written as one Parquet file per run:

`forecast/model=<ifs_oper|ifs_ens>/run=<YYYYMMDDHH>.parquet`

| Column | Meaning |
|---|---|
| `site_id` | key into `sites.csv` |
| `model`, `member` | `ifs_oper` (member 0) or `ifs_ens` (0 = control, 1–50 perturbed) |
| `run_time`, `step_h`, `valid_time` | UTC; the accumulation interval is `run_time` to `valid_time` |
| `tp_mm_since_run_start` | rainfall in mm accumulated since the start of the run (source is metres) |
| `grid_lat`, `grid_lon`, `grid_dist_km` | the grid point actually sampled and its distance from the site |
| `source_last_modified` | when ECMWF published the file; used as the time the forecast became available |
| `source_host` | `aws` (reference) or `google` (mirror, used with `--mirror google` when AWS throttles; no publication time is recorded and the typical lag is used) |
| `fetched_at` | when this extract was made |

Re-running the command skips runs already archived **only after checking site
coverage**. If existing runs omit registered sites, a normal download refuses
to proceed. `--dry-run` reports that gap; `--refresh-sites` explicitly permits
re-downloading those runs and can transfer global rainfall fields again. Review
the subset routes before using it for historical backfill. Existing observation
day files also predate the expansion: their existence does not establish six-site
coverage; use an isolated staging archive for expanded observation downloads.
Lead steps that could not be
fetched are listed in `forecast/fetch_log.jsonl`. A run that lost a step to a
transient error is not archived and is retried on the next invocation; a run is
written with gaps only when the step does not exist at the source.

## Observed rainfall

CMORPH now defaults to the qualified NCAR point service. Before extending the
archive, run the bounded parity check (writes evidence without changing saved
observations); then explicitly request the desired observation date range:

```bash
~/.venvs/ews/bin/python -m early_warning.cmorph_subset
~/.venvs/ews/bin/python -m early_warning.fetch_observations --source cmorph --start 2024-10-01 --end 2024-12-24 --cmorph-provider ncar --threads 2
```

The second command downloads missing site-days and merges them atomically into
the observation archive, retaining complete existing site-days. Use
`--cmorph-provider noaa` only when the original global-file route is intended.
Missing forecasts are unassessed in replay; adding observations does not make
an unforecasted site a missed warning. TIGGE retrieval still awaits ECDS access;
follow the [sample setup and validation procedure](QUALIFICATION_RESULTS.md).

No site has a known on-site rain gauge; observations use gridded estimates and
reviewed nearby stations:

```bash
~/.venvs/ews/bin/python -m early_warning.fetch_observations --source imd --year 2024
~/.venvs/ews/bin/python -m early_warning.fetch_observations --source cmorph --start 2024-10-01 --end 2024-12-24
```

| Source | What it is | Use |
|---|---|---|
| `imd` | IMD gridded daily rainfall, gauge-based, 0.25°, 24 h ending 08:30 IST | fixed daily windows |
| `cmorph` | NOAA CMORPH satellite estimate, 0.25°, hourly | rolling 24 h windows |
| `imerg` | NASA IMERG Final V07 satellite estimate, 0.1°, half-hourly rates combined into hourly totals | rolling 24 h windows |
| `gsod` | NOAA GSOD daily rainfall at reviewed nearby stations | station cross-check, with source gaps retained |

The two sources can disagree strongly (Cyclone Dana at Jajpur: 142 mm in IMD,
36 mm in CMORPH), so every score is reported against each source separately.
IMERG downloads for 1 October–24 December 2024 are complete for the original
three sites and are included in the saved replay. IMERG requires Earthdata
access; GSOD is currently mapped only for the original three sites.

## Replay and scoring

```bash
~/.venvs/ews/bin/python -m early_warning.replay            # threshold 65 mm in 24 h
~/.venvs/ews/bin/python -m pytest early_warning/tests -q
```

`replay` processes the archived runs in the order they were published and writes
tables to `replay/`: `events`, `notices` (first outlook flag and first preparation
email per event), `history`, `ensemble_support`, and per observed source the
observed spells and scorecards. Rules, as implemented:

- A window qualifies at 65 mm or more in 24 hours. Overlapping qualifying windows
  in one run form a spell.
- A spell starting within 48 hours of the forecast becoming available is in the
  preparation stage; 48 hours to 7 days is the outlook stage.
- Spells in successive runs belong to one event if they overlap after allowing a
  12-hour shift. Each event issues at most one outlook flag and one preparation email.
- Hit: an observed spell overlapped by a notice issued before the observed 24-hour
  total first reached the threshold. Late: issued after. Miss: no overlapping
  notice. False alarm: a notice overlapping no observed spell.
- Not implemented: withdrawal and material-change notices.

## Dashboard, current forecast and emails

```bash
# 1. current forecast for every active unit (raw files kept; parts already on disk are skipped)
~/.venvs/ews/bin/python -m early_warning.fetch_current --run 2026111200 --dry-run
~/.venvs/ews/bin/python -m early_warning.fetch_current --run 2026111200
# 2. community data (prepared once; refresh every few months). All active units, skipping done ones:
~/.venvs/ews/bin/python -m early_warning.community --all-active --skip-existing
# 3. the page (uses the latest run in forecast_units/ unless --today-run is given)
~/.venvs/ews/bin/python -m early_warning.build_page --today-run 2026111200
# 4. ArcGIS Online (CHG-0851): dry run writes GeoJSON/CSV to arcgis/<run>/ and lists every write
~/.venvs/ews/bin/python -m early_warning.arcgis_publish --today-run 2026111200 --community
~/.venvs/ews/bin/python -m early_warning.arcgis_publish --publish          # daily: sites + daily only
```

The old Today page and the `sites`/`daily` alert layers are no longer refreshed; the daily job below
does not call `build_page` or `arcgis_publish`.

**Daily job** (`daily_update.py`, CHG-1019): one run a day, the 12 UTC forecast, started by a
scheduler at about 01:45 IST. It takes a lock, waits for ECMWF (main and ensemble), GFS and GEFS to
publish the 360 h step (polls every 20 min, gives up 12 h after the run time = 05:30 IST), fetches
(`fetch_current`, one retry), checks the six tables, builds the bulletin and requires days 1-14 for
every active site, writes the outbox emails (nothing is sent), publishes `forecast_days`, then
`forecast_sites`, then `run_status` = ok (`arcgis_forecast`), reads the counts back (sites x 14, sites,
1), and only then deletes the raw GRIB (manifests kept under `daily/manifests/`). On a failure the
last good forecast stays, `run_status` is set to failed with a banner naming the run still shown
(read from the live status row), raw files are kept for a rerun, and the exit code is 1 (2 if
another run holds the lock). Log: `daily/logs/daily_<run>.log`; summary: `daily/status.json`.

**Delivery report** (`delivery_report.py`, CHG-1207): after the site emails (also when the send stopped
part-way) the job emails the operator (`EWS_OPERATOR_EMAIL`) one report instead of a copy of every site email:
a Delivered table (each IWM site, the forecast day, every address its bulletin went to and the IST time Gmail
accepted it, from `outbox/<run>/sent.json`; listed addresses with no record show as not sent) and a consolidated
IWM forecast (day-1 rain, high/low, WBGT band, wind, rain chance for days 1-7, days 8-14). A failed report is
logged in `status.json` (`delivery_report`) and does not fail the run. Preview or resend:
`python -m early_warning.delivery_report --run <run> [--send]`. New job modules must be added to
`notebook_deploy.MODULES` (guarded by `test_delivery_report.py`).

```bash
~/.venvs/ews/bin/python -m early_warning.daily_update                        # dry run (HEAD checks only)
~/.venvs/ews/bin/python -m early_warning.daily_update --apply --no-publish   # local test, ArcGIS untouched
~/.venvs/ews/bin/python -m early_warning.daily_update --apply                # what the scheduler runs
```
`--community --no-grid --publish` replaces the community layers and leaves the hosted GHSL grid untouched.

`arcgis_publish.py` (CHG-0851) turns the Today data (`build_today`, so the wording matches the page)
into one hosted feature service, **EWS Today (heavy rain)**: `sites` (level, rank, reason, email
text, people per ring, facility counts), `facilities`, `settlements`, `rings`, `water_lines`,
`water_areas`, `ghsl_grid` (GHSL 100 m cells within 5 km with people and built-up share, about
109,000 polygons), `india_outline` and the `daily` table. Without `--publish` nothing is sent.
`--publish` signs in with the stored profile `ews`, creates the service if missing (private), and
replaces each selected layer's rows; community layers only with `--community`. A service left
without layers by an interrupted first run gets its layer definitions on the next publish. The
`arcgis` package is installed in `~/.venvs/ews` only, with `six` (imported by `arcgis` but not
declared) and `keyrings.alt` (WSL has no system keyring; the `ews` profile password is kept,
obscured not encrypted, in `~/.local/share/python_keyring/keyring_pass.cfg`, mode 600); it declares `pyarrow<24`, but the venv keeps pyarrow
26.0.1 because pyarrow 23 cannot read the partitioned forecast archive (the publish path does
not use pyarrow). The web map **EWS Today map** is built in code by `arcgis_webmap.py` (CHG-0856; restyled in CHG-0857
after the Visualize Rivers community map: Esri India Topographic basemap, filled 1/3/5 km study bands
(published as bands, not discs), VR facility icons copied into `arcgis_vr_symbols.json`, VR
population/built-up/water colours, urgent sites drawn on top; dry run by default,
`--publish` creates or updates the private item); the Dashboard panels are placed by hand from
`ARCGIS_DASHBOARD.md` (CHG-0852).

`fetch_current.py` downloads, for one run, at the same steps for every part (3-hourly to 144 h,
6-hourly to 360 h = 15 days, the last step ECMWF open data publish; CHG-1015): IFS rain for the main
forecast and the ensemble; IFS main-forecast surface weather (2 m temperature and its 3/6-hourly
max/min, 2 m dew point, 10 m wind, gust, incoming solar radiation `ssrd`, surface pressure) and
ensemble gust; and NOAA GFS and GEFS rain, 2 m temperature and max/min, 2 m relative humidity, 10 m
wind, gust, downward solar radiation and surface pressure for an India box through NOMADS (2,688
paced requests). GEFS comes from the 0.25 degree files to 240 h and the 0.5 degree files after
(those carry no gust). Temperature, humidity and wind spread comes from GEFS rather than the ECMWF
ensemble, which has no area subsetting (about 15 GB more a day). Sizes and times for the 15-day
plan, measured on run 2026112412: about 5 GB of raw files (ECMWF 4.5 GB, NOAA 0.49 GB); NOAA 35 min, ECMWF 61 min, of which about 45 min were AWS retries before CHG-1021.
Both ECMWF streams are fetched from the Google mirror first; a step that fails there after the
retries is fetched again from AWS, and the other way round (CHG-1020, CHG-1021). AWS throttles with
HTTP 503 even at one request a second, so it is used for one HEAD request per run to read the ECMWF
publication time (the main run's last step), stored as `source_last_modified`.
ECMWF files are whole global fields (no area subsetting exists); the raw GRIB is kept under
`raw/ecmwf/run=<R>/` and `raw/noaa/run=<R>/` with SHA-256 manifests, so sites can be added later
without downloading again. Site values go to `forecast_units/model=<model>/run=<R>.parquet`; the
IFS surface table is `ifs_oper_sfc` (runs fetched before CHG-1015 have `ifs_oper_wind`).
ECMWF open data publish the gust (`10fg`) over the last hour every 3 hours to 90 h, not at all
from 93 to 144 h, and over 6 hours after that; the page labels this.

`met_daily.py` (CHG-1016) turns the IFS surface, GFS and GEFS tables into one row per site, member
and forecast day (00-00 UTC = 05:30-05:30 IST): max/min temperature (deg C), relative humidity
(mean/min/max %), mean vapour pressure, mean and max 10 m wind with the vector-mean direction it
blows from (degrees and 16-point compass), max gust, incoming solar radiation (MJ m-2), surface
pressure and FAO-56 Penman-Monteith reference evapotranspiration ET0 (mm/day, Allen et al. 1998),
the "drying conditions" index. ET0 is blank for incomplete days (e.g. the first day of a 12 UTC run).
`member_summary` gives the ensemble median and 10-90 % range. `drying_class` maps ET0 to Good
(>= 5 mm/day), Fair (3-5) or Poor (< 3, or when at least half the ensemble members give 2.5 mm or
more); absolute cut-offs (CHG-1017a, user kept absolute only). No published classification exists:
the cut-offs match FAO-56 Table 2's typical ranges for humid tropics, cited as such; the bulletin
shows ET0 next to the class ("Good 6 mm/day") or "rain likely" when rain forces Poor (CHG-1054). Since CHG-1056 the email calls it "Potential drying condition (reference
evapotranspiration, mm/day)", explains ET0 and the FAO-56 Table 2 benchmark in the footer, lists numbered
references, and links the public forecast archive Dashboard. CHG-1057 replaced Good/Fair/Poor with the "atmospheric drying potential" bands
Low (< 2 mm/day), Moderate (2-4), High (4-6), Very high (>= 6), proposed operational thresholds
(`met_daily.DRYING_BANDS`); rain no longer forces a class, the bulletin marks "rain likely" beside it. The
email also gained the Resilience Actions logo, lost the Timing column, and reads Week 1 forecast, its
details, then the Week 2 outlook. `notebook_deploy.DATA_FILES` takes the images from `bulletin_html.IMAGES`. Final CHG-1057 layout: a
[Resilience Actions | IRT] logo lockup (both 38 px high) at the top right; the site name shrinks only when
its longest word would not fit a 360 px phone; the word under today's temperature follows the icon;
premium styling (`bulletin_html.PREMIUM`: brand stripe, small-caps titles, soft-gloss Today panel, card
shadow, glossy chips) falls back to the flat look in clients that ignore gradients and shadows (Outlook desktop).
CHG-1058: the logo pair grows to 56 px on screens 600 px or wider (one media-query `<style>`; phones and clients
that drop it keep 38 px).

Crash audit (2026-12-02, CHG-1059): the day-1 check retries the IMD request three times and then leaves
the day due (a DNS failure stopped it on 1 Dec), works rain-only when the airport list fails, and checks each
day separately; in the daily job an archive failure no longer stops the site emails, any WBGT error or a
failed `thermofeel` install leaves the WBGT column blank, and a NaN drying class or member count no longer
crashes the email. The Week 1 wind cell reads "NE 13 (35)" (gust in brackets) with the Beaufort word below.

CHG-1060-1062 (2026-12-02) add three things to the email and Dashboard. The full methodology of the
forecast system (sources, every calculation, thresholds, validation, limits, change record) is kept in
[METHODOLOGY.md](METHODOLOGY.md), a living document updated with each methodology change.

- **Outdoor WBGT** (`wbgt.py`): daily peak sun-exposed WBGT, Liljegren et al. (2008) via `thermofeel` 2.3.0,
  from the ECMWF main forecast at every whole IST hour (temperature, vapour pressure, wind, pressure linear in
  time; radiation shaped by the top-of-atmosphere flux within each interval; direct fraction from Erbs et al.
  1982). Days 1-6 are 3-hourly; day 7 is 6-hourly with the 6 h maximum temperature placed at 13:30 IST.
  Input range checks stop a unit error (thermofeel returns a finite wrong value for pressure in the wrong
  unit). Bands (revised 2026-12-02 on physiological grounds) Low < 25, Moderate 25-28, High 28-30, Very high
  30-32, Extreme >= 32 deg C: ISO 7243:2017 reference values for acclimatised workers and the US military heat
  categories; 28/30/32 also match IRT's `wbgt_outdoor_route_b_days_ge_*` climate metrics. Email column "Outdoor WBGT (°C)" in Week 1 details,
  where Timing was, one decimal, days 1-7. No bias correction (user ruling).
- **Hindcast check** (`wbgt_hindcast.py`, study): 122 past 12 UTC runs, Mar-Jun 2025, 36 units, against ERA5
  hourly and a station-anchored value (ISD-Lite airport T, Td, wind with ERA5 radiation, 18 sites). Forecast
  minus station, peak 11:00-15:00 IST: bias -0.10 to +0.12 deg C on days 1-6 (+0.31 day 7), typical error
  1.19-1.45, same band 53-59 % with the five bands (94 % within one band), >= 30 deg C days caught 86-91 %. ERA5 runs 0.5 deg C above the stations (dew
  point too high), so it is not used to correct. Outputs under `<EWS_DATA_DIR>/experiments/wbgt_hindcast/report/`.
- **Heavy rain, two tiers** and **Beaufort wind words** (`categories.py`): "Heavy rain warning" when the
  likely upper end at the site reaches IMD heavy rain (64.5 mm; very heavy 115.6, extremely heavy 204.5), in a
  red banner, a red outline and HEAVY tag on the Week 1 day, a Today line and a subject prefix; "Heavy rain
  possible nearby" (amber, banner only) when only the 25 km amount reaches 64.5 mm. Day-1 check, Feb 2024-Nov
  2026: the warning fired 1.7 times per site per year and heavy rain followed 43 % of the time (24 % caught);
  the nearby trigger 6.3 times, 22 % (47 % caught). Wind words follow the Beaufort scale for the day's mean
  wind. Dashboard fields `wbgt_max_c`, `wbgt_band`, `wbgt_text`, `heavy_rain`, `beaufort` (`arcgis_forecast
  --apply-fields` adds them to the live tables; until then `arcgis_publish.only_known_fields` leaves them out),
  and table columns "Outdoor WBGT °C" and "Heavy rain" (`arcgis_reews.align_with_email`). The notebook installs
  `thermofeel==2.3.0`. Tests: `tests/test_wbgt.py`, `tests/test_wbgt_hindcast.py`, `tests/test_categories.py`.

`bulletin_weather`
(CHG-1022) takes humidity, ET0 and the drying class from the ECMWF main run only and adds GEFS
10-90 % ranges for temperature and wind: GFS 2 m humidity was 23-52 points too dry over the
northern plains against 13 airports' METARs (day-1 forecasts, 15-24 Nov 2026; evidence and method in
`<EWS_DATA_DIR>/experiments/rh_check_20261125/README.md`). Tests: `tests/test_met_daily.py`
(including FAO-56 Example 18 and a guard that GEFS never feeds humidity or ET0).

`bulletin.py` (CHG-1018a) builds the daily ReEWS forecast bulletin, one per site, for leachate
management; it makes no cover or open-to-sky recommendation (user ruling). Full days 1-14 only
(05:30-05:30 IST; the partial first and last periods of a run are not shown): probability of rain
(share of the 50 ECMWF + 31 GEFS ensemble members with at least 2.5 mm that day; the email says
"probability" since CHG-1053, the Dashboard still labels it "chance"), likely rain (their
25th-75th percentile), "heavier rain possible" (NMEP, shown in brackets in the day columns), rain timing (6-hour blocks where at least half the ECMWF members give 1 mm),
and from the ECMWF main run max/min temperature, humidity, wind and gust in km/h with direction, and
the drying class. Days 8-14 are an outlook (rain and temperature). GEFS is used for rain only.
`--write` writes one multipart (plain text + HTML) email per site to `outbox/<run>/<site_id>.eml`,
addressed to a placeholder: contacts will come from a private list and nothing is sent until SMTP
is configured. `emails.py` still serves the 2024 replay drill only. Tests: `tests/test_bulletin.py`.

```bash
~/.venvs/ews/bin/python -m early_warning.bulletin --run 2026112412 --site GUM   # print one bulletin
~/.venvs/ews/bin/python -m early_warning.bulletin --run 2026112412 --write      # 36 emails to the outbox
```

`arcgis_forecast.py` (CHG-1018b) prepares the bulletin for the ArcGIS Online service: table 10
`forecast_days` (14 rows per site), table 11 `run_status` (one row with the run shown, ok/failed
and the Dashboard banner text) and point layer 12 `forecast_sites` (one point per site with the
next-3-days headline, highest rain chance in days 1-3, list order with the wettest first, forecast
run). The public view gets the same tables and layer. Fields cannot be added to the old layer 0
`sites`: the public view blocks schema changes to source layers it uses (refused on 2026-11-25),
while new layers and tables are allowed. First published from run 2026112412 on 2026-11-25. Without flags it writes CSV copies to
`arcgis/<run>/` and lists every write; `--check-live` reads the live schema (read-only);
`--apply-schema` and `--publish` write and each need approval. A backup of the service, view, web
map and Dashboard definitions taken before CHG-1018b is in `arcgis/backup_20261125_113621/`.
Tests: `tests/test_arcgis_forecast.py`.

```bash
~/.venvs/ews/bin/python -m early_warning.arcgis_forecast --run 2026112412 --check-live   # read-only
```

`arcgis_reews.py` (CHG-1018c) turns the alert Dashboard into the ReEWS Dashboard and renames the four
items (ids unchanged): status banner from `run_status`, site list from `forecast_sites` (wettest
first), the site pop-up in Details, a 14-day chance-of-rain chart and the 14-day table from
`forecast_days`; the priority indicators and alert wording are gone. `arcgis_webmap.py` now draws
`forecast_sites` (layer 12) by the highest chance of rain in days 1-3 (under 20 %, 20-49 %, 50 % or
more). All publish code finds the items by id (`config.ARCGIS_ITEMS`), so the rename cannot make
`arcgis_publish` create a second service. The dry run writes the new and current JSON to
`arcgis/reews_<time>/`; `--publish-webmap`, `--publish-dashboard` and `--rename` write after backing
up. Tests: `tests/test_arcgis_reews.py` (against the Dashboard JSON backed up on 2026-11-25).

CHG-1075 (2026-12-03): both public Dashboards are titled **IRT NWFS** ("IRT NWFS: daily site
forecast", header subtitle "14-day site forecasts"; "IRT NWFS: forecast archive", subtitle
"Forecast archive"). The service, web maps, notebook tasks and emails keep "ReEWS". The header
carries the email's [Resilience Actions | IRT] lockup at the right: the header's logo slot sits left
and draws a wide image too small, so the lockup is the header's background image (right-aligned,
fit-height, about 54 px of logo in the 62 px header). `arcgis_reews.lockup_png` builds the PNG from
`assets/`, and `--upload-logo` creates or updates it in place as the public image item
`config.ARCGIS_ITEMS["dashboard_logo"]`, so its URL never changes. `brand_header` sets the header on
every `--publish-dashboard`, and the archive copies the live header (publish the live Dashboard
first). The short subtitles keep the logos clear of the text on a 390 px phone. `--test-copy` puts the
same JSON on the private test Dashboard, which cannot be rendered headless (PKCE sign-in).

`site/index.html` is one self-contained file (Leaflet 1.9.4, BSD-2, is inlined from `vendor/`)
with two tabs:

- **Today** (landing tab): headline counts, an India map of every active unit coloured by
  priority (outline from the IRT state boundaries), and a priority list. Levels
  (`priority.py`): **Prepare now** and **Heads-up** follow the replay rules (main-forecast
  24-hour window of 65 mm or more starting within 2 or 7 days, and at least 10 of 51 ensemble
  forecasts agreeing, scaled to the members available); **Watch** is display only, with no
  email: at least `WATCH_MIN_FRACTION` (10%, provisional) of ensemble forecasts reach 65 mm, or
  the main forecast does but the screen holds it back; otherwise **Clear**. Within a level: more
  agreeing forecasts, then the earlier window, then the heavier peak. Opening a site (map dot or
  list row) shows rain per day (05:30 to 05:30 IST), the message the Site manager would receive,
  a table comparing GFS/GEFS and wind (guidance only), and a community map for every site with
  prepared community data (all active units since CHG-0853; up to 150 nearest water features drawn): 1/3/5 km rings, GHSL population per ring, facilities and water on Esri street or
  satellite tiles (internet needed for tiles), with a link to the private ArcGIS community
  dashboard for Gummidipoondi, Bangalore and Mumbai.
- **2024: would it have worked?** opens with the headline result (against the nearest official
  station, at the operating screen) and steps through every archived forecast update. Two guided
  stories (CHG-0850), "Step through Cyclone Dana / Fengal", walk through each case one step at a
  time (Back / Next, no auto-play). Each step sets the replay to that moment, so the chart and
  decision panel show the forecast as it stood; the steps, numbers and emails are generated from the
  replay data at the operating screen, and notice times use the nearest-station scorecard. Outlook
  and preparation notices are shown as **Heads-up** and **Prepare now**.
- **Technical details** (folded, at the bottom) holds the performance scorecards, the
  screening-level selector, the observed-source table and the method.

`community.py` (CHG-0847) prepares, within 5 km of each requested site: people per ring from
GHSL GHS-POP R2023A 2020 at 100 m (cells assigned by geodesic distance to the cell centre;
two 1000 km tiles cached in `community/_ghsl/`); OpenStreetMap schools, health facilities,
community buildings and water (queries and categories copied from the Visualize Rivers project
and reviewed); and IRT rural-facility records (high schools and above, health centres and
hospitals, panchayat headquarters; veterinary hospitals excluded). The Gummidipoondi ring totals
reproduce Visualize Rivers' independent result to within 3%. Since CHG-0854 the maps also carry the Visualize Rivers facility
range (toilets and water points, banks and fuel stations, bus and rail stops, places of worship, as
lettered markers in eight classes), OpenStreetMap village and town names (points, not boundaries; up
to 25 per map), and switchable GHSL population-density and built-up shading clipped to 5 km with the
Visualize Rivers class breaks. Duplicates are removed only between OpenStreetMap and the IRT records
(150 m) or for same-named OpenStreetMap features (100 m), so neighbouring facilities are no longer
merged; Gummidipoondi, Bangalore (KWMP) and Mumbai now match the Visualize Rivers health, school and
water-point counts. Survey of India village boundaries are not used: the Visualize Rivers copy is
ORGI working data with unrecorded reuse terms and covers three states only. GHSL spreads population over built-up
area and overstates residents in industrial estates; the page rounds and labels it as an estimate.

The previous **Current Forecast** tab (`live.py`, `gfs.py` snapshots) is replaced by Today;
`build_live` and `build_gfs` remain in `build_page.py` for their regression tests but are no
longer embedded.

Former Current Forecast rainfall headlines are **peak 24-hour totals (mm / 24 h)**,
not seven-day accumulated rainfall. The page builder limits rainfall window ends
to after each source's saved snapshot time and no later than seven days after
it, shows that cutoff, and recomputes the displayed peak and available IFS member
exceedance counts for the same period. Rolling windows can start before the
snapshot; missing values remain unavailable. Saved source snapshots may contain
longer horizons, but rebuilding the page applies the display limit (CHG-0838).
Wind/gust guidance retains its separately labelled sampled horizon. This is a
display correction; the existing event/notice rule and historical scores are
unchanged.

The [combined-alert method review](ALERT_METHOD_REVIEW.md) records the local
2024 IFS coverage, sampled NOAA GFS/GEFS archive checks, actual ensemble member
counts and candidate probability-to-action methods (CHG-0839). These are research
findings and proposals, not an adopted alert rule. A subsequent isolated daily
GEFS/GFS download and evaluation is documented below (CHG-0841).

`page_template.html` holds the layout, styles and script. `build_page.py` exports
all the data the page shows (`/*DATA*/` in the template), so the page is always
regenerated, never edited by hand. Replay cases are grouped from the events;
names for known cyclones come from `CASE_NAMES` in `config.py`, and
`OPERATING_MIN_MEMBERS` sets the screening level the page opens on.

Emails are written as `.eml` files and shown in the page. Nothing is sent.

## Combined-forecast replay experiment (CHG-0841)

This isolated experiment uses the original **three** sites and 1 October–15
December 2024 run dates. It compares deterministic IFS/GFS, 51-member IFS and
31-member **one-degree daily GEFS**, not a native quarter-degree GEFS extraction.
Nine GEFS run dates are missing; the accepted pilot excludes those cycles from
every benchmark, leaving 67 common runs and 1,407 forecast targets. There is no
first-day GEFS interval; leads cover +24..48 through +168..192 hours.
See [results and methodological limits](COMBINED_REPLAY_RESULTS.md). The logistic
combination did not beat the raw ensemble fractions on this sample. No live
alert policy, scheduler, dashboard or email output is changed.

The existing EWS environment supplies numpy, pandas, netCDF4, eccodes and
requests; this experiment adds no dependencies. `calibration.py` implements
ridge logistic fitting in numpy. `probability_replay.py` performs held-out
weather-period validation with an eight-day training exclusion margin, separate
IMERG/CMORPH fits, four-source warning checks and declared cutoff sensitivities.
Final satellite totals are retrospective labels. A fitted output is a candidate
probability, not certified calibration or a predicted rainfall amount.

To reproduce the completed pilot from preserved normalised inputs, run these
steps from the repository root, in order:

1. **Verify inputs; no download or output writes.** This checks the historical
   IFS inventory, saved observation windows, preserved GFS/GEFS and their hashes.

   ```bash
   ~/.venvs/ews/bin/python - <<'PY'
   from pathlib import Path
   import hashlib, json
   root = Path('/mnt/d/projects/emergency_warning_system/data')
   for model in ['ifs_oper', 'ifs_ens']:
       files = [p for p in (root/'forecast'/f'model={model}').glob('run=*.parquet') if '2024100100' <= p.stem[4:] <= '2024121523']
       assert len(files) == 152, (model, len(files))
   for name in ['imerg', 'cmorph', 'imd', 'gsod']:
       assert (root/'replay'/f'observed_windows_{name}.parquet').is_file(), name
       assert (root/'replay'/f'observed_spells_{name}.parquet').is_file(), name
   study = root/'experiments/combined_forecasts_20261112'
   assert len(list((study/'input/gfs/runs').glob('*/points.parquet'))) == 76
   assert (study/'input/gefs/points.parquet').is_file()
   for name, expected in json.loads((study/'manifest.json').read_text())['files'].items():
       assert hashlib.sha256((study/name).read_bytes()).hexdigest() == expected, name
   print('Historical inputs and preserved study hashes verified')
   PY
   ```

2. **Run the offline experiment; writes only the named output directory.**
   `EWS_DATA_DIR` explicitly selects the existing IFS/observation inputs.
   The missing-run flag permits the documented common-run cohort, while still
   requiring coverage of every assessed target day. Fits can use other dates
   later in the season, so this is retrospective cross-validation, not a model
   trained and operated in 2024. Twelve-hour GEFS latency is a scenario, not
   qualified publication history.

   ```bash
   EWS_DATA_DIR=/mnt/d/projects/emergency_warning_system/data ~/.venvs/ews/bin/python -m early_warning.probability_replay --output /tmp/ews_combined_replay_reproduced --gfs-dir /mnt/d/projects/emergency_warning_system/data/experiments/combined_forecasts_20261112/input/gfs --gefs-file /mnt/d/projects/emergency_warning_system/data/experiments/combined_forecasts_20261112/input/gefs/points.parquet --daily --allow-missing-gefs-runs
   ```

3. **Read results.** Open `/tmp/ews_combined_replay_reproduced/report.html`.
   CSVs contain probability scores, alert outcomes, six-case results and each
   held-out prediction. JSON records source coverage, folds, transforms,
   coefficients and reliability bins. Deterministic 0/1 scoring rows are binary
   threshold benchmarks, not claims of weather certainty. The original
   twice-daily IFS screening baseline is exported separately because its cadence
   and assessed windows differ from the daily comparison.

For a fresh source download instead of preserved inputs, first inspect both
plans (no network or output writes), then fetch GFS and GEFS to separate new
directories. These commands are in execution order. The GFS route used here
transfers roughly 443 MB of indexed rainfall fields, not full GRIB files;
GEFS uses small weekly point subsets. Both cache bounded responses and pace
requests. Do not point them at operational forecast directories.

```bash
~/.venvs/ews/bin/python -m early_warning.gfs_history --output /tmp/ews_fresh_gfs --hours 0 --steps 24:192:24 --transport noaa-range --dry-run
~/.venvs/ews/bin/python -m early_warning.gefs_daily --output /tmp/ews_fresh_gefs --dry-run
~/.venvs/ews/bin/python -m early_warning.gfs_history --output /tmp/ews_fresh_gfs --hours 0 --steps 24:192:24 --transport noaa-range --workers 3
~/.venvs/ews/bin/python -m early_warning.gefs_daily --output /tmp/ews_fresh_gefs
```

Both downloads must return success. Verify 76 GFS `runs/*/points.parquet` files
and GEFS `points.parquet`; their summary JSON files must report no transport
failures. Then run step 2 with those fresh paths. Masked GEFS values remain
missing even when all requests succeed. A different set of missing cycles is
a different cohort and must be documented before comparing scores.

The saved [24-hour latency / separate-stage-threshold report](../docs/diagnostics/ews_combined_replay_20261112/sensitivity_24h/report.html)
adds `--cutoffs 0.1 --preparation-cutoff 0.2 --gefs-latency-hours 24` to step 2,
with a separate output directory. It tests 10% outlook and 20% preparation;
it changes both latency and stage policy, so it does not isolate latency effects.

Verification: `~/.venvs/ews/bin/python -m pytest early_warning/tests -q`.
`tests/test_calibration.py` covers missing/NaN/constant/extreme inputs, exact
source intervals and member counts, purged folds, held-out-label isolation,
ensemble-only triggers, separate stage thresholds and warning-duration unions.
Manual review: switch training/verification references, cutoffs and cases in
the offline report; compare table cells to the associated CSVs and inspect the
missing-run disclosure. No operational page rebuild is required.
