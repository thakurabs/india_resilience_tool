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
through +192 h. Rainfall uses differences of run-start accumulations; wind/gust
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

## Dashboard, live snapshot and emails

```bash
~/.venvs/ews/bin/python -m early_warning.live          # status from the latest archived runs
~/.venvs/ews/bin/python -m early_warning.build_page    # writes site/index.html and outbox/*.eml
```

`site/index.html` is one self-contained file with three tabs:

- **Hindcast Replay** steps through every archived forecast update. For each
  update and site it shows the forecast as it stood, what the system would have
  done, and (on request) the observed rain from every source.
- **Performance** scores preparation emails against each observed source at the
  selected ensemble screening level; each count opens the cases behind it.
- **Current Forecast** is a saved snapshot from `live`; the page does not refresh.

Current Forecast rainfall headlines are **peak 24-hour totals (mm / 24 h)**,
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
