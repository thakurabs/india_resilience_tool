# Subset-provider qualification — 11 November 2026

## CMORPH: bounded transport parity passed (CHG-0833)

NCAR's NetCDF Subset Service was compared with NOAA's original global hourly
files at every registered site: GUM, JAJ, HAL, MUM, BLR and ADP. The five UTC
hours were 1 October 00:00, 24 October 12:00, 25 October 00:00, 30 November 04:00
and 1 December 00:00, all in 2024. These cover calm conditions and the Dana and
Fengal periods.

- All **30 grid-point/time comparisons passed** at the same nearest cells.
- Maximum absolute rainfall difference: **0.000000305176 mm** (tolerance 0.00001 mm).
- All point-response bodies together: **5,203 bytes**, excluding HTTP overhead.
- Every response is checked for time, coordinates and `mm/hr` units. The server
  decodes packing; an hourly rate is numerically the amount in that hour.
- Missing or invalid negative rainfall remains missing, never zero.

`cmorph_subset.py` reproduces this bounded check. The observation downloader now
defaults to `--cmorph-provider ncar`, with two workers and globally paced point
requests. `--cmorph-provider noaa` retains the original full-field route.
Complete existing site-days are reused, including legitimate NaNs; missing or
partial site-days are fetched and merged atomically. Failure leaves the old
day file intact. This is source-transport parity, not full-period coverage or
independent observational validation. The full six-site observation backfill
has not been run.

Replay eligibility is now explicit: a registered site needs some valid rainfall
data in **every replay forecast cycle** before it enters event scoring. Sites
without that coverage are recorded as unassessed, rather than counted as misses
merely because their observations arrived first. This is a cycle gate, not a
guarantee of complete lead or observation coverage. A staged replay of the
existing data reproduced **every screening-comparison row exactly**, across all
four observation sources and all five screening levels. The three new sites
remain unassessed for historical IFS; no thresholds or event rules changed.

## TIGGE: request pack ready; authenticated sample pending (CHG-0834)

The user confirmed that ECDS access is not configured. The existing
`~/.cdsapirc` targets the Climate Data Store, not ECDS, and was left unchanged.
No account was created and no dataset terms were accepted on the user's behalf.

`tigge.py` prepares small control and perturbed requests for Gummidipoondi,
30 November 2024 00 UTC, at +12/+24/+36/+48 hours. Its offline validator requires
all **51 members × 4 leads = 204 values**, a matching grid, compatible rainfall
units and numerical agreement with our IFS ensemble within 0.01 mm. Passing
does not automatically adopt TIGGE for replay: the 48-hour access delay still
requires an availability-policy review.

To obtain the real sample:

1. Sign in to [ECDS](https://ecds.ecmwf.int/) using your ECMWF account, or register
   if needed. Open [TIGGE](https://ecds.ecmwf.int/datasets/tigge-forecasts?tab=download)
   and manually review/accept its dataset terms.
2. Run `python -m early_warning.tigge` in the EWS environment. It writes the
   request JSON files under `data/qualification/tigge/`; inspect their selections.
3. Use the ECDS download form with those selections, once for control and once
   for all perturbed forecasts. Save the GRIB files to
   `data/qualification/tigge/input/control.grib2` and `perturbed.grib2`.
4. Verify both files exist and are nonempty before validating them:

```bash
~/.venvs/ews/bin/python -c "from pathlib import Path; root=Path('/mnt/d/projects/emergency_warning_system/data/qualification/tigge/input'); files=[root/'control.grib2',root/'perturbed.grib2']; assert all(p.is_file() and p.stat().st_size > 0 for p in files), 'Both TIGGE sample files are required'; print('Both sample files are present')"
~/.venvs/ews/bin/python -m early_warning.tigge --validate /mnt/d/projects/emergency_warning_system/data/qualification/tigge/input/control.grib2 /mnt/d/projects/emergency_warning_system/data/qualification/tigge/input/perturbed.grib2
```

The validation command writes `sample_parity.csv` and `status.json`. It does
not change the forecast archive or scores. Synthetic tests verify its gates;
they do not establish access to or agreement of the actual TIGGE data.

For later API automation, [ECDS documents](https://ecds.ecmwf.int/how-to-api)
`https://ecds.ecmwf.int/api` and the CDS API client with an ECDS personal token.
Use a dedicated ECDS configuration or explicit client arguments so the existing
CDS configuration is preserved. `cdsapi` is not currently installed in the EWS
environment; the manual sample route above needs no new dependency. Do not paste
tokens into chat or commit them.

## GFS: six-site snapshot integrated (CHG-0835)

The **11 November 2026 00 UTC** NOAA GFS run was fetched through NOMADS GRIB
Filter, with 16 leads (+12 through +192 hours, every 12 hours). One grid-aligned
regional box, 73–88.25 E and 13–23 N, covers all six sites. Total response bodies:
**258,518 bytes** (excluding HTTP/index overhead and any failed requests).
Requests were separated by at least ten seconds, including retries.

The saved snapshot contains rainfall, 10 m u/v wind, derived wind speed and
gust guidance. The decoder verifies run/lead identity, units and spatial size;
it chooses rainfall accumulated **from run start**, rejecting ambiguity and
ignoring shorter accumulations found in the same files. Rolling 24-hour rain
is calculated only when both endpoints exist. Missing values remain missing.
Run caches carry the site/step specification and refuse incompatible reuse.

The page's Current Forecast view now includes a separate GFS section for all
six sites, with rain in mm and sampled winds/gusts in m/s. Its 12-hour sampling
can miss brief peaks. It is an additional deterministic guidance source, not
an ensemble member, and does not issue notices or enter the IFS scorecards.
Original publication times are unverified; retrieval times are retained and the
page labels the run and saved-snapshot times explicitly. This is a current
forecast demonstration, not a 2024 GFS hindcast evaluation.

## Evidence and verification

Runtime artifacts (outside git):

- `data/qualification/cmorph_ncar/{summary.json,point_parity.csv}`
- `data/qualification/tigge/{status.json,control_forecast.json,perturbed_forecast.json}`
- `data/gfs/status.json` and `data/gfs/runs/2026111100/` (specification, per-lead
  site extracts and transfer log)
- `data/site/index.html` (updated demo)

Validation: 36 EWS pytest cases passed, including real ecCodes synthetic GRIB
fixtures, wrong intervals/runs, duplicates, missing data, archive preservation,
TIGGE member/grid gates and replay eligibility. Chromium checks found six GFS
cards and twelve charts, correct wind units/timing, no page errors, and working
original replay/missing-data states. Existing IFS scorecards matched exactly
after the eligibility change.

Manual check: open Current Forecast and inspect GFS guidance at all six sites;
hover rainfall and wind charts to check units/time descriptions. Open Mumbai in
the historical replay and confirm it remains unassessed until its IFS archive
is backfilled. Return to Gummidipoondi and confirm the existing cases still work.
