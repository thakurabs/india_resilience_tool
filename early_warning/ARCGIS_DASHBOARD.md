# ArcGIS Online Dashboard build sheet: Today tab (CHG-0852)

## Current state: ReEWS daily site forecast (CHG-1018b/c, 2026-11-25)

The alert Dashboard below was replaced on 2026-11-25 by the **ReEWS** daily forecast Dashboard, built
in code (`python -m early_warning.arcgis_reews`; nothing below needs hand editing). Same item ids, new
titles:

| item | title | id | sharing |
|------|-------|----|---------|
| Service | **ReEWS data** | `b551a3b97117427cb8c4ea688b8c7444` | organisation |
| View | **ReEWS data — public view** | `fee34c74080f42eb9764fdf0700cff6a` | public |
| Web map | **ReEWS map** | `5e8163d91ef34f0dac57d04994487095` | public |
| Dashboard | **ReEWS: daily site forecast** | `eb8a4137b763492a92dfb15b9dda17e7` | public |

Data (`arcgis_forecast.py`): table 10 `forecast_days` (14 rows per site, in list order), table 11
`run_status` (banner text), layer 12 `forecast_sites` (points, `fc_order` wettest first). Layout:
header "ReEWS"; left column = status banner (one-row list on `run_status`) over the site list
(`forecast_sites` by `fc_order`); centre = map (sites coloured by highest chance of rain in days 1-3:
under 20 %, 20-49 %, 50 % or more); right column = selected site (the `forecast_sites` pop-up), chance
of rain per day (chart, 14 bars) and the 14-day table. List and map clicks filter the right column by
`site_id`; with nothing selected it shows the first site in the list. The old layer 0 `sites`,
table 8 `daily` (12 Nov alert data) and the hidden layer 7 `india_outline` were removed from the
service, the public view and the web map on 27 Nov 2026 (CHG-1032; rows and definitions backed up
under `<EWS_DATA_DIR>/arcgis/drop_dead_layers_20261127_102307/`). The sections below that describe
the old alert Dashboard (layers 0 and 8) are kept as history.

Backups: definitions before CHG-1018b in `arcgis/backup_20261125_113621/`; web map and Dashboard JSON
just before the CHG-1018c writes in `arcgis/reews_20261125_130316/` (`*_before.json`). To roll the
Dashboard back, put `dashboard_before.json`'s `data` back with `item.update(data=...)` and republish the
alert web map; the sections below describe that older Dashboard.

## Open issues: fix before rollout

### EWS-BUG-01: list and map selections fight each other (Dashboard UI)

Recorded 2026-11-26; user ruling: fix later, but **before rollout**.

ArcGIS Dashboards combines (AND) the site list's selection and the map's selection when both filter
the same panels. On the **public** Dashboard today:

* clicking a dot on the map and then a different site in the list leaves the Selected site panel,
  chart and table **empty** (the panels query `where=1=0`; reproduced headless on 2026-11-25);
* clicking the selected list item again clears the list selection and the list's zoom action then
  zooms the map back out to India.

Tried in the private test Dashboard **ReEWS TEST (private, do not share)**
(`a013f8f2ffd74b6bbf4aa599237353e9`), built by `arcgis_reews.fix_interactions` and
`python -m early_warning.arcgis_reews --test-copy`:

1. list filter also filters the map's site layer by `site_id`: panels no longer go empty and a second
   list click no longer zooms out (zoom/flash `requiresSelection: true`), **but** the map then shows only
   the selected dot, and the map's "Initial view" button returns to India with only that dot;
2. same filter matched on `fc_run` (one value for all sites) instead: "Initial view" still does not show
   all dots, probably because the list and the map layer read the same data source (layer 12), so
   Dashboards filters by the selected feature and ignores the field map (not verified).

Wanted behaviour (user, 2026-11-26): a list click zooms the map and updates the panels; a map click opens
the pop-up and updates the panels (and ideally highlights and scrolls to the site in the list, which
Dashboards has no action for); "Initial view" shows India with all sites; no click order leaves the
panels empty.

Next steps when picked up:

* test headless, which needs a test Dashboard and test web map shared with Everyone for the test
  (the user shares; tools cannot make items public);
* first variant to try: give the list its own hidden copy of the site layer in the test web map, so its
  filter on the visible layer crosses data sources and the `fc_run` match is honoured;
* fallback: option A (the list drives the panels and zooms; a map click only opens the pop-up);
* longer term: ArcGIS Experience Builder, whose widgets share one selection.

The test Dashboard also has the shorter table headers (Day, Rain %, Rain mm, Timing, Max/min °C,
Humidity %, Wind km/h, Drying); the public one still has the longer, cut-off headers. Whole-number
percentages and "Wed 25" day labels are already live (data change, 2026-11-25).

---

## Superseded: heavy-rain alert Dashboard as built on 2026-11-17

This sheet records the live Dashboard of the **Today** tab only, as built on 2026-11-17: header, four
level counts, priority list, map, selected-site panel, rain per day, and a table of other models. All
data comes from the hosted feature service written by `python -m early_warning.arcgis_publish`
(CHG-0851). Field names below are exact.

Items (organisation `resilienceaction`, owner `abs.thakur`, shared with the organisation only):

| item | id |
|------|----|
| Service **EWS Today (heavy rain)** | `b551a3b97117427cb8c4ea688b8c7444` |
| Web map **EWS Today map** | `5e8163d91ef34f0dac57d04994487095` |
| Dashboard **Heavy Rainfall Early Warning: Today** | `eb8a4137b763492a92dfb15b9dda17e7` |

Several Dashboard settings below were written in code through the ArcGIS API (the editor offered no
control for them, or code was quicker). A copy of the Dashboard JSON is saved before every such write as
`<EWS_DATA_DIR>/arcgis/dashboard_backup_<timestamp>.json`. If you edit in the Dashboard editor, close any
older editor tab without saving, or it overwrites newer settings.

## 1. Data: service layers

| id | layer | used for |
|----|-------|----------|
| 0 | `sites` | counts, priority list, map dots, selected-site panel |
| 1 | `facilities` | community map (facility icons) |
| 2 | `settlements` | community map (place names) |
| 3 | `rings` | community map: 0–1, 1–3 and 3–5 km study bands (bands with a hole since CHG-0857) |
| 4 | `water_lines` | community map (rivers, canals, drains) |
| 5 | `water_areas` | ponds and tanks (outlines kept since CHG-0855) |
| 6 | `ghsl_grid` | population / built-up shading, visible only when zoomed in |
| 7 | `india_outline` | national boundary as used in IRT (switched off; the basemap carries it) |
| 8 | `daily` (table) | rain per day chart, other-models table |

Every layer carries `site_id`, which joins the layers and the table.

`daily` rows are written in priority order (rank 1 first), then day order. The Dashboard relies on this:
with nothing selected, the chart and the table show the first 8 rows, i.e. the top-ranked site
(regression test in `tests/test_arcgis_publish.py`, CHG-0883).

## 2. Web map

Built in code (CHG-0856, restyled CHG-0857): `python -m early_warning.arcgis_webmap --publish` creates or
updates **EWS Today map**. It follows the Visualize Rivers community map: India Topographic basemap (India
worldview), filled study bands, VR facility icons and colours, population shading at 45 % layer opacity
(CHG-0884). Community layers draw only when zoomed in beyond 1:150,000; bands beyond 1:250,000.

The `sites` pop-up carries the full selected-site content (summary, reason, people within 5 km, facility
counts, the email draft in a box with a blue left edge, and the community caveats; CHG-0882), because the
Dashboard's Details element shows the layer pop-up rather than its own template.

Do not edit the web map by hand in Map Viewer: the next `arcgis_webmap --publish` replaces it.

## 3. Dashboard layout (desktop)

Title **Heavy Rainfall Early Warning: Today**, theme **Light**. Columns 20 % | 50 % | 30 %.

| element (editor name) | position | type |
|------------------------|----------|------|
| Header | full width, top | Header |
| Forecast time (`Rich text (1)`) | left column, top | Rich text |
| Level counts (`Indicator (1)` and three copies) | left column, 2 × 2 under the forecast time | Indicator |
| Priority list (`List (1)`) | left column, rest of the height | List |
| Map (`EWS Today map`) | centre column, full height | Map |
| Selected site (`Details (1)`) | right column, top | Details |
| Rain per day (`Serial chart (1)`) | right column, middle | Serial chart |
| Other models (`Table (1)`) | right column, bottom | Table |

Layout tip from the build: the editor docks an element against one element's edge reliably, but
group-level drops tend to land at the wrong level. Build the left column by dropping onto single
elements' top, right and bottom edges.

### 3.1 Header and forecast time

* Header (View → Header): title "Heavy Rainfall Early Warning", subtitle "Re Sustainability sites across
  India".
* Rich text above the counts: "Forecast of Thu 12 Nov, published 12 Nov, 13:04 IST · all times IST". The
  forecast is fixed by ruling. If the Dashboard goes live, replace this text with a Details element on
  `sites` showing `{forecast_label}`.

### 3.2 Level counts (4 Indicators)

Source `sites`, *Statistic: Count* on `OBJECTID`, one filter each. `prepare` and `headsup` are typed into
the filter value box (the picker only lists values present in today's data). Top and bottom text heights
are capped (16 % and 9 %, set in code) so the four boxes use the same text sizes.

| indicator | filter | top text colour | bottom text |
|-----------|--------|-----------------|-------------|
| Prepare now | `tier = 'prepare'` | `#d03b3b` | "sites need attention" |
| Heads-up | `tier = 'headsup'` | `#ec835a` | "sites need attention" |
| Watch | `tier = 'watch'` | `#fab219` | "sites need attention" |
| Clear | `tier = 'clear'` | `#0ca30c` | "sites" |

Each indicator carries an info (i) text with the level's rule (from `priority.py` and `config.py`):

* Prepare now: main ECMWF forecast ≥ 65 mm in 24 hours starting within 2 days, and at least 10 of the 50
  ensemble forecasts agree; the site manager gets a "Prepare now" email.
* Heads-up: as Prepare now, but the heavy-rain day starts 2 to 7 days ahead; early planning message.
* Watch: no email; at least 5 of 50 ensemble forecasts (1 in 10) reach 65 mm within 7 days, or the main
  forecast does but too few ensemble forecasts agree.
* Clear: main forecast below 65 mm and fewer than 5 of 50 ensemble forecasts reach it in 7 days.

### 3.3 Priority list

* Source `sites`. Maximum features 36. Sort `tier_order` ascending, then `rank` ascending.
* Line item: **`{field/rank} · {field/short_name}`**, then `{field/tier_label} · {field/summary_line}`.
  Icon: Symbol. Show search: on.
* Actions → Selection mode **Single**; when selection changes:
  * **Filter** `Details (1)` (same layer, no mapping), `Serial chart (1)` and `Table (1)` (field mapping
    `site_id` → `site_id`). *Render only when filtered*: **off** for all.
  * **Zoom** and **Flash** on the map.

### 3.4 Map

* Map **EWS Today map**. Tools: Search, Legend, Layer visibility, Basemap switcher, Initial view and
  bookmarks (home), Find my location; scalebar Line. **Point zoom scale 70,000**, so a zoom from the list shows
  the whole 5 km circle with the community layers.
* Layer actions → **Sites (priority level)** → Filter: the same three targets and mappings as the list,
  *Render only when filtered* off. When map is clicked: **Show pop-up on, Select feature on**.
* Both the list and the map drive the panels (user decision). Dashboards keeps the two selections apart
  and combines them: after clicking a dot, press the map's clear-selection × (top left of the map) before
  choosing from the list, or the panels go empty.

### 3.5 Selected site (Details)

* Source `sites`, maximum features 1, sort `tier_order`, then `rank` (with nothing selected it shows the
  top-ranked site). Title and Contents on; Media and Attachments off.
* The content is the `sites` pop-up from the web map (section 2); the editor offers no template here.

### 3.6 Rain per day (Serial chart)

* Source `daily`. Categories from **Features**, category field **`day_label`** (`day_axis` is not used:
  the chart ignores its line break and the labels overlap). Sort `OBJECTID` ascending, maximum categories
  **8**.
* Series (both columns, both on the primary axis): `main_mm` "Main forecast" `#2a78d6`; `wet_mm`
  "Wetter end (90p)" `#3d5a73`.
* Value axis: minimum 0, **maximum 100** (so the 65 mm guide always shows and sites share one scale),
  title "mm per day". Guide at 65, "trigger 65 mm", `#d03b3b`.
* Info (i): main forecast = ECMWF's single high-resolution forecast; wetter end (90p) = 90th percentile of
  the 50 ECMWF ensemble forecasts, so 1 in 10 is wetter; days run 05:30 to 05:30 IST; the number of
  forecasts reaching 65 mm each day is in the table below.

### 3.7 Other models (Table)

* Source `daily`, Features table. Sort `OBJECTID` ascending, maximum features **8**.
* Columns: Day `day_label` · ECMWF (mm) `main_mm` · ECMWF ≥ 65 `ens_label` · GFS (mm) `gfs_mm` ·
  GEFS ≥ 65 `gefs_label`. Wind columns were dropped (guidance only, no trigger).
* Info (i): "The priority level uses the ECMWF forecasts; US models are shown for comparison."

## 4. Phone layout

Not built (deferred on 2026-11-17). Intended order when it is: header, level counts (2 × 2), priority
list (about 5 rows), map, selected site, rain per day, other models; no horizontal scrolling.

"Add mobile view" in the editor creates an empty shell (`mobileView` with a bare `dockingLayout`) and an
empty `elementMappings`; the format for phone elements is not documented. To build it in code, first add
one element to the mobile view in the editor, save, and read the JSON to learn the format.

## 5. Sharing and refresh

1. The service, the web map and the Dashboard are shared with **the organisation**, not with Everyone.
   Pages show forecast-based guidance and are not public warnings.
2. Daily refresh, from the workstation (not scheduled; the demo forecast is fixed at 12 Nov 2026 00 UTC):

   ```bash
   python -m early_warning.fetch_current
   python -m early_warning.build_page
   python -m early_warning.arcgis_publish --publish
   ```

   The publish replaces only `sites` and `daily`. Re-run with `--community --publish` only after
   `community.py` has been re-run (`--no-grid` leaves the hosted grid untouched).
3. During a refresh the `sites` and `daily` rows are briefly empty while they are replaced. Dashboards
   refresh every 5 minutes by default, so a view can rarely catch the gap; the next refresh corrects it.

## 6. Checks before sharing more widely

* The four counts add up to 36 and match the page's Today tab for the same run.
* With nothing selected, Details, chart and table all show the rank 1 site.
* Selecting a site in the list, or clicking its dot, switches all three to that site (8 days).
* Zooming to a site shows bands, facility icons and place names; population shading switches on and off.
* The phone layout opens with no horizontal scrolling.
