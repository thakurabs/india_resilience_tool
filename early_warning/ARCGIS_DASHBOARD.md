# ArcGIS Online Dashboard build sheet: Today tab (CHG-0852)

This sheet builds the live Dashboard of the **Today** tab only. It follows the dark-theme mockup:
header, four level counts, priority list, map, selected-site panel, rain per day, and a table of
other models and wind. All data comes from the hosted feature service written by
`python -m early_warning.arcgis_publish` (CHG-0851). Field names below are exact.

Before you start:

* The service **EWS Today (heavy rain)** exists and has been loaded once with `--community`.
* Signing in uses the same organisation account as the `ews` profile.

## 1. Data: service layers

| id | layer | used for |
|----|-------|----------|
| 0 | `sites` | counts, priority list, map dots, selected-site panel |
| 1 | `facilities` | community map (lettered markers) |
| 2 | `settlements` | community map (place names) |
| 3 | `rings` | community map (1, 3, 5 km rings) |
| 4 | `water_lines` | community map (rivers, canals, drains) |
| 5 | `water_areas` | ponds and tanks. Empty until the CHG-0855 simplifier fix (see the note at the end) |
| 6 | `ghsl_grid` | population / built-up shading, visible only when zoomed in |
| 7 | `india_outline` | national boundary as used in IRT |
| 8 | `daily` (table) | rain per day chart, models and wind table |

Every layer carries `site_id`, which joins the layers and the table.

## 2. Web map: build this first, in Map Viewer

Done in code (CHG-0856): `python -m early_warning.arcgis_webmap --publish` creates or updates
**EWS Today map** exactly as described below. Since CHG-0857 the map follows the Visualize Rivers
community map instead of the dark styling below: India Topographic basemap (India worldview), filled
study bands, VR facility icons and colours. The IRT outline is kept but switched off. Steps 1 and 3–8
below describe the original dark styling and are superseded by `arcgis_webmap.py`.

1. **New map.**
   * Basemap: *Dark Gray Canvas*.
   * Map properties → **Worldview: India**, so that the basemap's own boundaries follow the Indian
     view.
   * Keep `india_outline` as well, as a thin line (`#c3c2b7`, 1 px, no fill). If the worldview
     setting is not available in the org, the outline layer is the fallback. In that case turn off
     the basemap's boundary reference layer.
2. **Add the service.** Add all layers except the `daily` table. Draw order, top to bottom:
   `sites`, `settlements`, `facilities`, `rings`, `water_lines`, `water_areas`, `ghsl_grid`,
   `india_outline`.
3. **`sites`**
   * Style: *Types (unique symbols)* on `tier_label`.

     | `tier_label` | colour |
     |--------------|--------|
     | Prepare now | `#d03b3b` |
     | Heads-up | `#ec835a` |
     | Watch | `#fab219` |
     | Clear | `#0ca30c` |

     Use a 1.5 px white outline.
   * Size: 16 px for Prepare now, Heads-up and Watch; 9 px for Clear.
   * Labels: `rank` centred on the dot, for `tier <> 'clear'` only. Use dark text on Watch and
     white on the others.
   * Pop-up: title `{short_name}: {tier_label}`, text `{summary_line}`, then `{reason}`.
4. **`facilities`**
   * Style: *Types* on `cls_label`, using these colours (as on the page):

     | `cls_label` | colour |
     |-------------|--------|
     | Health facility | `#c62828` |
     | School / college | `#6a3fb5` |
     | Panchayat office | `#455a64` |
     | Community building / police | `#00796b` |
     | Toilet / water point | `#01579b` |
     | Bank / fuel | `#6d4c41` |
     | Bus / rail stop | `#e65100` |
     | Place of worship | `#ad1457` |

   * Label each marker with `letter` in white, so a type never depends on colour alone.
   * Visible range: zoomed in beyond 1:150,000.
   * Pop-up: `{name}`, `{cls_label}`, `{dist_km} km`, `{source}`.
5. **`settlements`**
   * No symbol. Label with `name` in italic `#f0efec`, with a halo.
   * Visible beyond 1:150,000.
6. **`rings`**
   * No fill. Dashed outline `#5aa9e6`, 1.5 px.
   * Label `label` (1 km / 3 km / 5 km) placed on the top of the ring.
   * Visible beyond 1:250,000.
   * Pop-up: `{ring}: about {people_in_ring} people (GHSL estimate)`.
7. **`water_lines` and `water_areas`**
   * Colour `#4fa3e0`. Lines 1.5 px; areas at 40 % fill.
   * Visible beyond 1:150,000.
8. **`ghsl_grid`**
   * Save **two copies** of the layer in the map:
     * "People": *Types* on `pop_class`, using the page's classes (`>0–1,000`, `1,000–5,000`,
       `5,000–10,000`, `>10,000`). Colours: `#fde0c5`, `#f6a77a`, `#e4604e`, `#a3233d`, at
       45–60 % opacity.
     * "Built-up": *Types* on `built_class`, using the classes `10–25 %` up to `80–100 %`. Colours:
       `#e6e1f0`, `#c4b8de`, `#9f8cc7`, `#7a62ad`, `#553c8f`. Filter: `built_pct >= 10`.
   * No outline. Visible beyond 1:150,000.
   * "Built-up" is off by default; the Dashboard layer list switches it on.
9. **Save** the map as **EWS Today map**. The extent is India (66–98 E, 6–38 N).

## 3. Dashboard layout (desktop)

Create a Dashboard titled **Heavy Rainfall Early Warning: Today** and set the theme to **Dark**.

Columns from left to right: about 22 %, about 50 %, about 28 %. This matches the mockup.

| element | position | type |
|---------|----------|------|
| Header | full width, top | Header |
| Level counts | left column, top | 4 × Indicator in a 2 × 2 group |
| Priority list | left column, below the counts | List |
| Map | centre column, full height | Map |
| Selected site | right column, top | Details |
| Rain per day | right column, middle | Serial chart |
| Other models and wind | right column, bottom | Table |

### 3.1 Header

* Header title "Heavy Rainfall Early Warning", subtitle "Re Sustainability sites across India".
* A header holds only text, links and selectors, not indicators. So the forecast time goes in a thin
  **Rich text** element above the counts: "Forecast of Thu 12 Nov, published 12 Nov, 13:04 IST · all
  times IST". The forecast is fixed by ruling. If the Dashboard goes live, replace this text with a
  Details element on `sites` showing `{forecast_label}`.

### 3.2 Level counts (4 Indicators)

All four use source `sites`, *Statistic: Count*. Each has its own filter:

| indicator | filter | value colour | lower text |
|-----------|--------|--------------|------------|
| Prepare now | `tier = 'prepare'` | `#d03b3b` | "sites need attention" |
| Heads-up | `tier = 'headsup'` | `#ec835a` | "sites need attention" |
| Watch | `tier = 'watch'` | `#fab219` | "sites need attention" |
| Clear | `tier = 'clear'` | `#0ca30c` | "sites" |

Top text for each is its level name. A count of 0 shows as **0**; do not set "no data" text.

### 3.3 Priority list

* Source: `sites`. Sort by `tier_order` ascending, then `rank` ascending. Show all 36 rows.
* Line item template:
  * first line: **`{rank}`** · **`{short_name}`**;
  * second line: `{tier_label}` · `{summary_line}`.
* Icon: a symbol from the map layer (the coloured dot).
* Selection: *single*.
* **Actions** on selection change:
  * **Filter** `Selected site`, matching `site_id` = `site_id`.
  * **Filter** `Rain per day` and `Other models and wind`, matching `site_id` = `site_id` on the
    `daily` table.
  * **Zoom** and **Flash** on the Map, which takes the map to the 5 km community view.
* When nothing is selected, the selected-site elements show the top-ranked site. Set this with the
  "no selection" behaviour: *Show all*, with the Details element sorted by `tier_order`, `rank`
  and *max features 1*.

### 3.4 Map

* Map: **EWS Today map**.
* Turn on: Legend, Layer visibility (so People and Built-up can be switched), Basemap switcher
  (Dark Gray Canvas / Imagery / Streets) and Default extent.
* **Actions** on map selection of `sites`: the same three filters as the list, so a click on a dot
  opens that site.

### 3.5 Selected site (Details)

* Source: `sites`. Max features: 1. Sort by `tier_order`, then `rank`.
* Content, using rich text with field tokens:

```
{short_name}                                      [ {tier_label} ]   (badge coloured as in 2.3)
{full_name} · {state}
{summary_line}
{reason}

People within 5 km     ≈ {people_5km} (estimate)
Health facilities      {n_health}
Schools / colleges     {n_school}

To: {email_to}
Subject: {email_subject}
{email_body}
{email_note}
```

* Put the email block in a bordered box with a `#2a78d6` left edge, as in the mockup.
* Below the box, in small text: `{community_notes}`. This carries the caveat that GHSL overstates
  population in industrial estates.

### 3.6 Rain per day (Serial chart)

* Source: `daily`. Category field: `day_axis`. Sort by `day_order`.
* Series:

  | series | field | statistic | colour |
  |--------|-------|-----------|--------|
  | "Main forecast" | `main_mm` | Max | `#2a78d6` |
  | "Wetter end (1 in 10)" | `wet_mm` | Max | `#3d5a73` |

  Both are bar columns, overlapped / clustered.
* Value axis: minimum 0, title "mm per day".
* Guide: value **65**, label "trigger 65 mm", colour `#d03b3b`, dashed.
* Footer text: "Days run 05:30 to 05:30 IST. x/50 under each day = forecasts showing 65 mm or more
  that day."

### 3.7 Other models and wind (Table)

* Source: `daily`. Sort by `day_order`.
* Columns:

  | column header | field |
  |---------------|-------|
  | Day | `day_label` |
  | ECMWF mm | `main_mm` |
  | GFS mm | `gfs_mm` |
  | ECMWF ≥65 | `ens_label` |
  | GEFS ≥65 | `gefs_label` |
  | Gust m/s | `gust_ifs_ms` |

* Format numbers to 1 decimal. Show an empty gust as "–".
* Footer: "The priority level uses the ECMWF forecasts; US models for comparison. Wind is guidance
  only; no wind trigger is set."

## 4. Phone layout

Dashboards → **Layout → Small screen**. Stack the elements in this order:

1. Header
2. Level counts (2 × 2)
3. Priority list (height for 5 rows)
4. Map
5. Selected site
6. Rain per day
7. Other models and wind

This is the order of the mobile mockup.

## 5. Sharing and refresh

1. Share the service, the web map and the Dashboard with **the organisation**, not with Everyone.
   Pages show forecast-based guidance and are not public warnings.
2. Daily refresh, from the workstation:

   ```bash
   python -m early_warning.fetch_current
   python -m early_warning.build_page
   python -m early_warning.arcgis_publish --publish
   ```

   The publish replaces only `sites` and `daily`. Re-run with `--community --publish` only after
   `community.py` has been re-run.
3. During a refresh, the `sites` layer is empty for a few seconds while its rows are replaced.
   Dashboards refresh every 5 minutes by default, so a view can rarely catch the gap; the next
   refresh corrects it.

## 6. Checks before sharing

* The four counts add up to 36 and match the page's Today tab for the same run.
* The rank 1 site, its summary line and its email subject match the page word for word.
* Selecting a site in the list filters the chart and the table to 8 days for that site.
* Zooming to a site shows rings, lettered facilities and place names, and the People shading
  switches on and off.
* The phone layout opens, with no horizontal scrolling.

Note on water areas: OpenStreetMap ponds and tanks are currently collapsed to single points by
`community._simplify`. This has the same effect on the self-contained page. The fix is tracked as
CHG-0855. Until it is applied, layer 5 is empty.
