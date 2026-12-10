# Curated Data Sets flow vs Coordinate Analysis flow (US-CURATED-DATASETS)

**App:** `dev.resilience.org.in` · **Date:** 2026-12-10 · **Change:** CHG-1115
**Run of record:** `qa/runs/2026-12-10_curated-datasets-flow/` (screenshots, logs, and the probe scripts
in `probes/`)
**Method:** Headless Chromium at 1440×900 with the saved session, using the default filters (Hot Days ·
Business as usual · Mid-century). Three flows were driven:
- Coordinate Analysis → Add Coordinates (two manual sites)
- Coordinate Analysis → Upload Coordinates, with
  `case_study/data_centres/upload/dc_sites_operational.csv` (28 sites)
- Curated Data Sets → every dataset, with the closest look at Infrastructure assets → Data centres and
  Airports

The vendor frontend source is not in this repo, so everything below is observed behaviour.

## Expected behaviour

Once a curated dataset is on the map, it should behave like a set of coordinates that has been
uploaded: the same pins, the same list, the same pin interactions, and the same route into My
Analysis. The map pin graphics have been updated and look right. The problems are in everything after
the pins appear.

---

## Side-by-side

The left column is the same kind of asset (data centres), loaded each way.

| Step after the pins appear | Upload (`dc_sites_operational.csv`) | Curated → Data centres |
|---|---|---|
| Map view | Zooms to fit the sites (z4.45) | Stays at the national view (z3.93) |
| Overlapping pins | **Clustered**: numbered bubbles (6, 11, 3, 2, 2) | **Not clustered**: 104 pins drawn at 19 distinct screen positions, so most are hidden under others |
| Site names on the map | Callout per pin: "STT GDC India - STT Jaipur 1 · Sanganer / Rajasthan" | **None** |
| Sidebar list | "My Uploaded Coordinates": name + resolved block, Zoom-to, Remove, Clear All | **None.** The only controls are the dataset buttons |
| Right panel | Switches to My Analysis and lists the sites as name · block, state | Unchanged |
| Hovering a pin | Shows the site (name per B1 in `docs/web_tool_change_proposals.md`) | **Nothing** |
| Clicking a pin | Zooms to z10 and opens the card | Zooms to z10 and opens the card |
| Card title | Block / District / State of the site | Block / District / State only. **The asset's name is never shown** (e.g. which airport) |
| Card buttons | View Profile · **Remove Selection** · **Add to Analysis (enabled)** | View Profile · **Add to Analysis (disabled)**. No Remove Selection |
| Adding to My Analysis | Sidebar "Add to Analysis" adds all sites, or the card button adds one. A toast confirms and My Portfolio fills | **Not possible.** The disabled button's tooltip says "Select all resilience filters to add this area to your portfolio". The filters were the same defaults that let uploaded and manual sites be added. Clicking it anyway left My Portfolio empty ("Add locations to analysis from geography to build your portfolio") |
| Save Analysis | Becomes available after adding | Not available (nothing can be added) |

## Findings

**F1 (Major): curated pins can't reach My Analysis.**
The card's "Add to Analysis" is disabled, and its message blames the filters. With identical filters,
uploaded and manual coordinates add fine, so the gate or its message is wrong for curated pins. There's
also no sidebar "Add to Analysis" for a dataset. This breaks the flow after the pins appear.

**F2 (Major): no list of the dataset's sites.**
Upload gives a "My Uploaded Coordinates" list with names, resolved blocks, Zoom-to and Remove. A curated
dataset gives nothing to browse, so the user can't see what's in it, how many sites there are, find one
site, or remove some.

**F3 (Major): asset names never appear.**
Neither the map nor the card names the asset. A pin click shows only the block it falls in. Every
curated file carries a name column, so the data is there. Note that the column isn't named the same in
every file (see F7).

**F4 (Major): no clustering, so pins pile up.**
Upload clusters nearby pins into numbered bubbles. Curated datasets draw every row as its own pin:

| Dataset | Rows (= pins) | Distinct screen positions at national zoom |
|---|---|---|
| Tier 1 Cities | 8 | 8 |
| Tier 2 Cities | 65 | 65 |
| Tier 3 Cities | 927 | 893 |
| Aspirational districts | 112 | 112 |
| Aspirational blocks | 489 | 489 |
| Data centres | 104 | **19** |
| Airports | 52 | 51 |
| Seaports | 9 | 8 |
| Power plants | 861 | 753 |

The pin counts match the file row counts, so no rows are lost. But Data centres stacks 104 pins into 19
spots. Tier 3 Cities and Power plants each put 860–930 separate pin elements on the page. That makes
the map unreadable at national zoom, and it is a performance risk on slower machines (not measured
here).

**F5 (Minor): hover does nothing on curated pins.**
Coordinate pins respond to hover (B1 in `docs/web_tool_change_proposals.md` records the site name on
hover). Curated pins only respond to a click. The card itself stays click-to-open, as decided on
2026-12-08 (decision log in `docs/web_app_requirements.md`).

**F6 (Minor): no fit-to-data and no hand-off to the right panel.**
After upload, the map zooms to the sites and the right panel shows them. After choosing a curated
dataset, the map and panel stay as they were.

**F7 (Data, Minor): the curated files differ in shape.**
Columns vary between files:
- `id,custom_name,lat,long` for Data centres and Airports
- `id,custom_name,port,lat,long` for Seaports
- `id,name,lat,long` for Power plants
- `…,state_name,district_name,block_name,…_lgd_code,block_key` for the cities and aspirational sets

Treating curated sets like uploads needs one name column and one location schema. Aspirational
districts are district-level points, so they'd naturally add districts, not blocks.

## Observations about the current curated design (not defects)

- **One dataset at a time.** Choosing a dataset replaces the previous one, even across groups. For
  example, Airports then Seaports leaves only Seaports. The group list is an accordion, so one group is
  open at a time. Confirm with the vendor whether combining datasets (Airports + Seaports) is in scope.
- **Reset clears everything.** "Reset curated data set markers" removes the pins and unselects all
  datasets.
- **States without sites fade.** States containing sites are emphasised and the rest fade. This matches
  the upload flow.

## Side note: Coordinate Analysis

After adding manual sites, a toast says "Showing the pin at these coordinates. The containing
administrative geography could not be resolved." This is still present on dev on 2026-12-10, although
WR-33 (agreed 2026-12-08) limits the message to locations that really can't be placed. The place *was*
resolved: the card shows Nampally ·
Hyderabad · Telangana. The toast also covers the right-panel tabs. After adding two sites, the
confirmation toast says "2 districts added to your portfolio", although they were sites, not districts.

---

## Recommended behaviour (requirement for the vendor)

Treat a chosen curated dataset exactly like an uploaded coordinate file, from the moment its pins
appear:

1. **List.** Show the sites in a sidebar list in the same component as "My Uploaded Coordinates": name ·
   resolved block, Zoom-to, Remove, Clear All, Add to Analysis, Save Analysis. Give the list a count and
   a search box, because the sets run to 927 rows.
2. **Pins.** Use the upload flow's clustering and name callouts, and zoom to fit the dataset on
   selection.
3. **Card.** Use the upload card: title it with the asset name, and include View Profile, Remove
   Selection and an **enabled** Add to Analysis under the same filter rules as uploads. If a filter
   really is missing, the message should name which one.
4. **Hover and click.** Same as coordinate pins: name on hover, card on click (the card stays
   click-to-open, per the 2026-12-08 decision).
5. **Data.** Normalise the curated files to one schema with a single name column, keeping the resolved
   admin keys where present.
6. **Decide combining datasets.** Either allow several at once with a legend per dataset, or keep one at
   a time and say so in the UI.

**Acceptance check:** select Infrastructure assets → Data centres and confirm:
- a list of 104 named sites appears
- the pins cluster
- hovering and clicking show the asset name
- the card's Add to Analysis is enabled and fills My Portfolio
- Save Analysis becomes available
