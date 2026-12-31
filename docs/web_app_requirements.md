# India Resilience Tool web application: requirements

**Status:** living document, started 2026-12-08 (CHG-1097). Holds only requirements the IRT team has
agreed. Items still under discussion are listed in [web_tool_change_proposals.md](web_tool_change_proposals.md)
and move here once agreed. Ask IRT requirements are kept separately (`assistant/`).

**Audience:** the web application vendor and the IRT team.

## How to read this document

Each requirement has an ID (WR-nn), a status and four parts:

- **Why:** the user need it serves.
- **Requirement:** what the application must do.
- **Check:** how to confirm it works.
- **Supplied by IRT:** data or text the IRT team provides, where needed.

| Status | Meaning |
|---|---|
| Agreed | Decided by the IRT team; ready to build |
| Open | Part of an agreed area, but one detail still needs a decision (none at present) |

## 1. Who the application serves

Primary users are corporate resilience teams screening their own sites and analysts choosing between
candidate sites. Government users (district disaster management officers, state programme teams) and
concerned citizens are also served. Their journeys are described in [product_direction.md](product_direction.md) §2-§3.

Principles that apply to every screen:

- A place's colour means the same thing wherever it appears.
- Different hazards are never added into one score.
- Every coloured cell also shows the real value and its unit.

---

## 2. Rules for all screens

### WR-01 Metric direction

**Status:** Agreed (2026-12-07)

**Why:** for some metrics a lower value is worse: aridity (P/PET; lower is drier), the coldest night
of the year, winter temperatures, drought indices (SPI) and groundwater availability. Today the
Ranking Table puts the highest value first for every metric, so Jaisalmer, India's driest district,
is ranked "49 of 49, Very Low" for aridity in Rajasthan, and is "Very Low" for the coldest night too.

**Requirement:**

1. Each metric carries a direction: higher is worse, or lower is worse.
2. Every ranking puts the worst first in that direction.
3. Every colour scale puts the worst values at the darkest colour in that direction.
4. Where lower is worse, the legend says "Lower values are worse".

**Check:** Rajasthan districts, Aridity Index, Business as usual, Mid-century: Jaisalmer ranks first in
the state and takes the darkest colour; Banswara ranks last. The same holds for the coldest night of
the year (TNn).

**Supplied by IRT:** the direction for each metric, added to the metric list the application already
receives from IRT (`rank_higher_is_worse`; currently False for 10 metrics).

### WR-02 Removal of two climate models from temperature metrics (data)

**Status:** Agreed (2026-12-07); applied by the IRT team with the release that carries these changes.

**Why:** two of the climate models in the published averages, TaiESM1 and CMCC-CM2-SR5, have faulty
daily temperature files, documented by NASA. TaiESM1's hottest day is about 7 °C above the other models
from 2015 onwards, and almost every future day counts as a cold spell, which makes up most of the
published Cold Spell Duration values.

**Requirement:** the IRT team republishes temperature-based metrics without these two models. The
application needs no change beyond loading the republished data; model counts shown anywhere must
match the data.

**Check:** the Cold Spell Duration Index for 2040-2060 (Business as usual) drops by about 15 days in a
typical district; the number of models reported for temperature metrics is two fewer than today.

### WR-03 Metrics left out of the menus

**Status:** Agreed by the IRT team (2026-12-31); to be sent to the vendor.

**Why:** six metrics rank districts almost exactly as another metric does (rank correlation 0.98 to 1.00), one has a misleading name,
and one is zero in 95 % of districts in 1990-2010. They make the Metric list longer without telling the user more.

**Requirement:** these eight metrics no longer appear in the Metric filter, Compare Portfolio or any other metric list. Their data
stays in the delivery. No sector-wise list contains them, so WR-20 is unaffected. A saved analysis that uses one still opens.

| Leave out | The user can use |
|---|---|
| `tnle10_consecutive_cold_nights` | `tnle10_cold_nights` |
| `tasmin_winter_min` | `tnn_annual_min` |
| `tas_winter_mean` | `tasmin_winter_mean` |
| `twb_summer_mean` | `twb_annual_mean` |
| `twb_days_ge_30` | `twb_days_ge_28` |
| `wbgt_shade_stull_annual_mean` | `wbgt_outdoor_route_b_days_ge_28` |
| `wbgt_outdoor_route_b_annual_mean` | `wbgt_outdoor_route_b_days_ge_28` |
| `hwa_heatwave_amplitude` | `txx_annual_max` |

**Check:** Heat Risk lists 13 metrics (14 today), Heat Stress 13 (17), Cold Risk 8 (11).

### Decisions recorded for all screens

- **Blank values:** no special labels for different kinds of blank. The IRT team fills missing values
  where it can (2026-12-07).

---

## 3. Ranking Table

Reference mock-up: [Ranking Table redesign](https://claude.ai/artifact/4AbEdFNXQBHBCTALFVox1s)
(`docs/artifacts/ranking_table_mockup/`). Where the mock-up and this text differ, this text wins: the
mock-up still offers a "Rank in district" column for blocks, which WR-11 drops.

### WR-10 One list for any selection

**Status:** Agreed (2026-12-08)

**Why:** users select places that cross state and district borders: several states, districts in
different states, blocks in different districts, coordinate pins, uploaded site lists and curated
sets (for example Tier 1 cities, data centres, power plants). Today the table ranks and colours each
state separately and joins the results, so rows from different states cannot be compared.

**Requirement:**

1. The table shows every place in the current selection as one list, at the selected level (district
   or block).
2. Ranks and colours are worked out across the whole selection in one step, not state by state.
3. Coordinate pins and uploaded sites appear as their own rows with their names, even when several
   fall in the same block.

**Check:** select the Tier 1 cities curated set (8 districts in 7 states): one list of 8 rows, ranked
1 to 8 in "Rank in your selection".

### WR-11 Three rank columns

**Status:** Agreed (2026-12-08)

**Why:** a user needs to see at once how a place stands within what they selected, within its state
and within India. Separate tables or a switch between scopes would disorient them.

**Requirement:** three rank columns, each with its denominator, in this order:

| Column | Shows | Example |
|---|---|---|
| Rank in your selection | Position among the places in the table | 6 of 8 |
| Rank in state | Position among all districts (or blocks) of the place's state | 34 of 36 in Maharashtra |
| Rank in India | Position among all districts (or blocks) in India | 391 of 784 |

There is no "Rank in district" column, including at block level.

**Check:** Tier 1 cities, Hot Days (TX ≥ 30 °C), Business as usual, Mid-century: Pune shows 6 of 8,
34 of 36 in Maharashtra, 391 of 784; Mumbai Suburban shows 1 of 8, 2 of 36 in Maharashtra, 6 of 784
(values from the published data on 2026-12-08, before WR-02).

### WR-12 Order and sorting

**Status:** Agreed (2026-12-08)

**Requirement:**

1. The table opens sorted by "Rank in your selection", worst first.
2. Clicking a rank column, Value or Change sorts by that column; worst first follows WR-01.
3. Rows are not grouped by default. "Group by state" is an optional view; grouping never changes
   ranks or colours.

### WR-13 Colour: position in India

**Status:** Agreed (2026-12-08)

**Why:** colours must be comparable down any list and must not change when the user sorts or groups.

**Requirement:**

1. One column, "Position in India", carries the colour; rows are not filled.
2. The colour is the place's position among all Indian districts (or blocks, at block level) for the
   selected metric, scenario, period and statistic, in five equal fifths: Lowest fifth, Second fifth,
   Middle fifth, Fourth fifth, Worst fifth. Darkest = worst fifth (direction per WR-01).
3. The legend reads: "Colour: position among all Indian districts, [scenario], [period]" (blocks at
   block level).
4. The five colours are the application's existing palette.

**Check:** Tier 1 cities, Hot Days, Business as usual, Mid-century: Mumbai Suburban, Ahmadabad and
Chennai are "Worst fifth"; New Delhi and Bengaluru Urban are "Second fifth".

### WR-14 Columns removed and kept

**Status:** Agreed (2026-12-08)

**Why:** "Change Percentile" and "Level of Change" show the value's position within the state, not
the change, so their headings mislead (Lakhanpur, Odisha: +0.68 days labelled "99%, Extreme";
Harabhanga: +1.57 days labelled "57%, Moderate").

**Requirement:** remove "Change Percentile" and "Level of Change". Keep Value (with unit), Baseline
(1990-2010) and Change (value minus baseline, signed).

### WR-15 Ties

**Status:** Agreed (2026-12-08)

**Requirement:** places with the same value share the same rank in every rank column (for example two
sites in the same block). The next rank skips accordingly (1, 2, 2, 4).

### WR-16 Messages

**Status:** Agreed (2026-12-08)

**Requirement:** when the table cannot load, the message names what is missing (for example "Choose a
state or a set of places to rank"), not "Please select all filters" when all filters are set.

### WR-17 Ranking in "Change from baseline" mode

**Status:** Agreed (2026-12-08)

**Why:** a user who switches the map to "Change from 1990-2010 baseline" is asking where things change
most, and the table should answer the same question as the map.

**Requirement:**

1. In "Change from 1990-2010 baseline" mode, the three ranks (WR-11) and the Position in India colour
   (WR-13) are worked out from the change (value minus baseline), not the value.
2. Direction follows WR-01: where higher is worse, the largest increase ranks first; where lower is
   worse, the largest decrease ranks first.
3. The table opens sorted by "Rank in your selection" on the change; the Value, Baseline and Change
   columns stay visible.
4. The legend reads: "Colour: position among all Indian districts by change from 1990-2010,
   [scenario], [period]".
5. Metrics without a 1990-2010 baseline (riverine flood, sea level change) have no change ranking; the
   table keeps ranking by value and says so.

**Check:** Tier 1 cities, Hot Days, Business as usual, Mid-century, change mode: Mumbai Suburban
(+54.4 days) ranks first in the selection and Bengaluru Urban (+51.6) second, although Bengaluru ranks
last by value.

### Implementation notes for the Ranking Table

- One request carries the whole selection. The server works out rank in India, rank in state, rank in
  selection and the India position from all districts (or blocks) of the metric, then returns the
  selected rows. The current ranking response already includes the state-wide position.
- The India position for a place is (N − (rank in India − 1)) / N, cut at 20, 40, 60 and 80 %, where N
  is the number of districts (or blocks) with a value.

---

## 4. Sector-wise domains

### WR-20 Sector information pop-up

**Status:** Agreed (2026-12-08); text to be supplied by IRT.

**Why:** the eight Sector-wise domains (Agricultural, Health, Industrial, Investment / Financial,
Infrastructure, Asset Risk (Thermal Power Plants), Asset Risk (Hydropower Plants), Life & Livelihood
Loss) each list three to five metrics, but nothing tells the user why those metrics belong to the
sector. The ⓘ pop-up for a sector currently shows development wording ("Sector-wise climate-risk
metrics for industry. Admin-only dashboard visibility depends on valid persisted proposal-bundle
outputs.").

**Requirement:**

1. The ⓘ pop-up next to Risk Domain, when a sector is selected, shows:
   - one sentence on what the sector covers;
   - one line per metric in the sector, saying why it matters to that sector;
   - for a metric with a threshold, the threshold value and its source (for example "115.6 mm, IMD
     very heavy rain").
2. The sectors and their metric lists stay as they are.
3. The pop-up text is plain language, shown as supplied, with no development wording.

**Check:** select Sector-wise → Industrial Risk and open ⓘ: four lines, one for each of wettest day,
wettest 5 days, longest dry spell and hottest day, each with its reason; thresholds shown where
supplied.

**Supplied by IRT:** the pop-up text for all eight sectors, in [Appendix A](#appendix-a-sector-pop-up-text-wr-20),
condensed from the per-sector reasoning and thresholds already decided in
`docs/lens_scoring_methodology.md` §6-§13.

**Not in scope now** (to take up when needed): a combined view of a sector's metrics in the profile,
metric tabs above the table, Compare Portfolio opening on a sector's metrics, and threshold markers
on charts, legends or tables.

---

## 5. Curated data sets

### WR-22 Information button for each curated set

**Status:** Agreed (2026-12-08); text to be supplied by IRT.

**Why:** Curated Data Sets (Urban centres, Development priority areas, Infrastructure assets) pin sites
on the map and fill the Ranking Table, but the user cannot see what a set contains, where it comes
from, how current it is or how many sites it holds.

**Requirement:**

1. Each set in the panel (Tier 1, Tier 2 and Tier 3 Cities; Aspirational districts; Aspirational
   blocks; Data centres; Airports; Seaports; Power plants) has an ⓘ button.
2. The ⓘ shows: one line on what the set contains, its source, its date, and the number of sites.
3. The application counts the sites from the set itself, so the number always matches what is shown.

**Check:** open the ⓘ for Data centres: a description, source and date, and "103 sites".

**Supplied by IRT:** description, source and date for each set (table below). The IRT team also
confirms that each list matches its name: "Power plants" (858 sites) includes entries named
"CHANDERIA CEMENT WORKS" and "CHANDERIA SMELTER", which may be captive plants or other facilities.

| Set | What it contains | Source | Date |
|---|---|---|---|
| Tier 1 Cities | | | |
| Tier 2 Cities | | | |
| Tier 3 Cities | | | |
| Aspirational districts | | | |
| Aspirational blocks | | | |
| Data centres | | | |
| Airports | | | |
| Seaports | | | |
| Power plants | | | |

---

## 6. Fixes

### WR-30 Aspirational districts set lists every district

**Status:** Agreed; reported to the vendor by the IRT team before 2026-12-08.

**Found (2026-12-06):** with Curated Data Sets → Development priority areas → Aspirational districts
turned on, the map highlights only the aspirational districts, but the Ranking Table lists all 734
districts, including Ludhiana and Patiala. Other curated sets filter correctly (data centres 103 rows,
aspirational blocks 500 rows).

**Requirement:** the Ranking Table lists only the districts in the set, as for the other curated sets.

**Check:** the row count equals the number of districts the map highlights; Ludhiana and Patiala do
not appear.

### WR-31 Filter help tooltips

**Status:** Agreed; sent to the vendor as plain text on 2026-12-08.

**Found (2026-12-06):** hovering over the ⓘ next to any of the six filters (Risk Domain, Metric,
Scenario, Period, Statistic, Map Mode) shows only "More information". The Risk Domain click pop-up
reads "Risk domain A risk domain groups related metrics (indices) into a theme (e.g., heat risk, flood
risk)."

**Requirement:**

1. The hover text for each filter reads:

   | Filter | Hover text |
   |---|---|
   | Risk Domain | A group of related climate measures, such as heat or drought. |
   | Metric | The climate measure shown on the map and in the tables. |
   | Scenario | How emissions grow in future. Business as usual follows a middle path; Pessimistic assumes the highest emissions. Historical shows 1990-2010. |
   | Period | The 20-year window: early century 2020-2040, mid-century 2040-2060, late century 2060-2080. |
   | Statistic | How the climate models are combined: Mean is their average, Median is the middle model. |
   | Map Mode | Show the value itself, or how much it has changed since 1990-2010. |

2. The click pop-ups stay as they are, except that the Risk Domain pop-up's first sentence reads "A
   risk domain groups related metrics into a theme, such as heat risk or flood risk."
3. When a sector is selected, the Risk Domain click pop-up shows the sector text of WR-20.

**Check:** none of the six hover tips reads "More information"; the Risk Domain pop-up's first
sentence reads as above.

### WR-32 Profile shows "N/A" before a metric is chosen

**Status:** Agreed; reported to the vendor by the IRT team before 2026-12-08.

**Found (2026-12-06):** with a district selected, changing the Risk Domain clears the metric, and the
Resilience Profile shows "PROJECTED VALUE N/A", "Historical baseline N/A" and "Position: Not
available, Insufficient data" until a metric is chosen, which reads as missing data.

**Requirement:** until a metric is chosen, the profile shows "Choose a metric to see this place's
profile". "Insufficient data" appears only when data is actually missing.

**Check:** change the Risk Domain with a district selected: the prompt appears and no "N/A" is shown.

### WR-33 Contradictory message after "Show on Map"

**Status:** Agreed (2026-12-08).

**Found (2026-12-08):** in Coordinate Analysis, after "Show on Map" for 22.985, 72.38, a message says
"Showing the pin at these coordinates. The containing administrative geography could not be
resolved.", while the panel says "This location is SANAND, GUJARAT".

**Requirement:** the "could not be resolved" message appears only when the location cannot be placed in
a district or block.

**Check:** Show on Map for 22.985, 72.38: no "could not be resolved" message; the panel names Sanand,
Gujarat.

---

## Decision log

| Date | Decision | Requirement |
|---|---|---|
| 2026-12-07 | Metrics carry a direction; rankings and colours follow it | WR-01 |
| 2026-12-07 | Remove TaiESM1 and CMCC-CM2-SR5 from temperature metrics, with the release carrying these changes | WR-02 |
| 2026-12-07 | No reason labels for blank values; IRT fills gaps where possible | §2 |
| 2026-12-08 | Ranking Table: one list for any selection; three rank columns; colour by position in India; misleading columns removed | WR-10 to WR-16 |
| 2026-12-08 | No "Rank in district" column | WR-11 |
| 2026-12-08 | In "Change from baseline" mode, ranks and colour follow the change | WR-17 |
| 2026-12-08 | Sectors and their metrics stay as they are; only the ⓘ pop-up explains each sector's metrics and thresholds; other sector-view ideas deferred | WR-20 |
| 2026-12-08 | Pop-up text approved: thresholds shown as ranges without source labels; one closing line points to Read the Docs | Appendix A |
| 2026-12-08 | Fixes recorded: aspirational districts table (WR-30) and profile "N/A" (WR-32) already reported; filter tooltip text sent to the vendor (WR-31) | WR-30 to WR-32 |
| 2026-12-08 | Each curated set gets an ⓘ with description, source, date and site count; IRT supplies the text and checks the power plant list | WR-22 |
| 2026-12-08 | "Could not be resolved" message shown only when a location really cannot be placed | WR-33 |
| 2026-12-31 | Eight near-duplicate or misleading metrics left out of the metric menus; data kept | WR-03 |
| 2026-12-08 | Site card not needed: clicking a coordinate pin already shows its value; the tooltip is not opened automatically | — |

---

## Appendix A: Sector pop-up text (WR-20)

Approved 2026-12-08. Show each sector's text as written: a title, one sentence on what the sector
covers, one line per metric (metric name as in the Metric list, then the reason, then the threshold
where there is one), and the closing lines. A threshold range runs from where harm starts to where it
is severe.

Closing lines, the same for every sector:

> Thresholds are guide values; see Read the Docs for how they were set. These describe the climate
> hazard only. They do not account for where assets are, or how they are built or protected.

### Agricultural Risk

Climate hazards that damage crops and livestock.

- **Annual Maximum Temperature (TXx):** very hot days damage crops at flowering. Threshold: 35–45 °C.
- **Extreme Heat Days (TX ≥ 35°C):** the more such days fall in the flowering season, the greater the
  crop loss. Threshold: 15–60 days.
- **Warm Spell Duration Index (WSDI):** long hot spells shorten grain filling and stress livestock and
  pasture. Threshold: 6–18 days a year.
- **SPI3: Count of drought events with SPI < -1:** how often drought episodes occur.
- **SPI3: Maximum drought spell length with SPI < -1:** the longest drought. Threshold: 3–12 months.
- **Maximum 5-day Precipitation (Rx5day):** heavy rain over several days waterlogs and floods standing
  kharif crops. Threshold: 250–500 mm.
- **Cold Nights (TN <= 10°C):** cold nights injure tropical crops. Threshold: 10–30 nights.

### Health Risk

Climate hazards that affect people's health: extreme heat, heat that does not ease at night, and
extreme rain.

- **Annual Maximum Temperature (TXx):** very hot days raise heat illness and deaths. Threshold:
  40–45 °C.
- **Warm Spell Duration Index (WSDI):** heat lasting several days is more dangerous than a single hot
  day. Threshold: 6–18 days a year.
- **Warmest Night:** hot nights stop the body recovering from daytime heat. Threshold: 28–32 °C.
- **Maximum 1-day Precipitation (Rx1day):** the wettest day causes flood injuries and spreads
  water-borne disease. Threshold: 115.6–204.5 mm.
- **Consecutive Wet Days (CWD):** long wet spells cause waterlogging, where mosquitoes and other disease
  carriers breed. Threshold: 7–15 days.

### Industrial Risk

Climate hazards that disrupt industrial sites and operations.

- **Maximum 1-day Precipitation (Rx1day):** floods factory floors and cuts road, rail and power
  supply. Threshold: 115.6–204.5 mm.
- **Maximum 5-day Precipitation (Rx5day):** several days of heavy rain overwhelm site and regional
  drainage. Threshold: 250–500 mm.
- **Consecutive Dry Days (CDD):** long dry spells strain cooling and process water. Threshold:
  30–90 days.
- **Annual Maximum Temperature (TXx):** very hot days cut worker productivity and reduce equipment
  output. Threshold: 40–45 °C.

### Investment / Financial Risk

Climate hazards that can disrupt fixed-location investments.

- **Maximum 1-day Precipitation (Rx1day):** sudden floods damage assets and stop business. Threshold:
  115.6–204.5 mm.
- **Maximum 5-day Precipitation (Rx5day):** prolonged heavy rain floods sites and breaks supply
  chains. Threshold: 250–500 mm.
- **Extremely Wet Day Precipitation (R99p):** rain falling on the most extreme days. When it grows,
  past design standards for drainage and flood protection fall out of date.
- **Consecutive Dry Days (CDD):** long dry spells interrupt water-intensive operations. Threshold:
  30–90 days.
- **Heat Wave Frequency Index (HWFI, #Days):** persistent heat lowers labour productivity and pushes up
  power demand. Threshold: 5–15 days a year.

### Infrastructure Risk

Climate hazards that damage roads, rail, bridges, drains and power lines, or interrupt their service.

- **Maximum 1-day Precipitation (Rx1day):** overwhelms urban drains and culverts. Threshold:
  115.6–204.5 mm.
- **Maximum 5-day Precipitation (Rx5day):** saturated ground brings landslides, embankment overtopping
  and bridge scour. Threshold: 250–500 mm.
- **Annual Maximum Temperature (TXx):** buckles rails, softens roads, overheats transformers and makes
  power lines sag. Threshold: 40–45 °C.

### Asset Risk (Thermal Power Plants)

Climate hazards affecting thermal power plants' cooling water and output.

- **Consecutive Dry Days (CDD):** long dry spells reduce cooling water, so plants may cut output or
  shut down. Threshold: 30–90 days.
- **Annual Maximum Temperature (TXx):** hot air lowers plant efficiency and cooling capacity.
  Threshold: 40–45 °C.
- **SPI3: Count of months with SPI < -1 (moderate drought):** months of below-normal rain, a sign of low
  river flows for cooling water.

### Asset Risk (Hydropower Plants)

Climate hazards affecting hydropower plants through river flows and their catchments.

- **Maximum 5-day Precipitation (Rx5day):** extreme multi-day rain strains spillways, brings sediment
  and can destroy plants in cloudbursts. Threshold: 250–500 mm.
- **Consecutive Dry Days (CDD):** long dry spells reduce reservoir inflows and output. Threshold:
  30–90 days.
- **Very Wet Day Precipitation Interannual Variability (R95p CV):** how much heavy rainfall varies from
  year to year, which makes water planning harder.

### Life & Livelihood Loss Risk

Climate hazards that threaten lives and outdoor or informal work.

- **Maximum 1-day Precipitation (Rx1day):** flash floods cause drowning and collapse fragile housing.
  Threshold: 115.6–204.5 mm.
- **Maximum 5-day Precipitation (Rx5day):** prolonged flooding displaces people. Threshold: 250–500 mm.
- **Consecutive Dry Days (CDD):** long dry spells destroy farm incomes and push people to migrate.
  Threshold: 60–120 days.
- **Warm Spell Duration Index (WSDI):** long hot spells raise deaths and endanger outdoor workers.
  Threshold: 6–18 days a year.

### Note for IRT: SPI3 drought-event threshold left out

The decided threshold for "SPI3: Count of drought events with SPI < -1" is 3–12 events, set as a count
over a 20-year period (`docs/lens_scoring_methodology.md` §12.4). The published metric is a yearly
count: 1990-2010 district values range from 0.36 to 1.15 events a year (median 0.94). On a yearly basis
the threshold would be 0.15–0.6 events a year, which almost every district already exceeds. Decided
2026-12-08: the line shows no threshold.
