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

## Decision log

| Date | Decision | Requirement |
|---|---|---|
| 2026-12-07 | Metrics carry a direction; rankings and colours follow it | WR-01 |
| 2026-12-07 | Remove TaiESM1 and CMCC-CM2-SR5 from temperature metrics, with the release carrying these changes | WR-02 |
| 2026-12-07 | No reason labels for blank values; IRT fills gaps where possible | §2 |
| 2026-12-08 | Ranking Table: one list for any selection; three rank columns; colour by position in India; misleading columns removed | WR-10 to WR-16 |
| 2026-12-08 | No "Rank in district" column | WR-11 |
| 2026-12-08 | In "Change from baseline" mode, ranks and colour follow the change | WR-17 |
