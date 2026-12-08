# India Resilience Tool web app: proposed changes for the target users (draft)

**Status:** draft for review, CHG-1096, 2026-12-06. Consolidates the web app changes in
[product_direction.md](product_direction.md) §3-§5. Nothing here has been sent to the
vendor. Items marked **Ruling needed** wait for a decision.

**Agreed items move to [web_app_requirements.md](web_app_requirements.md).** Moved so far
(2026-12-08): the Ranking Table redesign (D2, G1, G3; WR-10 to WR-16), metric direction (new fix
G7; WR-01) and removal of two faulty climate models (WR-02). Not taken forward: reason labels for
blank values. C3 (2026-12-08): only the sector ⓘ pop-up is taken forward (WR-20); the sectors and
their metric lists stay as decided, and the lens view, metric tabs, Compare Portfolio pre-selection
and threshold markers are deferred until needed. The text below is kept as the record of the
proposals.

**Evidence:** a read-only walk of dev.resilience.org.in on 2026-12-06 (map, filters,
Sector-wise, Coordinate Analysis, Curated Data Sets, Ranking Table, Resilience Profile,
Compare Portfolio, Download Reports, help pop-ups, Quick Guide). "Today" in each change
describes what the walk found.

---

## 1. Who the changes are for

| User | Decision | Takes away |
|---|---|---|
| Corporate resilience lead (primary) | Which of our sites need a detailed climate assessment and adaptation budget | Portfolio briefing |
| Infrastructure or site analyst (primary) | Which candidate site, and what climate allowances to design for | Site comparison memo |
| District disaster management officer | Which blocks first, when the heat season starts, how much worse it gets | District briefing |
| State programme team | Which blocks for a pilot, and why | Shortlist note |
| Concerned citizen | Where to live, how to prepare, what to raise locally | Shareable summary card |

**The principle behind every change:** a user arrives with a place or a list of sites and
a concern. The tool shows the hazards that matter to them, how those change and how sure
the models are, explains what that means, and gives them a document to share. It never
adds different hazards into one score.

## 2. Summary

| ID | Change | Serves | Priority |
|---|---|---|---|
| **F1** | Portfolio briefing from Download Report | Corporate, analyst, programme | 1 |
| **C3** | Sector lenses replace the Sector-wise bundles | Corporate, analyst | 1 |
| **C1** | Hazard fingerprint: several hazards side by side, no combined score | All | 1 |
| **G1-G6** | Fixes to confirm and make | All | 1 |
| **B1** | Site card when a site is shown or a point is clicked | Corporate, analyst, citizen | 2 |
| **B3** | Curated data sets become ready-made portfolios | Corporate, programme | 2 |
| **D1** | Compare Portfolio: three views, one thing changing at a time | Corporate, analyst | 2 |
| **D2** | Ranking across a district, a state or India | Programme, district officer | 2 |
| **A2** | Plain-language labels and help | All, especially citizen | 2 |
| **C2** | All-hazards row and change bars in the Resilience Profile | District officer, citizen | 2 |
| **A1** | Start by question | All | 3 |
| **A3** | Quick Guide organised by question | All | 3 |
| **B2** | Upload goes straight to a portfolio, with a clear report | Corporate | 3 |
| **E1** | "What this means" from reviewed thresholds | All | 3 |
| **E2** | Guidance quoted from official plans | All | 3 |
| **F2** | Further briefings: site memo, district, shortlist, citizen card | Analyst, district officer, programme, citizen | 3 |
| **A4** | Public read-only access | Citizen | Ruling needed |
| **E3** | Recent observations next to projections | District officer, citizen | Data dependent |
| **E4** | Heat thresholds that planners use | District officer | Data dependent |

---

## 3. Changes

Each change lists what users see today, what to build, how to check it, and what it
depends on.

### A. Getting started

**A1. Start by question.** *Today:* the app opens on a national Hot Days map (a good
change since September), but nothing tells a new user what they can do.
*Build:* a small start panel over the map with three entries: "Check my sites" (opens
Coordinate Analysis or a curated set), "Find hotspots in my state" (opens the Ranking
Table with a state picker), "Understand a place" (opens the search box, then the
Resilience Profile). Dismissible, remembered per user.
*Check:* each entry reaches its first result in at most three actions.

**A2. Plain-language labels and help.** *Today:* every ⓘ hover tip reads "More
information"; click pop-ups are generic and one reads "Risk domain A risk domain groups
related metrics…"; metric names lead with index codes (Rx1day, TX90p, WBGT); scenarios
are "Business as usual" and "Pessimistic" with no explanation.
*Build:* for every metric, a plain name first and the code second ("Wettest day of the
year (Rx1day)"), and a one-sentence meaning with units. Help pop-ups say what the choice
changes ("Scenario: how fast emissions grow. Pessimistic assumes the fastest growth."). If
a value is blank, say why in one plain clause.
*Check:* no hover tip reads "More information"; every metric has a meaning sentence.
*Depends on:* text supplied by the IRT team (reviewed labels exist and can be adapted).

**A3. Quick Guide by question.** *Today:* an eight-step tour of controls ("Choose a
state", "Use Add to Analysis…").
*Build:* three short guided paths matching A1, each ending at a result.

**A4. Public read-only access.** *Today:* login with an emailed code before anything is
visible. *Build (if ruled):* the map, the Resilience Profile and the citizen card without
login; saving and portfolios still need an account. **Ruling needed.**

### B. Bringing places and sites

**B1. Site card.** *Correction (2026-12-08):* clicking the pin already opens a tooltip with
the value, "View Profile" and "Add to Analysis" (confirmed by hand on the dev tool; the
earlier automated click missed the pin). Hovering shows only the site name. The remaining
gap is that users must know to click the pin. *Originally recorded:* Coordinate Analysis
resolves the place ("This location is SANAND, GUJARAT") and drops a pin, but shows no
number until the site is added to the portfolio.
*Build:* when a site is shown, or any point on the map is clicked, open a card at once:
- place: block, district, state; "Values are for the whole block. Sites in the same block
  share values.";
- the selected metric: value, baseline (1990-2010), change, range across models,
  position among all blocks in India and in the state, band;
- one row with the headline hazards (C1);
- buttons: Add to portfolio, Open full profile, Download site briefing.
*Check:* a typed coordinate shows a number without adding it to the portfolio.

**B2. Upload straight to a portfolio.** *Today:* CSV, XLSX and zipped shapefile accepted.
*Build:* after upload, show a short report (sites placed, sites rejected and why, sites
sharing a block) and create a portfolio from the file in one step. Earlier upload findings
in `qa/reports/UPLOAD_VALIDATION_HANDOFF.md` stay in scope.

**B3. Curated data sets as ready-made portfolios.** *Today:* Urban centres (Tier 1, 2, 3
cities), Development priority areas (aspirational districts, aspirational blocks) and
Infrastructure assets (data centres, airports, seaports, power plants). Turning one on
pins it and fills the Ranking Table across states with site names (data centres 103,
power plants 858, aspirational blocks 500). Only one set can be on at a time; no source,
date or count is shown.
*Build:* show source, date and count for each set; "Use as portfolio" so a set feeds
Compare (D1) and the briefing (F1); the block-resolution note from B1.
*Check:* data centres → Use as portfolio → Download Report produces a briefing for 103
sites.
*Fix with it:* G2 (aspirational districts) and the power plant list (entries named
"CHANDERIA CEMENT WORKS" and "CHANDERIA SMELTER": confirm they are captive plants or
correct the list or its label).

### C. Seeing several hazards at once

**C1. Hazard fingerprint.** *Today:* every surface shows one metric at a time; the
earlier composite scores are gone, with nothing in their place.
*Build:* one component used in the site card, the profile, Compare and the briefing:
- rows are places or sites, columns are hazards (one headline metric per hazard, or the
  metrics of a sector lens);
- each cell shows the real value with units, coloured by where it sits among all
  districts in India (blocks at block level) in five bands;
- the colour bands use a fixed reference, so a colour means the same thing whatever is
  selected;
- sortable by any column; clicking a column opens that hazard in detail.
Different hazards are never added together.
*Check:* the same value has the same colour in two different selections.
*Depends on:* **Ruling needed** on the reference (proposed: national percentile band per
hazard, for the chosen scenario and period); the headline metric per hazard, supplied by
the IRT team.

**C2. All-hazards row and change bars in the Resilience Profile.** *Today:* the profile is
the strongest screen (value, change, "29 of 36 in Maharashtra", trend with models,
scenario comparison) but covers one metric.
*Build:* add a fingerprint row at the top and a change chart: one line per hazard, a dot
for the baseline and a dot for the chosen future on the same position scale. Clicking a
hazard switches the detailed sections below.
*Fix with it:* G6.

**C3. Sector lenses.** *Today:* each sector is three to five generic metrics with no
reason given. Industrial: wettest day, wettest five days, longest dry spell, hottest day
(no heat stress on workers). Infrastructure: wettest day, wettest five days, hottest day.
The domain pop-up reads "Sector-wise climate-risk metrics for industry. Admin-only
dashboard visibility depends on valid persisted proposal-bundle outputs."
*Build:* a lens per sector: the hazards that matter to that sector, each with a sentence
on why and a source, shown as a fingerprint (C1) limited to those hazards. No sector
score.
*Check:* every metric in a lens shows its "why it matters for this sector" sentence.
*Depends on:* lens content from the IRT team (drafted from the existing per-sector
reasoning and reviewed); **Ruling needed** on the sector list for corporate users
(possible additions: data centres, logistics and ports, food processing, real estate,
health facilities).

### D. Comparing and ranking

**D1. Compare Portfolio, three views.** *Today:* one risk domain at a time; metrics,
scenarios and periods are free multi-selects in one flat table, so place, scenario and
period all change at once.
*Build:* scenario and period chosen once at the top, then three views:
1. **All hazards** (default): the fingerprint for the portfolio, or a sector lens.
2. **One hazard over time:** sites × baseline, early, mid and late century, with change
   and model range.
3. **Scenarios:** one period, Business as usual next to Pessimistic for each site.
Visualization: one bar per site from baseline to future for the chosen hazard.
*Check:* in each view only one of place, time or scenario varies.

**D2. Ranking across a district, a state or India.** *Today:* blocks are ranked within
their district ("1 of 3 in Boudh") and grouped by district, so a state-wide shortlist is
not possible. With all filters set but no state chosen the table says "Please select all
filters".
*Build:* a scope switch (within district / within state / India); rank denominators that
name the group ("12 of 314 blocks in Odisha"); a message naming what is missing ("Choose a
state to rank its districts or blocks").
*Check:* Odisha blocks can be listed from first to last across the state.
*Fix with it:* G1, G3.

### E. Understanding what it means

**E1. "What this means" from reviewed thresholds.** Where a reviewed threshold exists for a
metric (for example heat-stress bands for outdoor work), show it next to the value with
its source. Where none exists, show nothing rather than an invented reading.
*Depends on:* thresholds and wording supplied and reviewed by the IRT team.

**E2. Guidance from official plans.** A panel that quotes official or well-documented
plans for the place and hazard (national guidelines, the state action plan on climate
change, city heat action plans), each with document, date and page, kept separate from
the data. The tool does not write its own recommendations.
*Depends on:* the curated guidance library (IRT team) and **Ruling needed** (revising the
current "decline advice" rule).

**E3. Recent observations next to projections.** Citizens and district officers trust what
they have lived through. Depends on observed data being published.

**E4. Heat thresholds that planners use.** The highest fixed heat threshold today is 35 °C
("Hot Days" is ≥ 30 °C, 294 days a year in Nagpur). Heat action planning uses higher,
locally set thresholds. Depends on new metrics being published.

### F. Taking something away

**F1. Portfolio briefing (Download Report).** *Today:* "Portfolio Comparison: Reports"
offers Download Table, Download Visualization and Download All (data exports).
*Build:* "Download briefing" for a portfolio or curated set, in PDF and self-contained
HTML, with the CSV attached:
1. cover: purpose, sites, scenario, period, data version, date;
2. three key findings in plain language;
3. the all-hazards table (C1) for every site;
4. one page per site: fingerprint row, trend for its two highest hazards, "what this
   means" (E1) and guidance (E2) when available;
5. method and caveats: hazards, not risk; values are for the whole block; range across
   models; baseline 1990-2010;
6. data appendix.
Keep the existing exports.
*Check:* a briefing for 10 sites opens, prints on A4 and every number matches the screen.
*Depends on:* C1 (table), the briefing template and finding wording from the IRT team.
Can ship before E1 and E2, with those sections left out.

**F2. Further briefings** from the same template:

| Briefing | Built from | Contents |
|---|---|---|
| Site comparison memo | Two to five sites | What differs, by how much, how sure, what IRT cannot tell |
| District briefing | Resilience Profile | Headline hazards, hotspot blocks, trend, guidance |
| Shortlist note | Ranking Table | Criteria, shortlist, agreement across models, justification |
| Citizen card | A place | Three plain sentences, one chart, where to find official guidance |

### G. Fixes to confirm and make

| ID | Where | Found | Proposed |
|---|---|---|---|
| G1 | Ranking Table | "Change Percentile" and "Level of Change" appear to follow the value's position in the state, not the change: Lakhanpur +0.68 days is "99%, Extreme" while Harabhanga +1.57 days is "57%, Moderate"; Pune +52.11 days is "11.2%, Very Low" while New Delhi +19.98 days is "33.3%, Low" | Confirm what the columns compute; label them for what they show |
| G2 | Curated Data Sets | Aspirational districts: map highlights a subset; Ranking Table lists all 734 districts, including Ludhiana and Patiala | Filter the table to the set |
| G3 | Ranking Table | With all filters set and no state, the message says "Please select all filters" | Name the missing choice |
| G4 | Sector-wise pop-up | Developer text ("Admin-only dashboard visibility depends on valid persisted proposal-bundle outputs"); typo "Risk domain A risk domain groups…" | Replace with lens text (C3) |
| G5 | All ⓘ hover tips | Read "More information" | A2 |
| G6 | Resilience Profile | Switching domain before choosing a metric shows "N/A", "Not available", "Insufficient data" | Show "Choose a metric" instead |

---

## 4. The journeys after these changes

**Corporate resilience lead: "Which of our plants are most exposed?"**
Start panel → "Check my sites" (A1) → upload the plant list or choose a curated set
(B2, B3) → choose the sector lens for their industry (C3) → Compare, All hazards view
(D1, C1) → open one plant's card and profile (B1, C2) → read what it means (E1, E2) →
Download briefing (F1).

**Infrastructure analyst: "Sanand, Hosur or Sri City?"**
Type three coordinates (B1) → add to a portfolio → Compare: All hazards, then One hazard
over time for flood and heat (D1) → Download site comparison memo (F2).

**District disaster management officer: "How bad will heat get in Nagpur?"**
Search Nagpur (A1) → profile with the all-hazards row (C2) → heat metrics and planning
thresholds (E4) → Ranking within the district for hotspot blocks (D2) → guidance from the
national and state heat plans (E2) → Download district briefing (F2).

**State programme team: "Which Odisha blocks for a drought pilot?"**
"Find hotspots in my state" (A1) → Odisha, blocks, ranked across the state (D2) → check
agreement across models in the profile (C2) → add the top blocks to a portfolio →
Download shortlist note (F2).

**Concerned citizen: "Will my area in Chennai flood more?"**
Open the public map (A4) → search Chennai → plain-language profile (A2, C2) → recent
observations next to the future (E3) → official citizen guidance (E2) → share the
citizen card (F2).

## 5. Phasing

| Phase | Contents | Why first |
|---|---|---|
| 1 | G1-G6; C1 component; C3 lenses for Industrial, Infrastructure and the two asset types; F1 briefing (without E1 and E2 sections) | Fixes the visible errors and delivers the primary user's takeaway |
| 2 | B1, B3, D1, D2, A2, C2; remaining lenses | Completes the corporate and programme journeys; makes text readable |
| 3 | A1, A3, B2, E1, E2, F2; A4 if ruled | Interpretation, guidance and the other briefings |
| Data dependent | E3, E4 | Wait for new published data |

## 6. Who supplies what

| IRT team supplies | Vendor builds |
|---|---|
| Fingerprint reference and headline metric per hazard (C1) | Fingerprint component, colouring, sorting |
| Lens content: hazards, sentences, sources (C3) | Lens selector and display |
| Plain labels, meanings, help text (A2) | Text in labels, tooltips, pop-ups |
| Briefing template and finding wording (F1, F2) | PDF, HTML and CSV generation |
| Reviewed thresholds (E1) and the guidance library (E2) | Panels that display them |
| Curated set sources and dates (B3) | Display and "Use as portfolio" |

## 7. Rulings needed

| # | Question | Proposed |
|---|---|---|
| R-3 | Colour reference for the fingerprint (C1) | National percentile band per hazard, fixed reference |
| R-4 | Sector lenses without a score; sector list (C3) | Adopt; review the list for corporate users |
| R-5 | First briefing (F1) | Portfolio briefing |
| R-6 | Public read-only access (A4) | Discuss |
| R-2 | Guidance quoted from official plans (E2) | Adopt |

Numbering follows [product_direction.md](product_direction.md) §7.
