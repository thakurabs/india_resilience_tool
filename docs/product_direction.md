# IRT and Ask IRT: users, journeys and direction (draft for review)

**Status:** draft, CHG-1095, 2026-12-06. Proposals only. Items marked **Ruling needed**
wait for the user. **R-1, R-5 (for Ask IRT) and R-7 decided 2026-12-08 (CHG-1104, §7).** Nothing here changes code, data or the vendor instruction set yet.

**Why this document exists.** Ask IRT work from 2026-12-01 to 12-05 concentrated on
reading analyst wording into metric, scenario, period and statistic. A review on
2026-12-05/06 asked who the users are and whether the web tool and Ask IRT serve them.
This document records the answer and the proposed direction for both.

**Sources read for this draft:** `assistant/ARCHITECTURE.md` (§1-§4, Direction),
`assistant/evaluations/*.json` (151 dev and probe questions), the held-out baseline in
`assistant/evaluations/scores/heldout_selection_v1_baseline_20261202.md`,
`docs/proposal_bundle_methodology.md`, `docs/lens_scoring_methodology.md` (outline and
§1), `qa/reports/CURRENT_UX_FLOW.md` (2026-09-14), and a
read-only walk of `dev.resilience.org.in` on 2026-12-06 (section 5).

---

## 1. What we are building

> **IRT is a resilience intelligence platform for Indian places, sites and regions.** A
> user brings a place, a list of sites or a region, and a concern. IRT finds the climate
> hazards that matter to them, shows how those change in the coming decades and how sure
> the models are, explains what that means using reviewed thresholds and, where available,
> official plans, and hands over a briefing they can share. It never invents numbers,
> methods or recommendations, and it says what it cannot tell.

*Ruled 2026-12-08 (R-1), with edits to the draft: "regions" added; "by mid-century" became
"in the coming decades"; official plans "where available" (quoting them waits for R-2);
"it says what it cannot tell" added.*

The web tool and Ask IRT are **two doors into the same product**. The web tool is for
users who want to explore; Ask IRT is for users who want to ask. They share one set of
data, one way of showing several hazards, one guidance library and one briefing format,
so they never disagree.

IRT and Ask IRT are digital public goods from a strategic CSR initiative. The
commissioning partner is a large corporate.

## 2. Who the users are

| Priority | User | Decision they are making | What they bring | What they take away |
|---|---|---|---|---|
| Primary | **Corporate resilience lead** (sustainability or safety head, many plants) | Which sites need a detailed climate assessment and adaptation budget; what goes into physical-risk disclosure | A list of sites | Portfolio briefing |
| Primary | **Infrastructure / site analyst** (new plant, warehouse, data centre) | Which candidate site; what climate allowances to design for | Two to five candidate locations | Site comparison memo |
| Secondary | **District disaster management officer** | Which blocks first, when the heat season starts, how much worse by the 2030s | A district | District hazard briefing for the plan annex |
| Secondary | **State programme team** (government or CSR) | Which blocks for a pilot, and the justification | A state and a theme | Shortlist note |
| Secondary | **Concerned citizen** | Personal: where to live, how to prepare, what to raise locally | A town or area name, often on a phone | Short shareable summary |

Climate scientists remain a supporting audience: they need the method and the data, not
a different product.

**Exposure.** For corporates the exposed assets are their own sites, so a site list plus
the hazard at each site answers "which of my plants are exposed" without population data.
Population still matters for workforce and community exposure, government users and
citizens. The web tool already carries asset layers under Curated Data Sets (section 5.6);
population is not yet in the web tool and stays deferred.

## 3. The journeys

Legend: ✅ works today · 🟡 partly · ❌ missing · ⛔ blocked by a current ruling.
"Web" is dev.resilience.org.in on 2026-12-06; "Ask" is Ask IRT at `a9fdb33`.

### 3.1 Corporate resilience lead: "Which of our plants are most exposed to climate change?"

| Step | What should happen | Web | Ask |
|---|---|---|---|
| Bring the sites | Upload names and coordinates; each site is placed in its block and district | ✅ upload CSV, XLSX or zipped shapefile; coordinates resolve ("This location is SANAND, GUJARAT") | ❌ no site input |
| Frame the concern | Ask what the plants do; propose the hazards that matter (workforce heat, water, flooding, coast) | ❌ sector lists exist but do not explain themselves (5.3) | 🟡 risk questions ask, but not about operations |
| Portfolio screen | Sites × hazards, today and 2050, national position per hazard, no combined score | ❌ one domain at a time (5.5) | ❌ one metric at a time |
| One site in depth | Why this site is flagged: trend, model agreement, which hazard drives it | 🟡 profile per metric | 🟡 |
| What it means | Reviewed thresholds (e.g. heat-stress bands for work) and quoted guidance | ❌ | ⛔ ruling 7 |
| Take away | Portfolio briefing | ❌ data exports only (5.7) | ❌ |

### 3.2 Infrastructure analyst: "Sanand, Hosur or Sri City: which is safest from climate?"

Resolve candidates (✅ web coordinates; 🟡 Ask districts only) → compare all hazards
(❌ both) → design-relevant numbers: peak heat, wettest days, 100-year flood depth, sea
level (🟡 flood depth is published, under a different domain; no return-period design
values) → **site comparison memo** (❌ both).

### 3.3 District disaster management officer: "How bad will heat get in Nagpur, and what should our heat action plan prepare for?"

District heat profile (✅ web profile is the strongest surface; ✅ Ask profile) →
hotspot blocks in the district (🟡) → season onset and length (🟡 Ask daily data covers
three districts) → recent observations next to projections (out of scope, user decision 2026-12-09, CHG-1112: no observed data on the live web tool) →
official guidance quoted (⛔) → **district heat briefing** (❌ both).

Data gap: the web tool's heat thresholds stop at 35 °C ("Hot Days" is ≥ 30 °C, 294 days a
year in Nagpur). Heat action planning works with higher, locally set thresholds.

### 3.4 State programme team: "Which blocks in Odisha should we pick for a drought pilot?"

Agree criteria (🟡 Ask asks; web has no guidance) → screen blocks across the state
(❌ web ranks within each district, 5.4; 🟡 Ask screens districts) → shortlist and
stability (🟡) → state what IRT cannot judge (social criteria) (✅ Ask) → **shortlist
note** (❌ both).

### 3.5 Concerned citizen: "Will my area in Chennai flood more in the future?"

Find the place by name (🟡 district or block; no address) → plain-language summary in
everyday terms (❌ both: jargon) → compare with what they have lived through (out of scope,
user decision 2026-12-09, CHG-1112: no observations) → official citizen guidance (⛔) → **shareable summary card** (❌).
Login with an email code is a barrier for a public good (**Ruling needed:** public
read-only access).

## 4. Shared building blocks

These serve both doors. Each is specified once.

### 4.1 Hazard fingerprint (several hazards, no composite)

Any view of several hazards needs a common scale, because days and millimetres cannot
share an axis. A composite hides that step by adding scales together. The fingerprint
makes the scale explicit and never adds across hazards.

- **Portfolio view:** one row per site, one column per hazard (the reviewed headline
  metric for each). Cell colour = where the site sits among all Indian districts (or
  blocks) for that hazard, in five bands; cell text = the real value with its unit.
  Sortable by any column. Scales to dozens of sites and prints in a briefing.
- **Single place:** one row per hazard with a dot for the baseline, a dot for the chosen
  future and an arrow between them, on the same position scale.
- **Rose diagrams:** usable as a small icon for one site, not as the reading surface.
  Petal area grows with the square of the value, the shape depends on an arbitrary order,
  and shapes are hard to compare across sites.
- Position among districts is relative: "high nationally" is not "dangerous". Where a
  reviewed absolute threshold exists, show it as well.

**Ruling needed:** the common scale (proposed: national percentile band per hazard among
all districts, or all blocks at block level, for the chosen scenario and period, with a
fixed reference so colours keep their meaning across selections). This is a method
choice (Direction ruling 2).

### 4.2 Guidance library (revising Direction ruling 7)

**Proposed new ruling 7:** IRT may present guidance from a curated library of official
and well-documented plans. Each passage is quoted with its source, kept separate from IRT
data findings, and matched to the user's place, hazard and audience. IRT does not write
its own recommendations, rank interventions or estimate costs.

- **Library:** national guidelines (NDMA heat, flood, urban flood, drought), State Action
  Plans on Climate Change, well-documented city heat action plans, district disaster
  management plans where available, and physical-risk disclosure frameworks for
  corporates. Each document carries jurisdiction, date, version, hazards, audience and
  licence, and is reviewed before it enters.
- **Retrieval narrowed by facts first, then text:** code filters by the user's
  jurisdiction (own district, city or state plan first, national as fallback), hazard
  and audience; text retrieval then runs only inside that subset.
- **Quotes checked by code:** each quoted passage must appear in the source at the cited
  page (the same check Ask IRT already applies to the user's words, CHG-1084).
- **Answer shape for "what should we do?":** IRT findings; "what [named plan] says",
  quoted; questions to take to an engineer or officer.
- **Risks:** stale plans (show the date), contradictory plans (show both, labelled),
  licences, retrieval quality on a small model (needs its own question set).
- Backlog entry: BL-0039.

**Ruling needed:** adopt the new ruling 7.

### 4.3 Briefing

One template family, produced by the web tool's Download Report and by Ask IRT.

| Briefing | Built from | Contents |
|---|---|---|
| **Portfolio briefing** (first) | A portfolio or curated set | Cover (purpose, sites, scenario, period, data version); summary of the three most important findings in plain language; fingerprint table; one page per site (fingerprint, trend for its top two hazards, what it means from reviewed thresholds and quoted guidance); method and caveats (hazard not risk, block resolution, model range); data appendix and CSV |
| Site comparison memo | Two to five candidate sites | What differs, by how much, how sure, what IRT cannot tell (local drainage, ground survey) |
| District briefing | A district profile | Headline hazards, hotspot blocks, trend, guidance |
| Shortlist note | A ranking or screen | Criteria, shortlist, stability across models, justification |
| Citizen card | A place | Three plain sentences, one chart, where to find official guidance |

Formats: PDF for sharing, self-contained HTML for reading, CSV for the numbers. Text
starts as code-written templates; later Ask IRT may write the summary with code checking
every number (CHG-1082 pattern).

### 4.4 Sector lenses (replacing the current sector bundles)

`docs/proposal_bundle_methodology.md` defines the sector bundles as 0-100 relative
scores within a state (weighted rule scores), and `docs/lens_scoring_methodology.md`
(about 3,000 lines) gives the scoring framework plus metric-by-metric dossiers for each
sector: impact pathway, references, India-context thresholds and impact bands. The web
tool now shows only the constituent metrics with no reasoning (5.3). Composite scores are
retired (`assistant/ARCHITECTURE.md` §3), and scores relative to a state carry no warming
signal across states.

The dossiers are the starting material: they already hold the "why this metric matters
to this sector" reasoning and the threshold provenance. What changes is that the 0-100
aggregation is dropped and the reasoning is shown to users.

**Proposal:** a sector lens is a reviewed set of hazards and metrics for one sector, each
with a sentence on why it matters to that sector and a source. It is shown as a
fingerprint restricted to that sector's hazards. There is no aggregate score.

Example, Industrial (to be reviewed): workforce heat stress (outdoor WBGT days ≥ 30 °C),
cooling demand (annual maximum temperature, warm nights), water supply (longest dry
spell, SPI drought months, aridity), site flooding (1-day and 5-day maximum rainfall,
100-year flood depth), coastal sites (sea level change).

The sector list itself should be reviewed for the corporate audience: possible additions
are data centres, logistics and ports, food processing, real estate and health facilities;
the two asset types (thermal and hydropower plants) stay.

Work plan: review the existing dossiers per sector against the corporate journeys (fill
gaps such as workforce heat in Industrial) → draft lens with sources → user review → web
tool specification → Ask IRT uses the same lenses to frame the concern (journey step 2).

**Ruling needed:** lenses without a score; sector list.

### 4.5 Site input

Both doors accept a site list (name, latitude, longitude) and the curated sets
(power plants, data centres, airports, seaports, city tiers, aspirational districts and
blocks). Values are reported for the block containing each site, and every surface says
so: IRT cannot resolve within a block, and sites in the same block share values.

---

## 5. Web tool: what serves the journeys today, and what to change

Evidence: read-only walk of dev.resilience.org.in on 2026-12-06 (no additions, uploads or
saves; one existing saved analysis opened, no server write observed).

### 5.1 Improved since September 2026

- Opens on a national map with a default metric (Hot Days, Business as usual,
  Mid-century): a number with no clicks, against eight selections in September.
- Composite scores are gone from the domain lists; Sea Level Rise added.
- District profile complete: value, change from baseline, "29 of 36 in Maharashtra",
  trend chart with model members, scenario comparison (both returned HTTP 500 in
  September).
- State-wide block ranking loads with baseline, change and band.
- Sector-wise tab and Curated Data Sets added.

### 5.2 A site shows only as a pin

**Today:** Coordinate Analysis resolves the place and drops a pin. Clicking the pin opens a
tooltip with the value, "View Profile" and "Add to Analysis"; hovering shows only the site
name. (Corrected 2026-12-08: the first walk recorded "no number until added to the
portfolio" after an automated click missed the pin.)

**Proposed:** when a site is shown (or any point on the map is clicked), open a **site
card** at once:

- place: block, district, state, and the resolution note;
- the selected metric for that block: value, baseline, change, model range, position
  among all blocks in India and in the state, band;
- a one-row fingerprint across the headline hazards;
- actions: Add to portfolio, Open full profile, Download site briefing.

Adding to the portfolio becomes a way to collect sites, not a gate in front of the
first number.

### 5.3 Sector-wise bundles

**Today:** each sector is three to five generic metrics. Industrial: 1-day and 5-day
maximum rainfall, consecutive dry days, annual maximum temperature (no workforce heat
stress). Infrastructure: 1-day and 5-day maximum rainfall, annual maximum temperature.
The domain pop-up reads "Sector-wise climate-risk metrics for industry. Admin-only
dashboard visibility depends on valid persisted proposal-bundle outputs." (developer
text, no reason for the choice).

**Proposed:** sector lenses (4.4). Priority workstream.

### 5.4 Ranking Table

**Today:**
- Blocks are ranked within their district ("1 of 3 in Boudh") and grouped by district,
  so no state-wide or national shortlist is possible.
- With all filters set and no state chosen it says "Please select all filters"; it needs
  a state.
- "Change Percentile" and "Level of Change" appear to follow the value's position within
  the state, not the change: Lakhanpur +0.68 days is "99%, Extreme" while Harabhanga
  +1.57 days is "57%, Moderate"; Pune +52.11 days is "11.2%, Very Low" while New Delhi
  +19.98 days is "33.3%, Low". To be confirmed with the vendor before reporting.

**Proposed:** a scope switch (within district / within state / India) defaulting to the
widest scope selected; rank denominators stated ("12 of 314 blocks in Odisha"); columns
labelled for what they show, with a separate change rank if wanted; a message that names
the missing selection.

### 5.5 Compare Portfolio

**Today:** one risk domain at a time; metrics, scenarios and periods are free
multi-selects over one flat table, so place, scenario and period vary at once.

**Proposed:** three views, one axis at a time, scenario and period chosen once at the top:

1. **Fingerprint (default):** sites × headline hazards (or a sector lens), coloured by
   national position, values with units, sortable.
2. **One hazard over time:** sites × baseline, early, mid and late century for one
   metric and scenario, with change and model range.
3. **Scenarios:** one period, Business as usual next to Pessimistic for each site.

Visualizations: a dumbbell per site (baseline to future) for the chosen hazard.

### 5.6 Curated Data Sets

**Today:** Urban centres (Tier 1, 2, 3 cities), Development priority areas (aspirational
districts, aspirational blocks), Infrastructure assets (data centres, airports, seaports,
power plants). Selecting one pins it on the map and feeds the Ranking Table across states
with each site's name: Tier 1 cities 8 rows, data centres 103, power plants 858,
aspirational blocks 500. This is already the corporate site-list journey for public assets.

Issues found:
- Aspirational districts: the map highlights a subset, but the Ranking Table lists all
  734 districts (all 23 Punjab districts, including Ludhiana and Patiala).
- Sites in one block share identical values (correct at block resolution, but not said).
- "Power plants" includes entries named "CHANDERIA CEMENT WORKS" and "CHANDERIA SMELTER"
  (possibly captive plants; the label or the list needs checking).
- One set at a time; no source or date for the sets was found on screen.

**Proposed:** fix the district filter; show source, date and count for each set; state the
block resolution; allow a set to become a portfolio and feed Compare and the briefing.

### 5.7 Download Reports

**Today:** "Portfolio Comparison: Reports" offers Download Table, Download Visualization,
Download All (data exports).

**Proposed:** Download Report produces the portfolio briefing (4.3), PDF and HTML, with the
CSV attached. Priority workstream, specified with the fingerprint since the briefing
depends on it.

### 5.8 Language and help

**Today:** every ⓘ hover tip reads "More information"; click pop-ups are generic (one
reads "Risk domain A risk domain groups related metrics…"); labels use index codes
(Rx1day, TX90p, WBGT) and "Business as usual" / "Pessimistic"; the Quick Guide is an
eight-step tour of controls.

**Proposed:** a plain-language label and one-sentence meaning for every metric (reuse the
Ask IRT metric cards and label review, CHG-1083); help pop-ups that say what a choice
changes; a Quick Guide organised by question ("check my sites", "find hotspots in my
state", "understand my district").

### 5.9 Web tool priorities (proposed)

Consolidated, with checks, journeys and phasing: [web_tool_change_proposals.md](web_tool_change_proposals.md).
Agreed requirements for the vendor: [web_app_requirements.md](web_app_requirements.md).

| Priority | Item | Section |
|---|---|---|
| 1 | Portfolio briefing (Download Report) | 5.7, 4.3 |
| 1 | Sector lenses | 5.3, 4.4 |
| 1 | Hazard fingerprint scale (ruling) | 4.1 |
| 1 | Bugs to confirm and report: change percentile labels, aspirational districts ranking, ranking message, developer pop-up text | 5.3, 5.4, 5.6 |
| 2 | Site card on show or click | 5.2 |
| 2 | Compare Portfolio three views | 5.5 |
| 2 | Ranking scope switch | 5.4 |
| 2 | Plain-language labels and help | 5.8 |
| 3 | Guidance panel from the library | 4.2 |
| 3 | Public read-only access (ruling) | 3.5 |
| 3 | Planning-relevant heat thresholds (data question) | 3.3 |

---

## 6. Ask IRT: direction

### 6.1 What changes

Ask IRT becomes the conversational door into the journeys in section 3, not a
question-to-metric translator. The reading work so far (selection reading, quote checks,
choose-and-disclose) remains necessary: it is one step of every journey. What is added:

- **Inputs:** site lists and curated sets (4.5), not only district names.
- **Framing the concern:** sector lenses (4.4) let Ask IRT ask what the sites do and
  propose the hazards that matter, instead of a generic clarifying question.
- **Several hazards per place:** the fingerprint (4.1) as an analysis, explained in
  words.
- **Three kinds of statement:** IRT facts (computed by code); reviewed interpretation
  (published thresholds we have reviewed); quoted guidance (4.2). Nothing else.
- **Output:** the same briefings as the web tool (4.3).
- **Plain language:** the answer is written for the user in front of it (CHG-1082 and
  the jargon counts already in the scorer).

### 6.2 Evaluation

- **Journey set (new):** one scripted conversation per journey step, graded on the whole
  conversation and on the briefing, not only on fields. Written with the five users in
  mind; real users react to a finished prototype later.
- The dev set, paraphrase probe and sealed held-out set stay as checks on reading.
  The held-out milestone runs next, because no unbiased number exists since 2026-12-02.
- Current coverage of the 151 dev and probe questions: compare periods 70, rank 44, model
  agreement 15, compare places 7, profile 5, screen 2, advice 3, briefing 0. The journey
  set rebalances toward profiles, framing, portfolios and briefings.

### 6.3 Proposed order (replaces the queue in `docs/HANDOFF.md`, subject to review)

[ask_irt_capability_map.md](ask_irt_capability_map.md) (CHG-1104) factors the five journeys into
components and proposes waves that each close a journey; it refines the order below.

1. Held-out milestone on GPT-OSS 20B and Qwen 3.8 (fresh session).
2. Rulings: fingerprint scale, new ruling 7, sector lenses without scores, public access.
3. Shared specifications: fingerprint, portfolio briefing, sector lenses (with the web
   tool).
4. Ask IRT journey 1 end to end: site list → framing → fingerprint → one site in depth →
   portfolio briefing.
5. Plain-language answers (CHG-1082).
6. Guidance library and retrieval (BL-0039).
7. District journey: profiles and daily expansion (BL-0038, CHG-1045). IMD observations
   (CHG-1007) are out of scope (user decision 2026-12-09, CHG-1112).
8. Reading work (CHG-1084 phase 2, BL-0045, probe v2) when the journey set shows reading
   is what fails.

Development continues on Ollama; a hosted model (Groq or Vertex) is chosen nearer
deployment.

---

## 7. Rulings needed

| # | Question | Proposed | Decision |
|---|---|---|---|
| R-1 | Product statement (section 1) | Adopt | **Adopted with edits, 2026-12-08** (wording in section 1) |
| R-2 | New Direction ruling 7: quoted guidance from a curated library | Adopt | Open (needed for wave 3 of the capability map) |
| R-3 | Fingerprint common scale | National percentile band per hazard, fixed reference | **Decided 2026-12-10** (after `docs/fingerprint_analysis.md`): (1) built only for J1 and J2, as a table; a single place gets fixed-order sentences per hazard; J3-J5 no grid (at most an optional 'other hazards' strip); (2) fixed 1990-2010 national quintile bands plus a 'beyond the 1990-2010 range' band, the real value and unit in every cell; (3) TX90p-type percentage indices, flood extent and sea level stay off the colour scale (values or sentences only); (4) a cell is marked when fewer than two thirds of models fall in the median's band; (5) the median in both doors (the vendor colours the fingerprint by the median); (6) one column per hazard family, heat = extreme heat days with humid and night heat on demand; sector lenses may choose per sector; (7) the 31 coastal districts with blank outdoor WBGT and block-level crowding go to a read-only check (done: `docs/diagnostics/fingerprint_followups_20261210.md`). Follow-ups decided 2026-12-10: the J1/J2 table uses block values; Ask IRT explains a WBGT blank from the unit's published exclusion reason (the user plans to fix the coastal coverage itself soon); the beyond-range band starts above the top 1 % of 1990-2010 places for each metric (decided 2026-12-10; the single most extreme place, an island block for warm nights, would leave the band empty on the mainland) |
| R-4 | Sector lenses without an aggregate score; sector list | Adopt; review list for corporates | **Adopted 2026-12-10** for Ask IRT (wave 4): a lens is a reviewed set of hazards and metrics per sector with reasons and sources, no score. The web tool is handled separately (for example the lens thresholds in the i-button). Sector list and dossiers still need content review |
| R-5 | First briefing to build | Portfolio briefing | **Ask IRT: district briefing first, 2026-12-08**; the briefing engine is built in wave 1 and ships with the district briefing, gaps (guidance, observations) labelled. The web tool's first Download Report briefing stays open |
| R-6 | Public read-only access for citizens | Discuss | **Decided 2026-12-10:** the web tool's map is explorable without login; login is required only to save analyses, upload coordinates and download data or images. Ask IRT will probably stay behind a login |
| R-7 | First Ask IRT journey | Corporate portfolio (3.1) | **District journey (3.3) first, 2026-12-08**, as in [ask_irt_capability_map.md](ask_irt_capability_map.md); corporate closes in wave 3 |
