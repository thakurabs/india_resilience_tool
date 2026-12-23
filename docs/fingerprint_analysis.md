# What is the hazard fingerprint for? Analysis before R-3 (draft for review)

**Status:** analysis only, 2026-12-10, at `add_flood_depth@965c5f4`. No code or data changed.
Answers the user's question of 2026-12-10: "What is the fingerprint going to be useful for
anyway? We should analyse thoroughly before finalizing anything." Feeds ruling R-3
([product_direction.md](product_direction.md) §4.1, §7) and component C-08/C-09
([ask_irt_capability_map.md](ask_irt_capability_map.md)).

**Sources read:** product_direction.md §1-§7; ask_irt_capability_map.md §3-§5;
`assistant/ARCHITECTURE.md` Direction rulings 1-13 and §3; web_tool_change_proposals.md C1-C3;
`docs/artifacts/colour_scale_options/` (CHG-1096); `docs/BACKLOG.md` BL-0013..BL-0015;
`docs/HANDOFF.md` and `README.md` on the composite retirement (CHG-0748..0784); the archived
scale decision record (`docs/composite_scale_decisions.md` at `56d11c8^`, read from git history);
`docs/lens_scoring_methodology.md` (impact bands); `catalogue.PROFILE_HEADLINES`.

**Data:** published district masters in `IRT_DATA_DIR/processed_optimised/metrics/<slug>/masters/admin/district/`
(784 districts, **median of models**, the Ask IRT default; the web tool defaults to the mean),
and `yearly_models` for model spread. Scripts and raw outputs:
`/tmp/claude-1000/s/846081056888/scratchpad/fingerprint/` (`fp_measure.py`, `fp_extra.py`,
`fp_models.py`, `fp_order.py`, `fp_twb.py`; `results*.json`). Blocks were not measured.
"Evidence" below is measured or read from a file; "Judgement" is my reading of it.

---

## One-page summary

**What the fingerprint is for.** One job only: **screening several places across several
hazards** so that a user knows which hazard and which place to look at next. That job exists in
two journeys: the corporate portfolio (J1) and the candidate-site comparison (J2). The other
three journeys ask about **one hazard** (J3 heat, J4 drought, J5 flooding). For them a
several-hazards view adds little and risks alarm or distraction; a one-row "other hazards" strip
on a place's profile is the most they need.

**What the data says about the scale (R-3).**

| Option | Baseline: largest band | Futures: share in top band (heat metrics) | Shows change? | Same colour = same value across selections? |
|---|---|---|---|---|
| **A** percentile within the chosen scenario and period | 20 % (even by construction) | always 20 % | **No**: of districts that get worse, 78-94 % keep or lose their band | No |
| **B** fixed 1990-2010 national quintiles, futures placed on them, plus "beyond the 1990-2010 range" | 20 % | **43-77 %** (beyond the range: 2-16 %; wet-bulb 31-61 %) | Yes: 50-73 % of districts move up at least one band for heat and heavy rain | Yes |
| **C** reviewed absolute thresholds | no reviewed thresholds exist for the headline metrics; the self-derived lens bands crowd (e.g. 93 % of districts below the 5-day rain onset; 64 % already above the 60-day saturation for days ≥ 35 °C) | n/a | Partly | Yes |
| *Today's map (min-max, for reference)* | 38-100 % in one band | n/a | weakly | Yes |
| *Retired composite ruler (pooled over all futures)* | heat top band 0-8 % at baseline | 50-59 % in SSP5-8.5 2060-2080 | Yes | Yes, until a scenario is added |

**Main findings.**

1. **The proposed R-3 wording is self-contradictory.** "Percentile among districts for the chosen
   scenario and period, with a fixed reference" is either A (recomputed per selection) or B
   (fixed). It cannot be both. The C1 check in web_tool_change_proposals.md ("the same value has
   the same colour in two selections") is only met by a fixed scale (B, C, today's map or the
   pooled ruler), never by A.
2. **A hides the main message of the product.** Under A, Ahmedabad's days ≥ 35 °C go from 150 to
   177 a year and the cell stays the same colour; 98 % of districts warm, and the map still shows
   20 % in every band.
3. **B saturates, and that is mostly the truth.** By 2060-2080 under SSP5-8.5, 62 % of districts
   have four or more of seven hazards in the top band (5 % at baseline). A grid that turns red
   for most of India is correct about the warming but no longer helps choose between places.
4. **Not every headline metric can sit on a common position scale:** TX90p-type metrics are
   about 10 % everywhere at baseline (100 % of districts "beyond the range" in every future);
   flood extent has no future; sea level has no 1990-2010 baseline and covers 86 coastal
   districts; outdoor WBGT is blank for 31 districts, including Chennai, Ernakulam and Surat.
5. **Three heat columns largely repeat each other** (warm nights vs outdoor WBGT ρ = 0.89, vs
   wet-bulb 0.88). A seven-column grid looks like seven pieces of evidence and is closer to four.
6. **Rainfall cells are unstable across models.** For 5-day maximum rainfall, the 10-90 % model
   range spans two or more bands in 55-61 % of districts. A colour hides that.
7. **"Most changed first" orderings are not neutral.** Ordering a site's hazards by change puts
   warm nights first in 56-66 % of districts whichever normalisation is used, because of where the
   25 °C threshold sits; choosing the normalisation is a method choice (ruling 2).

**Recommendation (judgement).** Build it, narrowly. (1) A **portfolio and comparison table**
for J1/J2: values with units and change written in, colour secondary, on **scale B with a
"beyond 1990-2010 range" band**, one column per hazard family (not three heat columns), a model
agreement mark, and no total, no row sort by "overall". (2) For one place, **sentences, not a
grid**: per hazard, "X days a year, up from Y; above Z % of Indian districts in 1990-2010". (3)
No fingerprint in the J3, J4 and J5 answers beyond an optional strip. (4) Absolute thresholds
only as markers where a reviewed one exists (none today). Rulings needed are listed in §7.

---

## 1. Why this needs care: what the composite indices got wrong

Composite indices were retired in CHG-0748..0784 (`README.md` "Composites retired",
`docs/HANDOFF.md` notes). Their documented failure modes are the checklist for the fingerprint:

| Failure (source) | Risk for the fingerprint |
|---|---|
| Min-max within each state: every state contained a 0 and a 100, so state means all sat near 50 and the India map was flat (archived scale decisions, Part A) | Any scale recomputed per selection (option A, today's Ranking Table) hides differences that are real |
| Binary 0/100 threshold rules saturated statewide in later periods; maps collapsed to one or two values (BL-0013, BL-0015) | Fixed scales and absolute thresholds saturate under warming (options B and C) |
| Users could not see the constituent metrics behind a score (BL-0014) | A coloured cell without the value repeats this; the value must be on the cell |
| A "concentration" statistic was 0 % for most states at baseline and 84 % median by SSP5-8.5 2060-2080; 14 states tied at rank 23 (archived scale decisions, B6) | Bands at the two ends of the future range |
| The pooled ruler was frozen over all scenarios and periods so the default view would not saturate; adding a scenario or period then breaks the scale (archived scale decisions, A1) | Option "pooled" moves the saturation problem into versioning |
| Weights, normalisation and synthesis are method choices (ARCHITECTURE Direction ruling 2) | A row sort "by overall exposure" or a count of red cells is an unstated composite |

## 2. Per journey: does a several-hazards view help the decision?

| Journey | The decision | Does several-hazards-at-once help? | What a user could misread |
|---|---|---|---|
| **J1** corporate lead, many plants | Which sites get a detailed assessment and budget; what goes in the disclosure | **Yes, this is its main use.** The lead does not know in advance which hazard matters at which plant; a sites × hazards table points to the cells worth a closer look. Sector lenses (R-4, adopted) cut the columns to what the plant's activity is exposed to | Counting red cells as an exposure score; reading "top band nationally" as "unsafe for our operations"; treating two plants in one block as two data points |
| **J2** analyst, 2-5 candidate sites | Which site; what climate allowances to design for | **Yes, but the useful content is the difference between the candidates, not their national position.** Any consistent scale works for ranking three sites against each other (all three are on the same scale). What decides is the size of each difference against model spread, and the design numbers (peak heat, wettest days, flood depth) | A "safest overall" winner; a one-band difference that is inside model spread; national bands where the candidates are all in the same band |
| **J3** district officer, heat plan | How bad heat gets, which blocks first, when the season starts | **Little.** The question is about one hazard and the answer needs several heat measures, blocks within the district and timing. A grid of other hazards distracts. Ask IRT's existing profile is the strongest answer (product_direction.md §3.3) | That a "middle" national band for heat means a light heat plan (Nagpur's warm nights are band 3 of 5 at baseline, with 70 nights > 25 °C) |
| **J4** state team, drought pilot blocks | Which blocks, and the justification | **No.** One hazard, many blocks; it needs a state-wide block ranking with stability across models (C-06), not columns of other hazards. The drought headline itself barely moves (CDD median change +0.1 to -1.2 days) | That drought "does not change" because the dry-spell cell keeps its colour (the PROFILE_ROW_NOTES caveat applies) |
| **J5** citizen, "will my area flood more?" | Personal preparation, what to raise locally | **No.** The question names one hazard. Only one flood-related headline has a future (5-day rainfall); river flood extent is present-day only; sea level is coastal-only. A grid would show heat cells turning red for a flooding question | A red grid read as "my area is doomed"; under B in 2060-2080 SSP5-8.5, 62 % of districts have four or more hazards in the top band |

**Judgement.** The fingerprint answers "where should I look next?" across places and hazards.
That is the first step of J1 and J2. For J3-J5 the better design is one hazard at a time with
good framing (C-13 need-finding, sector lenses, plain sentences), with at most a one-row strip of
other hazards on the profile so nothing is hidden.

## 3. Alternatives to the grid

| Form | Strengths | Failure modes | Fits |
|---|---|---|---|
| **Grid / table** (places × hazards, coloured cells with values) | Scans dozens of sites; prints; sortable by one hazard | Colour invites adding up; correlated heat columns look like separate evidence; blank cells (WBGT on 31 coasts) look like "no hazard"; saturation under B | J1, J2 |
| **Ordered list for one place** ("this site's hazards, most changed first") | Reads like an answer; works on a phone; easy for Ask IRT to say in words | The order needs a cross-hazard measure of change, which is a method choice. Measured: by band jump, only 45-52 % of districts have one clear "most changed" hazard (2.3 hazards tie on average); by percent change or change per national spread, warm nights come first in 56-66 % of districts, so the list would almost always start with the same metric; percent change is unstable for 18 % of district count cells (baseline under 5 days) | Ordering by a stated, reviewed rule only; otherwise a fixed hazard order |
| **Per-hazard position sentences** ("Days ≥ 35 °C: 154 a year in 2040-2060, up from 124; more than in four in five districts in 1990-2010") | Value first; national position as context; no colour to add up; Ask IRT already writes this kind of sentence | Long for many sites; still needs scale B for the position clause | One place (site card, profile, Ask IRT, citizen card) |
| **Sector-lens filtered table** | Fewer, reasoned columns (R-4 adopted, each with a reason and source) | Lens content not yet reviewed; a lens that drops a hazard can hide one that matters for that site | J1 default view; J2 |
| **Small multiples** (one small map or bar per hazard) | Each hazard on its own scale; no common-scale question at all | Hard to compare a site across hazards; poor in print for many sites | Overview, J4 state context |
| **Dumbbell per hazard** (baseline dot to future dot on scale B) | Shows position and change at once; already proposed for the profile (C2) | Needs scale B; saturation pushes dots to the right edge, so the "beyond range" zone must have room | One place, J2 comparisons |

## 4. The scale question (R-3), tested on published data

### 4.1 Options measured

- **A.** Band = quintile of the district's value among all districts **for the selected scenario
  and period** (recomputed for each selection; ties share the mid-rank).
- **B.** Band = position on the **1990-2010 district quintiles**, fixed; future values placed on
  the same breaks; band "beyond" = worse than the worst 1990-2010 district. Direction oriented so
  band 5 is always more hazard (aridity reversed, since low P/PET is drier).
- **C.** Self-derived lens impact bands from `docs/lens_scoring_methodology.md` (below onset /
  between / above saturation): Rx5day 250-500 mm (low confidence), CDD 30-90 days (medium),
  days ≥ 35 °C 15-60 days (agriculture, low), cold nights 10-30 (agriculture, peninsular default,
  low). These are **not reviewed by the user**; no other headline metric has a band. Wet-bulb
  literature points (28, 30, 31, 35 °C) were checked separately.
- **M** (reference): today's map, five equal bands from the minimum to the maximum of all
  published columns (CHG-1096 option B).
- **Pooled** (reference): quintiles of all districts × all published scenario-periods, the
  retired composite approach.

1990-2010 quintile breaks (B), for reading the tables:

| Metric | Breaks (20/40/60/80 %) | Worst 1990-2010 district |
|---|---|---|
| Days ≥ 35 °C | 4, 70, 95, 109 days | 181 |
| Warm nights > 25 °C | 13, 57, 85, 115 nights | 201 |
| Wet-bulb annual max | 24.9, 26.2, 27.2, 28.2 °C | 29.0 |
| Outdoor WBGT days ≥ 30 °C (753 districts) | 62, 130, 165, 189 days | 253 |
| 5-day max rainfall | 131, 144, 154, 177 mm | 432 |
| Longest dry spell (CDD) | 61, 79, 95, 113 days | 176 |
| Cold nights ≤ 10 °C | 1, 20, 41, 72 nights | 364 |
| Aridity P/PET (low = dry) | 1.21, 0.74, 0.59, 0.47 | 0.08 |
| TX90p (local frame) | 10.30, 10.31, 10.33, 10.35 % | 10.41 |

Note how narrow some bands are: wet-bulb bands are about 1 °C wide and 5-day rainfall bands 10-23
mm wide, smaller than many model differences (§4.5).

### 4.2 Band crowding at baseline (1990-2010)

Share of districts in the most crowded band.

| Metric | A | B | M (today's map) | C (3 classes) |
|---|---|---|---|---|
| Days ≥ 35 °C | 20 % | 20 % | 38 % | 64 % above 60-day saturation |
| Warm nights > 25 °C | 20 % | 20 % | 50 % | — |
| Wet-bulb annual max | 20 % | 20 % | 51 % | — |
| Outdoor WBGT days ≥ 30 °C | 20 % | 20 % | 45 % | — |
| 5-day max rainfall | 20 % | 20 % | 60 % | 93 % below 250 mm onset |
| Longest dry spell | 20 % | 20 % | 40 % | 54 % between 30 and 90 days |
| Cold nights ≤ 10 °C | 20 % | 20 % | 81 % | 51 % above 30-night saturation |
| Aridity | 20 % | 20 % | 73 % | — |
| TX90p (local frame) | 20 %* | 20 %* | 100 % | — |
| River flood extent (present only) | 20 % | n/a | 71 % | — |

\* TX90p sits at 10.3-10.4 % in every district by construction; its quintiles divide rounding
noise. Zero-value ties are small for the headline metrics (0-7 % of districts), so A and B do not
crowd at district level. Blocks were not measured (zero shares are likely higher).

### 4.3 Saturation in the futures

**Option B**: share of districts in the top band, and (in brackets) beyond the 1990-2010 range.

| Metric | SSP2-4.5 2040-60 | SSP2-4.5 2060-80 | SSP5-8.5 2040-60 | SSP5-8.5 2060-80 |
|---|---|---|---|---|
| Days ≥ 35 °C | 47 % (2) | 55 % (3) | 54 % (3) | 67 % (13) |
| Warm nights > 25 °C | 54 % (4) | 63 % (7) | 62 % (7) | 77 % (16) |
| Wet-bulb annual max | 49 % (31) | 57 % (41) | 56 % (40) | 74 % (61) |
| Outdoor WBGT days ≥ 30 °C | 43 % (3) | 53 % (7) | 51 % (6) | 65 % (14) |
| 5-day max rainfall | 30 % (0.3) | 38 % (0.4) | 32 % (0.3) | 43 % (0.8) |
| Longest dry spell | 19 % (0) | 19 % (0) | 20 % (0) | 19 % (0) |
| Cold nights (top = most cold) | 12 % | 11 % | 11 % | 7 % |
| Aridity (top = driest) | 13 % | 10 % | 10 % | 9 % |
| TX90p | 100 % (100) | 100 % (100) | 100 % (100) | 100 % (100) |

**Option A**: always 20 % in the top band. **Pooled ruler**: heat top band 0-8 % at baseline
(wet-bulb 0 %), about 14-21 % in SSP2-4.5 2040-2060 and 50-59 % in SSP5-8.5 2060-2080.

**Option C**: days ≥ 35 °C above the 60-day saturation 71-78 % of districts; 5-day rainfall
below the 250 mm onset 88-90 %; cold nights above 30 falls from 51 % to 14 %. Wet-bulb literature
points on district annual maxima: ≥ 28 °C 24 % at baseline, 52-76 % in futures; ≥ 31 °C (the
empirical limit for young adults cited in the lens document) 0 % except 13 % in SSP5-8.5
2060-2080; ≥ 35 °C never. District averages of a model-median annual maximum smooth the local
peak, so absolute physiological thresholds applied to them understate local danger.

### 4.4 Change: how many districts change band

| Metric | Districts worse | **B**: up ≥ 1 band (≥ 2) | **A**: worse but band not up | A: band changed at all |
|---|---|---|---|---|
| Days ≥ 35 °C | 98-99 % | 50-67 % (8-31 %) | 83-92 % | 16-37 % |
| Warm nights > 25 °C | 97-99 % | 63-70 % (20-44 %) | 78-85 % | 31-49 % |
| Wet-bulb annual max | 100 % | 68-73 % (18-49 %) | 91-94 % | 12-18 % |
| Outdoor WBGT days ≥ 30 °C | 98-100 % | 52-67 % (9-33 %) | 84-90 % | 19-35 % |
| 5-day max rainfall | 100 % | 52-69 % (6-31 %) | 86-90 % | 20-29 % |
| Longest dry spell | 34-60 % | 3-6 % (0 %) | 91-94 % | 7-9 % |

Ranges span the four futures. Under A, a band change means a reshuffle of ranks, not a change in
hazard. **Direction:** cold nights fall in every district (median -15 to -27 nights); under B
43-71 % of districts move down a band. Aridity becomes wetter (P/PET up, because CMIP6 rain rises
faster than evaporation demand); 18-39 % move down. A falling cold or drought band must be worded
as "fewer cold nights than in 1990-2010", not "better": less cold is not less risk for a crop or
health system adapted to it, and the drought caveat in `catalogue.PROFILE_ROW_NOTES` applies.

### 4.5 Model spread across bands

Share of districts where the 10th-90th percentile of models spans two or more bands, and where
fewer than half the models fall in the median's band.

| Metric (models) | SSP2-4.5 2040-60, A | SSP2-4.5 2040-60, B | SSP5-8.5 2060-80, A | SSP5-8.5 2060-80, B | < half agree (B, SSP2-4.5 mid) |
|---|---|---|---|---|---|
| Days ≥ 35 °C (23) | 31 % | 14 % | 58 % | 20 % | 7 % |
| Warm nights > 25 °C (23) | 40 % | 18 % | 56 % | 12 % | 10 % |
| Wet-bulb annual max (19) | 25 % | 27 % | 51 % | 27 % | 18 % |
| Outdoor WBGT ≥ 30 °C (18) | 4 % | 1 % | 17 % | 5 % | 1 % |
| 5-day max rainfall (24) | 61 % | 58 % | 66 % | 55 % | 44 % |
| Longest dry spell (24) | 5 % | 4 % | 13 % | 11 % | 1 % |
| Cold nights (23) | 8 % | 3 % | 19 % | 2 % | 4 % |

B looks steadier late in the century partly because models agree on "top band" once it
saturates. Rainfall bands are unreliable under any scale: a single colour for 5-day rainfall
hides that models disagree by two bands in most districts.

### 4.6 Does the grid tell places apart?

Hazards (of seven: days ≥ 35 °C, warm nights, wet-bulb, outdoor WBGT, 5-day rain, dry spell,
cold nights) in the top band per district:

| Scale and selection | Mean | Districts with none | Districts with ≥ 4 |
|---|---|---|---|
| A, any selection | 1.4 | 20-24 % | 5 % |
| B, 1990-2010 | 1.4 | 24 % | 5 % |
| B, SSP2-4.5 2040-2060 | 2.5 | 10 % | 28 % |
| B, SSP5-8.5 2060-2080 | 3.5 | 3 % | 62 % |

Correlation across districts at baseline (Spearman): warm nights-WBGT 0.89, warm nights-wet-bulb
0.88, wet-bulb-WBGT 0.80, days ≥ 35 °C-dry spell 0.81 (hot, dry interiors). Changes are less
correlated (0.6 at most), so heat columns repeat each other more for position than for change.

### 4.7 Example rows (district values; SSP2-4.5, 2040-2060; band 1990-2010 → future; "6" = beyond range)

| Place (site in it) | Days ≥ 35 °C | Warm nights | Wet-bulb max | 5-day rain | A bands | B bands |
|---|---|---|---|---|---|---|
| Ahmadabad (Sanand) | 150 → 177 | 117 → 160 | 27.6 → 29.1 °C | 153 → 173 mm | 5→5, 5→5, 4→4, 3→4 | 5→5, 5→5, 4→**6**, 3→4 |
| Krishnagiri (Hosur) | 49 → 74 | 7 → 29 | 24.0 → 25.2 °C | 125 → 141 mm | 2→2, 1→1, 1→1, 1→1 | 2→3, 1→2, 1→2, 1→2 |
| Tirupati (Sri City) | 124 → 155 | 132 → 178 | 27.0 → 28.1 °C | 150 → 155 mm | 5→5, 5→5, 3→3, 3→3 | 5→5, 5→5, 3→4, 3→4 |
| Nagpur | 111 → 126 | 70 → 115 | 26.1 → 27.6 °C | 160 → 172 mm | **5→4**, 3→3, 2→3, 4→4 | 5→5, 3→4, 2→4, 4→4 |
| Shimla | 0 → 0.3 | 0 → 0 | 18.9 → 20.4 °C | 136 → 150 mm | 1→1 for all heat | 1→1 for all heat |

For J2, both scales rank the three candidates the same way (Hosur lowest for heat), because all
three sit on one scale. Under A, Nagpur's days ≥ 35 °C **drop** a band while rising by 15 days.
Under B, Ahmedabad's top-band cells cannot show its further rise except through "beyond range".

## 5. Risks

| Risk | Evidence | Mitigation |
|---|---|---|
| **"High nationally" read as "dangerous"** (and "low" as "safe") | No reviewed absolute thresholds exist for the headline metrics; the lens bands are self-derived and sector-specific | Value with unit on every cell; band wording "more than in X of 5 districts in 1990-2010", never "high risk"; absolute markers only where reviewed |
| **Acclimatisation** | In 81 hill-state districts (HP, Uttarakhand, Ladakh, Sikkim, J&K, Arunachal), 73-91 % sit in the bottom band for the four heat counts under A in SSP2-4.5 2040-2060, while unusually hot days (TX90p, local frame) rise by about 22 points (+212 %) | Show "unusual for this place" metrics as change sentences, not on the position scale (they are ~10 % everywhere at baseline); state in the method note that position bands use absolute thresholds |
| **Hidden model uncertainty** | 5-day rainfall: models span ≥ 2 bands in 55-61 % of districts | An agreement mark per cell (e.g. hollow cell when under two thirds of models share the band); rainfall cells always carry it |
| **Implied combined ranking** | Counting top-band cells is a composite with equal weights; ≥ 4 red cells in 62 % of districts late century | No "overall" column; sort by one hazard only; no row order by colour count; Ask IRT never totals (ruling 2) |
| **Blank cells read as "no hazard"** | Outdoor WBGT blank for 31 districts (coastal, e.g. Chennai, Surat, Ernakulam); sea level blank inland; flood extent present-day only | Blank cells carry a reason, as `PROFILE_BLANK_NOTES` does for sea level; the WBGT blanks need their reason confirmed (not found in README during this analysis) |
| **Correlated columns overweight heat** | ρ 0.80-0.89 among three heat columns | One column per hazard family by default, others on demand |
| **Mean vs median** | The web tool defaults to the mean, Ask IRT to the median (ruling 10) | Breaks fixed per statistic, or one statistic for the fingerprint in both doors |

## 6. Recommendation

**Evidence-based conclusions**

- A recomputed percentile (A) fails the product's own check (same value, same colour) and hides
  change in 78-94 % of worsening districts. It should not be the colour scale. It remains a valid
  sentence ("12th of 314 blocks in Odisha") where a rank is the question (J4).
- A fixed 1990-2010 scale (B) keeps colours stable and shows change, but saturates: top band
  43-77 % for heat in the futures. The "beyond the 1990-2010 range" band absorbs some of it (2-16 %
  for heat counts, 31-61 % for wet-bulb).
- Reviewed absolute thresholds (C) do not exist for the headline metrics today; the self-derived
  lens bands crowd badly.
- Several headline metrics cannot be placed on a common position scale (TX90p-type, flood
  extent, sea level, WBGT blanks).

**Judgement**

1. **Build the fingerprint for J1 and J2 only, as a table, not a picture.** Cell text = value,
   unit and change; colour = scale B with a "beyond 1990-2010" band; a model agreement mark; one
   column per hazard family by default; sort by one column only; no totals.
2. **For one place, use sentences or a dumbbell list** in a fixed hazard order (the profile order),
   not "most changed first", unless a cross-hazard change rule is reviewed and ruled.
3. **J3, J4, J5:** no fingerprint in the answer. Offer an optional "other hazards here" strip on
   the profile and site card, labelled as context.
4. **Absolute thresholds as markers, not the scale**, once reviewed (e.g. heat-stress bands for
   outdoor work, which the briefings need anyway).
5. **Before building, settle the headline column per hazard family** for the fingerprint (the
   profile headline set has three correlated heat columns and two metrics with no future).

## 7. Rulings and reviews needed

| # | Question | Proposed |
|---|---|---|
| R-3a | Is the fingerprint built at all, and for which journeys? | Yes, for J1 and J2; strip only elsewhere |
| R-3b | Colour scale | B: fixed 1990-2010 district quintiles (blocks: block quintiles), futures placed on them, plus "beyond the 1990-2010 range"; replaces the current R-3 wording, which mixes A and B |
| R-3c | Metrics excluded from the colour scale | TX90p-type (local frame), flood extent (no future), sea level (no baseline; coastal only): values and sentences only |
| R-3d | Direction wording for falling hazards (cold, aridity, dry spell) | "Fewer/less than in 1990-2010", never "better" |
| R-3e | Model agreement mark rule | A cell is marked when under two thirds of models share the median's band (needs review) |
| R-3f | Statistic | One statistic for the fingerprint in both doors (median, as Ask IRT) or breaks per statistic |
| Review | Fingerprint column set per hazard family; reason for WBGT blanks in 31 districts; block-level crowding (not measured here) | Separate session or user |
| Review | Ordering rule for a single place, if wanted | Fixed order unless a reviewed rule exists (ruling 2) |
