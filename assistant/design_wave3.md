# Wave 3 design: places, sites and several hazards (draft, 2026-12-12)

Status: design for the build (CHG-1153). Closes journeys J2 (site comparison), J4 (state drought
pilot shortlist) and J5 (citizen flood question) per [docs/ask_irt_capability_map.md](../docs/ask_irt_capability_map.md)
§4. Follows ruling R-3 as decided 2026-12-10 ([docs/product_direction.md](../docs/product_direction.md) §7),
the briefing family (§4.3) and site input (§4.5). Principle as everywhere in Ask IRT: the model reads
meaning; code checks facts and structure and computes every number.

Acceptance: the wave 3 development set `assistant/evaluations/journey_wave3_v1.json` and its sealed
held-out companion, written and label-reviewed by separate sessions before the build (CHG-1152).

## 1. Components and where they live

| Component | What Ask IRT does | Module |
|---|---|---|
| C-08 fingerprint | One row per place, one column per hazard family; each cell holds the real value with its unit and the place's band on a fixed 1990-2010 national scale (quintiles 1-5, plus "beyond the 1990-2010 range" above the top 1 % of 1990-2010 places); a cell is marked when fewer than two thirds of models fall in the median's band. Percentage indices, flood extent and sea level are shown as values only, never banded. A single place gets fixed-order sentences per hazard, not a grid. | `fingerprint.py` (new) |
| C-09 all-hazard comparison | Two to five places on the fingerprint: per hazard, which place is higher, by how much, and whether the models agree on that order (share of models with the same sign of the paired difference); never a combined rank. Closes with what IRT cannot tell (local drainage, ground conditions, exact site). | `fingerprint.py`, `loop.py` |
| C-07 site input | A site given as a name with latitude and longitude is placed in its published block (point in polygon on the block geometry); a point outside every block is refused honestly; sites in one block share values and the answer says so. | `sites.py` (new) |
| C-06 across a state | Block rankings over a whole state already run (gap fix 2); wave 3 adds the stability across models a shortlist needs: how often each listed block stays in the top N when the ranking is repeated model by model. | `operations.py` |
| C-05 templates | Site comparison memo (2-5 sites: what differs, by how much, how sure, what IRT cannot tell), shortlist note (criteria, shortlist, stability, justification, what IRT cannot judge), citizen card (three plain sentences, one chart, where to find official guidance). Same engine as the district briefing: HTML with SVG, CSV of every value. | `briefing.py` |

## 2. Fingerprint (C-08), as R-3 decided

- **Columns** (one per hazard family, block values for block rows): heat = days at or above 35 °C
  (`txge35_extreme_heat_days`); heavy rain = wettest five days (`pr_max_5day_precip`); drought =
  longest dry spell (`pr_consecutive_dry_days_lt1mm`); cold = cold nights (`tnle10_cold_nights`);
  river flooding = share of area flooded in a 1-in-100-year flood (`jrc_flood_extent_rp100`, value
  only); sea level (`relative_sea_level_change_mm`, value only, coastal places). Humid heat and hot
  nights are added on request (the user names them).
- **Bands**: for each banded metric and level, the 1990-2010 median values of all published places
  (all districts, or all blocks) give the quintile edges (20/40/60/80th percentiles) and the
  beyond-range edge (99th percentile). A place's value for the chosen scenario and period is placed
  on these fixed edges: band 1-5, or 6 = beyond the 1990-2010 range. Edges are computed once per
  metric and level from the published masters and cached. Higher is worse for every banded column.
- **Agreement mark**: per place and banded metric, each model's period value is placed on the same
  edges; when fewer than two thirds of models fall in the median's band, the cell is marked
  ("models disagree on the band").
- **Words**: position is relative ("among the higher fifth of Indian blocks in 1990-2010"), never
  "dangerous"; no column is added to another; blanks keep their published reason (WBGT, sea level
  inland).

## 3. How questions reach the new parts

No new task is added to `TASK_SCHEMA` (wave 2 lesson: schema wording moves the model). Routing is
structural, on the plan's own fields:

- `compare_places` with no single hazard named (no family, or families of three or more hazard
  groups) runs the all-hazard comparison instead of the metric step.
- `profile` keeps the headline profile; for a block or site it adds the fingerprint sentences.
- Sites: the clarity reading (the separate call, CHG-1145) gains a `sites` field (name, latitude,
  longitude) read by the model; code checks each number appears in the user's words, places each
  site in its block and puts the block places into the plan (as named blocks are today).
- A ranking of blocks across a state on one measure adds the stability column; a request for a
  shortlist note or a site memo is a briefing task with the template chosen from the plan (one
  place: district briefing; two to five places: site memo; a ranking or screen: shortlist note).
  A citizen card is the briefing of one place when the clarity reading's purpose is personal
  (the model's reading), else the district briefing.

## 4. Order of the build (each one commit, measured on the journey and wave 3 sets twice, dev and probe once)

1. Fingerprint core: band edges, banding, agreement marks, single-place sentences (unit tests on
   synthetic masters).
2. All-hazard comparison of two to five places (C-09) and its routing.
3. Site input (C-07): `sites` in the clarity reading, block placement, same-block note, refusals.
4. Stability across models for state-wide block rankings (C-06).
5. Templates: site memo, shortlist note, citizen card (C-05).
6. Scorer support for the new wave 3 labels lands before step 1 is measured.

## 5. Risks

- Band edges from block values depend on block crowding (`docs/diagnostics/fingerprint_followups_20261210.md`):
  the beyond-range edge uses the 99th percentile, as decided, so a single island block does not
  empty it.
- Model-by-model banding needs per-model period values for every compared place: read with
  `model_windows` for the places' states only.
- Site placement uses the published block geometry; a coordinate on a boundary goes to the first
  containing block, and the answer names the block.
