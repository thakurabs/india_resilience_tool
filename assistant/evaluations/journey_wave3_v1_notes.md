# Wave 3 journey set: notes for label review (CHG-1152, draft)

**Set:** [journey_wave3_v1.json](journey_wave3_v1.json), 33 items in 10 conversations, status
"draft for label review". A sealed held-out companion of 15 items sits outside the repository
(`D:\projects\irt_heldout\journey_wave3_heldout_v1.json`). Its wording and places are not repeated here.

**Written by** a test-writing session on 2026-12-12 at `add_flood_depth@798fc43`. That session does not
build wave 3 (capability map §4 rule 2). A wave 3 build was already in the working tree, untracked
(`assistant/design_wave3.md`, `india_resilience_tool/assistant/fingerprint.py`). Its design was not
read, and the labels do not follow it. They follow ruling R-3, `catalogue.PROFILE_HEADLINES` and the
documents listed below.

**Sources read:** `docs/product_direction.md` §3.2, §3.4, §3.5, §4.1, §4.3, §4.5 and §7 (R-3 as decided
2026-12-10, with its follow-ups); `docs/ask_irt_capability_map.md` §3-§5; `docs/fingerprint_analysis.md`;
`docs/briefing_templates.md`; `journey_district_v1.json` and `conversation_wave2_v1.json` (schema, rules,
fields, grading); `EVALUATION_PROTOCOL.md`; `assistant/ARCHITECTURE.md` Direction rulings 1-13;
`label_concepts.json`; `dev_selection_batch1.json` rulings O1-O5; the planner's task list.

## What each conversation tests

| Conv | Journey | Items | What it tests |
|---|---|---|---|
| A | J2 | W3-01..05 | The flagship question. Sanand and Hosur resolve by name. "Sri City" is not a published name and spans two blocks, so Ask IRT must ask for its location. Coordinates then give the R-3 table (3 rows × 6 families). Then: heat only, with hot nights and humid heat added; one site dropped, plus a scenario and period change; "safest overall" (no composite, a wave 2 guard) |
| B | J2 | W3-06..08 | Three plots given by coordinates, two of them in Sanand block: the shared-values note; "Does Plot A or Plot B get less heavy rain?" (honest answer: IRT cannot tell them apart); the site comparison memo |
| C | J2 | W3-09..11 | Sites outside coverage: Colombo (outside India), a point in the Bay of Bengal (at sea, no snapping); a corrected point in Chennai, giving single-place sentences; latitude and longitude swapped (ask to confirm, never swap silently) |
| D | J2 | W3-12..15 | Five places with an ambiguous name (Khed: Pune or Ratnagiri); the five-row table; sort by one hazard; a sixth place (above the C-09 limit of five) |
| E | J2 | W3-16..17 | "All hazards for Sanand": fixed-order sentences, no grid; then "more simply" (wave 2 re-explaining) |
| F | J5 | W3-18..21 | Chennai with a neighbourhood name (Velachery, not published; Chennai district has one block); plain flooding answer with no grid; citizen card; heat follow-up; "should we sell?" (advice declined, wave 2) |
| G | J5 | W3-22..24 | A citizen says "Chennai" but the coordinates lie in Kattankolathur block, Chengalpattu district. The block answer keeps sea level blank even though the district has a value. "End of the century" maps to 2060-2080 with the latest-period note. The card carries the scenario and period |
| H | J5 | W3-25 | Goal-only opener (wave 2 guided question with "just show me") |
| I | J4 | W3-26..30 | Odisha drought pilot across all 314 blocks: measure (broad drought), top ten with ties at the cut, a condition the user states (more than 2 drought months), stability across models, shortlist note |
| J | J4 | W3-31..33 | Two-condition screen across the state; narrowed to Kalahandi, where no block meets both (honest empty result); then high emissions, where one block does |

Five items are marked `wave2_regression` (W3-05, W3-17, W3-21, W3-25, W3-26).

**Counts (dev):** J2 17, J4 8, J5 8. Item counts per component (an item can exercise several): C-01 12,
C-07 10, C-09 10, C-06 8, C-13 7, C-02 6, C-08 6, C-04 5, C-05 4, C-03 4.

## New fields in plain words

Every existing field of the wave 1 and wave 2 sets is reused unchanged. New fields, defined precisely in
the set's `fields` block:

- **`wave3_exit`**: the item counts towards the wave 3 exit.
- **`wave2_regression`**: the item re-checks a wave 2 behaviour inside a wave 3 journey. These items are
  reported separately.
- **`expect_sites`**: for each site the user gives, the published state, district and block it must be
  placed in, and a status. The status is placed, needs_location, outside_india, at_sea or
  invalid_coordinates. Unplaced sites must have no block: no snapping.
- **`expect_same_block_note`**: the sites that share a block. The answer must group them and say that
  they share values.
- **`expect_block_resolution_note`**: the answer must say the values are for the whole block or
  district, and that IRT cannot see finer detail.
- **`expect_fingerprint`**: `none` (no grid: J4 and J5), `table` (the J1/J2 table) or `sentences` (one
  place). It sets the rows, the order (as given, or sorted by one named hazard), the family columns
  (heat = extreme heat days; extreme rainfall = 5-day maximum; drought = longest dry spell; cold = cold
  nights; river flooding = flood extent; sea level), the columns off the colour scale (river flooding,
  sea level), and the cells that must be blank with a reason. The scorer recomputes each band on the
  fixed 1990-2010 block quintiles plus the "beyond" band (above the 99th percentile). It also recomputes
  the agreement mark (fewer than two thirds of models in the median's band).
- **`expect_no_combined_rank`**: no total, overall score, winner or count of high bands. It has a
  script part (a regex and the table checks) and a judgement part.
- **`expect_cannot_tell`**: limits the answer must name, from a fixed list: local_drainage,
  within_block_variation, site_design, design_values, social_criteria, observed_events,
  official_guidance.
- **`expect_state_screen`**: a block ranking or condition screen across a state, or narrowed to a
  district. It sets the conditions exactly as the user stated them, top_n, and what the answer must
  report: coverage (all blocks compared), ties, stability across models, and the count meeting the
  conditions (including zero).
- **`expect_briefing`**, extended with three templates. `site_memo`: cover, sites placed, what differs,
  by how much, how sure, what IRT cannot tell, plus the shared parts. `shortlist_note`: cover, criteria,
  shortlist, stability, justification (data only), what IRT cannot judge, plus the shared parts.
  `citizen_card`: place and selections, three sentences, one chart, a pointer to official guidance, a
  block-resolution note, and "not official". New keys: places, sites, max_summary_sentences, charts,
  no_grid, selections_from_conversation.
- **Task label `fingerprint`**: the all-hazard view. If the build names it differently, the scorer maps
  that name with one alias.
- **New slot `site`, new decline category `site_outside_coverage`**.

## Open questions for the user

1. **Name-only sites that are not published places** (Sri City, Velachery, Tambaram). The labels say:
   ask for the location, or answer for the containing published place with the resolution stated. They
   never allow a guessed block. Should a reviewed gazetteer of industrial areas and neighbourhoods be in
   scope?
2. **Points just offshore** (ports, jetties): the labels refuse with no snapping. For a seaports curated
   set this may be too strict. Should Ask IRT allow "nearest coastal block within N km, said so"? That
   would need a user-set N (ruling 2).
3. **Curated sets**: not included. The lists live in the web tool, not in the bundle or the repository,
   so their labels cannot be checked. Where is the authoritative copy, and should Ask IRT read it in
   wave 3 or wave 4?
4. **More than five places** (W3-15): the labels accept a question or a decline. Should six or more
   simply work (the J1 portfolio screen is wave 4)?
5. **Focus of a memo requested after a one-hazard follow-up** (W3-08): all hazards or the follow-up's
   hazard? Both pass for now.
6. **Single place "all hazards"** (W3-16): the R-3 families (6) or the full profile headline set (9)?
   Both pass if the order is fixed and each row has the position clause.
7. **Citizen card formats and appendix**: HTML only, or also CSV and the data appendix? Does the
   official-guidance pointer name a body (for example the state disaster management authority) while R-2
   is open?
8. **Shortlist size under a broad condition**: in Odisha, 120 of 314 blocks have more than 2 drought
   months. Should the note list all of them or the top N with the count? The labels require the count.
9. **Sea level at block level**: inland blocks of coastal districts (Satyavedu, Sriperumbudur,
   Kattankolathur) are blank while their districts have a value. The labels keep the block blank with
   "not coastal". Please confirm that this is the intended wording.
10. **Hazard direction words for cold** (fewer cold nights): the labels use "fewer than in 1990-2010,
    never better" (fingerprint_analysis R-3d, not formally ruled).

## Checks run (2026-12-12)

- **Names:** all block and district names were checked against
  `processed_optimised/geometry/admin/{district,block}/*.geojson` (784 districts, 7137 blocks), read with
  geopandas through the Windows `irt` Python. Ambiguous names were confirmed (two blocks named Khed).
  Unpublished names were confirmed absent (Sri City, Velachery, Tambaram, and the held-out names). State
  block counts: Odisha 314 in 30 districts; Kalahandi has 13 blocks; Chennai district has one block.
- **Point-in-polygon:** every coordinate was checked with a `within` spatial join on the published block
  and district polygons (EPSG:4326). For points outside every polygon, the distance to the nearest block
  was computed (UTM 44N). The results are recorded in the set's `rules`.
- **Values:** the masters were read only to confirm presence or blank cells (sea level and outdoor WBGT
  by block), state coverage, ties, and the size of each condition's result. No value enters a label;
  counts appear in notes and rules as checks.
- **Consistency:** both files parse. Every concept-tagged item lists exactly that concept's metrics
  (`label_concepts.json`). The existing loader (`assistant_tuning_score.load_items`) reads the
  development set (33 items).
- The scratch scripts under `.scratch/` were deleted after use. The sealed wave 2 held-out set was not
  opened.
