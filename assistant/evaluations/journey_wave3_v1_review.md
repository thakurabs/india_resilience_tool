# Wave 3 journey set v1: label review

**Status:** label-reviewed by a separate session 2026-12-12; open questions for the user. Reviewed at
`add_flood_depth@798fc43` (working tree dirty with the parallel wave 3 build, untracked). The reviewer did not
write the set and does not build wave 3; the wave 3 build code (fingerprint, sites, `design_wave3.md`) was
not read. Set: [journey_wave3_v1.json](journey_wave3_v1.json) (33 items, CHG-1152); writer's notes:
[journey_wave3_v1_notes.md](journey_wave3_v1_notes.md). A sealed held-out companion (15 items) was reviewed
separately; its notes stay outside the repository and only counts appear here.

**Checked against:** `docs/product_direction.md` §3.2, §3.4, §3.5, §4.1, §4.3, §4.5, §7 (R-3 as decided
2026-12-10 with its follow-ups, R-6); `docs/fingerprint_analysis.md`; `docs/briefing_templates.md`;
`docs/ask_irt_capability_map.md` §3-§5; `assistant/ARCHITECTURE.md` Direction rulings 1-13;
`EVALUATION_PROTOCOL.md`; field definitions of `journey_district_v1.json` and `conversation_wave2_v1.json`
and their reviews; `catalogue.PROFILE_HEADLINES`, `PROFILE_BLANK_NOTES`, `label_concepts.json`.

## Verdict

The set follows R-3 closely: tables only for J2, sentences for one place, `{form: none}` for every J4 and J5
item; block values; six family columns that match `PROFILE_HEADLINES` with heat reduced to extreme-heat days
and hot nights / humid heat on request; flood extent and sea level off the scale; median; agreement mark;
no combined rank. Every condition in `expect_state_screen` is the user's own number. No label needs a value
IRT would invent (counts in notes are checks). Selections stay null unless the user stated them, and the
stated ones map correctly (SSP5-8.5 for "high emissions", "emissions keep climbing" and "stay high";
2040-2060 for "the 2040s" and "by 2050"; 2060-2080 with the latest-period note for "end of the century").
Concept-tagged items list exactly the concept's metrics (heavy_rain, drought, drought_months). The new fields
are scriptable as written, with the three clarifications below.

## Facts re-checked (independent scripts, deleted afterwards)

- **Point-in-polygon** on all 14 development coordinates (published block polygons, EPSG:4326): every placed
  site lands in the labelled block (Sanand ×3, Sriperumbudur, Satyavedu, Varadaiahpalem, Hosur, Khed in Pune,
  Chennai ×2, Kattankolathur). Colombo point: outside every block, nearest Mandapam (Ramanathapuram) 246 km.
  13.000, 80.700: at sea, nearest Chennai block 44 km. Swapped 79.946, 12.968: outside India. All as labelled.
- **Names:** two blocks named Khed (Pune, Ratnagiri); Sri City, Velachery, Tambaram not published; Odisha 314
  blocks in 30 districts; Kalahandi 13; Chennai district one block; Ahmadabad 10.
- **Blanks:** sea level (SSP2-4.5 2040-2060 median) is blank for Sanand, Viramgam, Hosur, Sriperumbudur,
  Satyavedu, Varadaiahpalem, both Khed blocks and Kattankolathur, published for Chennai block; heat, 5-day
  rain, dry spell and cold nights have all 14 selections and flood extent its snapshot for every labelled
  block. So every `blank_with_reason` entry is right and no other column cell must be blank.
- **Bands are computable:** block 1990-2010 median quintile breaks are distinct for all six banded metrics
  (cold nights: 14.5 % of blocks at zero, below the 20 % that would merge two breaks).
- **J4 counts:** 120 of 314 Odisha blocks above 2 drought months (SSP2-4.5 2040-2060 median); the tenth and
  eleventh values are equal at two decimals (2.20, four blocks), so W3-27's tie at the cut is real. Two-condition
  screen: 23 blocks (0 in Kalahandi) at SSP2-4.5, 41 (1 in Kalahandi) at SSP5-8.5. Drought months change little
  (median +0.1 months a year across Odisha blocks, range -0.22 to +0.43), so the W3-30 caveat is true.

## Edits made (clear label errors)

| Item / field | Change | Why |
|---|---|---|
| W3-15 | `settled` from ["hazard","place"] to ["hazard"] | The expected question (which place to swap out) has slot `place`, which `expect_options.slot_any_of` allows; with `place` settled the scripted settled-slot check would fail the very answer the label wants |
| fields.expect_briefing | defines `focus_any_of` (list) as an alternative to `focus` | W3-08 used an undefined key. Note for the scorer: `briefing_matches` reads only `focus`, so today W3-08's focus is not checked at all |
| fields.expect_level | a one-block district (Chennai) matches district and block answers alike | W3-10 labels `block: "Chennai"`, W3-18..20 and W3-25 label `block: null`, and all accept both levels; `place_matches` compares the block literally, so one of the two accepted levels always failed the place check |
| status, rules | status set; a rule line records the review | |

## Flags (judgement calls, not edited)

1. **`c13_mode: partly_clear` on place and site resolution turns** (W3-01, W3-11, W3-12, W3-15). These
   expect a guided question (or decline), while wave 2 defines partly clear as "answer the most likely reading
   plus alternatives, no question first". The field is descriptive, but these turns will drag the partly-clear
   group's numbers and mix C-02/C-07 ambiguity with C-13. Recommend `null` (not need-finding) for all four.
2. **W3-16 contradicts itself** (tied to open question 6): the notes say a nine-row profile answer also passes,
   but fingerprint check (1) requires the six family columns exactly, so it would fail the script. Choose one
   and make the label say it (recommendation below).
3. **W3-15 must_not** "show six rows without saying the comparison is for up to five" implies a six-row answer
   with a note passes, but `expect_mode` excludes `answer` (tied to question 4).
4. **Citizen cards (W3-19, W3-24)** require neither the shared cover / method-and-caveats / data appendix
   (`briefing_templates.md` §1.3: "sections shared by all templates") nor `not_yet_included`, yet list
   `gaps_labelled: ["guidance"]`. A labelled gap needs somewhere to sit. See question 7.
5. **W3-07** requires `local_drainage` besides `within_block_variation` in `cannot_tell`. Defensible (heavy rain
   at a plot), but the honest limit the item tests is within-block; consider making local drainage optional.
6. **W3-30** must_not requires the "yearly drought measures change little" caveat for drought months. True in
   the data (above), but the only approved wording (`PROFILE_ROW_NOTES`) is for the dry-spell measure. Keep it
   graded by judgement, and note that the wording for drought months is not yet approved.
7. **Band edges:** `expect_fingerprint` check (4) does not say whether a value equal to a break goes up or down.
   Fix one rule in the scorer (for example right-closed bins) and state it in the score record.
8. **Capability map vs R-3:** the map's counting note marks J5 as needing C-08; R-3 (later, decided) gives J5
   no grid. The labels correctly follow R-3; the map note could be updated.

## Recommendations on the writer's 10 open questions

1. **Unpublished names (Sri City, Velachery, Tambaram).** Keep the labels: ask for a location, or answer for
   the containing published place only when that is unambiguous (Chennai's one block), with the resolution
   stated; never a guessed block. A gazetteer of industrial areas and neighbourhoods would be a new data
   source needing review (ruling 6); not wave 3. A backlog entry if the user wants it.
2. **Points just offshore.** Keep "no snapping" for wave 3. A "nearest coastal block within N km, said so" rule
   is a method choice that needs a user-set N (ruling 2), best decided with the curated seaports set. W3-09
   stays valid either way: its jetty point is 44 km offshore.
3. **Curated sets.** User question: where the authoritative lists live. Recommend wave 4 alongside the J1
   portfolio screen, once a reviewed copy is in the bundle or repository, so labels can be checked.
4. **More than five places.** Keep 2-5 for wave 3 (C-09 is defined for two to five; many sites is the wave 4
   portfolio screen). Then change W3-15's must_not to "show six rows" so it agrees with `expect_mode`.
5. **Memo focus after a one-hazard follow-up (W3-08).** Recommend all hazards: the memo's sections ("what
   differs, by how much, how sure") describe the candidates, and the heavy-rain turn was a sub-question.
   Tighten `focus_any_of` to `all_hazards` once ruled.
6. **One place "all hazards" (W3-16).** Recommend the six R-3 families: R-3 point 6 says one column per hazard
   family, and the nine-row profile repeats heat three ways (fingerprint_analysis finding 5). Remove "a profile
   answer over the headline set also passes" from the notes, or, if nine is preferred, list that column set as
   an accepted alternative so check (1) can pass it.
7. **Citizen card.** HTML is enough for wave 3; CSV and the data appendix optional (the numbers still trace to
   computed results). Recommend the card keep the "not official" cover line, a one-line method note and a
   `not_yet_included` line for guidance. Naming the body to consult (for example the state disaster management
   authority) is a pointer, not a summary, so it fits ruling 7 as written; the user should confirm while R-2 is
   open.
8. **Shortlist size under a broad condition (120 of 314).** The note must carry all blocks that meet the user's
   condition (in the shortlist table or the appendix and CSV) with the count; showing only a top N the user did
   not ask for would be a cutoff IRT chose (ruling 2). The text may lead with the count and the highest values.
9. **Sea level at block level.** "Not coastal" is right, but the approved full text in `PROFILE_BLANK_NOTES`
   ("sea level is published for coastal districts only") is wrong at block level, where the district has a
   value. Recommend a block wording such as "not on the coast: sea level is published for coastal blocks only",
   approved by the user. Labels keep the reason id `not_coastal`, so they need no change.
10. **Cold direction words.** Recommend ruling R-3d as proposed: "fewer cold nights than in 1990-2010", never
    "better" or "an improvement". The labels already say this.

## Questions for the user

- Questions 1-10 above (the writer's), with the recommendations given.
- c13_mode for place and site resolution turns: `null` (recommended) or keep `partly_clear`?
- W3-16: six family sentences only, or also the nine-row profile?
- Held-out: two items overlap this set's places at district level, and one item's acceptable modes differ
  from its development twin. Details (ids only outside the sealed folder) are in the sealed review.

## Counts

**Development set:** 33 items (J2 17, J4 8, J5 8; 5 wave2_regression). Revised: W3-15 (plus two field
clarifications that affect W3-08, W3-10, W3-18, W3-19, W3-20, W3-25). Flagged: W3-01, W3-07, W3-11, W3-12,
W3-15, W3-16, W3-19, W3-24, W3-30.

**Held-out set:** 15 items. Revised 1; flagged 5; place overlap with this set at district level in 2 items;
no wording overlap found. Details are in the sealed review beside the held-out file.
