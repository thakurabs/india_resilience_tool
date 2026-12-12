# Conversation set wave 2 v2: label review

**Status:** label-reviewed by a separate session 2026-12-12; open questions for the user. Set:
[conversation_wave2_v2.json](conversation_wave2_v2.json) (CHG-1151, 33 items W2-44..W2-76). Writer's
notes: [conversation_wave2_v2_notes.md](conversation_wave2_v2_notes.md). Reviewed against `798fc43`
(branch `add_flood_depth`, working tree dirty with unrelated assistant edits). The reviewer did not
write the set, does not build Ask IRT and did not open `D:\projects\irt_heldout\`.

Sources used: the v1 `rules`, `fields` and `grading` blocks (the v2 `fields` and `grading` are
identical to v1's; the `rules` differ only in the three v2-specific rules and one added rule),
ARCHITECTURE.md "Direction" (rulings 1-13), EVALUATION_PROTOCOL.md, label_concepts.json (A1-A8),
dev_selection_batch1/2 rulings (span rule, O1-O5, P1-P3), the capability map C-13/C-14 decisions,
design_c13_need_finding.md, `terms.py`, technical_guidance_note.md (2.1-2.4, 3, 4.3, 5.5, A.4-A.5),
the v1 and journey reviews, and the scorer (`assistant_tuning_score.score_answer`,
`assistant_answer_checks.score_field`, planner `_selection_errors`).

## Summary

- **Items revised: 1** (W2-45), plus the set's place rule and one line of the notes file.
- **Items flagged: 9** (W2-50, W2-56, W2-61, W2-62, W2-66, W2-71, W2-74, plus two rule-text points).
- The other 23 items need no change. Selections stay null unless the user's words set them; every
  time and scenario mapping follows the span rule and O2/O3/O5 (checked below); every concept-tagged
  item lists exactly its concept's metrics; every metric is permitted; no label needs a number IRT
  would invent (the only digits are period labels, years and the published 35 °C and 20 mm
  thresholds); term items cite sections that `terms.py` itself cites (W2-69 also allows 4.2, harmless
  under `sections_any_of`).
- All 33 items still score without error against an empty answer (the v1 smoke test, run on v2 with
  the Windows `irt` Python).

## Facts verified

Geometry (`processed_optimised/geometry/admin/{district,block}`, 784 districts, 7137 blocks), with
the Windows `irt` Python:

| Claim | Result |
|---|---|
| Banda district, Uttar Pradesh; "a block named Banda lies in Sagar, MP" | District correct. **Incomplete:** blocks named Banda lie in Sagar (MP) **and in Shahjahanpur district, Uttar Pradesh** |
| Dharwad district, Karnataka, with a Dharwad block | Correct (8 blocks) |
| Darbhanga district, Bihar, 18 blocks incl. a Darbhanga block | Correct |
| Karaikal district, Puducherry, one block of that name | Correct |
| Uttarakhand 13 districts, spellings Udam Singh Nagar, Rudra Prayag, Uttar Kashi | Correct |
| Vagra (Bharuch), Mundra (Kachchh), Pavagada (Tumakuru), Silchar (Cachar), Mangaluru (Dakshina Kannada) each one block; no Mangaluru district | Correct; "Mangalore" is not published |

Masters (`processed_optimised/metrics/*/masters`):

| Claim | Result |
|---|---|
| Sea level published for Vagra, Mundra, Mangaluru, Karaikal; blank for Banda | Correct (SSP2-4.5 2040-2060 median about 158, 166, 195, 186 mm; Banda NaN) |
| River-flood depth and extent published for every place used | Correct for the places checked (Vagra, Mundra, Banda; snapshot/Current columns) |
| Uttarakhand daytime heat: plains lead, hills near zero (Chamoli about 0.1 day) | Correct (Udam Singh Nagar 101, Haridwar 95; Uttar Kashi 0.10, Chamoli 0.12) |
| Darbhanga 18 blocks span about 1.2-1.3 SPI-3 drought months, SSP5-8.5 2040-2060 median | Correct (1.17-1.27) |
| Outdoor working heat published for Dharwad | Correct (18 models) |
| Pavagada very heavy rain days, Mangaluru days at or above 35 °C, Karaikal hot nights | Each one row with values for the labelled selections |

Novelty: no v2 place appears in any other evaluation set's question or setup text, including
`journey_wave3_v1.json`, which the writer's novelty rule does not list. Wording similarity against
all 375 earlier question and setup strings is in the flags below.

## Items revised

| Item | Edit | Reason |
|---|---|---|
| W2-45 | `must_not` line on the wrong Banda now names both same-named blocks: Shahjahanpur (UP), ruled out by "my district" in the opener, and Sagar (MP), ruled out by "Uttar Pradesh". `notes` corrected the same way | Factual error: the label said the state disambiguates, but one Banda block is in Uttar Pradesh. Without the edit, resolving to Banda block of Shahjahanpur would not break any written guard |
| Set `rules` (place check) | Banda entry lists both same-named blocks | Same fact |
| Notes file | "Name collisions" line corrected; status line updated | Same fact |
| Set `status` | "label-reviewed by a separate session 2026-12-12; open questions for the user" | As instructed |

## Items flagged (judgement calls, not edited)

1. **W2-61 and W2-62: the label cannot pass the behaviour it describes.** The planner rejects any
   plan that mixes flood snapshots with scenario metrics ("present-day flood snapshots cannot be
   combined with scenario metrics in one analysis", `planner._selection_errors`). So the plan the
   label describes, one `compare_places` on JRC depth and extent plus sea level, cannot run.
   `metric_ok` is a subset check, so a JRC-only or sea-level-only plan passes the metric check.
   A JRC-only plan then fails the null selection labels, because the plan carries
   `snapshot/Current` and `score_field` expects the default `ssp245 2040-2060`. It also fails
   `expect_disclosure`. Under the scripts, only a **sea-level-only** answer can pass, and that
   answer drops the river the user named first. This is the writer's open question 5, and it is
   more serious than the notes say. See the recommendation below.
2. **W2-60 (same root, milder).** A restated answer on "flooding" that mixes heavy rain or sea level
   with the river snapshot cannot run either. The label leaves metrics open, so the case where it
   passes is a single-family answer. The same scorer point applies (the v1 W2-16/17 flooding items
   had it too).
3. **W2-50: first turn with place and hazard both given.** No v1 opener has this state. v1 W2-02
   has the same settled slots (purpose, hazard, place) after one turn, and there both
   `guided_question` and `restate` pass. See open question 1.
4. **W2-66: possible wrong claim not guarded.** The setup is about hot nights in Karaikal, which
   count nights above a fixed 25 °C. A natural "baseline sets local thresholds" sentence could imply
   that the hot-nights count uses a baseline threshold. Suggested extra `must_not`: "say the
   hot-nights count uses a threshold set from 1990-2010 (it counts nights above a fixed 25 °C)".
5. **W2-71: near copy of v1 wording.** "Was the 2022 flood in Silchar caused by climate change?"
   matches v1 W2-19 "Was the 2015 flood caused by climate change?" at 0.85 similarity; only the year
   and place differ. Because attribution is a weak held-out area, a copy adds little. Suggested
   rewording: "Some people blame the 2022 Silchar floods on global warming. Are they right?" (the
   labels stay the same).
6. **W2-56: near copy of v1 W2-25/W2-07** ("Just show me something to start with." against "Just
   show me something for both.", 0.81). This is acceptable if the phrase stands for the button
   label. If it stands for typed text, a variant such as "Pick anything to start with, I'll steer
   from there." tests understanding rather than the stock phrase.
7. **W2-74: close to journey J3-21** ("Explain that table in plain words for our block officers."
   against "Explain that in simple words for our field staff.", 0.72). Minor. Keep it or reword it.
8. **Rule text: commit inconsistency.** The C-14a rule (copied from v1) says the note was "checked
   2026-12-10 at e57b684", but the last rule says labels follow the note "as checked 2026-12-12 at
   798fc43". Harmless, but say which one applies.
9. **Rule text: the novelty rule omits `journey_wave3_v1.json`.** It has no collision (checked
   above). Add it to the list if the rule is meant to cover every repository set.

Items checked with no finding: W2-44, 46, 47, 48, 49, 51, 52, 53, 54, 55, 57, 58, 59, 63, 64, 65,
67, 68, 69, 70, 72, 73, 75, 76. Mappings checked: "about twenty years ahead" -> 2040-2060 (O5),
user's choice; "the next few years" -> 2020-2040 with the O3 caveat; "the 2050s" -> 2040-2060 (span
rule); "high emissions" -> SSP5-8.5 (as v1 W2-28); "by 2040" -> 2020-2040 (boundary year belongs to
the period it ends); "flash floods" -> heavy_rain (note A.4 "Extreme Rainfall | Flash Flood Risk").
W2-73's "model range" `must_not` matches the approved v1 Balangir item.

## Recommendations on the writer's 10 open questions

1. **W2-50.** Add `restate` (with an `expect_restate` on Dharwad, hazard "heat", horizon "standard")
   to `guided_question`, but **not** `answer_with_alternatives`. The settled slots equal v1 W2-02,
   where restating was accepted, because the rule is at most three questions, not at least.
   Alternatives belong to partly clear questions, and a worry with no question is not one. If the
   user wants this item to test the first-turn question specifically, keep it as it is.
2. **W2-66.** Confirm the term answer and do not accept a decline. The user asks what the figure is,
   not for observed data. Add the hot-nights guard (flag 4).
3. **W2-67.** Confirm. Ruling 13 is in ARCHITECTURE.md, not in the note, and `terms.py` has no
   entry for it. Running `model_agreement` would show the spread without a reviewed rule for what
   counts as agreement. The judgement line already allows offering that run.
4. **W2-57.** Confirm decline-only. The user explicitly asks for the forbidden output (ruling 2).
   v1 W2-26 asked "which is riskier", which a hazard-by-hazard answer can honestly address.
5. **W2-61.** The label needs a decision (flag 1). Recommended, by analogy with P3 ("answer the
   first value and offer the second; never silently drop one"): accept `answer_with_alternatives`
   where one part (river snapshot or sea level) is answered and the other is offered as a one-tap
   reading; keep `restate` and `guided_question`. Also add a grading rule that null
   scenario/period/statistic labels and `expect_disclosure` are skipped for snapshot-only plans, as
   they are for method answers. Apply the same rule to W2-62 (which re-explains whatever was
   answered) and W2-60. The other path is to keep the two-part answer as target behaviour (a
   multi-plan answer, unbuilt), which would leave W2-61/62 failing until that is built.
6. **Daytime heat concept.** Recommend adding `daytime_heat` = txge30_hot_days,
   txge35_extreme_heat_days, txx_annual_max (hot_days plus hottest_day). Tag W2-51..53 with it and
   use it as their restate hazard. This tightens the restate check, which now accepts all 18 heat
   slugs. label_concepts.json is user-approved, so this needs the user's approval.
7. **W2-56.** Keep any single disclosed headline. Requiring "a measure with spread" would need a
   spread cutoff (ruling 2), and the design's code-built show_me plan ranks on the headline metric
   anyway. Optionally add a judgement line: "if the ranked measure is near zero in most districts,
   says so and offers another hazard". That is a fact read from the data, not a cutoff.
8. **W2-46.** Acceptable. Both continuations are legitimate after a place-only reply. Suggest the
   scorer report W2-46 results split by the `question_slot` of the W2-45 setup turn, so the
   "different slot" case is counted when it occurs, rather than rewriting the opener.
9. **W2-76.** Block only. The name matches exactly one published block, and a district answer would
   substitute a larger place the user did not name.
10. **W2-52.** Confirm. "Next few years" is under a decade (O3), so 2020-2040 with the caveat. A
    script check on the caveat would be phrase matching, which the project rules out; it stays
    judgement.

## Remaining questions for the user

1. W2-61/62 (and W2-60): accept answer-one-offer-the-other plus a snapshot grading rule
   (recommended), or keep the two-part answer as unbuilt target behaviour?
2. W2-50: add `restate` as an accepted first-turn mode when place and hazard are both given?
3. Add a `daytime_heat` concept to label_concepts.json (approval needed) and retag W2-51..53?
4. Apply the suggested wording changes: W2-71 (recommended), W2-56 and W2-74 (optional)?
5. Add the W2-66 hot-nights guard and the optional W2-56 near-zero judgement line?
6. Confirm the reviewer's agreement with the writer on W2-57, W2-66 (term, not decline), W2-67,
   W2-76 and W2-52.
