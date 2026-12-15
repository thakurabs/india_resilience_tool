# Conversation set wave 2 v2: notes for label review

**Status:** label-reviewed by a separate session 2026-12-12 (see
[conversation_wave2_v2_review.md](conversation_wave2_v2_review.md)); open questions for the user (CHG-1151), written 2026-12-12 against `798fc43` (branch
`add_flood_depth`) by a session that does not build Ask IRT. Set:
[conversation_wave2_v2.json](conversation_wave2_v2.json). The `fields` and `grading` blocks are
copied unchanged from [conversation_wave2_v1.json](conversation_wave2_v1.json). Its `rules` are
copied too, except the three rules that are specific to v1: places checked, published facts used and
the held-out statement. Those three are rewritten for v2, and one rule is added (ids, the commit the
note was checked at, which terms are covered).

## Why this set exists

At the wave 2 close (2026-12-12, `assistant/evaluations/scores/wave2_close_20261212.md`) the
held-out set showed that clear and partly clear need-finding transferred (5/5). Goal-only
conversations scored 2/7, and the items outside need-finding (terms, declines, re-explaining)
scored 2/6, mostly on the mode and kind checks. The protocol says weak areas lead to new
development questions in the same areas. This set provides them, with new places and new wording.
The sealed held-out files were not opened.

## What it covers

33 items in 9 conversations. Ids continue from v1 (W2-44..W2-76). Conversation ids continue from v1
too (M..U).

| Area | Items | Ids |
|---|---|---|
| Goal-only openers and guided follow-ups | 12 | W2-44..47 (M), 50..52 (N), 55..56 (O), 59..61 (P) |
| IRT terms, covered | 6 | periods W2-58, scenarios W2-65, baseline W2-66, downscaling W2-69, a measure's definition W2-70, combining models W2-75 |
| IRT terms, not covered | 2 | sea-level method W2-63, how model agreement is decided W2-67 |
| Declines | 6 | observed weather W2-49, advice W2-54, combined risk score W2-57, general science W2-64, attribution W2-71, policy W2-72 |
| Re-explaining | 4 | W2-48, 53, 62, 74 |
| Clear guards (answer at once) | 3 | W2-68, 73, 76 |

By `c13_mode`: goal_only 12, clear 3, null 18. No partly-clear items, because that mode
transferred. By journey: J1 6, J2 3, J3 6, J4 7, J5 11. Accepted modes (`expect_mode`, which can
list several per item): answer 16, guided question 9, restate 8, decline 8.

## What each conversation tests

- **M (J3): goal only, no place, no hazard.** The opener ("just been posted ... get up to speed")
  gives no place and no hazard, so the first question must ask for the district. In W2-46 the reply
  answers the horizon whatever slot was asked. The test is that Ask IRT keeps the horizon and does
  not ask it again, and still asks for or settles the hazard. W2-47 restates and answers on heavy
  rain ("flash floods" falls under extreme rainfall, technical note A.4). W2-48 re-explains for
  tehsildars. W2-49 declines observed monsoon rain in the middle of the conversation.
- **N (J5): a worry with a place and a hazard family ("summers are getting harder").** The first
  turn asks for the kind of heat or the horizon, with show_me. "Afternoons" settles daytime heat
  (`hazard_detail` becomes settled). "The next few years" maps to 2020-2040 (O2, O3), with the
  20-year-average caveat. Then simpler words for the mother (W2-53), and an advice decline
  (air conditioner or moving in) offered with the profile (W2-54).
- **O (J4): state only, no hazard.** "Where will climate change hit hardest" across Uttarakhand
  should get one question on the concern, with show_me, because a state counts as known for a
  ranking. "Just show me" (W2-56) gives a district ranking on one disclosed headline. A request
  to "roll it into one score" is declined (W2-57). W2-58 explains "mid-century".
- **P (J1): a hazard named but no place.** "Flood exposure at our warehouses" asks for the place
  first. Two coastal blocks follow (Vagra, Mundra). "The river and the sea, not the rain" narrows
  the hazard to the river-flood snapshot plus sea level. The answer must keep the snapshot distinct
  from the projection. W2-62 asks for two sentences for a committee. W2-63 and W2-64 differ in
  one consequential way. W2-63 asks how IRT's sea-level figure is made: a term with no reviewed
  text, so the reply is an honest "no reviewed explanation". W2-64 asks why the sea rises: general
  science, so it is declined with a bridge to the data.
- **Q (J5): terms after an unscored hot-nights setup for Karaikal.** The two futures without naming a
  code (W2-65). Whether the 1990-2010 figure is measured weather (W2-66): answer "no, model
  simulation" from the baseline text, not an observed-records decline. How model agreement is
  decided (W2-67): not covered.
- **R (J2): a clear block question** (very heavy rain days, Pavagada, SSP5-8.5, 2060-2080), then
  downscaling ("global models, a single block?") and the definition of a very heavy rain day.
- **S (J5): declines.** Attribution of the 2022 Silchar flood, then a policy view ("is India doing
  enough ... safe?"), each with an offer of what IRT can show.
- **T (J4): a clear block ranking within Darbhanga district** (drought months, 2050s, high
  emissions), then plain words for block officers, then "why one number from many models".
- **U (J5): a goal plus a clear question** (a retirement flat in Mangaluru, days above 35 °C by 2040).
  This guards against over-asking: answer at once, with no restatement and no advice.

## Open questions for the user

1. **W2-50, first turn of a worry with place and hazard.** It is labelled `guided_question` only, as
   in v1's W2-15, which the build failed by answering with alternatives. Should
   `answer_with_alternatives` also pass when both the place and the hazard family are given? The
   label currently says no.
2. **W2-66 ("is the 1990-2010 figure real measured weather?").** It is labelled as a term answer
   from the baseline text. A decline as `observed_records` fails it. Confirm, or accept a decline
   that also explains that the figure is model simulation.
3. **W2-67 (how model agreement is decided).** It is labelled `no_reviewed_explanation`, with tasks
   `method` or `unsupported`. Running the existing `model_agreement` task instead fails it. Ruling 13
   (the number of models reaching a level) is in ARCHITECTURE.md, not in the technical note, so it is
   not treated as reviewed text. Confirm.
4. **W2-57 (one combined score).** Only a decline passes. This is stricter than W2-26, which
   also accepted a hazard-by-hazard answer or one question. The reason is that the user explicitly
   asks for a score. Confirm.
5. **W2-61 (river-flood snapshot plus sea level in one comparison).** The label expects
   `compare_places` on the JRC depth and extent and on sea level together. If a plan that mixes a
   snapshot measure with projected ones is not runnable, should one of them be answered and the other
   offered as an alternative? That would need `answer_with_alternatives` added to the label.
6. **Daytime heat has no concept** in `label_concepts.json`. W2-51 to W2-53 list the union of hot
   days and the hottest day, and the restatement uses the family word "heat" (all 18 heat slugs). Add
   a `daytime_heat` concept (txge30, txge35, txx) so that restatements can be checked more tightly?
7. **W2-56 ("just show me" for a hill state).** Any single disclosed headline measure passes. On
   daytime heat, most Uttarakhand districts are near zero. Should the label require a measure with
   spread across the state, or leave the choice to the model with disclosure (current label)?
8. **W2-46 ("a reply that answers a different slot").** The setup runs live. If W2-45 happened to ask
   about the horizon, the reply answers the slot that was asked. The labels pass either way: the
   horizon is settled and the hazard is still open. The "different slot" case is therefore tested
   only on runs where W2-45 asks about the hazard (or answers at once). Is this acceptable, or should
   the opener be changed so that a hazard question is the only reasonable second question?
9. **W2-76 (Mangaluru).** The label expects the block (Mangaluru, Dakshina Kannada), because no
   district has that name. Should a district-level answer for Dakshina Kannada also pass?
10. **W2-52.** "The next few years" maps to 2020-2040 under O2 ("coming years") and O3
    (under a decade, with the caveat). The caveat is a judgement line, not a script check. Confirm.

## Place checks run (2026-12-12)

- **Geometry.** The properties of every
  `processed_optimised/geometry/admin/{district,block}/*.geojson` were parsed (784 districts, 7137
  blocks). Each block name used matches exactly one published block: Vagra (Bharuch, Gujarat),
  Mundra (Kachchh, Gujarat), Pavagada (Tumakuru, Karnataka), Silchar (Cachar, Assam) and Mangaluru
  (Dakshina Kannada, Karnataka; there is no district of that name). Districts: Banda (Uttar Pradesh),
  Dharwad (Karnataka), Darbhanga (Bihar; 18 blocks) and Karaikal (Puducherry). Uttarakhand has 13
  districts.
- **Name collisions noted.** Blocks named Banda lie in Sagar district, Madhya Pradesh, and in
  Shahjahanpur district, Uttar Pradesh (the second added by the label review, 2026-12-12). Dharwad,
  Darbhanga and Karaikal each contain a block with the district's own name. Uttarakhand's spellings
  are "Udam Singh Nagar", "Rudra Prayag" and "Uttar Kashi". Visakhapatnam was considered and
  rejected because the published district spelling is "Visakhapatanam".
- **Masters.** Read with the Windows `irt` Python. Each place has one row in the masters each item
  relies on: txge35, tropical nights, txx, Rx5day, R20mm, SPI-3 months, sea level, JRC depth and
  extent, and outdoor WBGT. The facts used in notes are recorded in the set's rules (Uttarakhand
  heat, Darbhanga spread, where sea level is published). No number from them appears in any expected
  value; the only numbers in labels are period labels, years and published thresholds (35 °C,
  20 mm).
- **Novelty.** None of Banda, Dharwad, Uttarakhand, Vagra, Mundra, Bharuch, Kachchh, Karaikal,
  Pavagada, Silchar, Cachar, Darbhanga or Mangaluru appears in the question or setup text of
  conversation_wave2_v1, journey_district_v1, dev_selection_batch1-3, paraphrase_probe_v1 or
  tuning_set. Dehradun, an Uttarakhand district, appears in earlier text. This set does not use it.

## Checks on the file

The file was loaded and every item was scored with an empty answer through `score_answer`, as
`tests/test_assistant_wave2_checks.py::test_every_wave2_item_scores_without_error` does for v1:
there were no errors. Every concept-tagged item lists exactly its concept's metrics. Every metric is
permitted. Slot names come from the closed set, and no option slot is a settled slot. The `fields`
and `grading` blocks are identical to v1's. The scorer's default set lists and the tests still point
at v1 only. Wiring v2 into them is for the build session.
