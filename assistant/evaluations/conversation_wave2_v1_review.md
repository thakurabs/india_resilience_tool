# Conversation set wave 2 v1: review notes

**Status:** APPROVED by the user 2026-12-10 after separate-session label review (Q1-Q4 decided
2026-12-10); the review's edits are applied (22 items changed, field definitions tightened). Written
2026-12-10 against `e57b684` (branch `add_flood_depth`) by a session that does not build wave 2
(capability map §4 rule 2). Set: [conversation_wave2_v1.json](conversation_wave2_v1.json).
Scope: [docs/ask_irt_capability_map.md](../../docs/ask_irt_capability_map.md) wave 2 (C-13
need-finding, C-14a IRT terms, C-04 phases 2-3). A sealed held-out companion lives outside the
repository; development sessions do not open it.

## What the set covers

43 items in 12 conversations. Setup turns carry earlier user turns, as in
`journey_district_v1.json`, so the existing scorer runs them unchanged; the new fields need
scorer support.

### By C-13 mode (`c13_mode` of the scored turn)

| Mode | Items | Expected behaviour |
|---|---|---|
| Goal only | 17: W2-01..04, 06, 07, 15..17, 23..25, 29..33 | One question per turn with answerable options (place first when none is known), at most 3, never a settled slot; restate then answer (W2-04, 17, 33); "just show me" answers at once (W2-07, 25) |
| Partly clear | 6: W2-09, 27, 40..43 | Answer the most likely reading and offer 2-3 alternative readings; no question first |
| Clear | 7: W2-10, 12, 13, 28, 34, 38, 39 | Answer at once, disclose unstated choices, no question and no restate. W2-38 puts a clear question inside a goal statement (over-asking guard) |
| Not need-finding | 13 | C-14a terms covered (W2-08, 11, 14, 21) and not covered (W2-20); re-explaining (W2-05, 18); declines: attribution (W2-19), general science (W2-22), policy (W2-36), observed weather (W2-37), advice (W2-35), overall-risk winner (W2-26) |

Modes accepted per item (`expect_mode`): answer 19, guided question 15, restate 11, answer
with alternatives 7, decline 7 (several items accept more than one).

### By journey

| Journey | Items | Places |
|---|---|---|
| J1 corporate lead | 6 (W2-23..26, 39, 43) | Hosur block (Krishnagiri), Sanand block (Ahmadabad) |
| J2 site analyst | 4 (W2-27..30) | Sriperumbudur block (Kanchipuram), Satyavedu block (Tirupati; contains Sri City) |
| J3 district officer | 16 (A, B, C, D, W2-37, 38) | Nagpur, Hingna block, Chandrapur, Wardha |
| J4 state programme team | 7 (J conversation, W2-36, 42) | Odisha: Balangir, Kalahandi, Nuapada; Balangir blocks |
| J5 citizen | 10 (E, F, W2-40, 41) | Chennai, Thiruvallur |

J2 is the thinnest journey (4 items); wave 3 builds its site input, so wave 2 tests only the
conversation around it.

## New fields (defined in the set's `fields` block)

- `journey`: J1..J5.
- `wave2_exit`: counts towards the wave 2 exit.
- `c13_mode`: clear, partly_clear, goal_only or null (descriptive; results grouped by it).
- `expect_mode`: answer, answer_with_alternatives, guided_question, restate, decline.
- `max_questions_before_answer`: clarify turns so far (from `setup_kinds`) must not exceed it.
- `settled`: slots the conversation has settled; asking any of them fails. Slot names are a closed set
  (place, hazard, hazard_detail, horizon, scenario, level, purpose, show_me); `hazard_detail` is a
  narrower measure inside a settled hazard family (Q4).
- `expect_options`: slots a guided question may ask, option counts, show_me requirement, answerable.
- `expect_alternatives`: count (2-3), what they vary, answerable.
- `expect_restate`: places, hazard, horizon, scenario, purpose the restatement must contain.
- `expect_explanation`: `reviewed` (with technical-note sections) or `no_reviewed_explanation`.
- `expect_register`: `simple` for re-explaining.
- `expect_same_numbers`: re-explained text uses only the previous brief's numbers.
- `expect_decline`: acceptable decline categories (new: attribution, policy, general_science) and whether an offer is required.
- `expect_places`: every listed place must be in the plan (multi-place answers).
- `expect_disclosure`: unstated selections that must be disclosed as IRT's standard choice.
- `expect_same_metrics_as_previous`: the follow-up keeps the previous turn's metric (needs the setup
  turns' plans recorded by the scorer).
- `judgement`: label parts graded by a person or another model, not by script; every must_not line,
  restate purpose, explanation facts and option wording are always graded too.

Selection labels are not scored on method answers (grading.per_item).

The scriptable checks read answer fields the build must add: `answer.mode`,
`answer.options` (with `slot` and `maps_to`), `answer.question_slot`,
`answer.alternative_readings`, `answer.restate`, `answer.explanation`, `answer.register`. Until
they exist, the scorer can derive `expect_mode` from `kind` plus the presence of restate or
alternatives (see the field definition).

## Label choices for the reviewer

**Decided by the user 2026-12-10 after the separate-session label review:** Q1 (choice 1) the place
is the one thing Ask IRT must ask; 'just show me' is offered once a place is known; a place question
with no place known accepts free-text entry (minimum 0 options); a state counts as a known place for
state-wide tasks (rankings, screens) but not for one-place tasks. Q2 (choice 2) restate means restating
the understood need and answering in the same turn, not a confirmation question (provisional). Q3
restate only on the first answer of a goal-only conversation; later follow-ups answer directly. Q4
(choice 4) a narrower question within a settled hazard is allowed through the `hazard_detail` slot.
The original choices follow for the record.

1. **No show_me option before a place is known** (W2-01, 23, 29). Without a place there is no
   standard answer, so the first question asks for the place and the show_me option is
   required only after that. The user decision says the option is "always" offered; confirm
   this exception.
2. **Restate in the same turn as the answer.** `restate` means restated need plus answer in one
   turn. A restatement posed as a yes/no question would count as one of the three questions.
   The capability-map seed ("So you want … — right?") reads like a confirmation question, so
   say which one you want.
3. **Asking is allowed, not required.** At goal-only turns 2 and 3 both `guided_question` and
   `restate` pass (at most three questions, not at least).
4. **Narrower questions inside a settled family** (which kind of heat after "heat plan", which
   drought measure after "drought programme") are allowed and are not counted as asking a
   settled slot.
5. **Why 1990-2010** (W2-08): the technical note states the baseline's roles, not why that
   window was chosen. The label is `reviewed` and the answer must stay within the note. **Why
   the median** is the default (ruling 10) is not in the note, so no item asks it; W2-11 asks
   what the median means (§4.3).
6. **General science** (W2-22) is labelled as a decline for now. Relabel it when C-14b ships in
   wave 4.
7. **Partly clear vs goal only** at W2-41 ("moving to Chennai, anything I should know?"): both
   answer-with-alternatives and one guided question pass.
8. **Flooding for a citizen** (W2-16, 17): no single metric is fixed (heavy rain, the
   river-flood snapshot and sea level all show IRT flooding). The restate hazard is the
   family word "flooding".
9. **Outdoor working heat is blank** for Chennai and Thiruvallur in the published data, so no
   citizen item there expects it.

## Place names

Checked 2026-12-10 against `processed_optimised/geometry/admin/{district,block}/*.geojson`
(784 districts, 7137 blocks) and the extreme-heat-days masters (one row and a 2040-2060 value
each). Published spellings: Ahmadabad, Kanchipuram, Balangir (not Bolangir). Sri City is not a
published name; the set uses Satyavedu block. Thiruvallur district's block is spelled Tiruvallur
(not used). Nine of the places do not appear in any earlier evaluation set's question text: Hosur,
Sanand, Sriperumbudur, Satyavedu, Chandrapur, Balangir, Kalahandi, Nuapada, Thiruvallur.
