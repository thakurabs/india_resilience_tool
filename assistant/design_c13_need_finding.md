# C-13 design: working with the user to find what they need (wave 2)

Status: design for the build, 2026-12-10 (CHG-1131). Follows the user decisions in
[docs/ask_irt_capability_map.md](../docs/ask_irt_capability_map.md) (C-13, decided 2026-12-09/10)
and the acceptance labels in
[assistant/evaluations/conversation_wave2_v1.json](evaluations/conversation_wave2_v1.json)
(`fields` block). Principle as everywhere in Ask IRT: the model reads meaning; code checks facts
and structure, never phrases.

## 1. Three modes

| Mode | When | What the user sees |
|---|---|---|
| Clear | place, hazard and what is wanted are readable | the answer, choices disclosed (as today) |
| Partly clear | more than one plausible reading | the answer to the most likely reading, then 2-3 other readings as one-tap follow-ups |
| Goal only | a goal or worry, no answerable question yet | one question per turn (at most three before an answer), each with options IRT can run; then the answer, opening with the understood need ("Here is what I understood: ...") |

Decisions that fix the details: the place is the one thing Ask IRT must ask; "just show me" appears
once a place is known and answers at once with the standard choices; a place question with no place
known accepts a typed name (no invented examples); a state is a known place only for state-wide
tasks; the restatement comes in the same turn as the answer and only on the first answer of a
goal-only conversation; a narrower question inside a settled hazard is allowed (`hazard_detail`).

## 2. What the model says (task schema)

Three new fields in `TASK_SCHEMA`, read by the model, checked by code:

- `clarity`: `clear` | `partly_clear` | `goal_only` — the model's reading of the question.
- `readings`: for `partly_clear`, up to three other plausible readings, each
  `{label, changes}` where `changes` uses the closed slot list (`place`, `hazard`,
  `hazard_detail`, `horizon`, `scenario`, `level`, `task`).
- `need`: for `goal_only`, the purpose in a few of the user's words (for the restatement).

A goal-only question with nothing answerable yet returns `task: clarify` with `clarify_slot`
(the slot being asked, from the same closed list) and options; the existing clarify fields carry
the question and option labels.

## 3. What code does

- **Guided question (goal only).** Code builds the options, not the model's free text: for
  `place` with no place known, a free-text entry (`{slot: place, free_text: true}`); for `hazard`,
  the hazard families that have headline metrics; for `hazard_detail`, the measures of the settled
  family (plain names); for `horizon`, the published periods in words. Every option carries
  `maps_to` (task, metrics, places, period, scenario) and must pass `plan_is_runnable` (the
  planner's own checks: task known, metrics permitted and published, places resolve, period
  published). Once a place is known a `show_me` option is added, mapping to the standard plan
  (profile for a district or block; a district ranking on the headline metric for a state).
- **Never ask what is settled.** Code tracks settled slots across the conversation from the plans
  (place, hazard, horizon, scenario, level) and sends back a clarify whose slot is settled.
- **Question limit.** After three clarifying turns since the last answer, a further clarify is sent
  back and the planner answers with the standard choices (disclosed).
- **Alternative readings (partly clear).** Code turns each model reading into a runnable plan
  (changing only the listed slots from the answered plan), drops any that fail
  `plan_is_runnable`, keeps 2-3, and shows them after the answer as one-tap follow-ups. A reading
  that would need an invented cutoff is dropped (ruling 2).
- **Restatement (goal only, first answer).** Code writes it from the plan, not from the model's
  words: places, the measure's plain name, period and scenario in words, and the model's `need`
  phrase if it passes the claim checks. It opens the answer text and is stored as
  `Answer.restate` (`text, places, metrics, period, scenario, purpose`).

## 4. Answer fields (read by the wave 2 scorer)

`Answer.mode` (`answer`, `answer_with_alternatives`, `guided_question`, `restate`, `decline`),
`Answer.options` (`[{label, slot, maps_to, free_text}]`), `Answer.question_slot`,
`Answer.alternative_readings` (`[{label, changes, maps_to}]`), `Answer.restate`. Chainlit shows
options and alternative readings as buttons; the CLI numbers them.

## 5. Order of the build (each one commit, measured on the journey set, dev and probe twice, wave 2 once)

1. `plan_is_runnable` and the answer fields with mode derived from today's behaviour (no schema
   change).
2. Alternative readings for partly clear questions (`clarity`, `readings`).
3. Guided questions for goal-only openers: code-built options, settled slots, question limit,
   `show_me`, typed place entry.
4. Restatement on the first answer of a goal-only conversation.
5. Declines that offer what IRT can show (attribution, policy, general science categories).
6. C-14a IRT terms from the technical note (separate design note).

## 6. Risks

- Schema wording moves the model (CHG-1110 lesson): each step adds as little wording as possible
  and is measured on two runs before it is kept.
- Over-asking: clear questions must still be answered at once (wave 2 guards 7 such items; dev and
  probe needless-ask counts must stay at 0-1).
- Latency: guided questions are model calls the user waits for; options are built by code to keep
  each turn to one model call where possible.
