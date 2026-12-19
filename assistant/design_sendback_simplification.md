# Ask IRT: send-back simplification plan (draft for review, 2026-12-17)

Status: **adopted 2026-12-17 (user: "Agree all"); S1 built as CHG-1162.** Written at the user's request after the Kolkata sea-level
retrace (conversation log `logs/ask_irt/2026-12-17.jsonl`, session 905c35c0) and the question
"are we overcomplicating the system design?". Code read at `c6ec7cd`.

## 1. The problem in one paragraph

The planner works as a negotiation: the model proposes, code checks, and a failed check is sent
back as text for the model to fix (`Planner._ask_model`, up to `MAX_REVISIONS = 2` revisions per
step), and a failed plan is replanned once at medium reasoning (`Assistant` escalation). Each new
failure has added a rule. The checks now decide much of the behaviour, they are written against
the surface form of the user's words, and they cost time. Real users will misspell, write broken
English, or write in a second or third language; rules that police wording will multiply with them.

## 2. Evidence

Runs of 2026-12-13 (GPT-OSS 20B, low reasoning; `scratch/assistant_tuning/2026-12-13/`
`reg_m2`, `w2_m2`, `w3_m2`), 254 questions:

- 748 model calls (2.9 a question); 85 questions (33%) needed at least one send-back.
- Send-backs by step: task 74, writing ("explain") 44, measure 28, escalation 6, clarity 2.
- Median / p90 seconds: regression 7.3 / 16.7; wave 2 14.4 / 24.7; wave 3 12.4 / 26.8.
- The scorer files 122 of 154 planning send-backs as "other"; the breakdown below classifies
  them from their text.

Kolkata ("will kolkata submerge due to sea level rise by 2050 under pessimistic conditioons?"):
12 model calls, 35 s, then "Could not answer".
1. The task step quoted "pessimistic conditions". The user typed "conditioons", so the exact-quote
   check sent it back.
2. The model chose sea-level change three times; each was sent back as having no historical
   1990–2010 values. Only the task step can change the comparison, and the user never asked
   for one.
3. Escalation replayed the same two failures word for word at higher reasoning (about 24 s).
4. The give-up message told the user to name the place, which they had done.

A correct plan would still have found no value: Kolkata district has none in the published
sea-level master; Howrah, North and South 24 Parganas and Purba Medinipur do (192–197 mm,
SSP5-8.5 2040–2060 median).

Generalisation (`docs/HANDOFF.md`, review 2026-12-14): code-decided parts hold up on unseen
questions; model-judged parts drop from development to held-out (wave 1 88% to 64–71%, wave 2
84–88% to 50%).

## 3. Principles

- **P1. Offer only what can run.** The model chooses from options that are valid for this
  question, so most rejections cannot happen. Use schema enums and filtered cards built from
  what is published for the place, task and selection.
- **P2. Code repairs what code can decide, and says so.** When the fix is a lookup (this name is
  a block; sea level has no historical runs; the user wrote "2050"), code applies it and adds a
  disclosure. It does not send the model a message asking for the same fix.
- **P3. Send back only on conflict with facts code owns.** These are published data and
  selections, numbers in the answer, cutoffs and thresholds the user stated, and the gazetteer.
  Code does not check wording.
- **P4 (revised after the S1 gate).** Repeated failures are removed by not offering invalid options (P1, P2),
  not by stopping early: at low reasoning a third attempt or the medium retry often succeeds. Original wording:
  **Do not repeat a failure.** If a revision returns the same choice with the same error, stop.
  Escalate to higher reasoning only when the errors are ones reasoning can fix: not when the data
  is missing, and not when they repeat.
- **P5. The answer shows its reading.** "I read 'pessimistic conditions' as the high-emissions
  path (SSP5-8.5)." The user sees the interpretation and can correct it. This replaces code
  policing of quotes, and it works whatever the spelling or language.
- **P6. Typo tolerance belongs where code owns the vocabulary.** Place names (fuzzy match
  against the gazetteer, ask when unsure) and metric names. User sentences are left to the
  model.

## 4. Inventory and verdicts

The planner has about 60 send-back sites in `india_resilience_tool/assistant/planner.py`
(the 2026-12-14 review counted 54); the writing step adds checks in `loop.py`.
"Sent back / questions" counts come from the 254-question runs.

Verdicts:
- **DELETE:** remove the check.
- **REPAIR:** code applies the fix and discloses it (P2).
- **OFFER:** make the wrong answer impossible to give (P1).
- **KEEP:** a fact check (P3).

### 4.1 Task step: reading the user's selections (`_selections`)

| Rule | Sent back / qs | Verdict | Instead |
|---|---|---|---|
| Quote must be in the question letter for letter (check 1) | 18 / 8 | DELETE | Evidence becomes disclosure text (P5), not a test |
| Same words quoted for two fields | 1 / 1 | DELETE | Same |
| No quote, so no value (check 2) | 8 / 6 | REPAIR | Value without words falls back to the default or the earlier turn, disclosed as such |
| User's literal value contradicts the model's (checks 4–5, "user asked for X not Y") | 5 / 5 | REPAIR | Code reads literals (years, decades, SSP codes, mean/median) already; code's value wins, no send-back |
| Comparison shape (two later periods, historical only 1990–2010, historical period) | 5 / 2 | REPAIR | Code sets the comparison it already derives |
| Period or comparison period not a period code | 2 / 1 | OFFER | Enum the period fields in the schema (they are free strings now) |
| Comparison not published for the chosen measure (Kolkata) | new | REPAIR | Drop an unrequested comparison when the measure has no historical runs; answer the future value; note it is already a change from a reference period |

### 4.2 Task step: places, level and task shape (`_check_task`)

| Rule | Sent back / qs | Verdict | Instead |
|---|---|---|---|
| Name is a block, level says district | 9 / 9 | REPAIR | Gazetteer lookup sets level block |
| "Nagpur names a district, set level district"; level block on a district task | 3 / 3 | REPAIR | Set level from the gazetteer and task |
| Place not matched | 2 / 2 | REPAIR + P6 | Fuzzy gazetteer match; one clear match is used and disclosed, several become "Which place do you mean?" (code-built, as now) |
| State name unknown or left out | 2 / 2 | REPAIR | Fuzzy match the state; fill it from the user's words |
| Block ranking without an area; more than one district | 7 / 5 | REPAIR / ask | One district named: scope to it (exists); none: code-built question |
| Ranking of one district | 1 / 1 | REPAIR | Rank that district's blocks |
| Profile naming one hazard | 3 / 3 | REPAIR | Run change over time for that hazard |
| Daily request at a published threshold; hot days without a threshold | 1 / 1 | REPAIR | Use the published metric |
| Two sites in one block compared | 1 / 1 | REPAIR | Answer for the block and say they share it (the send-back text already says this) |
| River flood change over time (rainfall stands in) | 3 / 3 | **ruling** | Swap in rainfall automatically with a disclosure, or offer it as a choice? (D2) |
| Decline used for a missing selection; clarify used for a definition | 4 / 1 | KEEP for now | Rare; revisit after S4 |
| Task, type and limit errors | few | OFFER | Schema already enums the task; keep as a safety net |

### 4.3 Measure step (`_check_metrics`, `_selection_errors`)

| Rule | Sent back / qs | Verdict | Instead |
|---|---|---|---|
| Measure not published for the selection; snapshot rules | 5 / 2 | OFFER + REPAIR | Cards filtered by task and selection (CHG-1160, widened), plus 4.1's comparison repair |
| Follow-up must keep the earlier measure | in "other" | REPAIR | Code keeps it (the path already exists before the model call) |
| User named a published measure | 7 / 7 (with next) | REPAIR | Code includes it: the user wrote its name |
| One hazard: choose, do not ask | (above) | OFFER | Remove "clarify" from the schema for that call |
| Risk question must ask first | rare | OFFER | Allow only "clarify" for that call |
| Screen/rank conditions shape | 14 / 9 | REPAIR | One cutoff makes a filtered ranking (exists); conditions on a task that takes none are dropped |
| Cutoff or threshold the user did not state | 2 / 2 | **KEEP** | Fact check of the user's numbers |
| Metric ids, counts, method subject | 2 / 1 | OFFER | Enum the shortlisted ids; `maxItems` |

### 4.4 Writing step (`loop.py`)

| Rule | Sent back / qs | Verdict | Instead |
|---|---|---|---|
| Number not in `allowed_numbers` | about 30 / 20 | **KEEP**, fix false positives | Add the user's own numbers (2030, 2050) and the period length (20); most of the 30 are these |
| "Risk or vulnerability" wording | 13 | Measure, then DELETE send-back | `_audit` already removes such notes and replaces such text; test whether the send-back adds anything |
| Metric codes in brackets | 2 | REPAIR | Strip them in code |
| Opening sentence form | 1 | DELETE | Prompt only |

### 4.5 Retry and escalation

| Rule | Verdict | Instead |
|---|---|---|
| Up to 2 revisions per step | KEEP | A repeat stop was tried in S1 and withdrawn (see section 8) |
| Escalation to medium on any failed plan | KEEP for now | It rescued W2-14 in the baseline; revisit once S2-S5 remove the failures it catches |
| Give-up message | REPAIR | Say what was understood, why it could not run, and the nearest question that can |

## 5. Messy-language probe set (before any of this is built)

A separate session writes about 40 questions modelled on the existing development and
held-out questions:
- misspellings of words and of place names;
- broken grammar and second-language phrasing;
- some Hinglish.

Each question is labelled like the dev set. It is run before S1 as a baseline and after every
step. No item from it is used to tune a rule.

## 6. Steps (each a CHG, each measured)

| Step | Content | Main risk |
|---|---|---|
| S1 | Give-up message, Kolkata comparison repair, regression test (repeat stop tried and withdrawn) | Low |
| S2 | Quote checks removed; evidence becomes disclosure; code-read literals win (4.1) | Selections the user never stated may come back; watch held-out time and scenario fields |
| S3 | Place and level repairs, fuzzy gazetteer match (4.2) | A wrong fuzzy match: ask when the match is not clear |
| S4 | Offer only valid options: period enums, shortlist id enums, clarify allowed or not per call, CHG-1160 widened (4.3) | Ollama's handling of per-call schemas |
| S5 | Measure-step repairs (named, kept measures, conditions) | Low |
| S6 | Writing step: allowed-number fixes, bracket strip, audit-only risk wording (4.4) | Low |

**Gate for every step:**
- journey 21–24/25;
- dev+probe 125–129/151;
- wave 2 and wave 3 sets within their run-to-run range;
- the messy-language probe no worse.

**Also report:** send-backs per answer, model calls per answer, median and p90 seconds. A rule
whose removal costs a gate stays, and the reason is recorded.

**Target at the end:**
- send-backs on fewer than 10% of answers (now 33%);
- latency inside the proposed exit gate (6.2 s median, 35 s worst case; the gate itself awaits
  the user's confirmation);
- wave 3 exit run once, after S6.

## 7. Decisions for the user

- **D1.** Accept that an everyday-wording reading is disclosed, not verified: remove the
  exact-quote checks (S2).
- **D2.** River flooding asked as change over time: swap in heavy rainfall automatically, with a
  disclosure, or offer it as a choice?
- **D3.** Confirm the latency exit gate (6.2 s median, 35 s worst case) and the send-back
  target.
- **D4.** Messy-language probe set: about 40 items written by a separate session; include
  Hinglish?
- **D5.** Order: this simplification before the wave 3 exit (recommended), with the held-out
  overlap fix done by a non-build session in parallel.

### Decisions (user, 2026-12-17: "Agree all", on the recommendations below)

- **D1 adopted.** Exact-quote checks go (S2). Two guards: literal values code reads (years, decades, SSP codes,
  mean/median) win over the model's; a reading of everyday wording is stated in the answer text itself, not only
  in the method notes. Held-out time and scenario fields are watched in S2.
- **D2 adopted: rainfall automatically, said plainly, flood map offered.** "IRT has no projection of river flooding;
  heavy rainfall is the closest projected driver" plus a one-tap present-day river flood map.
- **D3 adopted with three numbers.** Median ≤ 6.2 s, p90 ≤ 15 s, maximum ≤ 35 s, on a warmed-up model; the first
  question after start-up is tracked separately. Send-backs under 10% of answers is a reported target, not a gate.
  If a gate is missed, the time breakdown is shown rather than the gate relaxed.
- **D4 adopted.** About 40 items by a separate session: about 30 misspelt or second-language English, about 8
  Hinglish in Roman script, 2–3 in Hindi script (checked only for a sensible, polite reply).
- **D5 adopted.** Simplify before the wave 3 exit; the held-out overlap fix and the messy-language set are done by
  separate sessions in parallel; the messy-language baseline is run before S2.

## 8. S1 as built (CHG-1162)

- **Repeat stop tried and withdrawn.** As first built, a revision repeating the previous choice with the same
  errors stopped the step and skipped the medium retry (P4). The gate of 2026-12-17 showed P4's premise is false at
  low reasoning: the third attempt or the medium retry rescued T39, W2-16 and W2-14 in the 2026-12-13 baseline, and
  the stop turned them into errors (errors 0 to 2 in each set). Removed; repeats are to disappear through S2-S5
  (offer only valid options), and P4 is revised accordingly.
- `Planner._drop_unrequested_comparison`: for measures published only as projections (`FUTURE_ONLY_METRICS`, now
  sea-level rise), a comparison with origin `default` is removed and `FUTURE_ONLY_NOTES` explains why; a comparison
  the user worded is kept and checked as before.
- `operations.single_value` and the `compare_periods` executor: one value with no comparison; a blank inland value
  carries the expected-blank reason (`PROFILE_BLANK_NOTES`).
- `loop.give_up_text`: the give-up message says what was understood (hazard, places, period and scenario from the
  last accepted task reading) and why it stopped, and offers ways on; it asks for the place only when none was read. The way on follows the reason (an unpublished comparison, an unpublished period or scenario, anything else).
- Gate 2026-12-17 (`scratch/assistant_tuning/2026-12-17/`, bundle read from the C: copy): wave 3 12/33 (=), wave 2
  33/43 (37), journey 21/25, development and probe 126 (noise band 125-129); medians and p90 about halved, but model
  calls were unchanged, so the speed-up comes from reading the data from the SSD, not from S1.
- Tests: `tests/test_assistant_sendback_s1.py` (7); `tests/test_assistant_loop.py` escalation test now uses
  differing failures, and the give-up wording assertion follows the new text.


## 8b. S2 as built (CHG-1163)

All in `Planner._selections` (`planner.py`); no prompt change.
- Removed: check 1 (quote must be in the question letter for letter) and the same-words-for-two-fields check.
  Quotes are kept only as disclosure text.
- Repairs replacing send-backs:
  - a literal value code reads from the question wins over the model's ("the user asked for X, not Y");
  - a quote that states a value literally or as a definite time sets it (checks 4 and 5);
  - a value with no words behind it gives way to the earlier turn's value or the default (check 2);
  - historical with a later period, or reference wording beside a later time, moves to the comparison;
  - historical as the main scenario takes 1990-2010;
  - a historical comparison outside 1990-2010 becomes 1990-2010;
  - two named later periods make the earlier one the comparison and the later one the period;
  - a comparison with no words behind it, other than the 1990-2010 reference, falls back to that reference.
- Offered instead of checked: `period` and `compare_period` are schema enums of the published periods. The
  remaining period-code errors are safety nets only.
- D1 guard 2 holds as before: a model reading is shown under "Based on" in the answer text, with its quote.
- Tests:
  - nine `test_assistant_loop.py` tests now assert the repair instead of the send-back;
  - new `test_s2_a_typo_in_the_question_costs_no_send_back` (the live Kolkata typo).
- **Literal-value check added after the gate.** W3-05 showed the cost of dropping check 1. The model quoted
  "ssp585" and "2060-2080" from an earlier turn, and they were labelled as the user's. A quote that is a literal
  value is now honoured only when code reads that value in the question. This checks the value, not the spelling.
  Two tests cover it, and W3-05 passed 2/2 live afterwards.
- **Gate 2026-12-17** (bundle on C:, compared with S1 on the same data):

  | Set | Passed | Errors | Questions with any send-back | Task-step send-backs | p50 / p90 / max s |
  |---|---|---|---|---|---|
  | Wave 3 | 11/33 (S1 12) | 0 (S1 2) | 13 (14) | 13 (26) | 7.2 / 11.6 / 17.4 (max was 64.0) |
  | Wave 2 | 35/43 (S1 33) | 0 (S1 2) | 15 (17) | 17 (22) | 6.7 / 10.1 / 29.4 (69.8) |
  | Regression | 148/178 (S1 147) | 0 (S1 2) | 36 (53) | 6 (32) | 5.8 / 7.7 / 24.7 (32.2) |

  - Journey 21/25 and development+probe 127 are inside their noise bands.
  - Questions with a send-back on the regression set fell from 30% to 20%.
  - The 35 s worst case is now met on all three sets, and p90 is far inside 15 s.
  - The 6.2 s median is met on the regression set only (wave 2 6.7 s, wave 3 7.2 s).
  - **Watch item:** P35 ("Averaging across all the climate models") lost "mean" in the gate run. In a two-run
    replay the model quoted it in other words and kept mean. The likely cause is a run where the model gave the
    value with no quote, which S2 now drops to the default instead of sending back. Selection accuracy is within
    noise (118 vs 119 of 134). If the messy-language probe or held-out shows lost readings, restore check 2 as
    a send-back. It asks for evidence; it does not check spelling.

## 8c. S3 as built (CHG-1164)

`Planner._check_task` and the name resolvers (`planner.py`), with `data.close_names`. Each change replaces a
send-back:
- **Level follows the published names.** For tasks that take blocks as places (profile, compare places, change
  over time), the level is set from the names:
  - every name a block and none a district: block;
  - every name a district and the question not saying "block": district;
  - a task that works only on districts: district.
- **Misspelt names (P6).** `close_names` uses a similarity of at least 0.85 and only names of five or more letters.
  - One clear match (beating the next by 0.05) is used, and the answer says "I read "Nagpure" as Nagpur" under
    Based on.
  - Several close matches give the code-built "Which place do you mean?".
  - This covers district, block and state names.
- **Ranking one district** ranks its blocks.
- **A block ranking with no area** gets a code-built question: "Which state or district should the block ranking
  cover?"
- **A profile naming one hazard** becomes that hazard's change over time.
- **Daily counts** at a published threshold, and "how many hot days" with no threshold, use the published
  measures.
- **Two earlier sites in one block** are answered for the block; the existing same-block note says they share
  it.
- **River flooding over time (D2).** Heavy rainfall stands in, `RIVER_FLOOD_NOTE` says so under Based on, and
  "Show today's river-flood map for <state>" is offered: a one-tap state ranking of the flood-extent snapshot.
- **Kept as send-backs:**
  - a block ranking naming several districts;
  - a block name in a district-only task (the model should change the task);
  - an unmatched name with no close match;
  - decline or clarify misuse.
- **Tests:** nine existing tests now assert the repair; `tests/test_assistant_sendback_s3.py` adds 11.
- **Fixes found by the gate** (the first S3 gate failed: journey 18/25, wave 3 9/33):
  - **A written district or state scopes a block ranking before code asks** (J3-05, J3-07, W2-13, W2-14). The
    user wrote the district and the model left it out; the old send-back pointed at it, while the new question
    asked the user again.
  - **A district in the state field moves to places** (W2-13).
  - **Snapshot cards are not offered to a task that cannot run them** (narrow CHG-1160; W2-16). Without it,
    D2's rainfall plan was still shown the flood cards.
  - **A state narrows an ambiguous name, never hides a place published elsewhere** (`_district_match`,
    `_block_match`; W3-13, W3-14). "The one near Pune" set the state to Maharashtra, and four blocks in other
    states stopped matching.
- **Gate 2026-12-18 after the fixes** (bundle on C:):
  - **Regression:** 151 and 152/178 in two runs; journey 21/25 both; development+probe 130 and 131 (band
    125-129); errors 0; questions with a send-back 15-18% (S2 20%).
  - **Wave 2:** 37/43, its best; errors 0; questions with a send-back 16% (S2 35%).
  - **Wave 3:** 11 and 10/33 (S1 12, S2 11). One error each run (W3-03, W3-01), on the block-ranking-of-several-
    districts send-back that S3 keeps; S4 should replace it.
  - **W3-08** failed in all four S3 runs, but two runs on the S2 commit fail it identically, so it is not from S3:
    the model reads "put the three plots into a site comparison memo" as change over time.
  - **Medians:** 5.8 s regression, 5.7 s wave 2, 6.4-7.0 s wave 3.

## 8d. S4 as built (CHG-1165)

Offer only valid answers at the measure step, plus three task-step shapes that ended in errors after S3.
- **`metric_schema(task, slugs, kinds=...)`.** Each measure call offers only:
  - choose, when one hazard is named and the question does not ask about risk;
  - clarify, when it is a risk question with no named measure;
  - both, otherwise.

  Conditions are offered only to rank and screen; one-measure tasks take one measure. The matching checks stay
  as safety nets.
- **`Planner._runnable_cards`** (CHG-1160 widened). The shortlist drops measures that are:
  - not published for the plan's scenario and period;
  - not published for a comparison the user worded;
  - missing per-model yearly series for a task that needs them.

  Named and previous measures stay, so the check can explain; the shortlist is never emptied.
- **Task step.**
  - Several named blocks to rank are a comparison of those blocks. Unmatched names, such as a site, go to the
    comparison's site question (W3-01, W3-03, which errored).
  - A one-place view (profile, change over time) of 2-10 places is a comparison.
  - "How stable is that list?" after a ranking repeats the ranking (W3-29).
- **Tests:** `tests/test_assistant_sendback_s3.py` adds 3 S4 tests; the W3-29 test asserts the repeat.
- **Gate 2026-12-18** (bundle on C:; compared with S3):
  - **Regression:** 153/178, the best so far; journey 21/25; development+probe 132; errors 0;
    measure-step send-backs 24 to 15.
  - **Wave 2:** 34/43 (S3 37, S2 35, S1 33, baseline 37); errors 0; questions with a send-back 12%.
  - **Wave 3:** 9/33 (S3 11 and 10); errors 1 to 0; task-step send-backs 14 to 1.
  - **The seven lost wave 2 and 3 items were checked.** Four had already flipped between earlier runs. The three
    that had always passed were replayed twice on S4: W2-19 2/2, W2-27 2/2, W3-27 1/2 (in the failed run the
    model chose another drought measure, not an S4 path). They are run-to-run noise.
  - **Latency:** medians 5.9 s (regression), 5.9 s (wave 2), 7.8 s (wave 3). The 91 s maximum (W3-02) was one
    model call with no send-back, so it was not retries.

## 8e. S5 and S6 as built (CHG-1166, CHG-1167)

**S5, measure step** (`_check_metrics`). Code acts only on facts it can read; where it cannot be sure, the send-back
stays.
- The earlier answer's measure is kept by code when a follow-up changes only a selection.
- A published measure the user named is included by code (it replaces the choice for a one-measure task). A
  method question about a named measure takes it as its subject.
- Cutoffs on a task that takes none are dropped.
- Several cutoffs on a ranking make it a screen; a screen with one measure and no cutoff is a ranking.
- A screen with no cutoffs and no number anywhere in the question gets a code-built question
  (`_ask_for_levels`).
- Threshold crossing: one level-like number in the question (`_level_numbers`: not years, scenario codes or
  period bounds) is the threshold; none gets a code-built question; several stay with the model.
- Kept: cutoffs the user did not state, when the question has numbers (a fact check).

**S6, writing step** (`loop._write`, `checks.strip_bracketed_codes`).
- The allowed numbers add the numbers the user wrote, the 20-year period length, and numbers in the plan's notes
  and the chosen measures' cards (the 1995-2014 sea-level reference).
- Metric codes in brackets are removed by code.
- **Kept after testing:** the check that the answer names the place and the measure. It tests our output against
  the brief, and an answer failing it falls back to the code finding; removing it let a placeholder answer "ok"
  through in the tests. Also kept: the risk or vulnerability wording check (on our output).

**Tests:**
- `tests/test_assistant_sendback_s5s6.py`: 8 tests.
- `tests/test_assistant_loop.py`: two tests now assert the repair.

**Gate 2026-12-18** (bundle on C:; compared with S4):
- **Regression:** 155/178, the best of all runs; journey 22/25; development+probe 133; errors 0; questions with
  a send-back 17% to 4%; model calls 519 to 490.
- **Wave 2:** 33/43 (S4 34); errors 0.
  - The losses checked: W2-16 now answers heavy rainfall (D2) and fails only a mode label written before that
    ruling; W2-29 had failed before; W2-18 passed 2/2 on replay.
- **Wave 3:** 10/33 (S4 9); errors 0; questions with a send-back 27% to 6%.
- **Latency:** medians 5.7 / 5.7 / 6.9 s; p90 7.2 / 7.8 / 10.9 s.
  - The one long answer, W3-02 at 118 s, was a single model call with no send-back, second in the first set of
    the run, so a model reload is the likely cause (not confirmed).

## 8f. Where the simplification ended (S1-S6, 2026-12-17/18)

Baseline 2026-12-13 (bundle on the hard disk) against S5+S6 2026-12-18 (bundle on the SSD copy):

| Set | Passed | Questions with any send-back | Model calls | Median / p90 s |
|---|---|---|---|---|
| Regression (178) | 151 -> 155 (journey 22 -> 22) | 28% -> 4% | 536 -> 490 | 7.3 / 16.7 -> 5.7 / 7.2 |
| Wave 2 (43) | 37 -> 33 | 44% -> 12% | 123 -> 99 | 14.4 / 24.7 -> 5.7 / 7.8 |
| Wave 3 (33) | 12 -> 10 | 48% -> 6% | 89 -> 61 | 12.4 / 26.8 -> 6.9 / 10.9 |

- **Gates (D3).**
  - The 10% send-back target is met on the regression set and wave 3; wave 2 is at 12%.
  - The median gate of 6.2 s is met on regression and wave 2, but not on wave 3 (6.9 s).
  - p90 is within 15 s everywhere.
  - The 35 s maximum is met except for one single-call outlier.
  - Much of the speed comes from the SSD data copy, measured at S1 with model calls unchanged.
- **Accuracy.** The regression set is up. Waves 2 and 3 are within their run-to-run swings (wave 2 33-37 and
  wave 3 7-12 across these runs), but sit below the baseline's single run. Their items depend mostly on the
  model's reading of the question, which the simplification does not change. Two runs per set, or the held-out
  sets, are needed to separate a real change of 2-4 items from noise.
- **Not done here:**
  - the messy-language probe set and its baseline on `8c909f3` (separate session);
  - the held-out overlap fix and the wave 3 exit;
  - the P35 watch item (S2);
  - spatial context (section 9).

## 8g. After the plan: CHG-1168 and the second model (2026-12-18)

- **Qwen 3.8 27B (thinking off) on the S5+S6 code:** wave 3 15/33, wave 2 39/43, regression 148/178.
  - 16 of its regression losses were one pattern. The clarity reading flagged terms inside results questions
    ("average across all climate models", "moderate emissions"), and `_route_term` answered with the term's
    explanation instead of the data.
- **CHG-1168** (`loop._route_term`): when the task step planned results for a place or area, a term in the
  question is wording, not a question about the term.
- **Both models after CHG-1168:**

  | Set | GPT-OSS 20B low | Qwen 3.8 27B off |
  |---|---|---|
  | Regression (178) | 150 (journey 18/25) | 166 (journey 22/25) |
  | Wave 2 (43) | 36 | 39 |
  | Wave 3 (33) | 10 | 14 |
  | Median / p90 s | 5.7-7.2 / 6.9-13.4 | 6.9-8.4 / 9.1-12.2 |

  - Qwen's 16 term-routed items all pass.
  - GPT-OSS's journey drop is not from CHG-1168: its number of explanation answers is unchanged at 3, and
    follow-ups have no clarity reading. The losses are J3-24/J3-25 (see CHG-1169), J3-06/J3-07 (scope lost
    in that run) and P08, P28, P35 (measure and selection noise).

## 8h. Generalisation reviews (rule of 2026-12-19, README "Non-negotiable")

### Proposed CHG-1169: block ranking scoped to a district written in the question when the model set only the state

**Verdict: drop. Not built.**

- **Mechanism.** When a block ranking has a state but no district, and exactly one published district of that
  state is written in the question, rank that district's blocks.
- **Kind: code infers meaning.** That a written district name is the ranking's area is a reading of its role,
  not a fact.
- **Counter-examples** (Maharashtra unless stated):
  - "Which blocks in Maharashtra get more hot nights than Nagpur?" would rank Nagpur's blocks: a comparison
    read as the area.
  - "Apart from Pune, which blocks in Maharashtra dry out most?" would rank Pune's blocks: the opposite of the
    request.
  - "Which blocks of Maharashtra are worst? I'm calling from Nagpur." would rank Nagpur's blocks.
  - Gujarat: "My colleague Anand wants the hottest blocks in Gujarat" would rank Anand district's blocks.
    The same happens with Sagar (Madhya Pradesh), Mandi or Una (Himachal Pradesh), and Dang (Gujarat): names
    that are also personal names or ordinary words.

  Each is a confident wrong answer with no question asked.
- **Origin.** Directly motivated by development items J3-05 to J3-07 (the gate run of 2026-12-18 and one
  replay). It cannot be measured fairly on the set that prompted it.
- **Both models.** Qwen 3.8 27B passes J3-05, J3-06, J3-07, J3-24 and J3-25 in both runs. GPT-OSS 20B passes
  them in most runs and fails them in some. In one session it put "Maharashtra" in the state and left the
  district out, then carried that area correctly into the follow-ups. The fault is GPT-OSS reading the
  question inconsistently; the rule would mask it for one model while adding the failures above for both.
- **Generalising alternative** (a candidate, itself to be reviewed before any build): give the model an explicit
  slot for the ranking's area in the task schema, for example `scope_district` ("the district whose blocks are
  ranked, from the user's words; null for a whole state"). The model reads the role; code checks only that the
  name is a published district in that state. Put it in the field description only, because general prompt
  additions have diluted GPT-OSS before (CHG-1087 lesson). Measure on the held-out sets with both models. The
  other option is to accept this as a GPT-OSS limit and let the model choice decide.

### J3-24: "Which of its blocks…?" after a district profile, the place sometimes dropped

**Verdict: drop for now. Not built.**

- **Mechanism.** Two candidates were considered:
  - carry the previous answer's place when the model leaves "place" out of `follow_up_changes`;
  - keep asking, with the previous district offered as a button.
- **The first fails on evidence.** In 8 replays (GPT-OSS, 2026-12-18) the model kept Cuttack 8/8, yet listed
  "place" as changed in 3/8, so `follow_up_changes` is not a reliable signal.
- **The second never guesses** (it generalises), but the need is thin: the drop was seen in 2 runs and in 0 of
  these 8 replays.
- J3-24 stays a known flaky item.

### Changes already applied that the rule flags (to review next session; nothing changed yet)

**Highest risk: code infers meaning.**
- **S3 written-district scan when the plan has no area** (`_check_task`, CHG-1164). Same kind as the dropped
  CHG-1169. "Which blocks are hotter than Nagpur?" with no state would rank Nagpur's blocks; before, it asked.
  The alternatives are the same as for CHG-1169: the model's own scope slot, or a code-built question with the
  written district offered as a button.
- **S5 single number as a crossing's threshold** (`_level_numbers`, CHG-1166). "When will hot days in Nagpur
  rise sharply in the next 20 years?" would take 20 (a duration) as the level. The alternative: the model fills
  the threshold, and code checks only that the number was stated (the check that already exists); restore the
  send-back when the threshold is missing.

**Moderate risk.**
- **S6 numbers the user wrote count as allowed** (CHG-1167). An answer can repeat the user's number as if it
  were a result ("Nagpur will reach 100 days") and pass the number check. That check is now weaker for numbers
  that appear in the question. Possible approaches: allow a user's number only where the answer attributes it
  to the user, or keep the user's numbers out of result sentences. Each needs its own review.
- **S3 fuzzy place matching** (CHG-1164) reads a fact (the published name list) and discloses the match. A real
  place that is not published but is spelled close to a published one would be matched to the wrong place, with
  a visible "I read X as Y". Measure on the messy-language probe before relying on it.
- **S2 quote checks removed** (CHG-1163): the P35 watch item, and the literal-value guard added after W3-05.

**Low risk** (structural or fact-based): S1 sea-level comparison drop; S3 district-in-state-field and cross-state
lookup; S4 offered choices, unrunnable-card filter and several-named-blocks comparison; S5 kept and named
measures; CHG-1168 term routing (counter-example "What does SSP5-8.5 mean for Nagpur?" now gets Nagpur's numbers
with the scenario explained, which is disclosed).

## 9. After S6: spatial context (capability item, user decision 2026-12-17)

**Why.** Ask IRT has almost no spatial context. It matches names to places, places a site's coordinates in a block
(`sites.py`), and has a coverage note per measure. It has no neighbours, no distances, no "nearest place with a
value", and no reason why a given place is in or out of a measure's coverage. The Kolkata case shows the cost.
Kolkata has no sea-level value while Howrah, across the Hooghly, has one. The answer could only say "no value", and
it first said "not on the coast" for a port on a tidal river. A 20B model cannot work out why from what it is shown,
and should not try: the reason is a pipeline choice (the metric card's rule is units within 1 km of the coastline).
So spatial facts are code-decided data, which the model only words. That is the kind of part the 2026-12-14 review
found generalises to unseen questions.

**What to build** (offline, from the published geometry; read-only for the assistant):
1. **Neighbours.** For each district and each block, the units it touches (same level), with state. Built by a tool
   in `tools/` and published next to the geometry, with a check that the table matches the geometry it came from.
2. **Coverage reason per place and measure.** For measures with partial coverage (sea level now, WBGT coastal
   exclusions, later others), why a place has no value. For example: outside the 1 km coastal band; excluded by
   the published WBGT rule. It replaces the generic blank notes where a place-specific reason exists.
3. **Use in answers.** A blank answer names the neighbouring units that do have values, with their values, and
   says what IRT cannot tell. For example: "Kolkata is outside the coastal band used for sea-level values.
   Neighbouring Howrah and North and South 24 Parganas show about 19-20 cm of rise by 2040-2060 under very high
   emissions; IRT has no map of which land would flood." Offered as a one-tap follow-up where the answer would
   otherwise end.

**Not in scope.** Distances, elevation and river or estuary attributes; add them only when a journey needs them.

**Tests.**
- Neighbour table: symmetry, no unit listed as its own neighbour, every published unit present.
- A synthetic bundle where an inland unit's blank answer lists its coastal neighbours.
- The Kolkata question as a live check.

**Open data question (for the sea-level pipeline, not Ask IRT).** Should districts on the tidal Hooghly, such as
Kolkata, be in the coastal set? Howrah is in and Kolkata is out; the reason needs to be read from the pipeline's
coastline source.

**Wording now.** The blank note was changed on 2026-12-17 to "outside the coastal band used for sea-level rise
(values are published only for districts and blocks within 1 km of the coastline)" (`catalogue.SEA_LEVEL_BLANK_NOTE`).
