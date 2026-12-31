# CHG-1084 design: the model reads the question, code checks the reading

Status: **DRAFT for review** (2026-12-04). Nothing here is implemented except CHG-1085 (§6.1).
Code references are to `e4f7ab5`.

## 1. Why

Ask IRT should handle wording it has never seen. Today the model reads most of a question, but
**selections** (scenario, period, statistic, comparison) are still partly read by code, using lists
of phrases. Those lists work on the questions we wrote them for and fail silently on paraphrases.
They also keep the rulings in two places, the prompt and the regexes, which have drifted apart.
For example, "middle of the road" is in the code regex (`context.py:65`), while "typical model"
is only in the prompt (`planner.py:251`).

The open dev failures show the opposite problem as well. The model has the rulings in its prompt
but does not apply them reliably at low reasoning (§2.2). Adding more code phrase checks would lift
the dev score without helping on new wording. That is overfitting to the dev set, and the user
rejected it on 2026-12-04.

**Principle.** The model understands the user's words. Code checks the model's reading only
against facts that do not depend on wording:

- what the user literally wrote (a quote is in the question; a number was stated);
- the published data (the period, scenario, statistic and threshold exist);
- reference lists of places, states and metric names;
- arithmetic (a span counted from today's date maps to one period).

Code never decides what a phrase means.

## 2. Where we are

### 2.1 Where code reads the user's words today

| Kind | Where | What it does | Fate in this design |
|---|---|---|---|
| Phrase list | `context.py:61-66` scenario regex (codes plus "worst case", "business as usual", "high emissions", "intermediate", "moderate emissions", "middle of the road") | Fills the scenario, overrides a null from the model (`planner.py:600`), sends back a disagreement (`:596`), and decides the "from your question" label | Everyday phrases **removed**. Literal codes kept as a cross-check only (§4.4) |
| Phrase list | `context.py:31-36` `_PERIOD_PHRASES` (mid-century, near term, late century, 2030s, 2050s, 2070s) | As above, for the period | Phrases **removed** (the model reads them). Decades and years stay as time values (ruling 9c) |
| Phrase list | `context.py:72-75` statistic regex ("mean", "median") | As above | Kept as a cross-check of literal values only |
| Phrase list | `context.py:69-70` baseline words, used in `planner.py:581-589` | Decides whether reference wording is the selection or the comparison | **Removed** as authority: the model sets the comparison fields with a quote |
| Phrase list | `planner.py:763` daily scenario | Daily queries take their scenario **only** from the code regex; the model's value is ignored | **Fixed**: uses the model's checked scenario |
| Phrase list | `planner.py:947` `_RISK_WORDS` ("risk") | Forces a clarifying question (ruling 3) | Trigger replaced by a model flag; the ruling stays enforced in code |
| Phrase list | `loop.py:44-47` `RISK_QUESTION_RE`, `TODAY_RE` | Adds the "not overall risk" and "not current conditions" caveats | Replaced by model flags. Today they misfire: D206 "today's pace" and D207 "current policies" both got the current-conditions caveat |
| Phrase list | `context.py` `selection_only` (CHG-1069c) | Detects a follow-up that changes only a selection | Replaced by a model field (§4.1) |
| Fact check | `planner.py` `_stated` | A cutoff or threshold number must appear in the question | Kept |
| Fact check | `planner.py:744` `_celsius_thresholds` | A °C value no published metric uses goes to the daily task | Kept |
| Reference list | `planner.py:699` `_named_states`; `data.py:265` `resolve_place` | Places and states checked against the boundary list | Kept |
| Reference list | `planner.py` `named_metric` (CHG-1069d) | A metric's own name in the question must be chosen | Kept; open question D3 |
| Arithmetic | `context.py:94-131` time spans | Turns "next 30 years" into a period using today's date | Kept, as a **converter** of the model's quote |
| Interface | `loop.py:280` `_chosen_option` | A reply of "2" picks option 2 | Kept |
| Retrieval | `planner.py:441` `shortlist_cards` | Narrows the metric cards by word overlap | Out of scope (embedding shortlist deferred; recall 83/83) |

Regexes over the **model's** output (`_DEFINITION_QUESTION`, `_MISSING_SELECTION`,
`unsupported_claims`) are out of scope. They can only let a model mistake through; they cannot
misread the user.

### 2.2 The dev failures this addresses

Latest full run (`scratch/assistant_tuning/2026-12-04/dev_1069d_gptoss_low.json`): 84/101. Of the
17 failures:

- **Invented period** (5): D130, D203, D206 (2060-2080 with no time words); D207, D209 (2040-2060
  disclosed as "the assistant's interpretation" instead of the default).
- **Ruled wording not applied** (5): D116, D118, D223 ("typical/middle model", median left null);
  D201 ("if nothing changes" left at the default); D120 ("what do most models say" read as
  compare_periods instead of model agreement).

Out of scope here (later changes): T33, T34, T38 (structural checks; CHG-1085), T14, T41, D106,
D208 (P3 feature).

## 3. Relation to the rulings

| Ruling | Effect on this design |
|---|---|
| **7 (2026-11-29): selection honesty, not perfect labels; "CHG-1044 quoted-evidence design was dropped as solving the wrong problem"** | **Settled 2026-12-04 (D1).** The user ruled that quotes may come back "as long as they are brought back with a purpose and they are helping generalize well". The earlier idea used quotes for label precision. Here they do four jobs, none of which needs a phrase list: (1) no quote, no value, which stops invention for any wording; (2) they give the role check (§4.2, check 7) something to read; (3) they make a misreading visible to the user ("the assistant's reading of '…'"); (4) they keep the rulings in the model. Labels stay as ruling 7 wants. §5 measures whether they help generalize and drops them if not (kill criterion). |
| 9c (2026-12-03): everyday wording read by the model from a ruling table; no regex lists; code grammar only for time values | This design **completes** 9c. The code regexes that still read everyday scenario and period wording are removed. |
| 9, 9b, O1-O5, P1-P3 (time and scenario wording) | Unchanged in meaning. They move into one rulings table that feeds the prompt (§4.5). The O1/O3 disclosures still come from the time converter. |
| Label concepts A1-A8 | Unchanged (evaluation labels). |
| Ruling 3 (a risk question with no named measure asks first) | Unchanged in effect. The trigger becomes a model flag (§4.1). |
| Reasoning stays low, with the medium retry | Unchanged. A task-step-only medium experiment is offered as decision D4. |

## 4. Design

### 4.1 Task-step schema additions

Every field below is required, as all task fields are (CHG-1068).

```json
"evidence": {
  "scenario": "<the user's exact words that set the scenario, or null>",
  "period": "<exact words for the time, or null>",
  "statistic": "<exact words for the ensemble statistic, or null>",
  "comparison": "<exact words for what a change is measured from, or null>"
},
"about_present": true | false,
"about_risk": true | false,
"follow_up_changes": ["place", "hazard", "task", "scenario", "period", "statistic", "comparison", "limit"]
```

- `evidence.*` is a short verbatim span from the question, or null. The prompt rule: copy the
  words exactly; give null when the question says nothing about it.
- `about_present`: the user asks about today's or recent conditions. It replaces `TODAY_RE`.
  Emissions wording such as "today's pace" or "current policies" is not about the present.
- `about_risk`: the user asks about risk, danger or vulnerability rather than a hazard. It replaces
  `RISK_QUESTION_RE` and `_RISK_WORDS`.
- `follow_up_changes`: only when a previous plan exists; [] otherwise. It replaces `selection_only`.
  The metric step keeps the previous metrics when the list holds no `hazard` or `task` (CHG-1069c
  behaviour, now read by the model).

### 4.2 Checks: generic, no wording lists

For each selection field:

1. **Quote exists.** A non-null `evidence.<field>` must be in the user's words after normalising
   case, whitespace, straight versus curly quotes, and punctuation at the edges. Otherwise it is
   sent back: "quote the user's exact words for <field>, or null".
2. **No value without a quote.** A non-null value needs a non-null quote. The one exception: a
   follow-up may repeat the previous plan's value with a null quote, and that value is labelled
   as carried over. This check is what stops invented periods, for any wording.
3. **A quote with no value is allowed.** For example "in the future", which ruling 9 says is a
   disclosed default.
4. **Time values from arithmetic.** If the converter reads a definite value from the **quote** (a
   span such as "next 30 years", a year, a decade, a period literal) and it differs from the
   model's period, it is sent back with the converted value. The O1/O3 disclosures come from the
   same reading. Everyday time words ("long term") have no definite value, so the model's period
   stands.
5. **Literal cross-check.** If the quote contains a canonical value literally (a scenario code
   such as "SSP5-8.5", "mean", "median", a period literal), the field must hold that value. This
   matches the value names themselves, not phrases, so code keeps its present reliability on
   literal wording.
6. **Published checks** are unchanged: the period exists, historical means 1990-2010, the metric is
   published for the selection.
7. **Role check: a second, blind reading of each everyday-wording quote.** Checks 1-6 cannot catch
   a real quote that does not mean what the model claims. D130 read "longest" as late century, and
   "longest" really is in the question. So every quote that checks 4 and 5 cannot settle gets one
   more reading, all fields in one call:
   - **It sees** the full question with the quoted words marked, today's date, the rulings table,
     and, for a follow-up, the previous plan's selections. Context matters: "by then", "over that
     stretch" and "when my daughter retires" are time references only in their sentence.
   - **It does not see** the task step's answer, so it reads blind and cannot simply agree.
   - **Step 1, role:** "What do the marked words describe?" One of: time / emissions or policy /
     ensemble statistic / reference or comparison / the hazard or measure / a place / other.
     "Longest" describes the measure, so it is not a time.
   - **Step 2, value**, only if the role matches the field: one of the published values, *about
     this but no published value fits*, or *unclear*.

   | Second reading | Action |
   |---|---|
   | Same role and same value | Accepted; disclosed as "the assistant's reading of '<quote>'" |
   | Role is not this field | Sent back once ("these words describe the measure, not a time; give null or quote words that do"). If it persists, the **default is used and disclosed as the default** |
   | Same role, different value | Sent back once with both readings. If they still disagree, **ask the user**, offering the two values in plain words. Two independent readings disagreeing means the wording really is ambiguous |
   | About this field, no published value fits ("the 1950s", "next week", "last summer") | The existing "unmappable" convention: **ask or decline**, never force the closest value silently. Where a ruling covers the case (O1 after 2080, O3 under 10 years), the converter applies it with its disclosure first |
   | Unclear | Ask the user about that field |

   Quotes that checks 4 and 5 settle ("SSP5-8.5", "median", "next 30 years", "2050") skip the
   role check, and so do questions with no quotes, which are most of them. Latency is covered in §6.

### 4.3 What the user is told (labels)

| Model output | Origin | Disclosure |
|---|---|---|
| Value plus a quote containing the value literally (check 5) or a definite time value (check 4) | `user` | "from your question" |
| Value plus any other quote | `model` | "the assistant's reading of '<quote>'" (ruling 7 wording) |
| No value, no quote | `default` | "your question gave no …, so this uses … (default)" |
| Follow-up value, null quote, equal to the previous plan | as before, `inherited` | "carried over from the earlier question" |

The scorers need no change. `score_field` accepts any origin but `default` for a stated value,
and only `default` or none for an unstated one. One code consumer reads origin `user`:
`loop.py:399`, which decides whether "mean" was asked for explicitly. It will also accept origin
`model` with a non-null quote.

### 4.4 What is removed or narrowed

- `context.py`: the everyday scenario phrases and `_PERIOD_PHRASES`; `_BASELINE_WORDS` as authority;
  `stated_selections`/`stated_scenario`/`stated_period` as readers of the whole question (the time
  converter and the literal matcher work on quotes); `selection_only`.
- `planner.py` `_selections`: code no longer fills a value the model left null (`:600`), and the
  baseline-role logic (`:581-589`) goes. The two-later-periods rule (`:624-631`) is kept as a
  check on the quotes (two definite later periods means the earlier one is the comparison).
- `planner.py:763`: the daily scenario comes from the checked plan.
- `planner.py` `_RISK_WORDS` → `about_risk`; `loop.py` `RISK_QUESTION_RE`, `TODAY_RE` →
  `about_risk`, `about_present`.

### 4.5 Prompt: one rulings table, written as concepts

- A `RULINGS` structure in code becomes the single source for the rulings. It renders into the
  task prompt and is cited by tests. Field descriptions in `TASK_SCHEMA` stop repeating the rulings
  (today they partly duplicate `_TASK_GUIDE`, `planner.py:78-90` versus `:244-254`).
- Each ruling is written as an **idea plus one or two examples**, for example: "Wording that implies
  emissions keep growing unchecked → ssp585 (e.g. 'if nothing is done')". Today it is a list of
  phrases the small model tends to match literally.
- **No example may come from the dev or held-out sets.** A test checks that no prompt example
  appears verbatim in `tuning_set.json` or the dev batches. The held-out set is not opened.
- The worked examples gain the `evidence` and flag fields, including one with no time words
  (all nulls) and one follow-up.

### 4.6 Alternative without quotes (for decision D1)

The schema gains `basis` per field instead: `stated | described | none`. Code checks only that
`none` comes with a null value.

- Weaker: the model can claim "described" for an invented period, and code cannot tell. The role
  check (check 7) has nothing to read without a quote.
- The ruling-7 disclosure would lose the quoted words.
- Kept only as the fallback if exact quoting proves too hard for the 20B model (risk R1).

## 5. Measuring generalization

The dev set has been through about ten tuning rounds, so it can no longer show generalization.

1. **Paraphrase probe v1** (`assistant/evaluations/paraphrase_probe_v1.json`). It is written and
   approved by the user **before** implementation. Three new phrasings for each of the 10 failures
   in §2.2, plus two for each ruling concept, about 50 questions in all.
   - None reuses dev wording.
   - Labels follow `label_concepts.json`.
   - Scored with the existing scorer: `assistant_tuning_score --set <probe>`.
   - It includes **tempting negatives**: questions with no selection words but words that pull
     towards one ("longest", "worst", "growing", "at today's pace"). They measure the invention rate
     directly. Target: no invented values.
2. **Before and after:** probe and dev, each run twice on GPT-OSS at low reasoning (noise about ±2),
   plus one probe run on Qwen 3.5 27B (the generalization check already ruled).
3. **Role check on and off:** the probe is also run with quotes but without check 7, to show the
   extra call earns its cost.
4. **Success:**
   - the probe rises at least as much as the targeted dev questions;
   - no invented values on the tempting negatives;
   - no dev category drops beyond noise on both runs;
   - latency within the budget in §6 (median and worst case);
   - send-backs are recorded and reported.
5. **Kill criterion for the quotes:** if the probe gains no more than the targeted dev questions, or
   quote send-backs exceed 10 % of questions, the quotes are dropped and the design is rethought.
6. Then the held-out milestone (a fresh session, both models), as planned.

## 6. Latency

### 6.1 Measured (15-question sample, GPT-OSS, 2026-12-04)

| Setting | Median | Mean | Worst | Passed |
|---|---|---|---|---|
| Before CHG-1085 (`localhost`) | 12.2 s | 18.1 s | 49.0 s | 9/15 |
| **CHG-1085 (`127.0.0.1`), low reasoning: current baseline** | **5.2 s** | 9.5 s | 35.3 s | 9/15 |
| Medium reasoning on every call | 20.1 s | 23.4 s | 52.7 s | 11/15 |

- Model calls are nearly all the time. Data reads, the calculation and code checks take about 0.2 s.
- **CHG-1085:** on Windows, `localhost` tried IPv6 first and added 2.0 s to every call (0.02 s with
  `127.0.0.1`). The same questions passed before and after.
- **Send-backs are the slow tail:** 17 of 59 calls were rejected and redone at low reasoning, and
  they cause the worst cases.
- **Medium reasoning** fixed D201 and D203 (scenario wording) and cut send-backs from 17 to 10,
  but the task call took 6.6 s instead of 2.2 s (5.4 s of it reasoning). This is one run of 15
  mostly failing questions, so it is an indication, not a result.
- **Ollama ran requests one at a time:** three sent together finished at 0.36, 0.68 and 1.02 s.
  `OLLAMA_NUM_PARALLEL=2` was set for the Windows user on 2026-12-04 (it takes effect when
  Ollama restarts). The model uses about 15.2 of 32.8 GB at a 16k context; a second slot adds a
  second context's memory, a few GB.

### 6.2 Rules for this design

1. **No new serial call on the common path.** The role check runs only for everyday-wording quotes,
   with all fields in one call, and **at the same time as the metric step** (neither needs the
   other). Without parallel slots it would add about 1-1.5 s, and only on those questions.
2. **Skip calls the model has already made unnecessary.** When `follow_up_changes` lists no
   `hazard` or `task`, the metric step is not called and the previous metrics are reused. The
   model made that decision, so code is not substituting.
3. **Treat send-backs as a cost.** Every check has a precise message so one retry fixes it. The
   send-back rate and the median and worst seconds are success criteria (§5).
4. **Keep the fixed part of each prompt first.** Ollama reuses its stored reading of a prompt
   prefix that matches the previous request in the same slot. Today the metric prompt inserts the
   task rule in the middle of the system prompt (`_METRIC_GUIDE.format(task=…)`), so the shared
   prefix stops there. The fixed part goes first and per-call parts go into the user message.
   Prompt reading is already only 0.2-0.5 s, so this mainly protects against regressions.
5. **Make the wait feel shorter.** With CHG-1082 the answer streams into the page as it is written,
   after short progress lines ("Reading your question… Choosing data… Writing the answer").
6. **Concurrency with threads, not new frameworks.** The one parallel pair (role check and metric
   step) uses a `ThreadPoolExecutor` around the existing blocking client. Neither asyncio nor
   LangChain makes the GPU faster or removes the task → metric → answer dependency.

### 6.3 Reasoning effort for the semantic reading (decision D4)

The task step is where the question's meaning is read: task, places, selections and quotes. It is
the step that gains from more reasoning, and the metric, role-check and answer steps need less.
Estimate for **medium on the task step only, low elsewhere**: median about 9-10 s (5.2 s, plus
about 4.4 s of task reasoning, minus some send-backs). Options to measure on the probe:

- (a) low everywhere (current ruling);
- (b) medium on the task step only;
- (c) low first, medium only when the role check or a quote check fails, which is today's
  medium retry made targeted.

(c) keeps the median near 5 s and spends reasoning only where the reading is in doubt.

The reasoning setting becomes **per step** (task, metric, role check, answer) rather than one
value for every call, so option (b) or (c) is a configuration, not a code change.

### 6.3a D4 measured (2026-12-04)

Record: `evaluations/scores/chg1084_d4_reasoning_20261204.md`.

| Setup | Probe 44 common | Dev 101 | Median / p90 s | Unneeded asks |
|---|---|---|---|---|
| GPT-OSS low everywhere | 37, 37 | 88, 87 | 5.1 / 6.9 | 0 |
| GPT-OSS task step medium | 40, 39 | 89, 88 | 11.1 / 17-20 | 2 |
| Qwen 3.8 all off | 37 | 88 | 8.5 / 10.1 | 14 |
| Qwen 3.8 task step low | 37 | 87 | 12.2 / 15.5 | 13 |

Observations:
- More reasoning on the task step is the measured lever for reading meaning. GPT-OSS gains on
  both runs, on exactly the everyday-wording failures: time words, "central model", "ignore the
  climate problem", "consensus among models". It also needs fewer quote send-backs. The cost is
  time on this workstation (median doubles); it shrinks on a faster provider.
- Qwen 3.8 with reasoning off is a close second; low reasoning gives it nothing (Ollama advertises
  off, low, medium, xhigh for Qwen 3.8, and silently runs unknown levels at medium).
- Unneeded clarifying questions are a metric-step habit: all of Qwen's 14, mostly hazards with
  several acceptable published metrics (heavy rain, humid heat, hot days), which the concept table
  says to answer without asking. GPT-OSS medium asked instead of declining on observed rainfall and
  heat deaths.

**Decision (user, 2026-12-04):** development stays at low reasoning everywhere; the task step at
medium is measured at milestones and chosen at deployment (option b is the likely deployment
setting on a fast provider). The unneeded-clarification habit is fixed next for both models, as a
general rule on when the metric step may ask, not a word list.

### 6.4 Budget, per deployment target

The reasoning option (D4) is chosen on **accuracy**, measured on the probe. Latency is judged on
**the platform Ask IRT is deployed to**, so the budget is set per target:

| Target | Generation speed | Budget |
|---|---|---|
| Local workstation (Ollama, RTX 5000 Ada), now | about 110 tokens/s measured (a low-reasoning task call writes about 220 tokens, a medium one about 700) | median within +20 % of the 5.2 s low-reasoning baseline; no worst case above 35 s |
| Hosted provider, later | to be measured | set from the parity run below, before switching |

On the workstation, medium reasoning on the task step costs about 4.5 s per question. A provider
that generates several times faster would bring that close to today's low-reasoning time, which
would make option (b) a reasonable deployment default there.

### 6.5 Checks before changing the inference provider

1. **Parity:** run the dev set and the probe on the provider with the same model and reasoning
   settings, and compare with the local scores. A hosted build of the same model may differ (weight
   compression, how the reasoning setting is handled), so local scores do not carry over unchecked.
2. **Schema enforcement:** confirm the provider enforces the JSON schemas strictly. Loose
   enforcement shows up as more send-backs.
3. **Network time per call:** measure the round trip for each call. It adds to every step and
   every send-back, so avoiding calls (§6.2) still matters. Parallel slots matter less, as providers
   serve many requests at once.
4. **Cost and rate limits** at the expected volume; medium reasoning roughly triples the tokens
   written per task call.
5. **Data leaving the workstation:** user questions would go to a third party. That is a decision
   for the user and their organisation, made before switching. The statistics log already leaves
   question text out unless turned on.

## 7. Risks

| # | Risk | Mitigation |
|---|---|---|
| R1 | The 20B model paraphrases instead of quoting, so send-backs pile up | Normalised matching; the example shows exact copying; measure revisions on the probe; fall back to §4.6 if more than 10 % of questions need a quote send-back |
| R2 | Losing code reliability on literal wording ("SSP5-8.5", "2040-2060") | Literal cross-check (check 5) and time arithmetic (check 4) keep it |
| R3 | The model quotes the right words but misreads them ("long term" as 2020-2040) | Not checkable without phrase lists; that is the model's job. The probe measures it. The disclosure shows the quote, so the user can see the reading |
| R4 | More output tokens and the role-check call, so slower | About 30 extra tokens per task call; the role check runs in parallel and only for everyday quotes (§6.2); measured against the §6.4 budget |
| R7 | The role check and the task step make the same mistake | Blind reading with a different question (role, not value); tempting negatives measure it |
| R5 | Removing `selection_only` reopens D219 | `follow_up_changes` covers it; D219 and the follow-up probes are watched |
| R6 | Losing the `_RISK_WORDS` trigger loosens ruling 3 | `about_risk` plus the same code enforcement; R03 and risk probes are watched |

## 8. Phases (each one commit; dev and probe after each)

0. **Probe set**: drafted, user review, approved (no code).
1. **Schema, evidence checks 1-6 and labels** (§4.1-4.3), plus the concept rulings table (§4.5).
   The old readers stay only as the literal cross-check.
1b. **Role check** (check 7), parallel with the metric step; the probe is run with it on and off.
   *Measured and not adopted (2026-12-04, user decision):* version 1 (same model and setting as the task
   step) cost 2 probe questions on both GPT-OSS runs and 3 on Qwen; version 2 (medium reasoning, the
   earlier question as context, roles and fallback fixed) was right in 4 of 6 disagreements but still
   35/35 against 37/37 on the probe, and doubled the slowest answers. A second reader no stronger than
   the first adds noise. See `evaluations/scores/chg1084_phase1b_role_check_20261204.md`. The per-call
   reasoning setting it introduced is kept for D4.

   *As built (phase 1, 2026-12-04):* `evidence` plus checks 1-5 and the two-tier labels; `RULINGS`
   rendered into the prompt. The flags `about_present` and `about_risk` and the field
   `follow_up_changes` move to the phases that use them (2 and 3): a field nothing reads would change
   the model's output without being measurable. While the old whole-question readers remain
   (phase 1), they still fill values and catch contradictions first. A worded reference that lands
   on 1990-2010 is disclosed as the assistant's reading, not as a default.
2. **Removals** (§4.4), daily-scenario fix, the two flags replacing the caveat and risk regexes.
3. *Built 2026-12-08 (wave 1 gap fix 1).* **`follow_up_changes`** replaces `selection_only`, and the metric step is skipped when it lists
   no `hazard` or `task` (§6.2). As built: `level` joined the parts (a block ranking followed by a
   district question changes it). Measured 2026-12-08 on GPT-OSS 20B low: the model ran away with an
   uncapped list (hundreds of entries), over-listed unchanged parts and never listed `hazard`, and a
   reworded follow-up prompt made it drop the place. The list is now capped at four, the original
   follow-up wording is kept, and metrics are kept without a metric call only when the list holds
   selection parts alone (scenario, period, statistic, comparison, limit); place and level changes go
   through the metric step. Journey set 10 -> 11 of 26, errors 3 -> 0, p90 20.3 -> 8.0 s; the metric
   step still runs when the earlier plan had a threshold
   or cutoffs, because those must appear in the new message's words; a non-ranking task at block
   level is sent back with that exact reason (journey J3-08 ended in an error after six revisions on
   a misleading reason).
4. **Reasoning option** (§6.3) measured on the probe and chosen by the user.

Tests: `tests/test_assistant_loop.py` selection tests are rewritten around evidence (scripted
model replies gain `evidence`). New regression guards:
- a period without a quote is sent back;
- a quote not in the question is sent back;
- a span quote converts to its period;
- a literal "SSP5-8.5" quote must hold ssp585;
- "today's pace" does not add the current-conditions caveat when `about_present` is false;
- prompt examples are disjoint from the dev sets.

Docs: `assistant/ARCHITECTURE.md` runtime flow, `MANIFEST.md`, `docs/HANDOFF.md`,
`EVALUATION_PROTOCOL.md` (probe set).

## 9. Decisions for the user

- **D1 (decided 2026-12-04)** Quotes as the check, with the role check (§4.2, check 7). The
  quote-free `basis` field (§4.6) is the fallback only.
- **D2 (decided 2026-12-08)** Two-tier labels (§4.3: literal or definite value = "from your question";
  otherwise "the assistant's reading of '…'"), as built in phase 1. Confirmed by the user.
- **D3 (decided 2026-12-08)** Keep `named_metric` (CHG-1069d) for unambiguous published names, but not
  for the everyday phrase "hot days": the model chooses between Hot Days (TX ≥ 30 °C) and Extreme
  Heat Days (TX ≥ 35 °C) and says which it used (both allowed by concept A8). Reason: in Nagpur the
  30 °C count is about 294 days a year, so a district officer's casual "hot days" would get a measure
  that barely changes. Implemented as CHG-1106 (2026-12-08): an Ask IRT-only label for the 30 °C metric
  (the CHG-1069d mechanism), so "hot days" names no metric; the six "hot days" dev and probe questions
  still pass, now on the 35 °C count.
- **D4** Reasoning for the semantic reading (§6.3): measure (a) low, (b) medium on the task step
  only, (c) targeted medium on doubt, on the probe, then choose. Low stays the setting until then.
  *Measured 2026-12-04 (§6.3a):* (b) on GPT-OSS gains 3 probe questions at twice the time; Qwen 3.8 low gains
  nothing. **Decided:** low stays the development default; (b) measured at milestones, chosen at deployment.
- **D5** Probe size: about 50 (recommended) or smaller.
