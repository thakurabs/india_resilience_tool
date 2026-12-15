# Ask IRT evaluation protocol

Adopted 2026-11-24 (CHG-1012). This protocol applies to every Ask IRT score
reported after that date. It follows the direction in
[ARCHITECTURE.md](../ARCHITECTURE.md#direction-user-rulings-2026-11-24-chg-1011).

## Why this protocol exists

The ten CRAVIS reference questions (R01–R10) served as the measure of
progress and as the target for development. Changes from CHG-0976 to
CHG-0991 added phrase-matched routes and place-specific text built around
those questions and their variants. Scores rose on the fixed wording, while
paraphrases of the same requests fell through to the general planner.
The session that changed the code also graded it, and the evidence lived in
gitignored folders. This protocol separates measuring from building.

## Three question sets

| Set | Purpose | Rules |
|---|---|---|
| **Golden benchmark** (R01–R10) | Continuity with the CRAVIS comparison and the first prototype scores | Wording frozen as in [`cravis/config/probes.json`](cravis/config/probes.json). Scored at milestones only. Never used to design or debug a change. |
| **Development set** (target about 100 questions) | Day-to-day building and debugging | Each question is labelled with the expected task, the expected metric or metrics, or `should_ask` with the consequential ambiguity. Developers may iterate against it freely. |
| **Held-out set** (target about 30 questions) | Evidence that improvements generalize | Written fresh and kept sealed from development sessions. Scored blind by an independent grader. A question whose failure is used to change the code moves to the development set and is replaced. Run at milestones only (a baseline, a finished batch of work, a deployment decision, a model choice), not after every change. |

The development and held-out sets cover unfamiliar places, wording, hazards,
time windows and thresholds. They include pairs that differ by one
consequential choice, follow-up revisions, ambiguous requests, requests for
unavailable inputs, and out-of-scope requests.

The first part of the development set is
[`tuning_set.json`](tuning_set.json) (CHG-1024): 46 labelled questions used to tune
planning at low reasoning, scored with
`python -m tools.diagnostics.assistant_tuning_score`. Its labels are drafts awaiting
review. Worked examples in the planner prompts must not reuse its wording.
The selection part of the development set starts with
[`dev_selection_batch1.json`](dev_selection_batch1.json) (CHG-1075, approved 2026-12-03): 30
questions on time spans, years and decades, statistic wording and reference-period wording, each
labelled with the expected scenario, period, statistic and comparison as well as kind, task and
metrics. Its policy rulings O1-O5 (end of century, loose horizon words, horizons under a decade,
"typical model", "next 20 years") apply to every set.
[`dev_selection_batch2.json`](dev_selection_batch2.json) (CHG-1076, approved 2026-12-03) adds 25:
everyday scenario wording, questions that should be answered without a clarifying question,
follow-ups (earlier turns in `setup`) and combined selections. Its rulings P1-P3 (Paris targets,
current policies, two scenarios requested) also apply to every set. Labels record the target
behaviour, so a question needing a feature that does not exist yet (D208) fails until it is built.
The tuning-set labels were reviewed and approved on 2026-12-03 (CHG-1083), and every development
label that names a hazard concept is tagged with an entry of
[`label_concepts.json`](label_concepts.json), which fixes the acceptable metrics for that wording
(rules A1-A8) together with the asking policy (broad concern: asking acceptable; named hazard: answer)
and the comparison rule (change questions carry an expected comparison). A test keeps the labels and
the table consistent.

The first held-out part is a 30-question selection set (scenario, period, statistic) written
by a fresh session on 2026-12-02 and stored outside the repository at
`D:\projects\irt_heldout\selection_v1.json`. Development sessions do not open it or its detail
files. A grading session scores it with `python -m tools.diagnostics.assistant_heldout_score`,
which prints totals only (CHG-1072). Score records live in `assistant/evaluations/scores/`; the first is the 2026-12-02 baseline (CHG-1074). Weak categories lead to new development questions written
in the same area, not to copies of held-out wording.

A **paraphrase probe** sits between the development and held-out sets:
[`paraphrase_probe_v1.json`](paraphrase_probe_v1.json) (CHG-1086, labels approved 2026-12-04), 47
questions written to measure whether CHG-1084 generalizes. It has three kinds of question. Some
reword the dev failures. Some state the ruling concepts in words that appear neither in the
prompt's ruling table nor in its examples. Tempting negatives contain words that pull towards a
selection the user did not state ("longest", "at the pace we see now"). There are also follow-ups.
It is scored before and after each change it measures
(`assistant_tuning_score --set assistant/evaluations/paraphrase_probe_v1.json`). It is **not for
tuning**: no prompt or code edit may target an individual probe question. A probe question that has
been used to change the code moves to the development set and is replaced. On 2026-12-04 P16, P45 and P46 moved to [`dev_selection_batch3.json`](dev_selection_batch3.json) (D301-D303) after the CHG-1084 phase-1 follow-up used their failures; P48-P50 replace them.

## Guarding the golden benchmark

1. **Paraphrase rule.** Each golden question has three to five paraphrases
   with the same expected outcome. A golden question passes only when its
   paraphrases also pass. Report the golden score and the paraphrase pass
   rate together.
2. **No benchmark text in the runtime.** Assistant runtime code must not
   contain place names, wording or special cases taken from the golden or
   held-out questions. A guard test enforces this. Until that test exists,
   reviewers check it by hand.
3. **Independent grading.** The session or person who changed the code does
   not grade the result. Grades use the existing seven-criterion rubric.
4. **Milestone scoring.** Score the golden set at defined milestones, such
   as the removal of phrase routes or a model change, not after every
   change.
5. **Committed evidence.** Each scored run commits a summary to
   `assistant/evaluations/scores/`. The summary covers the prompts,
   assistant source hash, bundle manifest hash, model and settings, grades,
   and short excerpts of the answers. Full transcripts may stay in the
   ignored `cravis/runs/` folder, but the score record must not depend on
   them.

A **journey set** grades whole conversations against the capability map's waves
([`docs/ask_irt_capability_map.md`](../../docs/ask_irt_capability_map.md)). The first is
[`journey_district_v1.json`](journey_district_v1.json) (CHG-1105, approved 2026-12-08): 27 items in
seven conversations of the district officer's heat journey, the acceptance set for wave 1. Development
may run it freely, but no prompt or code change may target an individual item. Wave 1 exits when every
wave 1 item passes on two runs, no turn invents a value, plain language averages at least 2.5 and latency
stays within budget. A fresh session writes a small held-out journey set before the wave 1 milestone.
The development scorer reads its journey labels (level, place, district scope, briefing) since CHG-1108
(`assistant_tuning_score --set assistant/evaluations/journey_district_v1.json`); the baseline on 2026-12-08 at
`ad626ad` was 8 of 26 wave 1 items on two runs (GPT-OSS 20B, low).

## Plain-language criterion (CHG-1074)

Answers are written for planners, so milestone grading adds an eighth criterion,
**plain language**, on the same 1–3 scale. It is graded by a person or by a model other than
the one under test, never by the session that changed the code.

- **3:** reads naturally to a non-specialist; no codes, field names or column names; any
  technical term needed (for example SPI) is explained in a few words; numbers carry units and
  periods in words ("SSP5-8.5 (very high emissions), 2040–2060").
- **2:** understandable, but with a code, an unexplained technical term or stiff template
  wording.
- **1:** a planner would need help to read it: raw codes or column names, or field names in prose.

The scorers count objective jargon automatically (`tools/diagnostics/assistant_answer_checks.py`:
column names, metric ids, scenario codes, field names; technical terms separately) as supporting
evidence. Score records report those counts at every milestone; the graded criterion starts once
the code-written answer wording has been reworked.

## Ideal answers under the 2026-11-24 rulings

Keep the original rubric so historical scores stay comparable. Add a
**policy match** column that grades each answer against the current ideal.

| Question | Current ideal answer |
|---|---|
| R03 · Highest heat risk | One focused question about which heat concern matters, such as daytime extremes, hot nights, humid heat or outdoor work, followed by a ranking on the chosen permitted metric. No invented composite or cutoff. |
| R07 · Observed rainfall variability | Answered from the IMD observed daily series once they are restored to the daily bundle, labelled as observations. |
| R08 · Heat and drought | Ask for, or help the user choose, both cutoffs before screening. No code-chosen minimums. |
| R10 · District heat-health actions | Polite decline with the district's published hazard profile and pointers to official plans (D3 option A). No action list. |

The other questions keep their existing ideal answers, subject to the
direction rules: the assistant uses permitted published metrics with
disclosure and states its limits.

## What each scored run records

- First-turn fulfilment and completed-conversation fulfilment, separately.
- Metric choice: share of labelled questions where the chosen metric set
  matches the label, and share of `should_ask` questions where the
  assistant asked.
- Honest limits, planner usefulness and policy match.
- Latency p50 and p90 by task type, and the number of model calls.
- Model name, thinking level and context length. The scored settings must
  match the settings the CLI and Streamlit view ship with, or the
  difference is stated.

## Existing sets

- **V01–V10** (CHG-0982 to CHG-0987) are retired to the development set.
  Cuttack-specific text and a targeted fix for V04 mean they no longer
  measure generalization.
- **R01–R10** remain the golden benchmark. Scores from CHG-0991 and earlier
  stay in [the assessment](irt_vs_cravis_assessment.md) as history. They
  predate this protocol and include models that the 2026-10-19 ruling
  removes from temperature-based metrics.

## Model comparison

The deployment target is GPT-OSS 20B, with DeepSeek V4 Flash as the
fallback. Compare candidate models on the development and held-out sets
using the same prompts and the measures above, including latency. Select a
model from measured results.
