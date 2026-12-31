# CHG-1082 design: plain answers written for the user, checked by code

Status: **decisions D1-D5 taken 2026-12-08** (§10); design approved for implementation in the phases of §9. Nothing is implemented yet. Code references are to
`5cfd398` plus CHG-1106. Capability C-04 of [docs/ask_irt_capability_map.md](../docs/ask_irt_capability_map.md),
wave 1.

## 1. Why

Answers are correct more often than they are readable. On the sealed held-out set on 2026-12-08,
22 of 26 GPT-OSS answers and 24 of 25 Qwen answers that were not clarifying questions contained
hard jargon: scenario codes, field or column names, or metric ids
(`assistant/evaluations/scores/heldout_selection_v1_milestone_20261208.md`). The 2026-12-02
baseline was 16/23 and 13/18. The evaluation protocol's plain-language criterion (1-3) was
deferred "until the code-written answer wording has been reworked" (EVALUATION_PROTOCOL.md,
CHG-1074): this change is that rework, and the district journey's exit needs an average of at
least 2.5.

What a planner sees today, from real answers on 2026-12-08 (`1d08219`, GPT-OSS 20B, low):

| Problem | Example | Written by |
|---|---|---|
| The method comes before the answer | "Indicator used: … Other published measures of this: …" opens every analysis | code (`loop.py` `_lead`) |
| Third person about the reader | "…matching the user's request for days at or above 35 °C" | model reason shown verbatim |
| Internal status words | "(draft defaults)"; "draft default, not in your question" | code (`_lead`, `context.describe`) |
| The same numbers twice | Code finding lists the leader, then the model prose lists the top five again | code + model |
| Correct but unreadable | "Their median crossing is around 2020 (the 2010-2029 average); 10-90% of these models cross between 1979 and 2048" (it does not say the level is being reached now) | code (`key_finding`) |
| Data dumps for tasks the model does not explain | `_code_summary`: "title: column value, column value; …" | code |
| Error text with field names | "block answers rank all blocks in one named state; put the state in state" | code (planner message passed to the user) |

The HANDOFF queue also lists "29.4 percentage points", raw column names and "ssp585 2020-2040" in
answers; each is reproduced before it is fixed.

## 2. Principle

The same split as CHG-1084: **the model writes, code checks facts.**

- Code builds an **answer brief**: the computed facts, each number with its unit and plain
  label, the selections in words with their honest origin (D2), and what must not be said.
- The model writes the **finding**: the answer to the question first, then the supporting
  values and what they mean.
- Code writes the **"Based on" block** (indicator, other measures, selections, caveats) from
  plain templates, so ruled wording (selection honesty, hazard not risk) is never paraphrased.
- Code checks the model's text against facts: numbers in the brief, no hard jargon, no risk or
  observation claims, comparison directions (existing checks). Regexes over the model's output
  are allowed; regexes over the user's words are not (CHG-1084 §2.1).

## 3. The visible answer

```
<Finding, model-written, 2-5 sentences>
  Lead sentence answers the question with its key number(s).
  Supporting values: comparison, range across models, coverage when it matters.
  What it means, in plain words, from the brief only (no causes, no advice).

Based on: <code-written, plain templates>
  Indicator and why (the model's reason, rewritten to second person or dropped if it fails checks).
  Other published measures you can ask for.
  Selections in words, each with its origin: from your question / IRT's reading of "…" /
  IRT's standard choice / carried over (two tiers, D2).
  Caveats that apply: hazard not risk; model estimates, not observations; flood snapshot.

<Table and chart, as now>
<Method and provenance, collapsed, code-written, as now>
```

Changes from today: the finding moves to the top; the "Based on" lines are reworded in plain
templates (no "draft default", no "the user", no codes); the code finding and the model prose
become one finding with no repetition (the code finding is the fallback only).

## 4. Answer brief (code)

One structure per answer, built after execution, stored on `Answer` (needed for re-explaining,
§6, and later for briefing summaries, C-05):

| Field | Content |
|---|---|
| `question` | The user's words |
| `task`, `place`, `level` | In words ("Nagpur district, Maharashtra"; "blocks of Nagpur district") |
| `metric` | Plain label, what it counts, unit in words ("nights above 25 °C, per year") |
| `selections` | Scenario, period, statistic in words with origin (D2 tiers) |
| `facts` | Each fact as a sentence fragment with its number(s), unit and plain label: "reference 1990-2010: 69.6 nights a year", "2040-2060: 114.7", "21 of 21 models show an increase", "blocks span 83.9 to 135.8"; derived facts computed by code (differences, spread versus model range, "already reached in the reference period by N models") |
| `allowed_numbers` | Every number the text may use, with its rounded forms |
| `must_not` | Task-specific limits: no causes, no advice, no single-year crossing headline (ruling 13), no "worst" when the order is uncertain, no observation wording |
| `register` | `standard`, or `simple` for re-explaining (§6) |

The brief carries derived facts that today's prose leaves the model to infer. Two from the district
journey: the crossing "is being reached now" (J3-14) and "the blocks differ by less than the models
disagree" (J3-05, J3-24). Code computes them; the model only phrases them.

## 5. Writing step and checks

- **Tasks:** today `EXPLAINED_TASKS` (rank, compare_places, compare_periods, threshold_crossing,
  model_agreement). Add **profile** (the most common district answer, J3-01) and **screen**.
  Daily answers keep their code text until the data track. Clarifying questions and declines
  are unchanged.
- **One call**, the same model, at the answer step's reasoning setting (`step_think`, low by
  default). At most one revision with precise reasons, then the code-written fallback, as today.
- **Checks on the model's text** (all exist except the jargon check):
  1. numbers: every number is in `allowed_numbers` (existing `_unverified`);
  2. hard jargon: no scenario codes, metric ids, master column names or data field names
     (the objective patterns of `tools/diagnostics/assistant_answer_checks.py`, moved into
     the package so runtime and scorers share them); technical terms are reported, not sent back;
  3. claims: no risk or vulnerability assertions, no observation wording (existing);
  4. comparisons: directions and quoted values match the rows (existing `analysis_claim_errors`).
- **Checks on code-written text:** the same hard-jargon check runs over the "Based on" block and
  the notes in tests, so code templates cannot reintroduce codes.

## 6. Re-explaining (journey item J3-21)

"Explain that in simple words" writes the **previous brief** again with `register: simple`
(shorter sentences, everyday words, no new numbers). No new analysis runs. The task step
recognises the request; the new field `follow_up_changes` (CHG-1084 phase 3) can carry it as a
change of register only. Same checks.

## 7. Latency

- Profile and screen answers gain one model call (about 1.2-1.5 s at low reasoning on the
  workstation, judging by today's explain step). Other analyses keep one writing call.
- The "Based on" block costs nothing (code).
- Budget: the capability map's (median within +20 % of 5.2 s, no answer above 35 s).
- **Streaming:** design CHG-1084 §6.2 rule 5 expected the answer to stream. Streamed text is
  shown before it is checked, so a failed check would replace text the user has read. Proposed
  for wave 1: no streaming of the model-written finding; the Chainlit page already shows each
  step live (CHG-1100). Revisit with a faster provider (decision D3).

## 8. Measuring it

- **Hard jargon:** zero in the dev set, paraphrase probe and district journey set answers
  (scorer counts, all public text including notes).
- **Plain language:** the graded criterion starts with this change (EVALUATION_PROTOCOL.md):
  a person or a model other than the one under test grades the district journey set; target an
  average of at least 2.5 (wave 1 exit).
- **No regressions:** dev and probe pass counts within noise on two runs; send-backs and
  explain revisions reported; latency within budget.
- **Held-out:** jargon counts at the next held-out milestone (totals only), compared with
  22/26 (GPT-OSS) and 24/25 (Qwen) on 2026-12-08.

## 9. Phases (each one commit; tests, dev, probe and journey set after each)

1. **Code-written text first.** The "Based on" block in plain templates after the finding;
   scenarios, periods and master columns in words (`catalogue.selection_words`,
   `column_words`) in findings, method notes, titles and the selection note; D4 wording; the
   hard-jargon and unit-wording checks in the package, applied to the model's explanation and,
   in tests, to all code-written text; a plain message when a question cannot be planned.
   *Built 2026-12-08.* The answer brief moved to phase 2, where it is first used.
2. **Model-written finding.** The answer brief (§4); the writing step uses it, covers profile and screen, puts
   the finding first and replaces the code finding (kept as fallback); jargon check on the
   model's text.
3. **Re-explaining** (J3-21).
4. **Later, with C-05:** the briefing summary uses the same writer and checks.

Tests (pytest): the brief carries the derived facts (crossing reached in the reference period;
spread within the model range); hard-jargon check on every code template; a scripted model that
writes a scenario code or an unlisted number is sent back once, then falls back to code text;
"Based on" lines keep the D2 origins; re-explaining adds no numbers.

Docs: `assistant/ARCHITECTURE.md` runtime flow, `README.md`, `MANIFEST.md`, `EVALUATION_PROTOCOL.md`
(graded plain language starts), `docs/HANDOFF.md`.

## 10. Decisions (user, 2026-12-08)

- **D1 Split.** The model writes the finding first; code writes the "Based on" block (indicator,
  other measures, selections with their origin, caveats) from plain templates.
- **D2 Write and check.** The model writes numbers directly; code checks each against the answer
  brief (rounded forms allowed) and sends the text back once.
- **D3 No streaming in wave 1.** The finding appears once it has passed the checks; the live steps
  cover the wait.
- **D4 Defaults approved.** SSP2-4.5 (intermediate emissions) and 2040-2060 become reviewed
  defaults (`context.REVIEWED_DEFAULTS` gains scenario and period in phase 1). Answers say
  "IRT's standard choice" instead of "draft default".
- **D5 Profile and screen** are added to the tasks whose finding the model writes.
