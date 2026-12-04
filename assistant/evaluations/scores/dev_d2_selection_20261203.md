# Development set: D2 selection work (2026-12-03)

Development-set runs (101 questions: tuning set 46, selection batches 30 + 25) with
`python -m tools.diagnostics.assistant_tuning_score`, GPT-OSS 20B at low reasoning, daily pilot
enabled. Development runs only; the held-out set was not run. Results files are in
`scratch/assistant_tuning/2026-12-03/` (not committed).

| Run | Code | Passed | New selection questions (55) | Needless asks | Errors | Median / p90 s |
|---|---|---|---|---|---|---|
| Baseline | `008e586` | 60 | 18 | 7 (6 task step) | 1 | 10.9 / 14.5 |
| D2 round 1 | CHG-1078..1081 | 83 | 40 | 3 | 1 | 11.6 / 15.4 |
| D2 round 2 | + descriptions aligned with rulings, daily needs a stated threshold | 85 | 42 | 1 | 3 | 11.2 / 15.2 |
| D2 round 3 | + task-step comparison check, published-hazard names | 84 | 42 | 4 | 0 | 11.2 / 14.8 |

By category, baseline -> round 3: answer without asking 3/8 -> 7/8 (8/8 in rounds 1-2); scenario
wording 2/8 -> 5/8 (7/8 in round 1); reference-period wording 2/6 -> 5/6; follow-ups 0/5 -> 4/5;
time 6/14 -> 11/14; statistic 2/7 -> 5/7; combined 2/4 -> 3/4; defaults 1/3 -> 2/3; tuning 42/46 ->
42/46.

Rounds 1-3 differ by about two questions in either direction: readings close to a decision boundary
move with any prompt change, so the work stopped at this plateau.

Remaining failures:

- metric choice (D106, D113, D114, D122, D128; D219 reads "mean" as a metric), for the metric-card
  and shortlist work (CHG-1069). Two published metrics share the label "Hot Days" (TX >= 30 C and
  TX90p), which explains part of it;
- borderline scenario and period readings that change between runs (D201, D203, D212);
- D208 needs the two-scenarios feature (ruling P3), not yet built;
- tuning questions T14, T22, T36, T38 (T22 and T38 labels await review).

Hard jargon remains in 85 of 94 answers that were not questions; the answer-writing work (CHG-1082)
addresses it.

Next held-out milestone: after CHG-1082, graded by a fresh session on both models.

## After the label review (CHG-1083)

The tuning labels were reviewed and all labels harmonised with `label_concepts.json` (rules A1-A8).
Same code as round 3 plus the 1 mm dry-day convention for daily dry spells.

| Run | Passed | Selections (questions) | Needless asks | Errors |
|---|---|---|---|---|
| Round 3, old labels | 84 | 45/55 | 4 | 0 |
| Reviewed labels | 81 | 52/61 | 3 | 1 |

The drop is the labels now checking the right thing: T33 and T34 offer numeric cutoffs in their
clarifying options (ruling R08), T39 answers "IRT's overall risk score" with unrelated metric methods,
and T41 (an external index) fails on a wrong plan. T22 (widened label) and T36 (1 mm convention) now
pass. T28 and D116 out, D106 in, are run-to-run noise. T38 still answers an observed-rainfall question
with model data; its label now marks that as a failure.

## Card contrasts and risk check (CHG-1069a)

Shortlist recall was already 83/83 when step 2 named the right family (79/83 with no family), so every
metric failure was a selection miss, not a retrieval miss. CHG-1069a added contrast wording to the
confusable cards (rain days vs amounts, warm spells vs warm nights, "the mean" in follow-ups, a TX90p
warning that it does not count hot days) and a code check: a ranking or comparison on a "risk" with no
named measure must ask first (ruling 3, R03). It also fixed a comparison default ("historical
2020-2040").

| Run | Passed | Selection accuracy (right card shortlisted) | Needless asks | Errors |
|---|---|---|---|---|
| Reviewed labels | 81 | 77/83 | 3 | 1 |
| CHG-1069a | 86 | 78/81 | 1 | 2 (D113 since fixed) |

Fixed: D114 (warm spells), D122 (hot days), D128 (rain days); T13 asks again. Card wording interacted:
two drafted heat additions flipped T13 from asking to answering (bisected), so they were dropped and the
risk check made T13 independent of wording. Still open: T28 (picks TX90p for "extreme heat days"; fails
with the original card too), D106 (asks which "hot day" because two published metrics share the label),
D219 ("mean instead", CHG-1069c).
