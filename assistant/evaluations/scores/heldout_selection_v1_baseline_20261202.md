# Held-out selection set v1: baseline (2026-12-02)

Totals only. The questions, answers and per-question outcomes stay sealed outside the
repository (`EVALUATION_PROTOCOL.md`, held-out set).

| Item | Value |
|---|---|
| Set | `selection_v1.json`, 30 questions on scenario, period and statistic wording, written 2026-12-02 by a fresh session; stored outside the repository |
| Assistant source | `70a789d` (Ask IRT code unchanged since CHG-1068) |
| Scorer | `tools/diagnostics/assistant_heldout_score.py` at CHG-1073 (`748c2dd`) |
| Bundle | `processed_optimised`, `bundle_manifest.json` SHA-256 prefix `713c70a201dc9592`, schema version 6 |
| Grader | Independent session; ran both models one after the other on the same workstation |
| Settings | GPT-OSS 20B with `think` low; Qwen 3.5 27B (Q4_K_M) with thinking off; temperature 0; Ollama |

## Results

| Measure | GPT-OSS 20B | Qwen 3.5 27B |
|---|---|---|
| Passed | 10/30 | 10/30 |
| Time | 1/7 | 1/7 |
| Statistic | 0/3 | 0/3 |
| Scenario | 3/6 | 3/6 |
| Combined | 4/7 | 3/7 |
| Defaults (nothing stated) | 1/3 | 1/3 |
| Should ask | 1/4 | 2/4 |
| Period value / honest label | 14/29 / 14/29 | 12/29 / 12/29 |
| Scenario value / honest label | 13/27 / 13/27 | 12/27 / 12/27 |
| Statistic value / honest label | 12/26 / 12/26 | 11/26 / 10/26 |
| Comparison | 4/7 | 3/7 |
| Needless clarifying questions | 6 (all at the task step) | 10 (7 task, 3 metric) |
| Errors | 1 (plan rejected after revisions) | 0 |
| Answers with hard jargon (of answers that were not questions) | 16/23 | 13/18 |
| Raw scenario codes in text / notes | 9 / 15 | 5 / 13 |
| Raw column names in notes | 9 | 6 |
| Technical terms in text / notes | 9 / 15 | 7 / 13 |
| Median / 90th percentile seconds | 10.6 / 16.9 | 16.5 / 23.4 |
| Wall time | 329 s | 499 s |

Category and field counts were identical in a first grading earlier the same day with the
CHG-1072 scorer; this record uses the second run, which adds the step and jargon breakdown.

## Reading

- Both models score the same on questions neither was tuned on, so the weakness is in how
  Ask IRT reads selections, not a fit to one model. On the development tuning set the same code
  scored 43/46 (GPT-OSS) and 41/46 (Qwen), which overstated performance on new wording.
- Needless clarifying questions come almost entirely from the task step: the model judged
  selection wording too vague to plan. Each one fails every field of that question.
- Time spans, named years and decades, and statistic wording other than "mean" and "median"
  are the weakest areas.
- Hard jargon comes mainly from code-written text: raw scenario codes and master column names
  in the method note.
- The GPT-OSS error was a plan rejected because code read reference-period wording as the
  selection while the model read a later scenario and period. That question moves to the
  development set if its failure is used to change the code (protocol rule), and the grader
  writes a replacement.

Next milestone: rerun after the D2 selection work, with the same scorer and settings.
