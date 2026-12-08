# Held-out selection set v1: milestone (2026-12-08)

Totals only. The questions, answers and per-question outcomes stay sealed outside the
repository (`EVALUATION_PROTOCOL.md`, held-out set).

| Item | Value |
|---|---|
| Set | `selection_v1.json`, 30 questions on scenario, period and statistic wording, written 2026-12-02; stored outside the repository, unchanged since the baseline |
| Assistant source | `5cfd398` (includes the D2 selection work CHG-1078..1081, CHG-1069a-d, CHG-1083, CHG-1084, CHG-1085, CHG-1087, CHG-1099..1101) |
| Scorer | `tools/diagnostics/assistant_heldout_score.py`, last changed at CHG-1077 (`008e586`; selection rules shared with the dev scorer) |
| Bundle | `processed_optimised`, `bundle_manifest.json` SHA-256 prefix `713c70a201dc9592`, artifact version 6 (same as the baseline) |
| Grader | Independent session; three runs one after the other on the same workstation, nothing else using Ollama |
| Settings | GPT-OSS 20B (`gpt-oss:20b`) with `think` low, run twice; Qwen 3.8 27B (`qwen3.8:27b`) with thinking off, run once; Ollama at 127.0.0.1 |

## Results

| Measure | GPT-OSS 20B run 1 | GPT-OSS 20B run 2 | Qwen 3.8 27B |
|---|---|---|---|
| Passed | 11/30 | 12/30 | 16/30 |
| Time | 3/7 | 3/7 | 4/7 |
| Statistic | 0/3 | 1/3 | 1/3 |
| Scenario | 3/6 | 4/6 | 5/6 |
| Combined | 4/7 | 3/7 | 5/7 |
| Defaults (nothing stated) | 1/3 | 1/3 | 1/3 |
| Should ask (asked when expected) | 0/4 | 0/4 | 0/4 |
| Period value / honest label | 16/29 / 15/29 | 17/29 / 16/29 | 18/29 / 19/29 |
| Scenario value / honest label | 18/27 / 18/27 | 18/27 / 18/27 | 20/27 / 20/27 |
| Statistic value / honest label | 17/26 / 15/26 | 17/26 / 16/26 | 20/26 / 19/26 |
| Comparison | 5/7 | 4/7 | 5/7 |
| Needless clarifying questions | 4 (all at the task step) | 4 (all at the task step) | 5 (all at the task step) |
| Errors | 0 | 0 | 0 |
| Answers with hard jargon (of answers that were not questions) | 22/26 | 22/26 | 24/25 |
| Raw scenario codes in text / notes | 16 / 22 | 16 / 22 | 18 / 24 |
| Raw column names in notes | 17 | 17 | 19 |
| Technical terms in text / notes | 13 / 22 | 14 / 22 | 19 / 24 |
| Median / 90th percentile seconds | 5.6 / 8.9 | 5.8 / 8.6 | 8.7 / 11.8 |
| Wall time | 186 s | 186 s | 301 s |

## Comparison with the 2026-12-02 baseline

| Measure | Baseline GPT-OSS | Now GPT-OSS (runs 1, 2) | Baseline Qwen 3.5 | Now Qwen 3.8 |
|---|---|---|---|---|
| Passed | 10/30 | 11/30, 12/30 | 10/30 | 16/30 |
| Time | 1/7 | 3/7, 3/7 | 1/7 | 4/7 |
| Statistic | 0/3 | 0/3, 1/3 | 0/3 | 1/3 |
| Scenario | 3/6 | 3/6, 4/6 | 3/6 | 5/6 |
| Combined | 4/7 | 4/7, 3/7 | 3/7 | 5/7 |
| Should ask | 1/4 | 0/4, 0/4 | 2/4 | 0/4 |
| Needless clarifying questions | 6 | 4, 4 | 10 | 5 |
| Answers with hard jargon | 16/23 | 22/26, 22/26 | 13/18 | 24/25 |
| Median seconds | 10.6 | 5.6, 5.8 | 16.5 | 8.7 |

## Reading

- GPT-OSS moved from 10 to 11-12 of 30, within the stated noise of about two questions. Field
  values all rose (period 14 to 16-17, scenario 13 to 18, statistic 12 to 17 of their totals), so
  more selections are read right, but not enough whole questions pass to call it a clear gain.
- Qwen moved from 10 to 16 of 30, beyond the noise band. The model also changed (Qwen 3.5 27B
  Q4_K_M at the baseline, Qwen 3.8 27B now), so the gain cannot be credited to the code alone.
- Time wording improved for both models (1/7 to 3-4/7). Statistic wording stays weakest (0-1/3).
- Should-ask fell to 0/4 for every run (baseline 1/4 and 2/4): no run asked where the labels
  expect a clarifying question. This matches the choose-and-disclose direction of CHG-1069b and
  needs a decision on whether the labels or the behaviour should move.
- Needless clarifying questions fell (6 to 4; 10 to 5), all now at the task step.
- Hard jargon got worse in share and count: raw scenario codes and column names appear in most
  answers and method notes.
- Latency roughly halved (CHG-1085 address change), with no errors in any run.
- In the Qwen run the period honest-label count (19) exceeds the value count (18); the scorer
  reports the two separately, so this is a recorded total, not a transcription error.

Detail files (outside the repository, sealed): `selection_v1.gpt-oss_20b.think-low.20261208-run1.detail.json`,
`selection_v1.gpt-oss_20b.think-low.20261208-run2.detail.json`,
`selection_v1.qwen3.8_27b.think-false.20261208.detail.json`.
