# Paraphrase probe v1: baseline before CHG-1084 (2026-12-04)

| Item | Value |
|---|---|
| Set | `assistant/evaluations/paraphrase_probe_v1.json` (47 questions, labels approved 2026-12-04) |
| Code | `1d77e44` (CHG-1085) |
| Settings | GPT-OSS 20B with `think` low (two runs); Qwen 3.5 27B Q4_K_M with thinking off (one run); temperature 0; Ollama at `127.0.0.1`, `OLLAMA_NUM_PARALLEL=2` |
| Results | `scratch/assistant_tuning/2026-12-04/probe/baseline_{gptoss_low_1,gptoss_low_2,qwen_off}.json` |

## Totals

| Run | Passed | Paraphrase | Concept | Negative | Follow-up | Median s | p90 s |
|---|---|---|---|---|---|---|---|
| GPT-OSS run 1 | **28/47** | 12/24 | 10/15 | 4/4 | 2/4 | 5.1 | 7.0 |
| GPT-OSS run 2 | **26/47** | 9/24 | 11/15 | 4/4 | 2/4 | 5.0 | 6.1 |
| Qwen 3.5 27B | **31/47** | 15/24 | 10/15 | 4/4 | 2/4 | 15.3 | 18.8 |

## Selection fields (value / honest label)

| Field | GPT-OSS run 1 | GPT-OSS run 2 | Qwen |
|---|---|---|---|
| Scenario | 44/47 / 44 | 44/47 / 44 | 39/47 / 37 |
| Period | 40/47 / 39 | 41/47 / 38 | 34/47 / 34 |
| Statistic | 44/47 / 41 | 44/47 / 40 | 39/47 / 38 |
| Comparison | 13/15 | 13/15 | 13/15 |

On GPT-OSS, metric choice was correct for 46 of 46 questions and the task for 44 of 46. Qwen asked
or declined instead of answering in 8 questions (kind 39/47), which accounts for most of its
selection misses.

## What fails (GPT-OSS run 1 unless stated)

- **Period set without time words:** P04, P06 (most severe scenario), P19, P21 (no action), P28,
  P32 ("eventually"). The same failure as D130/D203/D206 in the dev set.
- **Current-policies wording read as the default scenario:** P11, P12 (both runs and Qwen).
- **"Central / middle-of-the-pack model" and "averaged across models" not read as a statistic:**
  P17, P18, P35, P36, P44 (both GPT-OSS runs).
- **"Majority view" or "consensus of the models" not read as model agreement:** P22, P24.
- **Low-emission follow-up:** P47 failed on every field in both GPT-OSS runs.
- **Two later periods:** P39 comparison missed in both GPT-OSS runs.
- The tempting negatives all passed: no selection was invented for them.

## Reading

- About 9 of the 47 questions flip between the two GPT-OSS runs, the same run-to-run noise seen
  on the dev set. A CHG-1084 phase must beat the baseline on both runs, not on one.
- On the dev set, the same code scores 84-86/101 (83-85 %). On the probe it scores 26-28/47
  (55-60 %). The probe is concentrated on the hardest areas (24 of its questions reword dev
  failures), so the gap is not a pure measure of overfitting. It does confirm that wording the
  model has not been tuned on is read much less reliably, especially paraphrases (9-12/24).
- Qwen 3.5 27B reads the paraphrases better (15/24) but is three times slower and asks more often.
