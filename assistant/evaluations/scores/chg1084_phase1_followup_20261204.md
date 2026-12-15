# CHG-1084 phase 1 follow-up (2026-12-04)

| Item | Value |
|---|---|
| Change | One quote cannot set two selections; in a follow-up, evidence quotes only the new message; scenario ruling reads "a middle emissions pathway"; the scorer records every send-back with its reason and check; probe swap (P16, P45, P46 → `dev_selection_batch3.json` as D301-D303; P48-P50 approved replacements) |
| Code before | `9cdd2bb` (phase 1) |
| Settings | GPT-OSS 20B `think` low, dev and probe together in one run, two runs; Qwen 3.8 27B Q4_K_M thinking off, one probe run (Qwen runs use 3.8 from 2026-12-04, user ruling) |
| Results | `scratch/assistant_tuning/2026-12-04/followup/` |

## Totals (GPT-OSS)

The probe is compared on the **44 questions common** to every version (the swap removed three and
added three).

| Set | Baseline (`1d77e44`) | Phase 1 | Follow-up |
|---|---|---|---|
| Probe, 44 common | 25, 24 | 36, 37 | **37, 37** |
| Probe, all 47 | 28, 26 | 38, 37 | 38, 37 |
| New probe questions P48-P50 | — | — | 1/3, 0/3 |
| Dev, 101 original | 84, 86 | 86, 85 | **88, 87** |
| Dev batch 3 (D301-D303) | — | — | 2/3, 3/3 |
| Median seconds per question | 5.0 | 5.4 | 5.1, 5.2 |

## Qwen 3.8 27B (probe)

| Code | Probe | 44 common | Median s | Unneeded clarifications |
|---|---|---|---|---|
| Phase 1 (`9cdd2bb`), Qwen 3.5 27B | 36/47 | — | 17.3 | 8 |
| Phase 1, Qwen 3.8 27B | 40/47 | 37/44 | 8.7 | 5 |
| Follow-up, Qwen 3.8 27B | 40/47 | 37/44 | 8.7 | 5 |

Qwen 3.8 is more accurate and twice as fast as 3.5 at the same compression (Q4_K_M). Most of its
failures are clarifying questions it did not need (the three current-policies questions among them).
It had no quote send-backs.

## Send-backs by check (first run with reasons)

| Check | Run 1 | Run 2 |
|---|---|---|
| Quote not in the question | 4 | 3 |
| One quote for two selections | 2 | 2 |
| No words behind a value | 7 | 13 |
| Contradicts the wording (old whole-question reader) | 11 | 13 |
| Other | 42 | 47 |
| **Questions with a quote-check send-back** | **9/151 (6.0 %)** | **13/151 (8.6 %)** |

- **Kill criterion** (quote send-backs on more than 10 % of questions): not met, so the quotes stay.
  On the probe alone it was 4/47 and 8/47 (8.5 % and 17 %), so the margin is thin on unfamiliar
  wording. Watch it in phase 2, which removes the old reader, so code will no longer fill values
  the model left out.
- **"Other" is mostly the explanation step:** 34 of about 45 per run are "numbers not in the result"
  in the model-written explanation, the problem CHG-1082 addresses. The rest are older metric-step
  and task-step checks (screens without cutoffs, threshold fields, impossible comparisons).

## Notes

- The moved questions (D301-D303) pass 5 of 6 after the fixes their failures motivated. They are
  development questions now and measure nothing about generalization.
- P48 and P49 (new probe questions) failed both runs and P50 one. They were not used to change the
  code. They are recorded as the probe's new baseline for those questions.
