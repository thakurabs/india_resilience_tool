# CHG-1087: watch-item fixes, code side only (2026-12-05)

| Item | Value |
|---|---|
| Change | A written interval within two years of a published period is that period, with a note (user ruling: "2041-2060" is 2040-2060); an unpublished interval is never demanded as the period (T36 failed every run on this); plain "tropical nights" defaults to the 25°C count, the card saying the ETCCDI standard is 20°C and unpublished (user ruling); method rule: an overall combined score is a composite index (T39); the daily answer starts with what was counted ("Counted: days with the daily minimum temperature > 27 °C, Jun, Jul, Aug, Sep"); the scorer checks a daily calculation's variable, condition and months against approved labels on T35-T37 (`expect_daily`, `daily_ok`) |
| Not included | Three task-prompt additions (season rule, daily variable meanings, longer late-period ruling). They fixed T35-T37 but together cost about four probe questions on GPT-OSS at low reasoning; removed after ablation and deferred to BL-0045 (user decision) |
| Code before | `7256cec` (CHG-1069b) |
| Results | `scratch/assistant_tuning/2026-12-05/code_fixes/`; with the prompt additions: `.../watch_fixes/`; ablation: `.../ablate/` |

## Results

| Setup | Probe 44 common | Probe 47 | Dev 101 original | Dev 104 | Errors |
|---|---|---|---|---|---|
| GPT-OSS low, CHG-1069b | 39, 37 | 41, 39 | 86, 87 | 88, 89 | 1, 1 |
| GPT-OSS low, all fixes incl. prompt additions | 33, 34 | 34, 35 | 88, 92 | 91, 94 | 1, 1 |
| **GPT-OSS low, code-side fixes (committed)** | **38, 39** | 39, 41 | **91, 87** | 94, 90 | 0, 0 |
| Qwen 3.8 off, CHG-1069b | 42 | 45 | 94 | 97 | 1 |
| **Qwen 3.8 off, code-side fixes** | **42** | 45 | **95** | 98 | 0 |

GPT-OSS gains on both runs: T32 (25°C), T33, T39 (composite score), T41, D109, D110, D301, P17,
P28. Losses: D123, D201, D212, P20, P48 (statistic and scenario wording; noise level). Qwen gains
T32 and loses nothing.

## Ablation of the task-prompt additions (GPT-OSS low, probe 44 common / tuning 46, two runs)

| Variant | Probe | Tuning |
|---|---|---|
| All additions | 33, 34 | 41, 43 |
| Without the season rule | 35, 35 | 40, 42 |
| Without the longer late-period ruling | 36, 35 | 42, 42 |
| Without the variable meanings | 34, 34 | 42, 39 |
| Without all three | 37, 38 | 42, 43 |

No single addition explains the drop; together they cost about four probe questions, mostly the
everyday statistic and scenario wording. Each fixed its target (T36, T35, T37). Reading: a longer
general task prompt dilutes a low-reasoning 20B model. Fixes for T35-T37 should be delivered where
only daily reading sees them (BL-0045).

## Daily questions now visible to the scorer

`daily_ok` (variable, condition and months as labelled): GPT-OSS 1 of 2 daily answers per run,
Qwen 2 of 3. T37's daily-maximum misreading now counts as a failure.
