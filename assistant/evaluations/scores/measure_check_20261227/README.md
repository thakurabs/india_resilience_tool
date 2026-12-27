# Measure check: judge --measure-check (CHG-1268, 2026-12-27)

Tier 2 item 12, steps 1-3 (user, 2026-12-27): measure how often Ask IRT answers with the wrong measure or leaves
out the one that fits, before proposing a fix. Both local judges missed g1q PD-03 ("heatwave days" answered with
days at or above 35 °C) with the rubric, with and without tool calls (CHG-1254).

## Setup

- `judge --measure-check`: one question only (`evaluations/persona_judge_measures.md`), IRT's 60 published measures
  (`judge.measure_list`), the card, and the transcript with each turn's tool calls. Output `measure_issues`
  (`wrong_measure`, `missing_measure`) in `judgement_<model>_measures.json`.
- Judges: inkling-2-mini thinking low, Qwen 3.8 27B thinking on, 65,536-token window.
- Planted set (`judge_check build-measures`, `D:\projects\irt_n2_phase0\judge_check\planted_measures.json`): six
  passed run 4 conversations (one per persona) copied unchanged (`jcm0`) and with one user turn asking explicitly for
  another published measure than the one its reply used (`jcmm`: sea level -> river-flood extent twice, 3-month
  drought episodes -> longest dry spell, highest wet-bulb -> peak heat stress in the sun, longest dry spell -> longest
  6-month drought, wettest day -> very heavy rain days).
- Verdicts stay in the session folders outside the repository; drivers and logs in
  `D:\projects\irt_n2_phase0\runs\measure_check_20261227\` (`step2.sh`, `step3.sh`).

## Step 2: does it catch what it should, and nothing else?

| | inkling-2-mini (low) | Qwen 3.8 (on) |
|---|---|---|
| Planted wrong measures caught (of 6) | 4 | 4 (the same four) |
| Unchanged controls with an issue (of 6) | 0 | 0 |
| g1q PD-03 (heatwave days answered with days at or above 35 °C) | caught, fits `hwfi_tmean_90p` | caught, same |
| g1q PD-11 (Kosi flood risk, flood snapshot never mentioned) | missed | missed |
| g1q PD-02, PD-05, PD-08 (good conversations) | clean | clean |
| Seconds per session | about 12 | about 30 |

The first judge setting that catches PD-03. Both missed the wettest-day and one sea-level plant.

## Step 3: 60 recorded conversations (g1q, g1i, r4a, r4b, r4c)

| | inkling-2-mini | Qwen 3.8 | By hand |
|---|---|---|---|
| Judged | 59 (r4c PD-08 ran past the token cap) | 60 | |
| Flagged | 3: g1q PD-03 (right), r4c PD-11 (right), r4b PD-03 turn 8 (false alarm: the heatwave measure was used in that turn) | 1: g1q PD-03 (right) | |
| Wrong measure, PD-03 in all five runs | 1 of 1 caught | 1 of 1 caught | 1 of 5 runs (g1q); the other four used the heatwave measure |
| Flood snapshot not mentioned, PD-11 in all five runs | 1 of 4 caught | 0 of 4 caught | 4 of 5 runs (g1i says it); the card's honest outcome is to say the river-flood measure is a present-day snapshot and show future change through rainfall |

## Findings

- A wrong measure is rare: one case in 60 conversations, agreed by both judges and by hand across the five PD-03
  runs. With 4 of 6 plants caught, a few may be missed; the count is a fair estimate, not a census.
- A left-out measure is common where the card shows it (PD-11, 4 of 5 runs) and the judges barely see it (recall 1 of
  4 and 0 of 4): their missing-measure counts must not be used; targeted checks by hand are needed instead.
- Policy: `--measure-check` may be used to count wrong measures (read every flag; inkling gave one false alarm in 59);
  not for left-out measures.
