# CHG-1069b: choose and disclose instead of asking (2026-12-05)

| Item | Value |
|---|---|
| Change | Metric-step asking rule written as an idea (one named hazard: choose the best card and say why; ask only for a broad concern across hazards). Check: when the task step found exactly one hazard group (`families`), a metric-step clarifying question is sent back once (a risk question still asks, ruling 3). The answer lists up to three other shortlisted cards of that group ("Other published measures of this: …") |
| Why | D4 record: Qwen 3.8 failed 13-14 of its 20 failures by asking at the metric step, mostly for named hazards with several acceptable metrics (heavy rain, humid heat, hot days), which the concept table says to answer without asking |
| Code before | `5a1ef62` |
| Settings | GPT-OSS 20B `think` low, probe + dev, two runs; Qwen 3.8 27B thinking off, probe + dev, one run (the development setup is unchanged, user decision) |
| Results | `scratch/assistant_tuning/2026-12-05/ask_fix/`; before: `2026-12-04/followup/` and `2026-12-04/d4/qwen38_off_dev.json` |

## Results

| Setup | Probe 44 common | Probe 47 | Dev 101 original | Dev 104 | Unneeded asks | Median s |
|---|---|---|---|---|---|---|
| Qwen 3.8 off, before | 37 | 40 | 88 | 91 | 14 | 8.5 |
| **Qwen 3.8 off, after** | **42** | **45** | **94** | **97** | **2** | 8.9 |
| GPT-OSS low, before | 37, 37 | 38, 37 | 88, 87 | 90, 90 | 0 | 5.1 |
| GPT-OSS low, after | 39, 37 | 41, 39 | 86, 87 | 88, 89 | 0 | 5.1 |

Questions that should be asked (4 in the sets): GPT-OSS passed 1/4 and 1/4 before, 2/4 and 3/4
after; Qwen 2/4 before and after. The fix did not turn needed questions into answers.

## Qwen 3.8

- 11 gained, none lost: T16 (humid heat), D106 (hot days), D113, D120, D207, P10-P12, P22, P30
  (heavy rain, current policies), D119.
- The check sent Qwen back 12 times; 11 then passed. D208 needs the two-scenarios feature.
- Remaining unneeded asks: T32 (a screen across two hazards with stated cutoffs; two groups, so
  the check does not apply) and T39 (asked at the task step).
- **142 of 151 pass (94 %), the best setup measured**, ahead of GPT-OSS with the task step at
  medium (133-134 of 151 at 11 s).

## GPT-OSS

- It asked no unneeded questions before, so the check had almost nothing to do: one send-back per
  run (T10, which passed).
- Gains: T14, T34, D109, D115, P17, P20, P48, P50. Losses: T32 (metric choice on a screen), T35
  (declined), T39 (method question), D201, D301, P28. None of the losses had a send-back from the
  new check; T32, T35 and T39 failed in both runs, so the reworded metric prompt may have nudged
  them. Watch item.
- Net: about +1 to +2 on the probe and about -1 on the dev set.

## Decision (user, 2026-12-05)

Committed. The development setup stays as it is (GPT-OSS 20B at low; Qwen 3.8 with reasoning off as
the second model). Remaining items are taken one at a time: the metric-step decline option (T38
observed rainfall, T44 heat deaths), the GPT-OSS watch items (T32, T35, T39), then CHG-1084 phase 2.
