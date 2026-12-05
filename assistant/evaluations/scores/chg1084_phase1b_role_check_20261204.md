# CHG-1084 phase 1b: role check, measured (2026-12-04)

| Item | Value |
|---|---|
| Change measured | Blind second reading of everyday-wording quotes (`role_check.py`), in parallel with the metric step; one send-back on disagreement, then the disclosed default or a clarifying question |
| Compared with | Phase-1 follow-up (`d2e61a6`), the same sets and settings: the design's "role check on and off" comparison |
| Settings | GPT-OSS 20B `think` low, dev and probe in one run, two runs; Qwen 3.8 27B thinking off, one probe run |
| Results | `scratch/assistant_tuning/2026-12-04/phase1b/` (on), `.../followup/` (off) |

## Result: the role check does not earn its call

| | Off (follow-up) | On (phase 1b) |
|---|---|---|
| Probe, 44 common, GPT-OSS | 37, 37 | **35, 35** |
| Probe, Qwen 3.8 | 40/47 | **37/47** |
| Dev, 101 original, GPT-OSS | 88, 87 | 90, 87 |
| Median / p90 seconds, GPT-OSS | 5.1 / 6.9 | 5.5 / 7.9 |
| Role-check send-backs per run (151 questions) | — | 5, 4 |
| Questions with a quote or role send-back | 6.0 %, 8.6 % | 8.6 %, 8.6 % |

Gains: D109, D110 (partly), D115, D301, P50. Losses: P28, P35, P39, T38, D302.

## Why (traces)

- **It rarely fires.** Its main target, words quoted with no value (D108, D109), mostly does not
  occur: in D108 and P28 the model neither quoted the time words nor set a period, so there was
  nothing to read again.
- **Role taxonomy error:** P39's comparison "from the 2030s" was read as *time*, not *reference*,
  and sent back as the wrong role. An earlier period is both.
- **Partial quotes:** in D302 ("And a generation after that?") the model quoted only "after that";
  the second reading found no published value and the user was asked.
- **A wrong second reading:** T38's "since 1990" was read as 2020-2040.
- P35 failed for another reason: the model copied the prompt's example wording ("pooling all the
  models") as its quote; check 1 caught it.

## Reading

The quotes and check 2 (no words, no value) do the work in phase 1. The remaining selection
failures are mostly the model not quoting or not mapping everyday wording at all, which a check on
existing quotes cannot reach. Medium reasoning on the task step (decision D4) is the measured
lever for those.

## Version 2 (2026-12-04): stronger reader, more context

Changes: the role check ran at medium reasoning on GPT-OSS and low on Qwen 3.8 (user ruling;
Ollama advertises Qwen 3.8 levels off/low/medium/xhigh); in a follow-up it saw the earlier
question's text; a comparison could be described as a time; "no published value" or "unclear" no
longer asked the user. Results: `scratch/assistant_tuning/2026-12-04/phase1b_v2/`.

| | Off (follow-up) | Version 2 |
|---|---|---|
| Probe, 44 common, GPT-OSS | 37, 37 | 35, 35 |
| Dev, 101 original, GPT-OSS | 88, 87 | 88, 88 |
| Probe, Qwen 3.8 | 40/47 | 40/47 (no disagreements) |
| Median / p90 seconds, GPT-OSS | 5.1 / 6.9 | 5.7 / 14.6 and 16.6 |
| Median seconds, Qwen 3.8 | 8.7 | 11.2 |
| Questions with a role check (GPT-OSS) | — | 44 of 151 per run; 3 disagreements per run |

Its six disagreements: D108 ("in the long term") and P49 ("two decades past that" after "by
2050") were read correctly and fixed in both runs. D205 ("if the world acts strongly on
climate") and P12 ("if governments keep today's climate rules as they are") were read as SSP5-8.5
against the user's rulings (SSP2-4.5) and broke. The other regressions (T35, T38, D302, P28, P35)
had no disagreement; P28 and P35 failed in all four role-check runs.

**Decision (user, 2026-12-04): the role check is not adopted.** It fails the success criterion,
its own effect is about +1 question per run, and the medium-reasoning call doubles the slowest
answers. Kept: the per-call reasoning setting (`think` on `OllamaModel.chat`). Next: D4, more
reasoning on the task step itself.
