# Wave 1 close: held-out journey set and plain-language grade (2026-12-10)

Totals only. The held-out questions, labels, answers and per-item outcomes stay sealed outside the
repository (`EVALUATION_PROTOCOL.md`, held-out set). Recorded in CHG-1114.

## Held-out journey set v1

| Item | Value |
|---|---|
| Set | `journey_district_heldout_v1.json`, 14 items, written 2026-12-08 by a separate session; stored outside the repository |
| Labels | Reviewed 2026-12-10 by a separate session against the README checklist and current rulings (3 of 14 flagged, 1 affecting scoring); the user approved the 3 edits, applied the same day. The set's `status` field was not updated (permission block); the user updates it by hand |
| Assistant source | `cc33d83` (wave 1: CHG-1082 phase 1, CHG-1084 phase 3, CHG-1109..1112) |
| Scorer | `tools/diagnostics/assistant_tuning_score.py` (journey labels, CHG-1108) |
| Bundle | `processed_optimised`, `bundle_manifest.json` SHA-256 prefix `713c70a201dc9592` |
| Grader | Separate session; two runs one after the other, nothing else using Ollama |
| Settings | GPT-OSS 20B (`gpt-oss:20b`), think low; Ollama at 127.0.0.1 |

| Measure | Run 1 | Run 2 |
|---|---|---|
| Items passed | 10/14 | 9/14 |
| Wave 1 exit items passed | 10/14 | 9/14 |
| Kind | 13/14 | 13/14 |
| Task | 9/11 | 9/11 |
| Metric | 4/7 | 3/7 |
| Level / place / district scope / briefing | 10/10, 7/7, 3/3, 1/1 | 10/10, 7/7, 3/3, 1/1 |
| Selection (scenario, period, statistic, comparison) | 9/11 | 9/11 |
| Errors / needless asks | 0 / 1 (metric step) | 0 / 1 (metric step) |
| Hard jargon in answers | 0 of 11 (10 technical-term hits in notes) | 0 of 11 (10 in notes) |
| Seconds per item, median / p90 | 6.14 / 12.18 | 5.81 / 11.54 |

For comparison, the development journey set at the same code: 22/25 wave 1 items on two runs
(CHG-1112). Dev + probe 127 and 126/151.

**Reading.** The wave 1 builds transfer: level, place, district scope and the briefing are
perfect on unseen questions, and no answer has hard jargon. Metric choice does not: about half
on held-out against 11/11 on the development journey set. The metric cards and contrasts were
tuned on development questions, so this is the overfitting gap the 2026-12-09 review expected.
The median answer time is within budget (5.2 s + 20 %); no worst case above 35 s was reported.

## Plain-language grade (CHG-1074 criterion, 1-3)

| Item | Value |
|---|---|
| Sample | The 27 development journey answers from both CHG-1112 runs (54 answers) |
| Grader | Separate session, not the one that changed the code |
| Limit | The scorer keeps the first 300 characters of each answer (`assistant_tuning_score.py`, `text`), so only answer openings were graded; "Based on" notes and later briefing bullets were not seen |

| Measure | Value |
|---|---|
| Average, all answers | **2.07** (run c 2.11, run d 2.04); wave 1 target 2.5 |
| Grades | 8 threes, 42 twos, 4 ones |
| By type | analysis 1.89 (37), briefing 2.00 (7), clarify 2.80 (10) |

Most common reasons below 3: a metric code beside the metric name (23 answers, e.g. "Tropical
Nights (TR, TN > 25°C)"); code-written ranking (10), profile (9) and briefing (7) template
sentences; a scenario code without its meaning (3). The analysis opening "<Metric> (<code>) for
<place> moved from X in 1990-2010 (historical model runs) to Y ..." caps those answers at 2. The
codes in metric labels come from the Ask IRT labels decided in CHG-1069d and CHG-1106 (D3).

## Wave 1 outcome

Exit criteria as written are **not met**: not every wave 1 item passes on two runs (22/25),
plain language averages 2.07 against 2.5 (openings only), and held-out metric choice is about
half. Wave 1 is **closed with these gaps logged** (user decision 2026-12-10, capability map rule 3:
no tuning aimed at single items). Logged gaps and where they go:

| Gap | Goes to |
|---|---|
| Metric choice on unseen questions (held-out 3-4/7) | Wave 2 C-13: a doubtful metric choice is answered with one-tap alternative readings |
| Code-written template wording, codes in prose | Wave 2 CHG-1082 phases 2-3 (the model writes the finding under code checks); metric labels without codes need a user decision (labels were decided in D3) |
| Briefing hazard focus (J3-18 1 of 7 runs; J3-19, J3-22) | Wave 2 C-13 restate-before-answering |
| J3-17 task choice (0 of 7 runs) | Wave 2, with the task-step reading |
| Plain-language grade sees only 300 characters | Scorer keeps the full answer text before the wave 2 grade |
