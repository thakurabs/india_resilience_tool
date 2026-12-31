# Wave 2: held-out conversation set grade (2026-12-12)

Totals only. The held-out questions, labels, answers and per-item outcomes stay sealed outside the
repository (`EVALUATION_PROTOCOL.md`, held-out set).

## Held-out conversation set wave 2 v1

| Item | Value |
|---|---|
| Set | `conversation_wave2_heldout_v1.json`, 18 items, written by a separate session (CHG-1117); labels approved by the user 2026-12-10 after a separate-session review; stored outside the repository |
| Assistant source | `941e0a0` (wave 2: CHG-1144..1148), pinned worktree |
| Scorer | `tools/diagnostics/assistant_tuning_score.py` at `941e0a0` |
| Bundle | `processed_optimised`, `bundle_manifest.json` SHA-256 prefix `713c70a201dc9592` |
| Grader | Separate session; two runs one after the other, nothing else using Ollama |
| Settings | GPT-OSS 20B (`gpt-oss:20b`), think low; Ollama at 127.0.0.1 |

| Measure | Run 1 | Run 2 |
|---|---|---|
| Items passed | 9/18 | 9/18 |
| Wave 2 exit items passed | 9/18 | 9/18 |
| By C-13 mode: clear | 3/3 | 3/3 |
| By C-13 mode: goal only | 2/7 | 2/7 |
| By C-13 mode: partly clear | 2/2 | 2/2 |
| By C-13 mode: not need-finding | 2/6 | 2/6 |
| Kind | 13/18 | 13/18 |
| Task | 12/13 | 12/13 |
| Metric | 7/8 | 8/8 |
| Level / place / district scope | 10/10, 5/5, 3/3 | 11/11, 6/6, 3/3 |
| Selection (all fields right) | 8/14 | 8/14 |
| Selection by field: scenario, period, statistic, comparison | 10/14, 8/14, 10/14, 1/1 | 11/14, 8/14, 11/14, 1/1 |
| Wave 2 check: mode | 11/18 | 12/18 |
| Wave 2 checks: questions, no codes, disclosure | 9/9, 18/18, 5/5 | 9/9, 18/18, 6/6 |
| Wave 2 checks: alternatives, decline, explanation | 2/3, 1/2, 1/2 | 2/3, 1/2, 1/2 |
| Wave 2 checks: options, places, settled, same metrics | 1/1, 2/2, 1/1, 1/1 | 1/1, 2/2, 1/1, 1/1 |
| Wave 2 checks: register, same numbers | 1/1, 0/1 | 0/1, 0/1 |
| Errors / needless asks | 0 / 2 (place 1, task 1) | 0 / 2 (place 1, task 1) |
| Hard jargon in answers | 0 of 15 (3 technical-term hits in text, 9 in notes) | 0 of 15 (3 in text, 10 in notes) |
| Bracketed metric codes in answer text | 0 | 0 |
| Seconds per item, median / p90 | 5.82 / 8.28 | 5.87 / 10.01 |

The same 9 items failed on both runs. Most failures are the mode check (7 items run 1, 6 run 2)
and kind (5 items each run); the two failing items without a mode failure miss the same-numbers
or decline check.

For comparison, the development wave 2 set at the same code: 36/43 and 38/43 (clear 6/7 and 7/7,
goal only 12/17 and 13/17, partly clear 5/6 and 6/6, not need-finding 13/13 and 12/13).

**Reading.** On unseen conversations the result is 9/18 on both runs, about half, against 84-88 %
on the development wave 2 set. Clear and partly clear questions transfer (5/5 on both runs, as
on development). Goal-only questions fall from about 75 % to 2/7, mostly on the mode check: the
assistant does not answer them in the mode the labels expect. Questions outside need-finding
fall from 12-13/13 to 2/6, mostly on kind and mode, with selection (period most often) failing
alongside. Level, place, scope and metric choice hold up, no answer carries a metric code or hard
jargon, and the median answer time stays near 6 s. As on the wave 1 held-out journey set, the gap
between development and held-out results points to tuning that fitted the development questions.
