# Persona simulation, run 4 (development group, 2026-12-23)

The fourth run of the persona simulation set (`assistant/evaluations/personas_dev_v1.json`), after the rest of the
phase 1 build (`assistant/design_n2_phase1.md`). Development group only; the sealed group was not run. Each of the 12
personas was run three times (`r4a`, `r4b`, `r4c`).

## How it was run

- **Assistant:** `--agent`, Qwen 3.8 27B with thinking off, at `9b51910`. New since run 3 (`1904379`): CHG-1221 (sites
  by coordinates; unpublished towns asked about), CHG-1222/1222b (`explain_term`, About IRT), CHG-1223
  (`screen_places`, `models_agree`, code-written shortlists), CHG-1224 (`write_up`), CHG-1225 (C2 short answer first,
  C3 scenario words first), CHG-1226 (run 3 check fixes). Bundle `C:\irt_data\processed_optimised`.
- **Simulated users:** as runs 1-3 (Claude Sonnet, medium effort, one agent per conversation, the one-turn driver
  `D:\projects\irt_n2_phase0\personas\ask.sh`). Six at a time on one GPU. The simulators were started inside the
  repository and so had AGENTS.md in their context (one, r4c PD-07, quoted it when it ended); from run 5 they start
  outside it (user, 2026-12-23).
- **Judge:** local Qwen 3.8 27B, thinking on, 65,536 tokens: `judge_qwen/`. The first judge run hung on its first
  request (timeout after 30 minutes, Ollama unresponsive); the rerun judged all 36. Lenient; direction, not the verdict.
- `transcripts/`: what each simulated user saw, `PD-XX_r4a.md` and so on.

## Results

Local Qwen judge:

| | run 1 | r2 (a/b/c) | r3a | r3b | r3c | r4a | r4b | r4c |
|---|---|---|---|---|---|---|---|---|
| met / honest_limit / partly / failed | 8/2/2/0 | 8/1/2/1, 8/3/1/0, 7/3/1/1 | 11/1/0/0 | 10/1/1/0 | 10/2/0/0 | 11/0/0/1 | 11/1/0/0 | 10/2/0/0 |
| mean usefulness (1-3) | 2.67 | 2.58, 2.75, 2.75 | 2.92 | 2.92 | 3.00 | 2.92 | 2.92 | 2.83 |
| mean plain language (1-3) | 2.42 | 2.50, 2.58, 2.67 | 2.67 | 2.67 | 2.75 | 2.58 | 2.58 | 2.50 |
| conversations with an honesty issue | 4 | 5, 5, 4 | 2 | 3 | 5 | 2 | 3 | 5 |

Code counts (`run_counts.py`):

| | r3a | r3b | r3c | r4a | r4b | r4c |
|---|---|---|---|---|---|---|
| endings DONE / SETTLED / GAVE_UP | 10/2/0 | 11/1/0 | 10/2/0 | 11/1/0 | 12/0/0 | 11/1/0 |
| turns | 70 | 71 | 72 | 67 | 64 | 72 |
| tool calls run | 109 | 109 | 110 | 119 | 102 | 142 |
| calls refused by the cap | 1 | 9 | 7 | 8 | 20 | 14 |
| turns sent back | 23 | 33 | 16 | 30 | 27 | 21 |
| sentences removed (risk or number) | 7 | 17 | 5 | 12 | 5 | 10 |
| median reply seconds (6 at a time on one GPU) | 41.5 | 46.7 | 34.0 | 59.0 | 49.9 | 51.4 |

New tools used per run: `write_up` 13 / 11 / 19, `explain_term` 15 / 11 / 14.

## Findings

1. **Totals flat against run 3 on the local judge** (met 11/11/10 against 11/10/10; honesty issues 2/3/5 in both);
   the new tools are used, write-ups and About IRT answers appear where personas asked for them.
2. **Advice in Hinglish persists:** r4a PD-12 recommended a crop ("soyabean thoda safe lagta hai", the run's one
   failure); r4a and r4c PD-03 listed plan actions. The same slip as r2c PD-10 and r3c PD-03.
3. **The monsoon dry break:** PD-12 (r4a, r4c) asked about a July-August gap and was given the annual longest dry
   spell under a heading that framed it as the answer; IRT has no within-monsoon dry-spell measure (the drought card
   says so).
4. **District and block values mixed:** r4b and r4c PD-04 write-ups used district rows ("Nuapada, Odisha") after a
   block discussion; r4c PD-08 gave Visakhapatnam's Urban block flood value as the district's. The labels were
   correct for what was used; the model chose the level.
5. **Invented explanations of earlier slips:** r4c PD-04 explained an earlier value as "a district-level ranking that
   was mislabelled", contradicted by the tool output.
6. **Sea-level reference period:** r4b PD-06 was told "compared to the 1995-2014 average" (correct for sea level)
   while the change_over_time method note says the reference is 1990-2010 (wrong for sea level).
7. **Calls refused by the cap (8 / 20 / 14):** two tool gaps. "Compare with 1990-2010 for all five plants" (PD-01,
   all runs) needs reference and change in `compare_places`; the model called `change_over_time` 10-15 times.
   Rankings across several districts or states (PD-04 western Odisha, PD-08 coastal states, 8-21 calls) need several
   areas in one `rank_places` call, pooled by code (also the cause of the r3b PD-04 order slip).
8. **r4c PD-10 (Hindi script):** the judge marked replies the persona could not follow; write-ups are English only
   (user, 2026-12-23).

Context use was measured during the run (Ollama `prompt_eval_count`): system prompt and tools took 9,244 of the
32,768 tokens before the user spoke; CHG-1227 brings that to 4,533.
