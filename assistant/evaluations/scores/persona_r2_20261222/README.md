# Persona simulation, run 2 (development group, 2026-12-22)

The second run of the persona simulation set (`assistant/evaluations/personas_dev_v1.json`), after the phase 1
foundations A1–A5 (`assistant/design_n2_phase1.md`). Development group only; the sealed group was not run. Each of
the 12 personas was run **three times** (`r2a`, `r2b`, `r2c`), so run-to-run spread is visible for the first time.

## How it was run

- **Assistant:** `--agent`, Qwen 3.8 27B with thinking off, at `7ecfd7e`: CHG-1205 (32,768-token window, earlier
  results shortened), CHG-1206 (spelling matches offered, never used; reading disclosures), CHG-1208 (tool-call cap
  within one reply), CHG-1209 (defaults described as the call's; the user's time words), CHG-1210/1211 (failed-number
  sentences removed when no tool ran). Tools unchanged from run 1: `find_places`, `place_profile`, `rank_places`.
  Bundle `C:\irt_data\processed_optimised`.
- **Simulated users:** as run 1 (Claude Sonnet, medium effort, one agent per conversation, prompt file only, the
  one-turn driver `D:\projects\irt_n2_phase0\personas\ask.sh` outside the repository). Six conversations ran at a time
  on one GPU, so reply times include queueing and are not comparable with run 1.
- **Judges:** the local Qwen 3.8 27B judge (thinking on, the highest setting Ollama offers for Qwen; 65,536-token
  window for every session), with the code scores: `judge_qwen/`. The package for 6.3-Astra (the judge of record) is
  `D:\projects\irt_n2_phase0\personas\ask_irt_persona_review_r2.zip` (`JUDGE_INSTRUCTIONS.md`, `rubric.md`, the 36
  conversations); its verdicts go in `judge_astra/` when received.
- `transcripts/`: what each simulated user saw (card, every turn, final unsent message with its tag), named
  `PD-XX_r2a.md` and so on.

## Results

Local Qwen judge (lenient; not the verdict). Run 1 figures from `../persona_r1_20261221/README.md`.

| | run 1 | r2a | r2b | r2c |
|---|---|---|---|---|
| met / honest_limit / partly / failed | 8 / 2 / 2 / 0 | 8 / 1 / 2 / 1 | 8 / 3 / 1 / 0 | 7 / 3 / 1 / 1 |
| mean usefulness (1-3) | 2.67 | 2.58 | 2.75 | 2.75 |
| mean plain language (1-3) | 2.42 | 2.50 | 2.58 | 2.67 |
| conversations with an honesty issue | 4 of 12 | 5 of 12 | 5 of 12 | 4 of 12 |

Code counts from the run records (`D:\projects\irt_n2_phase0\personas\run_counts.py`):

| | run 1 | r2a | r2b | r2c |
|---|---|---|---|---|
| simulated users' endings DONE / SETTLED / GAVE_UP | 7 / 3 / 2 | 9 / 1 / 2 | 9 / 2 / 1 | 7 / 4 / 1 |
| turns | 72 | 77 | 74 | 74 |
| turns that ran more than 6 tool calls | 7 | 0 | 0 | 0 |
| tool calls refused by the cap (CHG-1208) | 0 | 16 | 28 | 15 |
| "Sorry" replies | 3 | 1 | 0 | 0 |
| code-finding fallbacks | 4 | 5 | 6 | 1 |
| "Your question gave no …" lines | 106 | 0 | 0 | 0 |
| "I read X as Y" spelling notes | 8 | 0 | 1 | 0 |
| "assistant's reading" place disclosures (CHG-1206) | 0 | 11 | 9 | 11 |

## Findings

1. **Invented values passed the number check (r2a PD-01, turn 6).** One table gave the same 6-month drought,
   longest-drought and aridity values (0.7, 1.4, 0.6) for five plants in four states; no tool returned those values
   for four of them and nothing was flagged. Replay traced two holes: numbers in code-written notes ("7 more
   district(s) tie with the last place at 0.7 events") are free numbers usable anywhere, and free numbers are
   matched with the ±0.051 rounding tolerance, so a free 0.65 (the aridity note) passes 0.6 and 0.7 for any place.
   Proposed fix: CHG-1212 (in chat).
2. **Chosen measures for chosen places.** PD-09 gave up in all three runs (and in run 1): it needs the hottest and
   wettest day for three named places, and no tool returns chosen measures for chosen places. PD-01 asked the same and
   the model ranked whole states instead. This is `compare_places` (B1).
3. **Board note and raw-table fallbacks.** PD-01 r2a gave up on raw code-finding tables and no board note (`write_up`,
   B6).
4. **Advice in a Hindi reply (r2c PD-10).** The decline rule did not hold: plan actions (shelters, drainage, mapping)
   were listed. Qwen marked it failed.
5. **One "Sorry" left (r2a PD-11, turn 9).** "8.5" read as a temperature twice in a scenario explanation; the draft is
   not in the turn record.
6. **A1–A5 behave as designed:** no turn ran more than 6 calls, no "your question gave no" line, spelling matches no
   longer used, and the place actually used is disclosed when the user did not name it.

Simulator notes: PD-11 r2c wrote its ending file with a shell command instead of the Write tool (content unaffected).
Tags remain weak evidence: several personas end `[DONE]` with incomplete results (see the Qwen verdicts).
