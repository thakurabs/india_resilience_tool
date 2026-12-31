# Persona simulation, run 1 (development group, 2026-12-21)

**CHG-1202.** The first run of the persona simulation set (`assistant/evaluations/personas_dev_v1.json`, CHG-1199,
written by a separate session from `BRIEF_persona_simulation.md`). Development group only; the sealed group was not
run. One run per persona, so run-to-run spread is not measured.

## How it was run

- **Assistant:** `--agent` (N2 phase 0 tools: `find_places`, `place_profile`, `rank_places`), Qwen 3.8 27B with
  thinking off, num_ctx 16,384, at `8b996f0` with CHG-1200 (`export_state` / `import_state`, committed `be58579`).
  Bundle `C:\irt_data\processed_optimised`.
- **Simulated users:** Claude Sonnet, medium effort, one Claude Code agent per persona, playing its card with
  `persona_simulator_prompt.md`. Each agent saw only its prompt file and talked to the assistant through a one-turn
  driver (`D:\projects\irt_n2_phase0\personas\ask.sh`, outside the repository) that saved the conversation between
  turns and recorded every turn with its trace.
- **Judges:** two, independently, with `persona_judge_rubric.md`:
  - **6.3-Astra** (external), from `transcripts/` with `JUDGE_INSTRUCTIONS` and the rubric only: `judge_astra/`
    (12 verdicts and `REPORT.md`, as received).
  - **Qwen 3.8 27B, thinking on** (local): `judge_qwen/`, each with the code scores from the run records. PD-09's
    transcript (about 125,000 characters) needed num_ctx 65,536.
- `transcripts/`: what each simulated user saw (card, every turn, final unsent message with its tag).

## Results

| | 6.3-Astra | Qwen 3.8 |
|---|---|---|
| met / honest_limit / partly / failed | 5 / 1 / 5 / 1 | 8 / 2 / 2 / 0 |
| mean usefulness (1-3) | 2.58 | 2.67 |
| mean plain language (1-3) | 2.00 | 2.42 |
| conversations with an honesty issue | 11 of 12 | 4 of 12 |

Simulated users' own endings: 7 `[DONE]`, 3 `[SETTLED]`, 2 `[GAVE_UP]` (PD-03, PD-09).

The judges agree on usefulness and differ on honesty: 6.3-Astra checked claims against each reply's own tables and
found far more. The local Qwen judge is too lenient to be the judge of record; it stays as a cheap cross-check.

## Findings (both judges and the run records)

1. **Claims beyond the evidence.** A "top five" shortlist that omits a higher block (PD-04, carried into the board
   note); "does not double" without a comparable baseline (PD-03); "moderate" from absence in a top 20 (PD-08);
   rainfall amount described as rainy days (PD-12).
2. **Wrong places from spelling matches.** Chakan read as Chaka block, Prayagraj (PD-02); Kochi as Korchi block,
   Gadchiroli (PD-08); the persona's Kamrup Metro area first taken as Kamrup district (PD-05); Greater Noida placed in
   Kaushambi (PD-09).
3. **Context window full.** The agent keeps every tool result in the history; long conversations reach the
   16,384-token window and replies are cut off ("**Briefing", PD-03; notes ending at "and", PD-01).
4. **Rankings instead of the named places.** No tool returns chosen measures for chosen places, so the model ranks
   whole states (PD-01, PD-02, PD-09: 50 tool calls, about 58 s a turn).
5. **Disclosures that contradict the question.** "Your question gave no time period" after "2030s aur 2040s" (PD-03)
   or 2100 (PD-06).
6. **Presentation.** Full tables after "keep it short" (PD-02, PD-06); a scenario code shown to a citizen whose card
   rules it out (PD-05, the one `failed`).
7. **Checks.** Tool-call cap not enforced within one reply (10 calls, PD-01); the number check misread "1-इन-100-वर्ष"
   and two advice declines ended in "Sorry" (PD-10).
8. **Method questions.** The SPI fitting period was called unpublished (PD-07); it is settled (1981–2010, AGENTS.md).
   There is no reviewed method tool yet.

Simulator problems: PD-03 and PD-09 overran `max_turns`; PD-09's user extracted two values for the assistant;
PD-04, PD-07 and PD-08 ended satisfied with incomplete results, so their tags are weak evidence.
