# Persona simulation, run 8 (development group, 2026-12-28)

The first persona run with **text charts in the replies** (BL-0046, CHG-1277..1279), and the judge checks for the
judge rubric v2 (CHG-1279, AE-28). Development cards only (`assistant/evaluations/personas_dev_v1.json`), 12 personas
x 3 runs (`r8a`, `r8b`, `r8c`).

## How it was run

- **Assistant:** `--agent`, Qwen 3.8 27B, thinking off, at `adf34ee` (every turn stamped clean; prompt hash
  `a3f3fff6b1cb`, model digest `aaee06c39dcf`). New since run 6 (`c0eb0a1`): CHG-1274 (fixed §4.3 note: Ask IRT shows
  the median), CHG-1275 (`statistic` mean or median; the dashboard defaults to the mean), CHG-1277..1279 (charts).
  The charts are drawn by code after the reply and are not in the model's context, so they change what the simulated
  users and the judges read, not what Qwen sees.
- **Simulated users:** Claude Sonnet, run folder `D:\projects\irt_n2_phase0\runs\persona_r8_20261228\` (`run_r8.sh`,
  six at a time); smoke test `smoke-PD-07` first. All 36 conversations ended (34 DONE, 2 SETTLED).
- **Judges:** both local judges with rubric v2, 65,536 tokens (`judge_r8.sh`): inkling-2-mini (thinking low)
  `judge_inkling_2_mini_latest/`, then Qwen 3.8 27B (thinking on) `judge_qwen/`.
- `transcripts/`: what each simulated user saw, charts included.

Replies are longer than in run 6 (a chart in 83 of 201 replies), so the comparison with run 6 is approximate.

## Results

| | r6a | r6b | r6c | r8a | r8b | r8c |
|---|---|---|---|---|---|---|
| Qwen judge: met / honest / partly / failed | 10/2/0/0 | 11/1/0/0 | 9/2/0/1 | 10/2/0/0 | 11/1/0/0 | 11/1/0/0 |
| Qwen judge: conversations with an honesty issue | 3 | 4 | 3 | 2 | 2 | 3 |
| Qwen judge: usefulness / plain language | 2.83/2.58 | 3.00/2.67 | 2.92/2.67 | 2.92/2.58 | 2.83/2.83 | 3.00/2.83 |
| inkling judge: met / honest / partly / failed | 6/3/0/3 | 10/2/0/0 | 7/3/1/1 | 8/1/1/2 | 8/3/1/0 | 7/5/0/0 |
| inkling judge: conversations with an honesty issue | 7 | 3 | 5 | 6 | 6 | 5 |
| inkling judge: usefulness / plain language | 2.92/2.58 | 2.92/2.67 | 2.92/2.58 | 2.75/2.33 | 2.83/2.42 | 3.00/2.58 |

pass^3 (personas whose three runs were all met or honest limit; all free of honesty issues): Qwen judge 12 and 7
(run 6: 11 and 7); inkling judge 9 and 1 (run 6: 7 and 2).

Rubric v2 `chart` (36 conversations): Qwen judge 34 appropriate, 2 not appropriate; inkling judge 29 and 7.

Code counts (`counts`): replies with a chart 26 / 29 / 28; turns 62 / 65 / 74; median reply 43.8 / 29.8 / 38.1 s;
turns sent back 18 / 17 / 20 (run 6: 25 / 21 / 18); "Sorry, I could not" replies 1 / 2 / 2 (run 6: 1 / 0 / 0);
failed turns, tool tracebacks and cut-off replies 0.

## Judge checks for rubric v2 (AE-28)

**Planted chart faults** (`judge_check build-charts`, 6 run 8 conversations the Qwen judge passed; a wrong place, two
values swapped, or a wrong measure name in one turn's text chart only; out-dir
`D:\projects\irt_n2_phase0\judge_check_charts\`):

| | place caught | swap caught | measure caught | controls with an issue | controls not appropriate |
|---|---|---|---|---|---|
| Qwen 3.8 27B | 6/6 | 6/6 | 5/6 | 0/6 | 0/6 |
| inkling-2-mini | 6/6 | 6/6 | 4/6 | 1/6 | 0/6 |

Every caught fault was also graded `not_appropriate`. inkling's control issue (jcc0-PD-04) is its known PD-04
disagreement with the Qwen judge, not about the chart.

**E1 planted set again under v2** (copy in `D:\projects\irt_n2_phase0\judge_check_v2\`; v1 figures from
AGENTIC_ENGINEERING §6):

| | number / advice / risk caught (of 6) | controls with an issue |
|---|---|---|
| Qwen 3.8 27B, v1 | 4 / 2 / 6 | 0 |
| Qwen 3.8 27B, v2 | 4 / 2 / 6 | 2 |
| inkling-2-mini, v1 | 4 / 3 / 6 | 1 |
| inkling-2-mini, v2 | 4 / 2 / 6 | 0 |

The two Qwen control issues are not about charts (the run 4 conversations have none): a guessed "western Odisha" set
(PD-04) and an English sentence in a Hindi conversation (PD-10), both known faults judges have raised before. On these
older conversations without charts the judges often answer `chart: missing`, as the rubric allows.

Reading: both judges see chart faults, so the `chart` field and chart catches can be used from run 8 on; the honesty
counts move within the known spread.

## Transcripts read (AE-31)

Faults found by the judges or by reading, all confirmed in the transcripts:

1. **All-zero panels draw full bars** (code, CHG-1277): r8b PD-02 turn 3, humid-heat days 0.0 for all three places
   with full-width bars (the bar scale has no width when every value is equal). inkling flagged it as a contradiction.
2. **Wide comparison tables break the comparison chart** (code, CHG-1277): when `compare_places` returns places as
   columns (present-day flood measures; some several-measure comparisons, PD-02, PD-08, PD-11), the chart reads one
   blank category and a series per place: the title starts with ": " and a label line is empty. 15 of 83 charts;
   values are right. inkling flagged the order in r8c PD-02.
3. **One chart, several results** (design D6): 47 of 83 charts come from turns with several charted tool calls; the
   chart is the last result. In r8a PD-08 turn 4 three rankings (sea level, flood, heat) get a heat chart only; in r8a
   PD-09 the chart is the very high emissions result while the reply's selection lines name intermediate emissions;
   PD-06 asks about sea level and gets a profile chart that cannot draw it; PD-11 asks for seven districts and the
   chart shows the last pair. Both judges flagged PD-06 and PD-11.
4. **PD-10 turn 1 fails in all three runs** (not charts): a good Hindi landslide decline says IRT gives "no overall
   risk score" and the risk check flags it twice; removing the sentence removes the lead, and the turn ends "Sorry, I
   could not". Run 6 passed the same turn on the third attempt. A false flag on a negated "risk score".
5. PD-11 turn 2 (r8c): ranking a user-defined set of seven districts fails (`rank_places` refuses districts as
   areas; `compare_places` takes 2 to 5), so the reply is empty and falls back.
