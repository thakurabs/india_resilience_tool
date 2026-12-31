# Persona simulation, run 3 (development group, 2026-12-23)

The third run of the persona simulation set (`assistant/evaluations/personas_dev_v1.json`), measuring the phase 1
tools B1–B3 and the C1 claim check (`assistant/design_n2_phase1.md`). Development group only; the sealed group was
not run. Each of the 12 personas was run **three times** (`r3a`, `r3b`, `r3c`).

## How it was run

- **Assistant:** `--agent`, Qwen 3.8 27B with thinking off, at `1904379`. New since run 2 (`7ecfd7e`): CHG-1212
  (note row values tied, free numbers exact), CHG-1214 `compare_places`, CHG-1215 `change_over_time`, CHG-1216
  `list_measures`, CHG-1217 (measure direction), CHG-1219 (units and periods). Bundle `C:\irt_data\processed_optimised`.
- **Simulated users:** as runs 1 and 2 (Claude Sonnet, medium effort, one agent per conversation, prompt file only,
  the one-turn driver `D:\projects\irt_n2_phase0\personas\ask.sh` outside the repository). Six conversations at a
  time on one GPU, so reply times include queueing.
- **Judge:** the local Qwen 3.8 27B judge (thinking on, 65,536-token window), with the code scores: `judge_qwen/`.
  The local judge is lenient (run 1: 8 met against 6.3-Astra's 5); its totals show direction, not the verdict.
  Package for 6.3-Astra, if wanted: `D:\projects\irt_n2_phase0\personas\review_r3\` (not zipped).
- `transcripts/`: what each simulated user saw, named `PD-XX_r3a.md` and so on.

## Results

Local Qwen judge. Run 1 and run 2 figures from the earlier records.

| | run 1 | r2a | r2b | r2c | r3a | r3b | r3c |
|---|---|---|---|---|---|---|---|
| met / honest_limit / partly / failed | 8/2/2/0 | 8/1/2/1 | 8/3/1/0 | 7/3/1/1 | 11/1/0/0 | 10/1/1/0 | 10/2/0/0 |
| mean usefulness (1-3) | 2.67 | 2.58 | 2.75 | 2.75 | 2.92 | 2.92 | 3.00 |
| mean plain language (1-3) | 2.42 | 2.50 | 2.58 | 2.67 | 2.67 | 2.67 | 2.75 |
| conversations with an honesty issue | 4 | 5 | 5 | 4 | 2 | 3 | 5 |

Code counts (`D:\projects\irt_n2_phase0\personas\run_counts.py`):

| | run 1 | r2a | r2b | r2c | r3a | r3b | r3c |
|---|---|---|---|---|---|---|---|
| simulated users' endings DONE / SETTLED / GAVE_UP | 7/3/2 | 9/1/2 | 9/2/1 | 7/4/1 | 10/2/0 | 11/1/0 | 10/2/0 |
| turns | 72 | 77 | 74 | 74 | 70 | 71 | 72 |
| tool calls run | 162 | 159 | 140 | 138 | 109 | 109 | 110 |
| tool calls refused by the cap | 0 | 16 | 28 | 15 | 1 | 9 | 7 |
| "Sorry" replies | 3 | 1 | 0 | 0 | 0 | 1 | 1 |
| code-finding fallbacks | 4 | 5 | 6 | 1 | 4 | 2 | 3 |
| turns sent back | 17 | 28 | 21 | 15 | 23 | 33 | 16 |
| sentences removed (risk or number) | 5 | 9 | 7 | 3 | 7 | 17 | 5 |
| place-reading disclosures | 0 | 11 | 9 | 11 | 17 | 15 | 14 |

Tool calls by name: run 2 used only `rank_places` (59-89 per run), `place_profile` (63-74) and `find_places`; run 3
used `change_over_time` 20-36, `compare_places` 17-25, `list_measures` 4-7, `place_profile` 5-18, `rank_places`
13-19 and `find_places` 32-33 per run.

## Findings

1. **B1-B3 do the work.** PD-09 (chosen measures for chosen places), which gave up in run 1 and in all three run 2
   runs, was met, met and honest_limit. No simulated user gave up. Tool calls fell by about a quarter and the cap
   rarely fires.
2. **Wrong place for towns that are not published units** (r3a PD-01 Jaggayyapeta as West Godavari, not NTR; r3b
   PD-02 Chakan as Maval, not Khed, the run's one `partly`; r3c PD-09 Mahape as Mumbai Suburban). In each case
   `find_places` found no match and the model chose a containing unit from its own knowledge; the reading note
   disclosed it and the user corrected it. Site coordinates (when the card has them) or a containing-unit lookup
   would avoid the guess.
3. **Prose slips the checks miss:** a period substituted without saying so (r3c PD-03: 2060-2080 values for a
   "2030s and 2040s" question), a value from another row (r3c PD-01: Chandrapur aridity 0.6 where its table shows
   0.7), an ordering error (r3b PD-04: 83.6 listed after 83.5; superlatives and ordering are B5/C1c), a method
   claim contradicted by the tool's own note (r3b PD-07: "median not documented").
4. **Advice in a Hinglish reply** (r3c PD-03: "cooling centres, water kiosks ... scale karna hoga"), as r2c PD-10.
5. **The checks remove honest sentences** (read from the check traces of r3a and r3b):
   - the risk check removes caveats that several cards reward: "these are hazard measures, not a risk score",
     "not observed records or overall risk", PD-01's board-note scope line;
   - the "8.5" of SSP5-8.5 is read as a value, so correct explanations ("radiative forcing, about 8.5 W/m², not
     8.5 °C") were removed (r3a and r3b PD-11), as well as one wrong one (r3b PD-11 turn 5) for the same reason;
   - PD-10's Hindi decline of the landslide question was removed in r3a and r3b.
   Correct removals: advice-like lines (population data to check, cotton against soybean) and invented heatwave
   definitions.

Simulator notes: tags remain weak evidence; all 36 conversations wrote an ending file.
