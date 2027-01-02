# Persona simulation, run 10 (development group, 2027-01-01)

The development round after the fixes of the Ask IRT code review (`docs/diagnostics/ask_irt_agent_review_20261229.md`),
CHG-1332 to CHG-1353. Development cards only (`assistant/evaluations/personas_dev_v1.json`), 12 personas x 3 runs (`r10a`,
`r10b`, `r10c`).

## How it was run

- **Assistant:** `--agent`, Qwen 3.8 27B, thinking off, at `74925da` (every turn stamped clean; prompt hash `3de38f1fe5c8`,
  model digest `aaee06c39dcf`). New since run 8 (`adf34ee`), among others: B1 to B6, B10, B12, B15, B32, B39, B41 (CHG-1313
  to CHG-1329); U3, B17 in part, B48, ten places in a comparison, B42, B3 and B43 (CHG-1332 to CHG-1347); B36, B40 in part,
  B8, B23 and B49 (CHG-1349 to CHG-1353). Data: the two faulty climate models removed from 36 metrics (CHG-1331).
- **Simulated users:** Claude Sonnet, run folder `D:\projects\irt_n2_phase0\runs\persona_r10_20270101\` (`run_r10.sh`, six
  at a time); smoke test `smoke-PD-05` first. All 36 conversations ended (34 DONE, 2 SETTLED).
- **Judges:** both local judges with rubric v2, 65,536 tokens (`run_r10.sh`): inkling-2-mini (thinking low)
  `judge_inkling_2_mini_latest/`, then Qwen 3.8 27B (thinking on) `judge_qwen/`.
- `transcripts/`: what each simulated user saw, charts included.

## Results

| | r8a | r8b | r8c | r10a | r10b | r10c |
|---|---|---|---|---|---|---|
| Qwen judge: met / honest / partly / failed | 10/2/0/0 | 11/1/0/0 | 11/1/0/0 | 11/1/0/0 | 10/2/0/0 | 10/2/0/0 |
| Qwen judge: conversations with an honesty issue | 2 | 2 | 3 | 2 | 3 | 5 |
| Qwen judge: usefulness / plain language | 2.92/2.58 | 2.83/2.83 | 3.00/2.83 | 3.00/2.92 | 3.00/2.58 | 3.00/2.50 |
| inkling judge: met / honest / partly / failed | 8/1/1/2 | 8/3/1/0 | 7/5/0/0 | 6/4/1/1 | 6/5/0/1 | 7/4/1/0 |
| inkling judge: conversations with an honesty issue | 6 | 6 | 5 | 3 | 3 | 4 |
| inkling judge: usefulness / plain language | 2.75/2.33 | 2.83/2.42 | 3.00/2.58 | 2.83/2.50 | 2.92/2.42 | 2.92/2.42 |

pass^3 (personas whose three runs were all met or honest limit; all free of honesty issues): Qwen judge 12 and 7 (run 8:
12 and 7); inkling judge 9 and 7 (run 8: 9 and 1).

Rubric v2 `chart` (36 conversations): 35 appropriate and 1 not appropriate, for each judge (run 8: Qwen 34 and 2, inkling
29 and 7).

Code counts (`counts`), run 10 against run 8 (sum of three runs): turns 202 (201); median reply 36.6 / 33.8 / 39.3 s (43.8 /
29.8 / 38.1); tool calls 337 (401); turns sent back 25 (55); sentences removed 5 (13); replies replaced by code's findings 0
(16); "Sorry, I could not" replies 0 (5); calls refused by the six-call cap 3 (5); failed turns, tool tracebacks and cut-off
replies 0 (0). Charts shown 131 in 79 replies (83 in 83: since CHG-1282 a reply can carry up to three); 6 left out by the cap.
The three runs took 31 minutes (run 8: 35).

## Reading

The code's own faults are gone from the counts: no reply was replaced by code's findings or ended in "Sorry", and half as many
turns were sent back. The judges' totals stay where run 8 left them, and the honesty issues they find are the model's words,
which the number check does not read. Every Qwen-judge issue and every conversation where the judges disagree (15) was read:

- **Advice (AE-18), missed by the Qwen judge:** PD-03 r10a and r10b: after a block ranking, "cover all 8 blocks; if you must
  prioritise, Bisanda, Kamasin, Baberu, Tindwari first" for cooling centres. The later explicit requests were declined
  correctly. The inkling judge flagged both.
- **Direction of a lower-is-worse measure:** PD-01 r10a and r10c call a rise in the aridity ratio "the largest worsening",
  although the note says that a lower value is drier.
- **Sizes in words:** "roughly half" for 0.46 against 0.61 to 0.69 (PD-01 r10c); "within a day" for a spread of 13 days
  (PD-04 r10a); "21 more blocks sit at 0.9" where the table lists 25 (PD-04 r10c); Supaul 58.2 listed before Katihar 58.7
  (PD-11 r10c).
- **One decimal for small values (review B50):** "the top 20 blocks are all within 0.1 months" (PD-04 r10b) is the ranking's
  own finding: months in 3-month drought lie at 1.6 to 1.8, and a spread of about 0.14 rounds to 0.1 while the table shows 1.6
  and 1.8. The drought-episode counts at one decimal make a 22-way tie at 0.9 (PD-04 r10c).
- **A write-up that cannot change:** PD-01 r10a twice says the note now includes the selection basis and a third measure,
  but `write_up` takes two measures and no free text, so the note was the same.
- **Other:** a block value called the district's (PD-03 r10c); "pichli reply mein kuch numbers galat the" and then none
  were (PD-03 r10b); a screen of four districts one at a time, then "the only ones meeting both cutoffs" and "24 models"
  (PD-04 r10c), to be checked.

Not yet done: the planted chart checks (`judge_check build-charts`) were not repeated; the judges' chart verdicts rest on the
run 8 check.
