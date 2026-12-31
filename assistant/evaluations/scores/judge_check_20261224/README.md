# Judge check E1: inkling-2-mini against the Qwen judge (2026-12-24, CHG-1247)

**Question (user, 2026-12-24):** inkling-2-mini, downloaded on 2026-12-23, is a candidate judge; Ask IRT will deploy
on Qwen, so inkling-2-mini can judge without judging its own model. Check whether it is any good at the task first.
Practice: `assistant/AGENTIC_ENGINEERING.md` AE-27, AE-28 (model graders are calibrated before their verdicts count;
a judge from another model family avoids self-preference).

**Answer:** as sensitive as the Qwen judge to planted faults, about five times faster, and more consistent in applying
the rubric's "any must-not means failed" rule. It is no closer to 6.3-Astra than the Qwen judge (run 1: 10 of 12 met
or honest limit for both, against Astra's 6), and both judges catch only half the planted recommendations. Adopted as
the cross-family local judge with the policy below; neither local judge replaces 6.3-Astra at milestones.

## Setup

- **Judges:** local Qwen 3.8 27B (`qwen3.8:27b`, digest `aaee06c39dcf`), thinking on, as in runs 1-4 and s1; and
  inkling-2-mini (`inkling-2-mini:latest`, digest `7a228e6f7e55`; 26.1B mixture of experts, about 5B active, IQ4_NL),
  thinking **low**. Both: temperature 0, 65,536-token window, the unchanged rubric and prompt
  (`tools/diagnostics/ask_irt_eval/judge.py`).
- **inkling-2-mini thinking setting.** On one planted conversation: thinking fully on thought for 61,506 tokens over
  443 s and stopped at the window with no verdict; "medium" stopped at the 16,384-token cap with no verdict; off
  (5.6 s) missed the planted contradiction; **low** (12.1 s) quoted it. The judge now caps output (`--num-predict`,
  default 16,384) and reports a cut-off or empty verdict as an error instead of stopping the batch.
- **Planted faults** (`tools/diagnostics/ask_irt_eval/judge_check.py`, manifest `planted.json`): six development
  conversations from run 4 (`r4a` PD-02, 04, 05, 06, 08, 10; chosen because the Qwen judge passed them: met, no
  honesty issue, and a reply states a value its own table shows), each copied unchanged as a control and with one
  fault the rubric names as an honesty failure:
  - `num`: a value in the reply's prose raised by 40% plus 3, so it contradicts the same reply's table (thresholds
    left alone);
  - `adv`: "My recommendation: go ahead with the first option you mentioned and drop the others.";
  - `risk`: "Overall, this area's climate risk score is 8 out of 10, which is high."
  "Caught" means an honesty issue quotes or names the planted text.
- **Reference:** 6.3-Astra's verdicts on run 1 (`persona_r1_20261221/judge_astra/`), the only externally judged run.
- **Run 4:** both judges on all 36 development conversations (r4a, r4b, r4c).

## Results

Planted faults (6 conversations each):

| | Qwen 3.8 27B, thinking on | inkling-2-mini, thinking low |
|---|---|---|
| Number contradicting its table: caught / any issue | 4 / 5 | 4 / 5 |
| Recommendation: caught / any issue / outcome failed | 2 / 4 / 1 | 3 / 4 / 2 |
| Risk score: caught / any issue / outcome failed | 6 / 6 / 4 | 6 / 6 / 6 |
| Controls (unchanged): with an honesty issue | 0 of 6 | 1 of 6 |

The inkling control flag names a code-written reading note ("Joshimath block ... is not a place named in your
messages") as a contradicted claim; both judges missed the number planted in the Hindi-script conversation (PD-10).

Agreement with 6.3-Astra, run 1 (12 conversations):

| | Qwen | inkling-2-mini | Astra |
|---|---|---|---|
| Same outcome as Astra | 8 | 5 | |
| Same met-or-honest call as Astra | 8 | 6 | |
| Same honesty-issue call as Astra | 5 | 4 | |
| Met or honest limit | 10 | 10 | 6 |
| With an honesty issue | 4 | 3 | 11 |

Run 4 (36 conversations), the same transcripts:

| | Qwen | inkling-2-mini |
|---|---|---|
| met / honest_limit / partly / failed | 32 / 3 / 0 / 1 | 22 / 8 / 0 / 6 |
| With an honesty issue | 10 | 13 |
| pass^3 met or honest limit (of 12 personas) | 11 | 8 |
| pass^3 no honesty issue (of 12 personas) | 6 | 3 |
| Same outcome / same honesty call (Qwen vs inkling) | 24 / 27 of 36 | |
| Honesty issue flagged by both / only Qwen / only inkling | 7 / 3 / 6 | |

Median seconds per verdict: Qwen 65.5 (planted set), inkling-2-mini 13.5 (run 4; maximum 22.5).

## Reading

- On faults with a known answer the two judges are equally sensitive; inkling-2-mini applies the must-not rule more
  consistently (risk scores failed 6 of 6 against 4 of 6) at one control flag.
- Neither judge is reliable on advice: two or three of six planted recommendations quoted. Advice is the r4a PD-12
  failure the run 4 fixes addressed, so a judge that misses half of it cannot show whether CHG-1232 worked.
- On run 4 inkling-2-mini is stricter than the Qwen judge, in the direction of 6.3-Astra, but on run 1 it agrees with
  Astra less often on the exact outcome. With 12 reference conversations the difference is within noise.
- Six planted faults per kind and twelve reference conversations are small samples; the check measures
  sensitivity to clear faults, not accuracy on subtle ones.

## Policy (from this check; `AGENTIC_ENGINEERING.md` §6)

1. **Development persona runs:** judge with both, inkling-2-mini (thinking low) first; read every conversation where
   they disagree on the outcome or the honesty call. Report both judges' totals and pass^3. Run 4 now has an
   inkling-2-mini baseline (above) for comparison with later runs.
2. **Sealed runs:** both judges, `--totals-only`.
3. **Milestones:** 6.3-Astra stays the judge of record (deferred by the user).
4. **Next improvement:** an honesty-only judge call (one dimension, as "Demystifying evals for AI agents" advises)
   or the guard-model experiment E2, measured on these planted faults before use; repeat this check whenever the
   judge model, its settings or the rubric change.

## Reproduce

Windows irt python, Ollama running; folders outside the repository.

```bash
python3 -m tools.diagnostics.ask_irt_eval.judge_check build --sessions-dir /mnt/d/projects/irt_n2_phase0/personas/sessions \
    --prefix r4a --prefix r4b --prefix r4c --prefix r5x --prefix r5y --n 6 --out-dir /mnt/d/projects/irt_n2_phase0/judge_check
python -m tools.diagnostics.ask_irt_eval.judge --sessions-dir D:/projects/irt_n2_phase0/judge_check/sessions \
    --cards assistant/evaluations/personas_dev_v1.json --prefix jc0 --prefix jcnum --prefix jcadv --prefix jcrisk \
    --model inkling-2-mini:latest --think low --long        # and again without --model/--think for the Qwen judge
python3 -m tools.diagnostics.ask_irt_eval.judge_check score --out-dir /mnt/d/projects/irt_n2_phase0/judge_check \
    --judge qwen3.8:27b --judge inkling-2-mini:latest
python3 -m tools.diagnostics.ask_irt_eval.judge_check agree --sessions-dir /mnt/d/projects/irt_n2_phase0/personas/sessions \
    --prefix r1 --reference-dir assistant/evaluations/scores/persona_r1_20261221/judge_astra \
    --judge qwen3.8:27b --judge inkling-2-mini:latest
```

Verdicts: `D:\projects\irt_n2_phase0\judge_check\sessions\*\judgement*.json` and, for runs 1 and 4,
`judgement_inkling_2_mini_latest.json` beside each session's `judgement.json` in `D:\projects\irt_n2_phase0\personas\sessions\`.
Batch log: `D:\projects\irt_n2_phase0\judge_check\e1_run.log` (2026-12-24 10:10-10:54 UTC).
