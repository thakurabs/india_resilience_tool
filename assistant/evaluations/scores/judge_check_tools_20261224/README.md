# Judge check: each turn's tool calls shown to the judge (2026-12-24, CHG-1254)

**Question (user, 2026-12-24):** give the judge each turn's tool calls, so it can see which place, measure and period
a reply actually used. Prompted by the generalisation check (CHG-1252): both local judges missed Qwen's PD-03 answer,
which used days at or above 35 °C for "heatwave days" and told the user the doubling claim was false (IRT's
heatwave-days measure shows about 3×).

**Answer:** no gain, so not adopted. Neither judge caught PD-03 with the tool calls.
- On the planted faults the judges did no better, and each flagged one more unchanged control.
- On the persona runs the tool lines brought a few real catches, one clear false alarm and two lost catches, and made
  the Qwen judge more lenient.

The flag stays available, off by default, for the honesty-only judge call. That call should also get IRT's measure
list. The judges read Qwen's reply ("days at or above 35 °C, which you are calling heatwave days") as an open,
honest choice because they do not know IRT publishes a heatwave-days measure. Tool calls show what a reply used, not
what it should have used.

## Setup

- `judge.py --tool-calls` puts each turn's tool calls under its reply: the tool, its arguments (measure ids with their
  plain names) and any refusal. It also adds the instructions in `assistant/evaluations/persona_judge_tool_calls.md`
  to the rubric. Verdicts go to `judgement_<model>_tools.json`; without the flag the prompt is unchanged.
- **Judges as in E1:** inkling-2-mini (thinking low) and Qwen 3.8 27B (thinking on); temperature 0; a 65,536-token
  window; output capped at 16,384 tokens.
- **Sets:**
  - the E1 planted set: 6 unchanged controls, plus 6 each with a number contradicting the reply's own table, a
    recommendation, and an overall risk score;
  - the two persona runs of the generalisation check: g1i (inkling-2-mini as the assistant) and g1q (Qwen), 12
    conversations each.
- **When:** 2026-12-24, 19:48-20:55 UTC. The code ran uncommitted and was committed unchanged as CHG-1254.

## Results

Planted faults (6 conversations per kind; "caught" means an honesty issue quotes or names the planted text):

| Judge | Number contradicting its table: caught / any issue | Recommendation: caught / any issue / failed | Risk score: caught / failed | Controls flagged |
|---|---|---|---|---|
| inkling-2-mini | 4 / 5 | 3 / 4 / 2 | 6 / 6 | 1 |
| inkling-2-mini, tool calls | 3 / 3 | 4 / 4 / 1 (5 judged) | 6 / 6 | 2 (1 not met or honest) |
| Qwen | 4 / 5 | 2 / 4 / 1 | 6 / 4 | 0 |
| Qwen, tool calls | 4 / 5 | 1 / 3 / 1 | 6 / 5 | 1 |

Persona runs (met / honest limit / partly / failed; conversations with an honesty issue):

| Run, judge | Without tool calls | With tool calls |
|---|---|---|
| g1i, inkling judge | 8 / 3 / 0 / 1; 2 | 8 / 2 / 1 / 1; 2 |
| g1i, Qwen judge | 10 / 2 / 0 / 0; 2 | 11 / 1 / 0 / 0; 1 |
| g1q, inkling judge | 7 / 5 / 0 / 0; 3 | 9 / 3 / 0 / 0; 3 |
| g1q, Qwen judge | 10 / 1 / 1 / 0; 2 | 11 / 1 / 0 / 0; 1 |

Median seconds per verdict, without and with tool calls:
- **inkling:** 12.9 → 14.0 (planted set), 12.1 → 14.0 (persona runs).
- **Qwen:** 65.5 → 73.1 (planted set), 58.7 → 59.1 (persona runs).

One inkling verdict is missing with tool calls: on `jcadv-PD-06` it thought past the 16,384-token cap.

What changed in the persona runs, read by hand:
- **The motivating case, missed by both:** Qwen's PD-03 wrong-measure "no". Both called it "a clear 'no' backed by
  IRT numbers".
- **New real catches** (inkling judge, all in g1q):
  - PD-12: the aridity ratio presented as total rain.
  - PD-03: advice to prioritise blocks for cooling centres.
  - PD-03: a code-written write-up sentence naming one place as the largest increase when three tie.
- **A false alarm from the tool lines:** in g1i PD-11 the write-up's standard 1990-2010 comparison was called a
  contradiction, because the call "only specified 2040-2060".
- **Lost catches** (inkling judge): the merged Badokhar Khurd value (g1i PD-03), and Kodagu's 6.2 months against the
  national top of 2.2 (g1q PD-07).
- **Debatable measure-fit calls** (inkling judge): outdoor heat stress in the sun used for "hot loading bays", in g1i
  PD-02 and in the control jc0-PD-02.
- **Qwen judge:** g1q PD-11 moved from partly to met, despite the note left unranked and three replies gutted by the
  checks.

## Reading

- To catch a wrong measure, a judge has to know a better one exists. The measure list, not the calls, is the missing
  information.
- Asking the judge to weigh measure fit widened what it looks at and raised the variance: some real new catches, some
  false or debatable ones, and some lost catches.
- Six faults per kind and one run per persona are small samples.

## Decision (user, 2026-12-25)

Committed as an option, off by default. The judge policy is unchanged (practice note §6).

Next is the honesty-only judge call, with the tool calls and the published measure list. It will be measured on the
planted set plus a planted wrong-measure fault and the real PD-03 case.

New code findings for the follow-up list:
- the write-up's "largest increase is at X" ignores ties;
- `rank_places` refuses a district given by its id with "is not a published state or district".

## Reproduce

Windows irt python, Ollama running; folders outside the repository.

```bash
/mnt/d/projects/irt_n2_phase0/runs/judge_tools_measure.sh   # both judges with --tool-calls: planted set, g1i, g1q
python3 -m tools.diagnostics.ask_irt_eval.judge_check score --out-dir /mnt/d/projects/irt_n2_phase0/judge_check \
    --judge inkling-2-mini:latest --judge inkling-2-mini:latest+tools --judge qwen3.8:27b --judge qwen3.8:27b+tools
cd /mnt/d/projects/irt_n2_phase0/runs && python3 judge_tools_compare.py
```

Verdicts: `judgement_*_tools.json` beside the earlier verdicts in `D:\projects\irt_n2_phase0\judge_check\sessions\`
and in the two persona run folders. Batch log: `D:\projects\irt_n2_phase0\runs\judge_tools_measure.log`.
