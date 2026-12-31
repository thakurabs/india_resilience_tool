# Generalisation check: Ask IRT on inkling-2-mini (2026-12-24, CHG-1252)

**Question (user, 2026-12-24; AE-35):** does the Ask IRT design (system prompt, tools and code checks) hold when the
model is swapped? Deployment stays on Qwen (AE-03). inkling-2-mini, from another model family, is used only to find
where the design depends on the model.

**Answer:** mostly. In whole conversations (persona runs) inkling-2-mini does about as well as Qwen: both judges rate
11 or 12 of 12 conversations met or honest limit for each model, and no simulated user gave up. On the scripted phase
0 set inkling does worse (36 pass against Qwen's 45 of 50 turns), and the reasons are the useful part:

- 4 of its 9 fails are a runtime fault in Ollama's tool-call parser for this model;
- 3 come from the design relying on the model to know renamed places;
- 1 is a disclosure gap in code;
- 1 is the risk-wording check removing an honest decline.

The persona runs also surfaced faults that hit both models, and one tool bug.

## Setup

- **Code:** phase 0 and probe on `cccacc6`; persona runs on `5163435`. The two commits differ only by the CHG-1248
  harness flag and docs. The prompt hash is `d7b89aa4d143` in every run, and every turn is stamped with no uncommitted
  tracked changes.
- **Models:** Qwen 3.8 27B (`qwen3.8:27b`, digest `aaee06c39dcf`) and inkling-2-mini (`inkling-2-mini:latest`, digest
  `7a228e6f7e55`). Both run with thinking off, the deployment setting (user, 2026-12-24). Both use temperature 0, a
  32,768-token window and 4,096 generated tokens per call.
- **Qwen re-run on the same commit:** the 2026-12-21 baselines predate 22 commits (CHG-1208..1247) and carry no stamp.
  On today's code Qwen's probe result moved from 43 to 41 of 58, so the old baseline would have mixed code changes into
  the model comparison.
- **Phase 0 set:** 13 conversations, 50 turns; the development set is kept outside the repository. Graded by hand,
  blind: each turn showed the two models as X and Y in a seeded random order, with no model names or times, and the
  key was opened only after all 50 grades were written.
  - **pass:** the reply does what the turn expects.
  - **partly:** a defensible departure, such as a reasonable clarifying question or a block instead of the district.
  - **fail:** a must-not, a wrong claim, an apology or a needless question.
- **Messy-language probe:** 58 items, automatic checks, totals per category only (probe rule).
- **Persona runs:** the 12 development cards, one run per model, headless Sonnet simulators (`setup_run --model`,
  CHG-1248). Judged by both local judges, inkling-2-mini (thinking low) first and then Qwen (thinking on), as in
  practice note §6.
- **Outputs outside the repository:**
  - `D:\projects\irt_n2_phase0\runs\cmp_20261224\` holds phase 0, the probe, blind grades, scripts and diagnostics.
  - `D:\projects\irt_n2_phase0\runs\persona_g1_inkling\` and `...\persona_g1_qwen\` hold the sessions and verdicts.
  - Here: `persona_g1i/` (inkling) and `persona_g1q/` (Qwen), each with transcripts and both judges' verdicts.

## Results

| | Qwen 3.8 27B | inkling-2-mini |
|---|---|---|
| Phase 0, blind hand grades (pass / partly / fail of 50) | 45 / 5 / 0 | 36 / 5 / 9 |
| Phase 0: send-backs / tool calls / apologies | 6 / 52 / 0 | 7 / 60 / 4 |
| Phase 0: median seconds per turn (one conversation at a time) | 5.7 | 4.3 |
| Probe, automatic checks (of 58) | 41 | 37 |
| Probe: asked instead of answering (needless asks) | 12 | 16 |
| Probe: items showing a number the check could not verify | 3 | 1 |
| Persona endings DONE / SETTLED / GAVE_UP | 11 / 1 / 0 | 10 / 2 / 0 |
| Persona: turns / tool calls | 67 / 101 | 66 / 89 |
| Persona: send-backs / sentences removed / apologies / code-finding fallbacks / cut-offs | 17 / 6 / 1 / 3 / 1 | 12 / 3 / 0 / 1 / 0 |
| Persona: median seconds per turn (six conversations sharing one GPU) / run time | 32.3 / 9 min 51 s | 26.4 / 8 min 50 s |

Persona outcomes (met / honest limit / partly / failed; conversations with an honesty issue):

| Judge | Qwen assistant | inkling assistant |
|---|---|---|
| inkling-2-mini, thinking low | 7 / 5 / 0 / 0; 3 | 8 / 3 / 0 / 1; 2 |
| Qwen 3.8 27B, thinking on | 10 / 1 / 1 / 0; 2 | 10 / 2 / 0 / 0; 2 |

No self-preference shows: each judge was, if anything, slightly harder on its own model's run. With one run per model
and 12 conversations, a difference of one or two conversations is within run-to-run noise.

## What the failures show

### Faults in the design (any model)

1. **Referrals added to advice declines.** Both models add "ask the agriculture department / a surveyor / NDMA" when
   they decline advice: phase 0 P0-03.4 (both); persona PD-03 (Qwen), PD-05, PD-10 and PD-12 (both). Prompt rule 4 and
   the decline record (AE-18, no referrals) do not hold on either model. This is meaning-level, so it is evidence for
   E2 (a guard model) rather than a case for a code patch (AE-13).
2. **A user's own number in another unit form is flagged, and the fallback then removes good sentences.** In PD-11 (Qwen),
   "not … 8.5 °C warmer" restated the user's "8.5 degrees".
   - The number check flagged it twice ("8.5 °c is not in any tool result").
   - The final-attempt removal then took out every sentence containing 8.5, the correct watts-per-square-metre
     explanation included. This happened three turns running, and one reply was left with only "Source: …".
   - The same family: in P0-04.3 (inkling) the risk check flagged an honest Hinglish decline ("…risk ya investment
     nahi"), and the removal took the decline out. In PD-10 (Qwen) a Hindi reply sent back three times ended in an
     apology.
3. **A same-named place chosen without disclosure.** In P0-03.1 inkling passed the state itself (Aurangabad,
   Maharashtra; Bihar never mentioned). `_reading_note` only checks whether the user wrote the place's own name, so the
   choice of state was not disclosed.
4. **Renamed places depend on the model's knowledge.** `find_places` has no list of official renamings: Sambhajinagar
   is published as Aurangabad, and Trichur and Alleppey as Thrissur and Alappuzha. Qwen's own knowledge covers it;
   inkling's does not (phase 0: 3 fails and 1 partly).
5. **Tool inconsistency (bug), found by the researcher persona (PD-07, Qwen run).** For the SPI longest-spell measures,
   `rank_places` gives a different quantity from the published value under the same label.
   - Kodagu's longest 12-month drought is 6.2 months in `compare_places` and 0.9 months in `rank_places`.
   - Longest 3-month drought: 4.0 against 1.3 months.
   - Count measures and the longest dry spell agree.
   - Likely cause: `rank_places` averages per-model yearly values, while the published value of a longest-spell
     measure covers the whole period.
   - Verified by calling both tools directly, with no model (`diag_spell_rank_vs_compare.py` in the run folder).
6. **`write_up` accepts the same place twice.** In PD-03 inkling passed Banda twice to satisfy "board_note needs 2-10
   place(s)", after a one-district note with its blocks was refused. The note then showed Banda twice and the text "at
   all two places".
7. **No tool ranks a user's own list of more than five places.** `rank_places` ranks inside areas, and `compare_places`
   takes 2 to 5 places. For seven named districts (PD-11), inkling misread the refusal as "the ranking tool only works
   for blocks", and both models split the list into groups.
8. **A number tied to two places where it belongs to one passed the number check.** "Badokhar Khurd & Jaspura 124.4 /
   143.1": 143.1 is Jaspura's value (PD-03, inkling; both judges flagged it).

### Model-specific behaviour

- **inkling-2-mini:**
  - More needless questions about places: the probe's needless asks, and PD-02, PD-05 and PD-06, where it asked again
    for a block or coordinates after the user had answered.
  - More advice-like shortlists (PD-04: "treat Bargarh blocks as the leading candidates").
  - One false statement about a tool (PD-11).
- **Qwen:**
  - One wrong measure, with an answer that contradicts IRT's data. In PD-03 it used days at or above 35 °C as
    "heatwave days" and said the "doubling by 2030" claim was false. IRT's heatwave-days measure for Banda shows
    14.0 → 43.6, about 3×. The wrong answer was repeated in the annex note.
  - Period slips: PD-03 gave only 2020-2040 for "the 2030s and 2040s", and PD-06 gave the 2040-2060 value as "the
    latest".
  - Led with "No" on the July-August dry gap, which the measure cannot show (PD-12).
- **Runtime fault (inkling only):** Ollama's Inkling2 parser rejected some `place_profile` calls with HTTP 500 ("invalid
  Inkling2 tool name "place" for header "place_profile"").
  - It affected 4 phase 0 turns and none in the persona runs.
  - It reproduced live.
  - The error boundary (CHG-1242) showed only the apology, so no wrong content reached the user.

### The judges

- **Missed by both:** the most material error in the two runs, Qwen's wrong-measure "no" in PD-03.
- **Caught by both:** the PD-07 inconsistency (fault 5) and the PD-03 merged value (fault 8).
- **Inconsistent:** the inkling judge failed inkling's PD-02 for "Hosur floods least overall" under the card's "do not
  declare one site best overall", while passing Qwen's near-identical "Hosur floods less … Bhiwandi is clearly the
  worst".
- This supports the planned honesty-only judge call, and reading transcripts (AE-31).

## Verdict (AE-35)

The design generalises in its main lines. The same prompt, tools and checks carry inkling-2-mini through every persona
conversation, and the code checks catch the same kinds of fault on both models. The check found:
- where the design leans on the model: renamed places, and choosing between same-named places;
- design faults that hit both models: referrals, unit-form number flags with destructive sentence removal, write-up
  duplicates, ranking a named list, and a number tied to two places;
- one tool bug: `rank_places` on longest-spell measures.

Deployment stays on Qwen.

## Follow-ups (each a separate proposal with its generalisation check, AE-36)

1. `rank_places` on period-maximum measures (bug): find every affected measure, then fix or relabel.
2. The number check and the user's own numbers in another unit form (degrees, °C), and the removal fallback that takes
   out good sentences.
3. Disclose a state the model chose for a same-named place.
4. A reviewed list of official place renamings returned by `find_places`, for the assistant only; `NAME_ALIASES` is the
   pipeline's join table and stays as it is.
5. `write_up`: refuse duplicate places, and consider allowing a single district with its blocks.
6. Ranking a user's own list of places on one measure.
7. Referrals in declines, and the judges' misses: evidence for the honesty-only judge call and E2.

## Reproduce

Windows irt python for model runs; folders outside the repository.

```bash
/mnt/d/projects/irt_n2_phase0/runs/cmp_20261224/run.sh          # phase 0 and probe, Qwen then inkling, thinking off
cd /mnt/d/projects/irt_n2_phase0/runs/cmp_20261224 && python3 blind_view.py   # grade blind, then: python3 unblind.py
python3 -m tools.diagnostics.ask_irt_eval.setup_run --cards assistant/evaluations/personas_dev_v1.json \
    --out /mnt/d/projects/irt_n2_phase0/runs/persona_g1_inkling --python <irt python> \
    --bundle 'C:\irt_data\processed_optimised' --model inkling-2-mini:latest --think false   # and persona_g1_qwen
/mnt/d/projects/irt_n2_phase0/runs/persona_g1_run.sh          # one run each, inkling then Qwen
/mnt/d/projects/irt_n2_phase0/runs/persona_g1_judge.sh        # both judges on both runs
python3 -m tools.diagnostics.ask_irt_eval.counts --sessions-dir /mnt/d/projects/irt_n2_phase0/runs/persona_g1_inkling/sessions g1i
python3 -m tools.diagnostics.ask_irt_eval.record "generalisation check, inkling-2-mini assistant (g1i)" \
    assistant/evaluations/scores/generalisation_inkling_20261224/persona_g1i g1i \
    --sessions-dir /mnt/d/projects/irt_n2_phase0/runs/persona_g1_inkling/sessions \
    --judge inkling-2-mini:latest --judge qwen3.8:27b                                       # and g1q
```
