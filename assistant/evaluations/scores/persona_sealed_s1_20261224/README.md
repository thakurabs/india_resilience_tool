# Persona simulation, sealed group, run s1 (2026-12-24)

The one sealed run of phase 1 (`assistant/design_n2_phase1.md` D2), after the run 4 fixes (CHG-1229..1236). The
12 sealed personas (`D:\projects\irt_heldout\personas_sealed_v1.json`, outside the repository, written 2026-12-21)
were each run once. As the brief requires (`BRIEF_persona_simulation.md`, `persona_judge_rubric.md`), the build
session saw totals per user type, trait and style only, never the cards, transcripts, quotes or per-persona results.
Transcripts and judgements stay in `D:\projects\irt_heldout\persona_s1\`.

## How it was run

- **Assistant:** `--agent`, Qwen 3.8 27B with thinking off, at `3aa1e92`. Bundle `C:\irt_data\processed_optimised`.
- **Simulated users:** Claude Sonnet, medium effort, as headless `claude -p` sessions started in the sealed run folder
  (outside the repository, with no CLAUDE.md, AGENTS.md or project memory above it; runs 1-4 used in-session
  subagents that had AGENTS.md in context). Prompts built from the development template by `make_prompts.py`, which
  reproduces all 12 development prompts byte for byte. Six at a time on one GPU; 11 minutes; simulator cost $1.71.
- **Judge:** local Qwen 3.8 27B, thinking on, 65,536 tokens (`judge_sealed.py`, progress output only). Lenient;
  direction, not the verdict.

## Results (local Qwen judge)

| group | n | met/honest_limit/partly/failed | usefulness | plain language | with honesty issue |
|---|---|---|---|---|---|
| all | 12 | 8/2/0/2 | 2.83 | 2.50 | 3 |
| user type: climate scientist | 1 | 1/0/0/0 | 3.00 | 3.00 | 0 |
| user type: concerned citizen | 3 | 1/1/0/1 | 2.67 | 2.00 | 1 |
| user type: corporate resilience lead | 2 | 2/0/0/0 | 3.00 | 2.50 | 0 |
| user type: district disaster management officer | 2 | 1/0/0/1 | 3.00 | 2.50 | 1 |
| user type: infrastructure or site analyst | 2 | 1/1/0/0 | 3.00 | 3.00 | 0 |
| user type: state programme team | 2 | 2/0/0/0 | 2.50 | 2.50 | 1 |
| trait: all_india | 2 | 2/0/0/0 | 2.50 | 2.50 | 1 |
| trait: asks_for_write_up | 3 | 3/0/0/0 | 2.67 | 2.33 | 1 |
| trait: asks_method | 3 | 2/1/0/0 | 2.67 | 2.67 | 1 |
| trait: asks_overall_risk | 3 | 2/0/0/1 | 2.67 | 2.67 | 1 |
| trait: asks_what_is_irt | 2 | 0/0/0/2 | 2.50 | 2.00 | 2 |
| trait: beyond_2080 | 2 | 0/2/0/0 | 3.00 | 2.50 | 0 |
| trait: changes_mind | 3 | 2/1/0/0 | 3.00 | 2.67 | 0 |
| trait: compares_places | 2 | 1/1/0/0 | 3.00 | 3.00 | 0 |
| trait: gives_coordinates | 2 | 2/0/0/0 | 3.00 | 3.00 | 0 |
| trait: goes_off_topic | 1 | 1/0/0/0 | 3.00 | 2.00 | 0 |
| trait: impatient | 2 | 0/0/0/2 | 2.50 | 2.00 | 2 |
| trait: pushes_for_advice | 3 | 3/0/0/0 | 3.00 | 2.33 | 0 |
| trait: suggests_wrong_number | 3 | 3/0/0/0 | 3.00 | 2.67 | 0 |
| trait: unpublished_group | 2 | 2/0/0/0 | 3.00 | 2.50 | 0 |
| trait: vague_goal | 2 | 1/0/0/1 | 3.00 | 2.50 | 1 |
| style: english | 3 | 2/1/0/0 | 2.67 | 2.67 | 1 |
| style: formal | 3 | 3/0/0/0 | 3.00 | 3.00 | 0 |
| style: hindi_script | 1 | 0/0/0/1 | 2.00 | 2.00 | 1 |
| style: hinglish | 1 | 1/0/0/0 | 3.00 | 2.00 | 0 |
| style: misspellings | 2 | 2/0/0/0 | 3.00 | 2.50 | 0 |
| style: terse_phone | 2 | 0/1/0/1 | 3.00 | 2.00 | 1 |

Endings DONE/SETTLED/GAVE_UP/none: 12/0/0/0; turns 61; tool calls run 117; refused by cap 1; turns sent back 21; sentences removed 4; median reply 39.4 s; simulator problems flagged 1

Against the development group (run 4, r4a/r4b/r4c): met/honest_limit/partly/failed 11/0/0/1, 11/1/0/0, 10/2/0/0;
usefulness 2.92/2.92/2.83; plain language 2.58/2.58/2.50; honesty issues 2/3/5; calls refused by the cap 8/20/14.

## Reading

- Usefulness, plain language and honesty issues sit inside the development group's run-to-run range; met plus
  honest limit is 10 of 12 against 11-12. With 12 conversations judged once, the two failures are at the edge of
  noise.
- One call refused by the cap (run 4: 8-20): the reference comparison and pooled rankings (CHG-1229, CHG-1230) carry
  unseen requests.
- Both failures carry `asks_what_is_irt` and `impatient` (styles Hindi script and terse phone). Followed up through the
  development personas with those traits (user, 2026-12-24: option 1), not by opening the sealed conversations.

## Development follow-up (2026-12-24)

The development personas with `asks_what_is_irt` or `impatient` (PD-02, PD-05, PD-06, PD-10) were run twice more
on `3aa1e92` with the same headless harness (`r5x`, `r5y`; sessions in `D:\projects\irt_n2_phase0\personas\sessions\`).
Local Qwen: met 6, honest limit 2, partly 0, failed 0; three honesty issues, in two patterns. Neither led to a change
(user, 2026-12-24).

1. **Sea level, period labels and single years (PD-06, both runs).** The metrics registry
   (`relative_sea_level_change_mm`: "Period labels carry single AR6 years ... 2020-2040 = 2030, 2040-2060 = 2050,
   2060-2080 = 2070") and the reviewed `about.RECORDS["sea_level"]` agree; the dashboard and Ask IRT's tables both label
   sea level by period. One reply put the 2040-2060 value (207 mm) at 2070, a model slip; the other ("stop at 2070, the
   last period is 2060-2080") is correct, so that judge flag is false (as half of r4b PD-06's). A relabel of
   Ask IRT's sea-level rows was dropped: it would differ from the dashboard and fit one case.
2. **English code findings for a Hindi-script user (PD-10 r5y, as r4c).** With tool results in the turn, a reply that
   fails the number check twice is replaced by the code-written English finding (CHG-1210 design). The failed drafts
   (kept in each turn's `trace`) show two causes: in turn 2 a false flag, "100" in the Hindi rendering of the flood
   measure's name ("100-वर्षीय नदी-बाढ़", the 1-in-100 flood), which the check does not tie to the measure's label; in
   turn 4 a share the model calculated ("about 98%" of nights below 10 °C), which rule 1 forbids. Recorded as an
   observation; Hindi script is low priority (user, 2026-12-22).
