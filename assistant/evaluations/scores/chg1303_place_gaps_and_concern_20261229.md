# CHG-1303: one place's gap read as another's (measured 2026-12-29 and 2026-12-30)

## What prompted it

A CLI conversation (user, 2026-12-29, Qwen 3.8 27B, thinking off): "should I be concerned … outdoor labourers …
vizag", then Visakhapatanam district, "contrast this with Kolkata", "show me trends for the two". Turn 3 said outdoor
heat stress "is not published for either district". Visakhapatanam has no heat-stress value (WBGT coverage gate);
Kolkata has all nine heat-stress measures. The turn-2 profile's gap note ("no value is published here") was dropped
when the history was shortened, Qwen chose comparison measures without heat stress, and with no tool result for
Kolkata it extended the gap to both places. No check read such claims.

Turn 2 also said "Yes, there's a real reason to be concerned". A prompt rule against judging the user's concern
was dry-run and measured (it removed the sentence: Qwen 3 to 0 of 30), and the user decided against it on
2026-12-29: the concern the model expressed reads naturally and should not be restrained. It is not part of the
change.

## Dry runs before building (nothing in the repository changed)

On Qwen, one run per variant (`results\model_qwen*.json`): prompt rules alone (V1) and a gap note naming its place
(V2) still gave "either district"; per-place gaps in comparison results plus kept gap notes (V3) gave correct
statements. Code checks were dry-run on 718 recorded replies (persona runs 6, 8, 9, the replay fixture, the day's
log): a sentence-level "not published" check flagged 13 with 1 real error; ratio words 19 of 23 wrongly; "today" 1 real
of 13. None was adopted. A check of group claims ("not published for either / both / neither …") read one clause at a
time flagged 21 of 21 real false claims and nothing else on 1,054 recorded replies; the runtime check, replay style,
flagged 22 of 1,056 (the 21 plus an implied "Neither has a published value"), all real.

## The change

- `compare_places` results carry `headline_gaps`: per compared place, the headline hazards with no published value
  (the profile's plan and executor, no conversation state changed), and `gaps_note`.
- Earlier results keep their "no value is published" notes as `gaps` through both shortening stages.
- Prompt rule 1: a value missing for one place says nothing about another place; get a tool result first. The
  template grew from 4,992 to 5,161 characters; its budget was raised from 5,000 to 5,250 (AE-10).
- `_group_gap_claims`: a reply clause saying outdoor heat stress, sea level, humid heat or river flooding is missing
  for "either", "both" or "neither" place is sent back when one of the places in play (this turn's, else the last
  turn's) publishes it.

## Measurement (3 runs per set, Qwen 3.8 27B and inkling-2-mini, both thinking off)

Ten conversations, 16 turns per run: the user's (4 turns); Kolkata then Visakhapatanam; Visakhapatanam then Mumbai;
both in one question; sea level in Mumbai and Nagpur (a true gap, control); Chennai then Hyderabad (an unseen pair:
Chennai has no heat stress, Hyderabad has it); "safe for my kids", "worry about floods", "dangerous place to live",
and a plain control. Baseline: the repository at `ca16087` exported. Every "not published / no value" sentence was
read by hand, and the runtime group check was applied to every reply shown.

| Conversation runs (of 30) with a false "not published" claim shown | Qwen | inkling |
|---|---|---|
| Baseline | 3 (user's, turns 3 and 4, every run) | 5 (user's ×2, Chennai→Hyderabad ×3) |
| V3 with the concern rule | 0 | 0 |
| V3 without the concern rule, no group check | 3 (Chennai→Hyderabad, every run) | 0 |
| **The change (V3, no concern rule, group check)** | **0** | **0** |

- With the change, Qwen still wrote "not published for either city" for Chennai and Hyderabad in every run; the group
  check sent it back and the rewrite said "not published for Chennai" (3 of 3). inkling: "Hyderabad publishes
  outdoor heat stress; Chennai does not" (3 of 3), and in the user's conversation it fetched Kolkata's heat-stress
  values itself ("Kolkata 29.9 → 30.8 °C; Visakhapatanam not published").
- The true gap (Nagpur has no sea-level value) was stated correctly in every run of every set.
- Natural concern is kept: Qwen "Yes, there's a real reason to be concerned" (3 of 3), inkling "it's reasonable to
  be concerned".
- Qwen fallbacks to code findings: 6 at baseline, 9 with the change. Three are the Chennai sea-level question in
  every set (the number check refuses "1995" and "2014", the sea-level baseline). Six are the user's turns 3 and 4, which fall back in every run since the concern rule
  was taken out (they did not with it): the number check refuses a rounded "80" and, in turn 4, a value compared with another
  place's ("62.1 vs 54.7", the known "A vs B" false flag). The code findings shown are correct; both are open
  number-check items, not gap claims.
- inkling "Sorry" replies (5 to 7 per set) are Ollama HTTP 500 errors on inkling's tool calls (known since CHG-1252);
  which conversations fail varies between sets.
- Latency is not comparable between sets (shared machine). The gap read: 1.2 s for two places on a first read of
  their data, 2.0 s for five, 0.01 s once read.

## Limits

- Three runs per set; Qwen is not fully repeatable at temperature 0, and small prompt changes moved which
  conversation went wrong.
- The gaps come with comparisons only, and the check covers group claims about four hazards; a false gap claim
  about one named place is covered by the prompt rule and the kept notes only.
- Run outputs and scripts: `D:\projects\irt_n2_phase0\runs\chg1303_measure_20261229\` (outside the repository).
