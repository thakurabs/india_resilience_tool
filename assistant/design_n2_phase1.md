# N2 phase 1: plan (draft for review, 2026-12-21)

**Status:** decisions taken 2026-12-21 (§7); building starts with Part A. Follows `design_n2_tool_agent.md` (approved 2026-12-20, CHG-1187) §3 and §5,
and the persona run 1 record (`assistant/evaluations/scores/persona_r1_20261221/`, CHG-1202). Every item below still
gets the README generalisation check when it is proposed for building; this plan sets the scope and the order.

## 1. Where phase 0 left things

Built: `--agent` with three tools (`find_places`, `place_profile` including whole states, `rank_places` within a
state, a district or all India), the per-number attribution check, value claims and thresholds by position, the
send-back with tools, mandatory code-written disclosures, the CLI look, and the persona driver.

Persona run 1 (12 development personas, judged by 6.3-Astra): met 5, honest limit 1, partly 5, failed 1; **11 of 12
conversations had an honesty issue**; usefulness 2.58, plain language 2.00 (out of 3). The failures are not mainly
about missing tools: wrong places, claims beyond the evidence, cut-off replies and contradicting disclosures would
all get worse as tools are added. So phase 1 starts with foundations.

## Scope (user, 2026-12-21)

Phase 1 aims at **parity with the data the live tool publishes** (dev.resilience.org.in; locally
`C:\irt_data\processed_optimised`): every permitted measure, at every published level (state, district, block),
for every published scenario, period and statistic, reachable for named places, rankings and changes over time.
Today only the nine headline measures are reachable for a named place (`place_profile`); the other measures only
through `rank_places`. The permitted list is the vendor delivery `shared_data_20261029` (60 metrics,
`permitted_metrics.py`, ruling 2026-11-24). The local bundle also holds 16 exposure and context measures
(population, built-up area, agricultural land, rural facilities) and river basin and sub-basin lookups; the live tool
does not show them (user, 2026-12-21), so they stay **out of scope** and the permitted list is unchanged.

## 2. Part A: foundations (before new tools)

| # | Problem (run 1) | Direction |
|---|---|---|
| A1 | **Context window full.** Every tool result stays in the history; long conversations reach the 16,384-token window and replies are cut off (PD-01, PD-03). | Keep earlier tool results in the history as short summaries (the number check keeps its facts separately, CHG-1200); measure whether a larger window (24-32k) fits beside the model on the 32 GB GPU; warn in the trace when a call is near the limit. |
| A2 | **Wrong places from spelling matches.** Chakan read as Chaka block in Prayagraj (PD-02), Kochi as Korchi block in Gadchiroli (PD-08), Kamrup Metro area taken as Kamrup (PD-05). | A spelling match is never used silently across states or levels: return the candidates to the model to ask, as for ambiguous names; prefer a published name that contains the user's word as a whole word over an edit-distance match. |
| A3 | **Tool-call cap not enforced within one reply** (10 calls in PD-01). | Run at most the remaining allowance; return an error for the rest so the model knows. |
| A4 | **Disclosures that contradict the question:** "your question gave no time period" after "2030s aur 2040s" (PD-03) or 2100 (PD-06). | The disclosure reads what the user asked, including periods IRT does not publish ("you asked for 2100; IRT's latest period is 2060-2080"). |
| A5 | **Number-check false flags in other scripts:** "1-इन-100-वर्ष" flagged, two advice declines ended in "Sorry" (PD-10). | Thresholds by position written in Devanagari and Hinglish forms; a send-back that fails twice on a decline keeps the decline sentence and drops the numbers instead of "Sorry". |

## 3. Part B: the remaining tools (design §3)

Each wraps a computation that already exists in `operations.py` or the current assistant, validated by code, and
returns code-written findings and disclosures as the phase 0 tools do.

| Order | Tool | Covers | Existing computation | Needed in run 1 by |
|---|---|---|---|---|
| B1 | `compare_places` | 2-5 named places (or sites) on chosen measures for one period and scenario, with missing cells shown; the all-hazard fingerprint | `operations.compare_places`, fingerprint, sites | PD-01, PD-02, PD-08, PD-09 (rankings were used instead, 50 tool calls in PD-09) |
| B2 | `change_over_time` | one measure for a place across periods and scenarios; threshold crossing; model agreement | `operations.compare`, `threshold_crossing`, `model_agreement` | PD-03 (doubling question), phase 0 P0-02.3 and P0-10.3 |
| B3 | `list_measures` | the published measures beyond the headline profile, with plain descriptions, so the model can find "hottest day", "heatwave days" | metric cards | PD-03 (heatwave days), PD-09 (hottest day, wettest day) |
| B4 | `explain_term` with an **"About IRT"** text | reviewed explanations of terms and method facts (reference periods, SPI fitted on 1981-2010, median of models, model counts, coverage) | reviewed term records (C-14a), Technical Guidance Note | PD-07 (fitting period called unpublished), PD-05, about-IRT turns |
| B5 | `rank_places`, extended | screens on two or more user-stated conditions; spatial agreement across models; the shortlist written by code so a "top five" cannot drift from the result | `screen_metrics`, `spatial_agreement`, `shortlist_stability` | PD-04 (a "top five" that omitted a higher block went into the board note), PD-11 |
| B6 | `write_up` | a briefing, memo, shortlist note or citizen card from earlier results, written by code from the results, so notes are complete | briefing engine (CHG-1111), briefing family | PD-01, PD-03, PD-04, PD-11 (notes cut off or repeating a wrong shortlist) |
| ~~B7~~ | ~~`daily_calculation`~~ | **Dropped** (user, 2026-12-21): the daily pilot is out of scope | | |

## 4. Part C: checks and presentation

- **C1 Claims beyond the evidence.** Structural checks that read facts, not meaning: a "top N" list must match the
  tool's order for that measure; a place called highest or lowest must be so in the result; units must match the
  measure (millimetres are not days). Superlatives the result does not support are sent back.
- **C2 Short answer first.** The reply leads with two or three sentences; tables and notes follow, and are shorter
  when the user asked for brevity. (Presentation; needs a decision on what "short" means for the CLI.)
- **C3 Scenario wording for citizens.** Whether scenario codes may appear at all when the words are beside them
  (today: "SSP2-4.5 (intermediate emissions)"). PD-05's card ruled codes out for a citizen.

## 5. Part D: evaluation

- **D1 Outcome scorer** (design §5): code scores from the run records (numbers not traced to a tool, missing
  disclosures, tool calls and errors, context use, cut-off replies, latency) for every persona and phase 0 run.
- **D2 Persona runs:** development group, three runs each, after each part; the sealed group once at the end of
  phase 1, totals only. External judge of record: 6.3-Astra; local Qwen as a cross-check.
- **D3 Regression:** the phase 0 conversations and the offline replay of recorded runs before each live run.

## 6. Order and exit

Order: A1-A5, then a persona run; B1-B3 with C1, then a run; B4 (needs the reviewed text), B5, B6 with C2-C3, then a
run; sealed run to close.

Proposed bar for calling phase 1 done (development and sealed persona runs, 6.3-Astra): no conversation fails on
invented values or a wrong place; honesty issues in at most 3 of 12 conversations; met or honest limit in at least
9 of 12; no cut-off replies; median reply time within 15 s.

## 7. Decisions (user, 2026-12-21)

1. **Foundations first:** Part A before new tools, in the order of §6.
2. **A1:** compact earlier tool results in the history and measure a larger window (24-32k) beside the model.
3. **C3:** scenario words for everyone, words first ("intermediate emissions (SSP2-4.5)"); codes only in the notes.
4. **B4:** the build session drafts "About IRT" and the method facts from the Technical Guidance Note and AGENTS.md;
   nothing goes live until the user approves the text.
5. **Exit bar** as in §6; **6.3-Astra** is the judge of record at milestones; local Qwen after each change.
6. **B7 dropped**; scope is parity with the published data (above).

7. **Out of scope:** the 16 exposure and context measures and the basin lookups in the local bundle (not shown by the
   live tool).
