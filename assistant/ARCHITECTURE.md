# IRT Data Analysis Assistant — Product Scope and Proposed Architecture

**Implementation status (2026-12-25):** Ask IRT is being developed only as a **tool-using assistant (N2)**:
the model holds the conversation and calls IRT computations as tools, and code validates every call and checks
every number in the reply. It runs in the CLI with `--agent` (`india_resilience_tool/assistant/agent.py`); the
earlier planner assistant (`loop.Assistant.ask`, baseline `a2b7505`) is kept only as a comparison baseline. The
[next section](#current-architecture-n2-tool-using-assistant) describes N2 as built. The sections after it
describe the planner assistant at commit `1d77e44` (2026-12-04) and are kept as the design record; the
[reading guide](#reading-guide) says which of them still apply. The engineering rules every change follows, with
how each is enforced, are in [`AGENTIC_ENGINEERING.md`](AGENTIC_ENGINEERING.md) (CHG-1246); the sources behind them
are listed under [References](#references).

**Design record:** CHG-0817 describes the intended product, and CHG-0846
records the 2026-11-13 working notes in §15. The numbered sections describe
the design and its open decisions.

This design starts from the intended users and their decisions. It replaces the
previous artifact-led blueprint with place assessment, location screening, and
future comparison as the first delivery journeys.

## Current architecture: N2 tool-using assistant

Design: [`design_n2_tool_agent.md`](design_n2_tool_agent.md) (approved 2026-12-20, CHG-1187). Current plan:
[`design_n2_phase1.md`](design_n2_phase1.md) (phase 1, approved 2026-12-21). Code: `india_resilience_tool/assistant/agent.py`
(`ToolAgent`), run with `python -m india_resilience_tool.assistant.cli --agent --chat`.

Open issues (2026-12-30): [`docs/BACKLOG.md`](../docs/BACKLOG.md) BL-0047 (number-check false flags that hide correct
replies), BL-0048 (place-name lookup gaps), BL-0049 (wording faults no check catches), BL-0050 (capability and
infrastructure gaps) and the open items of BL-0046 (charts).

### Why the change

The planner assistant was a slot-filling dialogue manager: every message had to fit one of a fixed set of tasks,
code ran the conversation as a state machine, and code wrote most of the visible text. Numbers stayed honest, but
anything outside the task list fell through or was forced into the nearest task ("Hi, can you tell me about IRT"
was trapped in a guided question asking for a district). N2 moves the conversation to the model and keeps the
analysis in code.

| | Planner assistant | N2 |
|---|---|---|
| Who runs the conversation | Code state machine (task, pending, guided slots) | The model, with the chat history |
| How data is fetched | The model fills one task form; code plans and runs it | The model calls IRT tools; code validates and runs each call |
| Who writes the reply | Code templates plus a checked model finding | The model, from tool results; code checks every number |
| Numbers, methods, coverage, scenarios | Computed by code | **Unchanged: computed by code, never by the model** |

Unchanged: the published-data readers (`data.py`, `sources.py`), every computation (`operations.py`, ranking,
fingerprint, briefings), the catalogue and its selection rules, the metric cards, the disclosure wording and the
conversation log. N2 replaces the planner (`planner.py`) and the dialogue state machine, not the analysis.

### One turn

```
user message
  -> earlier tool results shortened in the history (finding, selection, rows; CHG-1205)
  -> model call (Qwen 3.8 27B, thinking off, 32,768-token window) with the tool schemas
       -> tool calls, at most 6 a turn including any send-back (CHG-1208); at the limit the model is told to reply
          with what it has, and a further call is refused with the reason (CHG-1316)
            code validates the arguments (published places, measures, periods, scenarios, counts)
            -> runs the existing computation
            -> returns values, a table, a code-written finding, disclosures to pass on ("pass_on"),
               and the facts and free numbers the number check may accept; a result over 16,000 characters is
               refused with what to ask for instead (CHG-1313)
  -> the model writes the reply; a pasted copy of a write-up of this turn is removed, as code shows its own (CHG-1320)
  -> checks: each number must be a tool value of the place and measure its paragraph names (attribution.py); a place
     is also named by the words it was looked up by and by the user's site names (CHG-1320);
     numbers written with a unit must be values, plus wording, jargon and risk-claim checks; a reply cut off at the
     generation limit fails (CHG-1241); a context warning is traced at 95% of the window
       fail once  -> sent back (tools may run only when none ran in the turn, CHG-1194; the tool list is always sent,
                     so that the server need not read the conversation again, CHG-1316)
       fail twice -> only what failed is left out, whether a tool ran or not (CHG-1324): the number check says where
                     each number failed; a sentence or list item goes alone, a table or numbered list whole, a heading
                     when nothing under it is left; what is left is checked again in full (a failing reply is never
                     shown)
                       opening gone            -> the code-written findings take its place
                       all values of a result  -> its finding is added after the reply
                       over half of the words  -> only the findings are shown (with none, what passes is shown)
                     a note says that part was left out; a layout problem alone never discards a reply
  -> code appends the "Based on" disclosures and the notes under the reply
  (an unexpected error fails that turn only: the conversation continues and the trace keeps the traceback, CHG-1242;
   every logged turn carries the commit, uncommitted-change flag, prompt hash and model digest, CHG-1243)
```

### Tools

| Tool | What it does | Change |
|---|---|---|
| `find_places` | Checks names against published districts and blocks: exact matches; spelling matches only as options; places sites given by coordinates in their block; unpublished towns asked about, not placed | CHG-1188, CHG-1206, CHG-1221 |
| `place_profile` | Headline hazards for a district, block or whole state. A state is the average of the district values shown, weighted by area, so it rests on the same climate models as its districts | CHG-1188, CHG-1192, CHG-1328 |
| `rank_places` | One measure ranked across a state, a district's blocks or all India, or several states or districts pooled into one ranking ordered by code (`areas`; at level district, listed districts are ranked themselves); ordered by the published value, each place's model range from its own models; `models_agree` for whether the models agree on which districts change most; a shortlist written by code | CHG-1188, CHG-1223, CHG-1230 |
| `compare_places` | 2-10 named places side by side on 1-4 chosen measures; paired model comparison for two; `with_reference` adds each place's 1990-2010 value and the change; `differences` says how far each place is below the highest, and is left out when the result would be too long; above five places the CLI shows a row per place | CHG-1214 (B1), CHG-1229, CHG-1333, CHG-1335 |
| `change_over_time` | One measure for one place across every period and scenario; model agreement; crossing years for a threshold the user stated; sea level from its own 1995-2014 reference | CHG-1215 (B2), CHG-1231 |
| `list_measures` | The measure cards (draft wording) by family or id, so the model can match loose wording to a measure | CHG-1216 (B3) |
| `explain_term` | The reviewed About IRT text and method facts (`about.py`, approved 2026-12-23), each citing the Technical Guidance Note; climate science basics citing the IPCC, the Paris Agreement or MoES, and `outside_basics` for any other general science question | CHG-1222 (B4), CHG-1272 |
| `read_guidance` | One section of the live Technical Guidance Note as written (snapshot `technical_guidance_note_live.md`), with its citation; no section: the contents | CHG-1271 |
| `write_up` | A board note, memo or citizen card written by code from the published values (`write_up.py`; formats approved 2026-12-23 and 2026-12-30), shown below the model's one-line lead-in; one scenario, or both in one note; on request the places, or a memo's blocks, in rank order | CHG-1224 (B6), CHG-1327 |
| `screen_places` | Districts or blocks meeting 2-4 user-stated cutoffs on different measures (`ops.screen_metrics`), with a model-by-model count; cutoffs must be numbers the user wrote; blocks of a state or of one district. Over 75 places, the model is sent only the matches and the closest misses (over 75 matches: every name, 15 with values). Matches come first, furthest past the first cutoff first, in the table and chart alike | CHG-1223 (B5), CHG-1313, CHG-1349 |

A measure's reviewed limit (the drought card's monsoon dry breaks) goes with every result that uses it (CHG-1233). A
bare name shared by a district and one of its blocks is read as the district, with a line saying so, until the
conversation has block results; then it is asked about (CHG-1235). A state's name is the state, with a line naming a
district or block elsewhere that has it (Bihar), and a state of one district (Chandigarh, Lakshadweep) is that district
to every tool (CHG-1329). Five district names are shared across states and
245 block names across districts: when the model narrows such a name with a state, `find_places` lists the others
(`also_named`) and asks the model to put them to the user, and a result for a shared name the user wrote carries a
code-written line naming the other places, unless the user's words point only to this place's state (a block: its
district), it was offered as one of several in an earlier turn, or the line was already given (CHG-1257; the
offered and noted ids go through `export_state`). A given state is searched first, for a district and then a block; for
a block, the others include a district of that name elsewhere (CHG-1315). A `rank_places` area may be a district id from `find_places`; a block
id is refused with its district and state named (CHG-1261). `find_places` refuses a state that is not published, naming
the state of a district given in its place (CHG-1262).

### Guardrails

1. **No data without a tool.** Every value, rank or trend in a reply must be a tool value. The check ties each
   number to its place and measure (`attribution.py`, CHG-1190); a number written with a published unit must be a
   value (CHG-1193); numbers in code-written text that equal a row value stay tied to that row, and free numbers
   pass only as written (CHG-1212). Per-model figures (model ranges, model agreement, paired differences) are computed
   only where they describe the published value: none for the three SPI longest-spell measures, published as the
   longest spell in each period, whose rankings use the published value with a reviewed note saying why (CHG-1253); `rank_places` refuses
   `models_agree` for them, and `plan_from_spec` applies the planner's rule that per-model tasks need per-model values
   (CHG-1260). For amounts and counts, `change_over_time` also gives each period's % change and multiple of the
   1990-2010 value, computed by code; the check accepts them only with "%" or a multiplier word (CHG-1267).
   Profiles and comparisons give them to the model too, with the difference and multiple between the highest place and
   each other one (`_add_sums`, CHG-1333); the tables users see are unchanged.
   Data results also list related published measures for the model (`related_measures`, from the metric cards),
   so a better-fitting measure or the river-flood snapshot beside rainfall can be offered (CHG-1269).
2. **Disclosures are mandatory.** Code writes them and appends them under every reply: selections the user did not
   make, described as left out of the call (CHG-1209); the place used when the user did not name it (CHG-1206);
   which way a measure runs when a lower value is worse (CHG-1217); why the mean of a temperature measure can differ from
   the dashboard's (CHG-1329); coverage and blanks. A write-up passes on the lines
   of the results it reads, and those a pasted note needs stand inside it. When it is called without a scenario although
   another than the standard one is in play, the call goes back to the model once; code never picks the scenario
   (CHG-1327).
3. **Declines stay rulings.** Advice, policy judgements, attribution of past events and overall risk scores are
   declined; an advice decline gives the reviewed decline sentence (`explain_term` "advice") and no referrals
   (CHG-1232).
4. **Reviewed text only for explanations** (`explain_term`, CHG-1222; `read_guidance`, CHG-1271; climate basics,
   CHG-1272); measure cards are shown as draft wording.
5. **Bounded loop.** Six tool calls and a time budget per turn; one send-back; a reply cut off at the generation limit
   is never shown (CHG-1241); one failed turn never ends the conversation (CHG-1242).
6. **Place names are facts, not guesses.** A misspelt name is never used by itself; the model asks.
7. **Code-written output carries only checked words.** Model text that code shows inside its own output, such as a
   write-up's title, passes the reply checks or gives way to the standard text (CHG-1240).

Decision N2-D2 (user, 2026-12-20): the model may write the reply, provided every number and method comes from a tool
or a reviewed text and the checks pass. This relaxes the form of the [Direction](#direction-user-rulings-2026-11-24-chg-1011)
rulings that code writes key text; their intent (no invented numbers or methods) is unchanged.

### Evaluation

Persona simulation (`evaluations/personas_dev_v1.json`, 12 development personas, and a sealed group outside the
repository): simulated users (headless Sonnet sessions started outside the repository) hold whole conversations; two
local judges score outcome, usefulness, plain language and honesty issues (inkling-2-mini, thinking low, first, then
Qwen; disagreements read by hand), and 6.3-Astra is the judge of record at milestones (deferred since run 2). Score
records: `evaluations/scores/persona_r1_20261221/` to `persona_r4_20261223/`, and the sealed run's totals in
`persona_sealed_s1_20261224/`. Each record reports pass^k (every run of a persona succeeds) beside the per-run totals.
The generalisation check (AE-35) ran the same design on inkling-2-mini as the assistant: it holds on another model
family, deployment stays on Qwen, and the design faults it found are follow-ups
(`evaluations/scores/generalisation_inkling_20261224/`, CHG-1252). The harness is versioned in
`tools/diagnostics/ask_irt_eval/` (CHG-1244); a judge is used only after its judge check (planted faults, agreement
with a reference; `judge_check`, record `evaluations/scores/judge_check_20261224/`). Showing the judge each turn's
tool calls was measured and not adopted (`evaluations/scores/judge_check_tools_20261224/`, CHG-1254). Between runs: code counts, the
phase 0 set, the messy-language probe, and the guardrail replay of 329 recorded replies and drafts against a committed
snapshot, run by the pre-push gate (CHG-1245). The phase 1 exit bar is in `design_n2_phase1.md` §6; the rules are in
[`AGENTIC_ENGINEERING.md`](AGENTIC_ENGINEERING.md).

### References

Published practice reviewed on 2026-12-24 for [`AGENTIC_ENGINEERING.md`](AGENTIC_ENGINEERING.md) (summaries there,
§10):

1. Anthropic Engineering, "Building effective agents", 19 December 2024.
   <https://www.anthropic.com/engineering/building-effective-agents>
2. Anthropic Engineering, writing tools for agents, 11 September 2025.
   <https://www.anthropic.com/engineering/writing-tools-for-agents>
3. Anthropic Engineering, "Effective context engineering for AI agents", 29 September 2025.
   <https://www.anthropic.com/engineering/effective-context-engineering-for-ai-agents>
4. Anthropic Engineering, "Demystifying evals for AI agents", 9 January 2026.
   <https://www.anthropic.com/engineering/demystifying-evals-for-ai-agents>
5. OWASP GenAI Security Project, "OWASP Top 10 for Agentic Applications 2026", 9 December 2025.
   <https://genai.owasp.org/top-10-for-agentic-applications-2026/>
6. OpenAI, "A practical guide to building agents", 2025.
   <https://cdn.openai.com/business-guides-and-resources/a-practical-guide-to-building-agents.pdf> (guardrail details
   read from secondary summaries)
7. OpenTelemetry, semantic conventions for generative AI agent spans (status: Development).
   <https://github.com/open-telemetry/semantic-conventions-genai>
8. L. Zheng et al., "Judging LLM-as-a-Judge with MT-Bench and Chatbot Arena", NeurIPS 2023 Datasets and Benchmarks.
   <https://arxiv.org/abs/2306.05685>

### Reading guide

- Read this section, then [`AGENTIC_ENGINEERING.md`](AGENTIC_ENGINEERING.md) (the engineering rules and how they are
  enforced), [`design_n2_tool_agent.md`](design_n2_tool_agent.md) and [`design_n2_phase1.md`](design_n2_phase1.md).
- **Still in force:** [Direction](#direction-user-rulings-2026-11-24-chg-1011) rulings 1-8 and 10-13 (ruling 9's model
  target is superseded: the default is Qwen 3.8 27B, CHG-1183), and the scientific and honesty sections:
  [§3 Scope and scientific interpretation](#3-scope-and-scientific-interpretation),
  [§9 Result and provenance contract](#9-result-and-provenance-contract),
  [§10 Analytical guardrails](#10-analytical-guardrails). [§15.6](#156-agent-loop-the-model-proposes-code-decides) is an
  early sketch of the N2 idea.
- **Design record of the planner assistant** (not how N2 works): "Before N2" below, the CHG-1084 plan, §4-8 and
  §11-14, and the rest of §15.

## Before N2: implementation progress (planner assistant)

Snapshot dated 2026-12-04 (commit `1d77e44`), before N2. Kept as the design record. [Setup and examples](../README.md#ask-irt)

| Milestone | Delivered capability |
|---|---|
| Model-led planning (CHG-1015, CHG-1024) | The model classifies every question and chooses metrics from the [metric cards](../india_resilience_tool/assistant/metric_cards.py) in two short, schema-constrained steps (`planner.py`). Code checks each step and returns reasons; it never substitutes its own task or metric. A plan that fails at low reasoning is retried once at medium. The phrase-matched routes, code-chosen screen cutoffs and the data-centre, hospital and bed-shortfall purposes are removed. |
| Reading the user's selections (CHG-1036, CHG-1044) | Code reads scenario, period, statistic and the 1990–2010 reference from the wording (`context.py`) and records where each value came from: the user, a default, or the assistant's interpretation. "Baseline", "historical", "reference period" and "1990–2010" are the comparison when a later time is also named, and the selection otherwise. The answer says "your question gave no …" only for real defaults and calls an interpreted value the assistant's interpretation. |
| Analyses | Place profile with a fixed headline set per hazard; district briefings as HTML and CSV (CHG-1111, 2026-12-09); block profiles, comparisons and changes over time for named blocks (gap fix 3, 2026-12-09); rankings of districts, named candidates, or blocks within a state or one named district (gap fix 2, 2026-12-09), with model-cohort medians and shortlist stability; place and period comparisons; threshold crossing; model agreement for one place or across districts; screens on two or more user-stated conditions; daily calculations for the pilot districts; method answers from reviewed records. |
| Ensemble statistic and methods (CHG-1038, CHG-1040, CHG-1047) | The ensemble median is the default; a metric published only as a mean (rainfall variability) uses the mean and says so. Relative change is given for counts and mm when the reference is at least 1. Fewer than 10 models adds an "indicative" note. Threshold crossings and daily onsets are dated per model on a centred 20-year average labelled by its middle year, reported as the median model year, the 10–90% range and the number of models reaching it; no single-year headline. |
| Profile headlines (CHG-1039) | Daytime heat, night-time heat, humid heat (wet-bulb annual maximum), outdoor heat stress, extreme rainfall, drought (longest dry spell, with a caveat on monsoon dry breaks), cold, river flooding and sea level ("not on the coast (sea-level rise is published only for coastal districts and coastal blocks)" when blank; wording approved 2026-12-13). |
| Published metrics and models | All 60 metrics published in the web tool (CHG-1013), including the JRC flood snapshots and sea level. CMCC-CM2-SR5 and TaiESM1 are left out of temperature metrics and period statistics are recomputed without them (CHG-1001). Rainfall variability is computed per model (CHG-1041). Advice questions are declined with the place's hazard profile (CHG-1009). |
| Data access (CHG-1046) | `sources.py` resolves the two roots Ask IRT reads (the published bundle and the optional daily series) once at start-up and builds every path. States come from the published geometry; metric files for other states are ignored and reported. A start-up report names the bundle, schema version, metric count and daily status, and every answer's statistics record the sources. |
| Metric choice (CHG-1069a, CHG-1069c, CHG-1069d, CHG-1106) | Cards contrast easily confused metrics. A ranking or comparison on a "risk" with no named measure asks first (ruling 3). A follow-up whose `follow_up_changes` lists only selection parts keeps the previous metric without a metric call (CHG-1084 phase 3). Ask IRT labels the percentile indices "Unusually Hot Days (TX90p)" and "Unusually Warm Nights (TN90p)", so "hot days" and "warm nights" name the count metrics; a metric named in the question is shortlisted and must be chosen. The 30 °C count is labelled "Days at or Above 30°C (TX ≥ 30°C)" (CHG-1106, decision D3), so "hot days" names neither count and the model chooses between the 30 °C and 35 °C metrics and discloses it (on 2026-12-08 it chose 35 °C on all six "hot days" dev and probe questions). Metric choice is correct on 82 of 82 dev questions that score it. |
| Evaluation (CHG-1072 to CHG-1077, CHG-1083) | A development set of 101 questions (tuning set plus two approved selection batches, labels harmonised in `label_concepts.json`) and a sealed held-out set scored by a fresh session. Scores: held-out 10/30 for GPT-OSS 20B and Qwen 3.5 27B (2026-12-02); dev 84-86/101 on GPT-OSS (2026-12-04, run-to-run noise about ±2). A paraphrase probe (47 questions) measures generalization for CHG-1084. [Protocol](evaluations/EVALUATION_PROTOCOL.md) |
| Latency (CHG-1064 to CHG-1066, CHG-1085) | Start-up about 2 s; the model is warmed and kept loaded. The client connects to `127.0.0.1` (`localhost` added 2 s per call on Windows): median about 5 s per question at low reasoning on the workstation, nearly all of it model calls. Ollama serves two requests at once (`OLLAMA_NUM_PARALLEL=2`, 2026-12-04). |
| Daily temperature pilot | Nagpur, Pune, and Cuttack have district-average daily Tmax for 23 models (21 used after CHG-1001 leaves out CMCC-CM2-SR5 and TaiESM1), with historical simulations for 1951–2014 and SSP2-4.5 and SSP5-8.5 projections for 2015–2100. Daily analyses are off unless `IRT_ASSISTANT_DAILY_DIR` (or `<bundle>/daily_series`) holds a manifest. [Build and activation](../tools/README.md#expand-daily-tmax-chg-0988) |

**Current data boundaries.** Climate answers use historical model simulations
and future projections. Observation-only questions need observations.
Daily Tmax analysis is limited to the three pilot districts. Overall heat-risk
or hospital-pressure rankings depend on a defined outcome and suitable
exposure, vulnerability, or capacity data.

**Validation.** The CHG-0991 replay scored 2.5/3 for fulfilment on the original ten
questions; those scores predate CHG-1015 and came partly from phrase-matched routes.
A 2026-11-25 functional check of CHG-1015 (GPT-OSS 20B, not a graded score) answered,
asked or declined all ten questions and five paraphrases without errors after fixes.
Functional checks on 2026-11-29/30 (GPT-OSS 20B, not graded) answered four
baseline-wording questions at the first attempt, showed the drought caveat and
"not coastal" note in a Nagpur profile, and dated a crossing as "20 of 21 models,
median around 2040". Intent on reworded questions is not yet measured; "next thirty
years" was misread as 2020–2040. Graded scoring now follows the
[evaluation protocol](evaluations/EVALUATION_PROTOCOL.md): see the Evaluation row above.
[Earlier staged scores](evaluations/irt_vs_cravis_assessment.md#19-model-only-staged-replay-chg-0988-to-chg-0991)

The CHG-0991 scores predate the 2026-11-24 direction below. They include
TaiESM1 and CMCC-CM2-SR5, which the 2026-10-19 ruling removes from
temperature-based metrics. Several answers came from phrase-matched routes
built around the ten questions; CHG-1015 removed those routes.

## Direction (user rulings, 2026-11-24, CHG-1011)

These rulings take precedence over any conflicting text in later sections.

1. **The model chooses published metrics and discloses the choice.** The
   assistant receives descriptions of the permitted metrics: what each
   measures, which questions it can inform, and what it cannot establish.
   The model selects the metric or metrics for a ranking, screen, filter or
   comparison. The answer states which metric was used and why, and the user
   can change it.
2. **The model never invents methodology.** It may not introduce cutoffs,
   weights, normalisation, composite scores or other analytical methods.
   A cutoff comes from the user or from a reviewed definition.
3. **Ambiguity leads to a question.** When one metric clearly fits the
   request best, the assistant uses it and says so. When plausible readings
   would give materially different answers, the assistant asks one focused
   question. For a broad request such as "the five districts with the
   highest heat risk", it helps the user identify the concern and any
   cutoffs instead of choosing for them.
4. **One authority.** The model proposes the task, metrics and selections.
   Code accepts the proposal or returns a stated reason, and the model may
   revise within a fixed limit. Code never routes a question by phrase
   matching or silently replaces the model's choice. Calculations remain
   deterministic tools that the model selects. CHG-1015 removed the
   phrase-matched routes.
5. **Permitted metrics match the web tool.** The assistant may use only the
   metrics in the vendor delivery `shared_data_20261029` (60 metrics), as
   described in
   [the vendor change note](../docs/vendor_webapp_changes_20261029_delivery.md).
   The list grows as metrics are added to the published tool. Metrics in
   the local bundle but not in the tool are excluded.
6. **Unreviewed analytical choices are withheld.** Thresholds chosen in
   code, purpose-specific shortlists without reviewed metric choices, and
   analyses without a data source stay unavailable until scientifically
   reviewed.
7. **Advice questions are declined (D3 option A).** The assistant declines,
   attaches the place's published hazard profile, and points to official
   plans without summarising their recommendations. The long-term goal is
   guidance quoted from curated official documents, relevant to the user's
   situation and kept separate from IRT data findings
   ([BL-0039](../docs/BACKLOG.md#bl-0039--ask-irt-guidance-quoted-from-curated-official-documents)).
8. **Daily series include observations.** The daily pilot bundle carries
   the IMD observed series alongside the model series, each labelled by
   source. *Deferred 2026-12-09 (CHG-1112, user decision):* Ask IRT answers
   from climate-model metrics only while the live web tool has no observed
   data; the task schema has no observed route and observed-record
   questions are declined (`observed_records`).
9. **Design for a small, fast model.** *(Model target superseded: the default is Qwen 3.8 27B with thinking off,
   CHG-1183; the aim of a small, fast local model stands.)* The deployment target was GPT-OSS 20B,
   with DeepSeek V4 Flash as the fallback if quality is insufficient.
   Response speed is a priority. Keep each model step small and
   constrained: code supplies a short list of relevant metric descriptions,
   output is schema-constrained, and choices are measured against a
   labelled question set.

Later rulings (2026-11-25 to 2026-11-29):

10. **Ensemble median by default (2026-11-28).** It matches the mean for
    about two thirds of metrics and is not pulled up by a few models for
    skewed counts of rare events. Ask IRT and the web tool are handled
    separately for now; the web tool still defaults to the mean.
    The 1990–2010 baseline is confirmed.
11. **Fixed profile headline set (2026-11-25, revised 2026-11-28).** One or
    two reviewed metrics per hazard, listed in `catalogue.PROFILE_HEADLINES`;
    the drought caveat and the sea-level blank wording are approved ("not on the coast",
    revised 2026-12-13 for inland blocks of coastal districts; since 2026-12-17 "outside the
    coastal band used for sea-level rise (values are published only for districts and blocks
    within 1 km of the coastline)", which no longer calls a tidal-river city such as Kolkata inland).
12. **Selection honesty (2026-11-29).** Never say the user did not specify
    something they did, never call a non-default a default, and describe an
    interpretation as an interpretation. Capturing the intent correctly
    comes before labelling it precisely; intent is measured on reworded
    questions.
13. **Crossing years (2026-11-29).** Per model, centred 20-year window
    labelled by its middle year; report the median model year, the 10–90%
    range and the number of models reaching the level; no single-year
    headline.

## Before N2: runtime flow of the planner assistant

One question passes through these steps (`loop.Assistant.ask`):

1. **Start-up (once, about 2 s).** `sources.resolve_sources` fixes the bundle
   and daily roots; `catalogue.build_catalogue` takes each metric's scenario,
   period and statistic combinations from a fixed mapping (three groups:
   standard, JRC snapshot, sea level without historical) and opens no files;
   each master is checked against the mapping when first read (CHG-1064). The
   district list comes from the published geometry (CHG-1065). A local Ollama
   model is loaded in the background and kept loaded for 30 minutes after
   each request (CHG-1066); the client connects to `127.0.0.1:11434` (CHG-1085).
2. **Task step (model).** `planner.Planner.plan` sends the question (with the
   previous plan for a follow-up, or the original question and the reply for
   a clarification) and `_TASK_GUIDE` with today's date and a field list
   generated from `TASK_SCHEMA` (CHG-1067). The model returns JSON under
   `TASK_SCHEMA`: the task, places, state, level, limit, the scenario, period
   and statistic the user states or describes, hazard families and daily
   fields. Every field is required, value or null (CHG-1068).
2a. **Clarity reading (model, in parallel; wave 2, CHG-1145).** For a new question or a reply to a question
   (not a follow-up), `Planner.read_clarity` asks the model, in a separate small call that runs alongside the
   task step, how clear the message is (`clear`, `partly_clear`, `goal_only`, `show_me`), the user's purpose
   in their words and the hazards it names. The task prompt does not change: a combined schema was measured
   and rejected because its example leaked into unrelated questions. Since CHG-1147 the reading also says whether a
   message asks what an IRT term or a measure means (`term`); a term question goes to its reviewed explanation
   (`Assistant._route_term`), unless the task step read a change of scenario, period or place. A follow-up gets
   the reading afterwards, for its term only, when it could be a term question (a clarification, a decline, a
   method plan, or no change but the statistic); other follow-ups skip it, which keeps their time unchanged.
3. **Task checks (code).** Places resolve to published districts (several
   matches become a clarification); state, level and place counts are checked
   per task, and a state named in the question but missing from a rank, screen
   or spatial-agreement plan is sent back (CHG-1068); `_selections` fills scenario, period and statistic from the
   wording, then the model's reading, then the conversation, then
   `catalogue.DEFAULTS`, recording each origin (`context.Choice`); a value the
   model proposes is its reading even when it equals the default (CHG-1067).
   Code reads time values (spans from today, years, decades) and attaches the
   ruled disclosures; everyday scenario, time and statistic wording is read by
   the model from a ruling table in the prompt. Declines or questions caused
   only by a missing selection, daily counts without a stated threshold and
   impossible comparisons are sent back (CHG-1078, CHG-1079). A model value that contradicts the wording is
   sent back. Failed checks return to the model at most twice; a plan that
   still fails at low reasoning is retried once at medium.
4. **Metric step (model).** For metric tasks, `shortlist_cards` passes up to
   ten metric cards (named families and word overlap; a metric the question
   names, by label or by its name before the bracket, and in a follow-up the
   previous answer's metric, is always included; CHG-1081, CHG-1069d). The model chooses metric ids from that list
   (the schema allows no others), gives a one-line reason and any user-stated
   cutoffs, or asks a clarifying question.
5. **Metric checks (code).** Metric counts per task, per-model yearly data for
   crossing and agreement tasks, cutoffs that appear in the user's words, and
   availability of the exact selection. In a follow-up the model lists the
   parts it changes (`follow_up_changes`: place, level, hazard, task,
   scenario, period, statistic, comparison, limit; at most four; CHG-1084
   phase 3). When it lists only selection parts (scenario, period, statistic,
   comparison, limit), the previous metrics are kept and the metric step is
   skipped unless the earlier plan had a threshold or cutoffs, in which case a
   different choice is sent back. Place and level changes go through the
   metric step: at low reasoning the model never listed "hazard" (measured
   2026-12-08), so its list cannot rule out a new hazard; a metric named in the
   question must be chosen (CHG-1069d); a risk ranking with no named measure
   must ask first (CHG-1069a). Each is sent back, never substituted. A metric published only as a mean
   switches an unstated median to the mean, with a note.
6. **Execution (code).** `Assistant._execute` reads only what the plan needs
   through `data.BundleReader` (period masters, or per-model yearly values
   for medians, shortlist stability, paired differences, crossings and
   agreement) and runs a deterministic function in `operations.py` or
   `daily_climate.py`. Temperature metrics drop CMCC-CM2-SR5 and TaiESM1 and
   recompute period statistics.
7. **Answer (code, then model).** Code writes a finding and builds the answer
   brief (`answer_brief.py`, CHG-1082 phase 2, CHG-1123): plain measure names
   and what they count, places, selections in words, key points with derived
   facts, rows, allowed numbers and must-not lines. For profiles, rankings,
   comparisons, crossings, agreement and screens the model writes the answer
   from the brief, finding first; numbers not allowed, risk wording, claims of
   observation, scenario codes or data names, bracketed metric codes, text that
   names neither place nor measure, and "percentage points" for a non-% metric
   send it back once, after which the code-written finding is shown instead.
   Users see plain metric names (CHG-1119); the model's cards keep the codes.
   Code adds a scenario's meaning, or a few words on wet-bulb, WBGT or humid
   heat, when the written text leaves them out (CHG-1127, CHG-1128, CHG-1129).
   **Re-explaining (CHG-1130):** a follow-up whose `follow_up_changes` is only
   `wording` reuses the previous plan and its brief; nothing is recomputed and
   the model rewrites the brief in the simple register under the same checks. A **Based on** list follows the finding: the measure and why
   (addressed to the reader), other measures to ask for, hazard-not-risk and
   not-today notes, and the selection-honesty wording, all in words, never
   codes (CHG-1082 phase 1). A question that cannot be planned gets a plain
   message; the planner's reasons stay in the trace.
7a. **Briefing (code).** A `briefing` task skips the metric step: code gathers the district's profile rows
   for the focus (with 2020-2040 and the range across models), every block of the district for the focus
   measures, period values and model agreement for the measures that change most, and writes the HTML and CSV
   (`briefing.py`, CHG-1111). Text is written by code from the template; no model call writes it yet.
8. **Disclosures and audit (code).** Notes carry coverage, each selection's
   origin, the method, usage-rule disclosures and the data source. A last
   check removes any risk or vulnerability claim from every public field.
   `stats.answer_record` times each stage and records the sources; it is
   appended to `IRT_ASSISTANT_STATS_LOG` when set.

**Need-finding (C-13, CHG-1145; `need_finding.py`, design `assistant/design_c13_need_finding.md`).** A
goal-only first message is never answered at once: code asks one question per turn about the first open slot
(place, hazard, hazard detail, horizon; a slot asked once counts as settled; at most three questions), with
options built from published choices, each carrying a `maps_to` plan that `Assistant.plan_is_runnable`
accepts, a typed-place entry when no place is known and "just show me" once one is. A reply goes back through
the planner with the whole conversation; when the model reads it as answerable, the limit is reached or the
user asks to be shown something, the answer runs (the model's plan, or the standard plan for what is
settled) and opens with a restatement written from the plan ("Here is what I understood ..."). A partly clear
question is answered on its most likely reading, then two or three other runnable readings are offered
(another hazard if the hazard was open, a later period or high emissions if unstated). Declines offer what IRT
can show for the places and hazard involved. Every answer carries `mode` (answer, answer_with_alternatives,
guided_question, restate, decline). **IRT terms (C-14a, CHG-1146; `terms.py`):** a method question about a
term is answered from a fixed restatement of the Technical Guidance Note with its sections
(`Answer.explanation`); a term the note does not cover gets "no reviewed explanation yet".

**Places, sites and several hazards (wave 3, CHG-1153; design `assistant/design_wave3.md`).** The clarity reading
also returns sites with coordinates and, for briefing requests, the audience. Inside the task check each site is
placed in its block (`sites.SiteLocator`) and the block names replace the site names, so the model's task and
metric choices stay in charge; a point outside every block declines with `site_outside_coverage`. A comparison of
places that names no single hazard (no hazard group, or three or more) skips the metric step and runs the hazard
fingerprint (`fingerprint.py`, ruling R-3). Block rankings and screens run across a state or one district, with
stability across models, ties at the cut and the count meeting a screen in the answer. A briefing that follows a
ranking or screen becomes a shortlist note, one that follows two to five places a site memo, and a one-place
briefing for a personal audience (or for a block) a citizen card (`briefing_family.py`).

Clarifications return a pending question; the reply (or an option number) is
planned together with the original question. Advice questions are declined
with the place's headline profile and pointers to official plans. The
Chainlit page (`app/chainlit_app.py`, CHG-1100) and the CLI (`cli.py`) are thin
presentation layers over the same `Assistant`; the page shows each step live through
`Assistant.ask(on_step=...)` (CHG-1099); both use GPT-OSS 20B through
Ollama (`llm.OllamaModel`, low reasoning by default).

## Planned: CHG-1084, the model reads the question, code checks the reading

Design draft: [design_chg1084_model_reads_selections.md](design_chg1084_model_reads_selections.md)
(2026-12-04, not implemented). Steps 2-3 above still let code read part of the
question's meaning: `context.py` phrase lists for scenario, period, statistic and
reference wording fill or overrule selections, and regexes trigger the "risk" and
"today" notes (the selection-only follow-up check was replaced by the model's
`follow_up_changes` in phase 3, 2026-12-08). CHG-1084 moves that reading to
the model. The model quotes the user's words behind each selection. Code checks only
facts that do not depend on wording: the quote is in the question, time arithmetic,
literal values, published data. A blind second reading checks what role each
everyday-wording quote plays. Generalization is measured on the paraphrase probe
(`evaluations/paraphrase_probe_v1.json`), not on the development set. The runtime
flow above is rewritten when the selection reading moves (design phase 2).

## 1. Purpose and users

Help users investigate climate hazards and relevant exposure or vulnerability
information for Indian locations, compare places and futures, and produce
evidence-backed findings for planning.

Primary users are government planners, adaptation practitioners, programme teams,
and infrastructure or investment analysts who need climate information but may
not know which indicator answers their question. Climate scientists are a
secondary audience requiring deeper methodological detail and verification.

Answers should be accessible first, with definitions, calculations, source
references, and limitations available for inspection. The assistant should help
translate a concern into an answerable question rather than require users to
already know metric slugs or analytical terminology.

The initial product supports screening for further assessment. It does not
prescribe interventions or estimate losses without suitable methods and evidence.

## 2. User needs and expected answers

| Need | Representative question | Expected answer |
|---|---|---|
| Understand a place | What climate concerns should I investigate in Nagpur? | A profile of available relevant indicators, their interpretation, and important gaps; no claim of an exhaustive risk assessment |
| Screen locations | Which five districts should we examine for heat adaptation? | An explicit selection basis, shortlist, supporting indicator values, coverage, and limits on ordering |
| Compare places | How do these three districts differ in drought conditions? | Compatible values and definitions, explained differences, and missing-data disclosures |
| Compare futures | How might heat conditions change by mid-century? | A specified baseline and future selection, scenario comparison, and available model uncertainty |
| Investigate a finding | Why does this district appear more concerning? | Traceable values, filters, and comparison calculations; no unsupported causal attribution |
| Prepare an output | Create a briefing for these selected blocks. | A concise narrative, tables or maps where useful, evidence references, and downloadable analysis |

The first version should support three complete journeys:

1. **Place assessment:** select a place, establish the concern, inspect relevant
   indicators and context, and investigate the supporting evidence.
2. **Location screening:** interpret a concern, establish a selection basis,
   retrieve a shortlist, compare candidates, and inspect exclusions or uncertainty.
3. **Future comparison:** select places and indicators, compare periods or
   scenarios, inspect available uncertainty, and export findings.

Place assessment and location screening are the central capabilities. Future
comparison supports both. Maps and exports should serve these journeys rather
than constitute separate product goals.

## 3. Scope and scientific interpretation

The initial geographical scope is Indian admin districts and blocks. State or
national summaries are supported only with explicit aggregation semantics and
available data. Hydrological information may provide context for admin units;
this design does not restore navigable basin/sub-basin analysis.

The dashboard currently serves individual metrics. Glance, composite scores,
frozen composite rulers, and persisted composite-driver explanations are retired
and are not dependencies or delivery requirements of this assistant.

Dashboard domains provide labels and indicator groupings, not scoring methods.
A domain named Heat Risk does not establish a single heat-risk measure.

Distinguish:

- **Hazard:** climate conditions, extremes, frequency, persistence, or change.
- **Exposure:** people, assets, or other elements potentially affected.
- **Vulnerability:** evidence about sensitivity or capacity to cope.
- **Risk or impact:** an inference requiring a defined method and adequate inputs.

The existence of hazard and population tables does not by itself establish an
impact model. Context datasets may have different dates or coverage; availability
must be checked before proposing a join or an interpretation. Vulnerability
information is a target capability conditional on suitable evidence, not an
assumed complete dataset.

## 4. Resolving broad questions into defined analyses

Requests such as "highest heat risk" or "worst drought" remain in scope. They
require interpretation before execution, not an invented universal score.

The assistant must:

1. Identify the user's purpose and consequential ambiguities: for example,
   extreme temperature, persistent humid heat, or exposed population.
2. Identify available indicators and reviewed analytical definitions relevant to
   that purpose.
3. Use a default only when the product defines and reviews it, disclose its
   meaning, and allow the user to change it.
4. Otherwise ask a focused clarification or present distinct interpretations.
5. Execute only a validated definition and retain it through follow-ups.
6. Explain when the result supports a shortlist rather than a unique ordering.

No universal heat or drought default is approved by this document. Choosing
indicator combinations, thresholds, weighting, or a synthesis method is separate
scientific work. These choices must not be delegated to the language model.

**Amended 2026-11-24 (CHG-1011).** The model may choose which permitted
published metric or metrics answer a question, with disclosure. Thresholds,
weights, synthesis methods and composite scores remain outside the model's
remit. See [Direction](#direction-user-rulings-2026-11-24-chg-1011).

### Analytical definitions

Introduce a versioned registry of reviewed analytical definitions. Each record
should specify:

- identifier, version, purpose, and permitted interpretation;
- required indicators and contextual inputs;
- supported geographies, scenarios, periods, statistics, and baselines;
- filters, transformations, units, aggregation, and comparison population;
- selection criteria, ranking direction, tie handling, and shortlist behavior;
- coverage gates and empty, partial, or insufficient-data behavior;
- uncertainty handling, evidence references, and review status;
- whether it is an approved default for a particular intent.

A record may define a single-indicator ranking, explicit filter-based shortlist,
or compatible comparison. Multi-indicator synthesis is available only after its
method is separately reviewed. The registry is a proposed implementation
component, not an assertion that these definitions already exist.

## 5. Architecture derived from the journeys

```text
User concern + structured conversation state
    |
    v
Intent and purpose resolution
    |
    v
Semantic catalogue + reviewed analytical definitions
    |
    v
Clarification / disclosed default / unsupported interpretation
    |
    v
Validated analysis plan
    |
    v
Bounded, deterministic analytical tools
    |
    v
Read-only published data + approved methodological evidence
    |
    v
Structured result + coverage + uncertainty + provenance
    |
    v
Explanation + appropriate table/chart/map + export
```

The model interprets intent and explains returned evidence. Deterministic
functions perform data access, joins, filters, calculations, and rankings.
Neither narrative generation nor document retrieval substitutes for numerical
execution. Methodological evidence must be curated and versioned; supporting
claims must be linked to the evidence actually used.

The conversation service, catalogue, definitions, and analytical tools should
remain independent of the presentation layer. A chat page is one
possible integration, not a prerequisite for the analytical service. Model
provider and deployment choices remain open.

## 6. Current data contracts to reuse

Resolve the runtime root through
`india_resilience_tool.data.optimized_bundle.resolve_optimized_bundle_root`.
It normally lives at `IRT_DATA_DIR/processed_optimised/`, with the existing
`IRT_PROCESSED_OPTIMISED_ROOT` override respected.

| Artifact family | Intended use |
|---|---|
| `bundle_manifest.json` | Published artifact inventory and version/provenance metadata |
| `metrics/<slug>/masters/` | Persisted district/block period or snapshot values |
| `metrics/<slug>/state_values/` | Precomputed state summaries where present and compatible |
| `metrics/<slug>/yearly_ensemble/` | Yearly ensemble analyses where published |
| `metrics/<slug>/yearly_models/` | Per-model spread and agreement where published |
| `geometry/admin/` | Canonical geography, spatial selection, and maps |
| `context/` | Available hydrology, overlays, and explanatory context |

Canonical admin keys are `state, district` and `state, district, block`.
Metric master columns follow `{metric}__{scenario}__{period}__{statistic}`.
Paths are resolved internally using existing helpers, never accepted from the
model or user as arbitrary filesystem strings.

As built (CHG-1046), `india_resilience_tool/assistant/sources.py` is the only
module that builds data paths. Ask IRT reads `metrics/<slug>/{masters,
yearly_ensemble,yearly_models}/admin/<level>/state=<State>.parquet` for the 60
permitted metrics, `bundle_manifest.json`, the place names and district areas in
`geometry/admin/`, and the optional daily series. It does not read `processed`, raw
model files, `state_values/` (from CHG-1192 to CHG-1328 it did; they still include the
two excluded models) or `context/`. `tests/test_assistant_sources.py` guards this.

Build a semantic catalogue from the metric registry, dashboard domain/grouping
metadata, manifest, and observed artifacts. Record configured availability
separately from observed availability, including metric visibility and any
explicit eligibility policy for assistant access. Being registered or hidden
from dashboard navigation is not sufficient evidence that a dataset is available
or appropriate for an assistant analysis.

Catalogue records should expose labels, aliases, descriptions, units, display
scaling, ranking directionality, snapshot/scenario semantics, supported levels,
actual dimensions, temporal meaning, source/method identity, and yearly/model
coverage. Individual metrics can have different baseline contracts; preserve
those contracts rather than silently imposing one baseline on every dataset.

## 7. Request, plan, and conversation contracts

The model proposes typed selections and approved operations, not generated code
or SQL. A concrete single-indicator request could be:

```json
{
  "analysis": "rank",
  "metric": "txx_annual_max",
  "level": "district",
  "states": ["Gujarat"],
  "scenario": "ssp585",
  "period": "2040-2060",
  "statistic": "mean",
  "order": "worst_first",
  "limit": 5
}
```

This example ranks TXx; it does not claim to rank overall heat risk. The resolver
must check observed availability before accepting it. It must also resolve the
comparison population and tie policy before execution. Broad requests reference
a reviewed analytical definition and version once their interpretation is settled.

Suggested contracts are `UserIntent`, `MetricSelection`, `GeographySelection`,
`ComparisonScope`, `AnalysisPlan`, `AnalysisResult`, and `ProvenanceRecord`.
An analysis plan records ordered operations, inputs, definition version, resolved
parameters, resource limits, and validation requirements.

Structured conversation state retains purpose, analytical definition, metrics,
canonical geographies, scenario/period/statistic, comparison population,
aggregation, disclosed defaults, and prior result identifiers. For example:

1. Rank these districts by annual maximum temperature for SSP5-8.5, 2040-2060.
2. Now use SSP2-4.5.
3. Why did the order change?
4. Export both selections and their differences.

Only the requested dimension changes; any necessary change in population,
coverage, or methodology is disclosed. Explanations of changing order refer to
returned values and calculations, not causal speculation.

## 8. Analytical capabilities

| Capability | Tool responsibility |
|---|---|
| Discover and explain data | Find relevant indicators; explain definitions, temporal meaning, availability, and limitations |
| Retrieve values | Read validated metric selections with column projection and geography filters |
| Assess a place | Assemble separate indicator results and compatible context without inventing an overall score |
| Screen and rank locations | Apply a reviewed criterion; return eligible population, values, ties, exclusions, and ordering limits |
| Compare places | Align canonical keys and compatible definitions while preserving each metric's units |
| Compare periods/scenarios | Calculate explicit differences with coverage and baseline checks |
| Inspect temporal change | Analyse yearly series only when available; disclose windows, gaps, and statistical method |
| Inspect model uncertainty | Use compatible persisted spread or per-model results; explain absent uncertainty rather than invent it |
| Explain a finding | Trace selections, supporting values, and calculations behind the result |
| Check data quality | Detect invalid dimensions, duplicate keys, missing values, and incomplete support |
| Present and export | Produce bounded tables, appropriate charts/maps, and CSV with provenance outside the source bundle |

Quality checks, result explanations, available uncertainty, and CSV export are
part of the first journeys, not optional final-stage additions. An MVP need not
implement every statistic or visual form. It must expose uncertainty limitations
when the necessary per-model data or statistical method is unavailable.

Contextual joins require canonical keys, source dates, explicit cardinality,
compatible spatial support, and a missingness report. Joining population to a
hazard mean does not establish people exposed above a threshold. Such a result
requires an appropriate spatial/temporal method and inputs.

## 9. Result and provenance contract

Distinguish `published_metric_value` from `assistant_analysis`. Retrieval uses
persisted values; new differences, ranks, trends, summaries, and shortlists carry
their calculation method. Any claimed dashboard parity must reproduce the
current individual-metric selection and its comparison population, not merely
reuse a dashboard label.

Every numerical result should include:

- result and request identifiers, analytical purpose, and result type;
- definition identifier/version where used, plus calculation/tool version;
- metric labels/slugs, units, and display scaling;
- canonical geography keys, selected units, and comparison population;
- scenario, period, statistic, actual temporal meaning, and reference selection;
- finite, missing, total, and excluded counts with reasons;
- method, aggregation, tie policy, and relevant parameters;
- available uncertainty and its interpretation;
- source artifact references, source/method identity, and bundle version or
  artifact signatures sufficient to identify the inputs;
- warnings, limitations, and execution timestamp.

Answers lead with the finding, then supporting evidence and the qualifications
needed to interpret it. CSV exports preserve the reported rows, units,
parameters, warnings, and provenance, either in columns or a companion metadata
file. Explanatory text must not claim greater precision or coverage than the
structured result supports.

## 10. Analytical guardrails

- Never replace missing values with zero. Return insufficient data when no finite
  observations remain; disclose partial support and exclusions.
- Do not compare places using silently different indicator subsets. A partial
  multi-indicator profile must show which indicators are available for each place.
- Preserve registry units, directionality, source identity, and display scaling.
- Distinguish relative anomaly, absolute conditions, and projected change.
- Use precomputed state values only when their aggregation matches the request;
  any new state/national summary states its weighting and covered population.
- Keep district and block ranking populations separate. Nationwide block queries
  require partitioned execution and coverage reporting; the dashboard's selected-
  state block rendering constraint is not proof of nationwide analytical support.
- Treat top-k ties explicitly and disclose ordering sensitivity where assessed.
- Respect metric-specific snapshot, baseline, year-window, and scenario contracts;
  do not imply that different products' scenario labels are interchangeable.
- Percentage changes require a meaningful, non-zero denominator and appropriate
  units; categorical values are not continuous measurements.
- Do not infer fine spatial detail beyond source resolution or confuse model
  agreement with a calibrated probability.
- Do not silently introduce thresholds, weights, normalisation, or scoring.
  Explain what the evidence measures and what it cannot establish.

## 11. Execution, performance, and observability

Use read-only source access, bounded tools, validated identifiers, path
containment, and resource limits. No general shell, arbitrary filesystem access,
or unrestricted model-generated Python/SQL belongs in normal assistant execution.
Writes are confined to a dedicated temporary/export root. Treat retrieved text
as evidence rather than executable instructions.

Read required partitions and columns only. Cache catalogue and small lookups
against artifact signatures, and analysis results against input signatures plus
definition/tool versions and parameters. Bound returned rows and export sizes.
Longer national analyses need progress, cancellation, and an explicit incomplete
outcome rather than an apparently complete partial ranking.

Record resolved plans, definition versions, input references, rows read/returned,
duration, cache hits, warnings, and user-visible result IDs. Redact internal
absolute paths from ordinary responses and follow the project's retention policy
for conversational content. Operational limits and retention settings must be
specified before deployment.

As built: each answer carries a trace of model calls, checks, reads and
execution, and a statistics record (CHG-1023) with stage timings, token counts,
the reasoning level and the data sources (CHG-1046). Records go to
`IRT_ASSISTANT_STATS_LOG` only when it is set, and question text only when
`IRT_ASSISTANT_STATS_QUESTIONS=1`. The CLI prints a timing line; the start-up
report is printed by the CLI and logged by the Chainlit page. Start-up takes
about 2 s (CHG-1064, measured 2026-12-02; was 18.6 s). The Chainlit page also
writes a conversation log (CHG-1161, `conversation_log.py`), on by default: one
JSON line per turn with the user's words, the full trace and the answer shown,
in `logs/ask_irt/` (`IRT_ASSISTANT_LOG=off` disables it). It is a development
record of real use; unlike the statistics log it stores question text, so a
user notice, retention period and access control are required before
deployment. Not yet built: result
caching beyond per-file reads, row and size limits, cancellation, export and a
retention policy.

## 12. Validation and acceptance

Maintain fixed examples for each journey, including broad heat/drought requests,
place-name ambiguity, follow-ups, insufficient data, and unsupported analyses.
Check numerical correctness and the appropriateness of the interpretation.

Unit and integration coverage should include:

- aliases, canonical geography resolution, dimension validation, and eligibility;
- approved-definition resolution and absence of an approved default;
- ranking direction, ties, explicit populations, and national partition coverage;
- empty inputs, all-NaN inputs, partial coverage, single-point series, extremes,
  zero denominators, and duplicate keys;
- compatible joins, source dates, and spatial/temporal mismatch handling;
- scenario/period differences and available model spread;
- reproducible values, provenance completeness, follow-up consistency, and exports;
- path containment, prompt-injection resistance, and resource limits.

Use fixed individual-metric selections to compare retrieved values and supported
rankings with the current dashboard. Keep newly calculated analyses separate from
those parity checks. No retired score artifacts are test prerequisites.

The initial product is acceptable when it can:

1. Complete a place assessment with evidence and explicit gaps.
2. Turn a broad screening request into a disclosed, defined analysis or a useful
   clarification; execute a supported shortlist with coverage and tie handling.
3. Compare supported futures and explain changes without unsupported causal claims.
4. Preserve definitions and selections through follow-ups.
5. Show values, units, scope, missingness, available uncertainty, and reproducible
   calculations, and export the result with provenance.
6. Refuse unsupported interpretations without fabricating a score or impact.

Passing software checks does not establish scientific validity of a screening
method. Each definition also needs review of its purpose, evidence, and limits.

## 13. Delivery sequence and open decisions

1. **Work the examples:** write expected answers for the three journeys; inventory
   usable data and identify scientific gaps. Review first screening definitions
   and default/clarification behavior before implementing broad screening.
2. **Build the analytical foundation:** catalogue, canonical resolution, definition
   registry, typed plans/results, safe readers, and provenance.
3. **Deliver the journeys:** place profiles, explicit rankings/filter shortlists,
   comparisons, available uncertainty, follow-ups, and CSV export through a
   conversation service and chosen interface.
4. **Validate and harden:** fixed conversation evaluations, individual-metric
   parity, scientific review, resource limits, auditability, and deployment checks.

Open decisions include the first heat/drought interpretations and default policy;
eligible context datasets and joins; criteria for admitting any multi-indicator
screening method; nationwide block-query limits; interface, model/provider, and
deployment; and numerical latency, cost, retention, and resource budgets.

These decisions do not prevent a proposed architecture. They do prevent claiming
that broad screening definitions or production readiness have already been settled.

Out of initial scope: rebuilding source pipelines, restoring retired dashboard
features, autonomous source-data/repository writes, unrestricted computation,
unvalidated loss estimates, intervention prescriptions, and causal claims from
associations. No new scoring methodology is approved by this refresh.

## 14. Separation from the CRAVIS case-study evaluator

`assistant/evaluations/cravis/` is an external-product evaluation harness, not IRT
assistant runtime code. Its CLI, sessions, selectors, ledgers, evidence, scores,
and human-review locks remain independent of the proposed service.

Observed behaviors may inform product questions; they do not validate IRT methods
or establish scenario equivalence. The case study is n=1, not a general
performance estimate. Method/source differences must not automatically be treated
as missing IRT capabilities.

## 15. Working notes from the CRAVIS probes (not yet adopted)

Status: working notes recorded 2026-11-13 (CHG-0846) for reference while building and
iterating on the assistant. They record the proposals at that date. The
[implementation progress](#before-n2-implementation-progress-planner-assistant) section identifies capabilities
delivered since. Evidence and probe details are in
`assistant/evaluations/cravis/REFERENCE_PROBE_FINDINGS.md`. As section 14 says, CRAVIS
behaviour informs questions; it does not validate IRT methods.

### 15.1 Why these notes exist

Against the observed CRAVIS agent, this design is stronger on scientific control,
provenance and honesty about uncertainty, and those choices are confirmed by CRAVIS's
errors (model-chosen methods, unstated weights, causal speculation, an overclaim on model
agreement). It is weaker on breadth: CRAVIS answered all ten probes, mostly by computing
new results on the spot, while this design as written would decline several. The concerns
to work through, in order:

1. Breadth: what the assistant can compute (15.2-15.4).
2. No plan-and-check loop: section 5 is a one-way pipeline, but CRAVIS's best answers came
   from inspecting a result and revising (R06 noticed the question's premise was already
   met; R07 defined its terms before measuring).
3. No model-facing usage rules in the catalogue (15.3a).
4. No designed retrieval over methodology text; CRAVIS's best-calibrated answer (R02) came
   from curated method documents. The Read the Docs technical note could serve this.
5. Visual output left to judgement; CRAVIS drew no chart or map in ten answers, including
   one that asked for figures. Tie the visual type to the result type.
6. Clarification policy still open; CRAVIS never clarified, and R03 needed a follow-up to
   correct its reading. Settle this in delivery step 1, not later.
7. No latency or cost targets; CRAVIS answered in 15-60 s.

All seven items have been discussed: 15.2-15.5 record item 1, 15.6 item 2, 15.7 item 3, 15.8 item 4, 15.9 item 5, 15.10 item 6 and 15.11 item 7. Section 15.12 records further points from the same discussion and the findings report that do not belong to a single item.

### 15.2 Breadth: compute on existing yearly series, not on raw daily data

**CHG-0969 pilot update.** Reviewed district area-average daily series are now
available through a separate optional inventory. The offline builder reads
local observations and projections into Parquet. The assistant runs a bounded
set of daily-derived operations and returns annual evidence and coverage.
Area-average threshold counts have their own spatial definition. The
observed and modelled sources remain separately identified.
[Revised scope and scientific contract](evaluations/irt_vs_cravis_assessment.md#121-chg-0969-revised-scope--daily-district-and-block-climate-series)

The design review below records the earlier yearly-series-only proposal.

What is already published (checked 2026-11-13 in `processed_optimised/`): 76 metrics,
7.6 GB. For 56 of them, `yearly_models/` holds a value per year 1951-2100 for every
district and block and for every individual climate model, and `yearly_ensemble/` holds
the yearly ensemble mean and median (for example `txge35_extreme_heat_days`: columns
`year, value, scenario, model, district_key`; about 160 MB of per-model files).

Most of what CRAVIS computed on the spot is an operation on a yearly series, which IRT
already has per model:

| CRAVIS probe | Operation needed on existing data |
|---|---|
| R06 when does X exceed a threshold | First year the yearly series crosses a value (ensemble and per model) |
| R07 has it become more erratic | Variability and trend statistics over yearly values, comparing windows |
| R09 do models agree | Share of models agreeing on the sign of change, from `yearly_models` (CRAVIS could not do this) |
| R08 heat and drought | Intersection of two filters on named metrics |

Recommendation: do not convert raw daily climate model data into Parquet for the
assistant, at least not now.

- It reintroduces CRAVIS's main failure. R04 built a heat index from raw daily variables
  and paired daily maximum temperature with daily mean humidity, overstating heat stress.
  The IRT pipeline already handles bias correction, units and humidity at the time of
  Tmax; raw access bypasses that.
- It produces two numbers for one metric. An index computed from district-averaged daily
  values differs from the published metric, so the assistant and dashboard would disagree.
- Size and upkeep: district daily values for about 780 districts, 21 models, 3-4
  scenarios, 150 years and 5-6 variables is roughly 15-20 billion values (blocks about
  ten times more), and a second product to keep in step with every pipeline change.

Instead:

1. Build a reviewed operations library over yearly series (15.3c).
2. Fill missing metrics through the pipeline on demand, as ordinary published metrics, so
   they are reviewed, bias-corrected, dashboard-consistent, and get yearly series. First
   candidates from the probes: days with Tmax above 40 C (IRT publishes >=30 and >=35 only;
   R06) and annual total precipitation (all current precipitation metrics are extremes;
   R07).
3. Revisit raw daily data only on an explicit trigger: for example, repeated demand for
   user-chosen thresholds that no published metric covers. Then consider a narrow,
   reviewed precomputed series for that need, not general raw access.

Limit to record as a catalogue rule now: yearly series, including the 1951-2014
"historical" runs, are model output, not the observed record. A question about the
observed historical record (as R07 asked) must be answered as unsupported, or answered
from model history with that stated plainly.

### 15.3 Three registries, not one

The "registry" in section 4 conflates different things. Keep three:

**a) Metric catalogue: what each metric is (largely exists).** Variable, units,
threshold, baseline, scenarios, periods, ranking direction, supported levels, and whether
yearly and per-model series exist. Generate it from the metric registry, bundle manifest
and observed artifacts (section 6). Add one new field: short usage rules worded for the
model, which in CRAVIS were the most reliable honesty mechanism. Examples:

- Model historical runs are not observations.
- Shade WBGT and outdoor WBGT measure different conditions; do not substitute one for the other.
- Days >=35 C are not days >=40 C.
- Block rankings are within the selected state, or within one named district (`plan.scope_district`; block keys
  are `state|district|block`). For blocks of one district, when the top N blocks shown (at least two) are closer
  than the typical range across climate models for a single block, the finding says their order is uncertain
  (ranking-honesty rule of the district briefing template, approved 2026-12-08). A district-level ranking of
  a single named district has nothing to rank and is sent back toward that district's blocks or a wider scope
  (structural check; journey J3-07).
- Named blocks are places for profiles, comparisons and changes over time (`Place.block`; the block list comes
  from the published block geometry, loaded on first use). Spelling variants resolve ("Cuttack Sadar" ->
  "Cuttacksadar"); a block name used in several districts is asked about. A name that is also a district
  ("Nagpur") is the block only when the question literally says "block"; a block named at district level is
  sent back to block level.

**b) Interpretation registry: how a broad concern becomes a defined analysis (empty;
this is section 4's registry).** Entries map an intent to named metrics and rules; they are
interpretations, not metric definitions. Illustrative drafts using current metrics, all
subject to scientific review:

| Intent | Draft entry |
|---|---|
| Heat stress for outdoor workers | `wbgt_outdoor_route_b_days_ge_30`; fallback `twb_days_ge_28` |
| Extreme daytime heat | `txge35_extreme_heat_days`; secondary `txx_annual_max` |
| Hot nights | `tasmin_tropical_nights_gt25` |
| Meteorological drought | `spi6_count_events_lt_minus1`; aridity index as context |
| Extreme rainfall | `pr_max_5day_precip`, `r95ptot_contribution_pct` |
| Both heat and drought | Intersection of the top quartile on two named entries; no weights, stated as such |

Each entry also fixes default scenario, period and statistic (ensemble mean or median),
comparison population, ranking direction, tie handling, minimum coverage, and wording on
what the entry does not measure.

**c) Operations library: what calculations are allowed (new).** Generic, parameterised,
reviewed once:

- first year a threshold is crossed (ensemble and per model);
- difference between two periods (absolute and percentage, with a non-zero check);
- trend (for example Sen's slope with a Mann-Kendall test);
- interannual variability (standard deviation, coefficient of variation) over a window;
- share of models agreeing on the sign of change;
- percentile rank within a defined population;
- top-k with explicit ties;
- intersection of filters.

Each operation declares required inputs (for example "needs `yearly_models`"),
missing-value handling and minimum years. The model selects an operation and its
parameters; code performs the calculation. This is the middle path between CRAVIS's
free SQL and reviewed definitions only.

### 15.4 Operating with an empty interpretation registry

- An empty registry is a valid starting state, not a blocker. With no entry for an
  intent, the assistant offers two or three candidate metrics and asks which is meant, or
  answers on one named metric and says so ("there is no reviewed measure of heat risk; this
  ranks extreme-heat days").
- Seed it from the questions already collected: `REPRESENTATIVE_QUESTIONS.md` (Q01-Q37)
  and the probes R01-R10 show which intents recur. Draft 6-10 entries, each marked `draft`
  until scientifically reviewed; only `reviewed` entries may act as silent defaults.
- Add global defaults first (default scenario, period and ensemble statistic), reusing
  the dashboard's current default selection. One record removes most clarifying questions.

### 15.5 Suggested order

1. Generate the metric catalogue (15.3a) from existing sources and add usage rules.
2. Build operations library v1 (15.3c), about eight operations; this covers R06, R07 and R09.
3. Draft 6-10 interpretation entries (15.3b) for scientific review.
4. Add missing metrics through the pipeline only when questions require them; first
   candidates are days with Tmax above 40 C and annual total precipitation.

### 15.6 Agent loop: the model proposes, code decides

The framework matters less than the shape of the loop. CRAVIS runs a free loop in which the
model decides every step, writes the method and judges its own result; that gave breadth and
also every error found in the probes. The IRT loop keeps inspect-and-revise inside fixed
bounds:

```text
1. Resolve   (model) question + conversation state -> typed plan
                     (interpretation entry or metric, operation, place, scenario, period)
2. Validate  (code)  check the plan against the catalogue (exists, covered, valid
                     dimensions); on failure return reasons to the model (max 2 tries)
   +- Clarify exit:  registry marks the intent ambiguous, or the plan stays invalid -> ask
3. Execute   (code)  run approved operations on published data -> structured result
4. Check     (code)  automatic checks: empty or partial coverage, ties at the cutoff,
                     threshold already crossed in the first year (the R06 premise),
                     too few years, all values missing
   +- Revise (model) if a check fires, the model may change the plan (max 2 revisions)
5. Explain   (model) write the answer from the structured result only
6. Verify    (code)  numbers quoted in the text match the result; disclosures present
```

**Amended 2026-11-24 (CHG-1011).** Every question enters at step 1. Code does
not pre-empt the model with phrase-matched routes. At step 2, code accepts the
plan or returns reasons; it does not substitute a different operation or metric.

R06's self-correction becomes a check that always runs; the clarify exit addresses R03. The
model never writes a method (R04, R08), never explains beyond the result (R05), and cannot
loop without limit. Every step and revision is logged in the plan record (sections 9, 11).

Framework options considered:

| Option | Fit |
|---|---|
| CrewAI (role-based multi-agent teams) | Poor: one agent with tools sufficed in CRAVIS; several agents add cost, latency, nondeterminism and weaken traceability of which step produced a number |
| Google ADK (CRAVIS's framework) | Workable, but oriented to the free tool-calling loop this design avoids |
| LangGraph (state machine: nodes, shared state, checkpoints, human-input interrupts, streaming) | Good shape match; its real advantages are durable checkpoints and resuming after a clarification across web requests. Costs: a large, fast-changing dependency and a layer between the service and the model provider |
| Plain Python state machine (one state object, one function per step, thin model adapter) | Recommended start: deterministic steps are unit-testable without a model, no heavy new dependency, provider choice stays open |

Reasons to start in plain Python:

1. Most steps (validate, execute, check, verify) are ordinary code; only resolve, revise and
   explain call the model.
2. With a scripted fake model returning fixed plans, the whole loop, including R01-R10
   cases, can be tested in pytest without model calls (section 12).
3. The model/provider choice is open (section 13); a thin adapter ("return a structured
   plan", "return the explanation") keeps it open.
4. If each step is a function over a shared state object, moving to LangGraph later is
   mechanical.

Adopt LangGraph (or similar) when needed: conversations that must survive restarts,
clarifications that pause and resume across separate web requests, or a graph that grows
well beyond six steps.

Order of work: (1) deterministic core first (catalogue, operations library, plan validator;
see 15.5); (2) the loop with a scripted fake model to prove control flow, limits, checks and
logging; (3) a real model behind the adapter, with R01-R10 as the first acceptance cases.

### 15.7 Usage rules: what the model must know about each metric

**Why.** In CRAVIS, rules written beside each dataset ("humidity is NULL for 2025, exclude
it"; "observed data is authoritative through 2025") were obeyed whenever they applied. Limits
the model had to work out for itself were missed: one ensemble series cannot measure model
agreement (R09); observed and projected series are not continuous (R06). What the catalogue
says shaped honesty more than the model's general caution. IRT should state its limits
explicitly, per metric.

**What a usage rule is.** A short, single-fact statement attached to a scope, with a reason
and an enforcement type:

| Field | Meaning |
|---|---|
| `id` | Stable identifier, e.g. `R-TEMPORAL-MODEL-HISTORY` |
| `scope` | `global`, a metric family (e.g. all WBGT), or one metric slug |
| `text` | One imperative sentence for the model, with its reason ("...because ...") |
| `enforcement` | `code` (validator or check rejects or flags the plan), `disclose` (the answer must carry stated wording; step 6 verifies it) or `advise` (prompt text only) |
| `disclosure` | User-facing wording when `enforcement` is `disclose` |
| `source` | Evidence: a doc section, finding or change ID |
| `status` | `draft` or `reviewed` |

**Enforce in code wherever possible.** CRAVIS's rules were prompt text only. In IRT a rule
should be checked by the validator (section 15.6, step 2) or the result checks (step 4)
whenever it can be expressed as a condition, and shown to the model as well. Prompt-only
`advise` rules are for interpretation that code cannot judge.

**Kinds of rules, with illustrative candidates** (to verify before adoption):

| Kind | Example |
|---|---|
| Temporal meaning | Model "historical" runs (1951-2014) are not observations; never describe them as the observed record |
| Coverage | Derived from files, never hand-written: which levels, states, scenarios, periods and years exist; units withheld or blanked (for example, aridity for Lakshadweep was blanked on 2026-11-04) |
| Meaning and non-substitution | Outdoor WBGT and shade WBGT measure different exposure; days with Tmax >=35 C are not days >=40 C; say which was used |
| Comparison population | Block rankings are within the selected state unless a nationwide block analysis is explicitly supported |
| Aggregation | Do not average percentages, percentiles or class values across units without a stated weighting; categorical classes are not continuous values |
| Uncertainty | Model agreement is assessable only where `yearly_models` exists; otherwise say it cannot be assessed |
| Scenario and baseline | Each metric's own baseline and scenario labels apply; do not treat different products' scenario labels as interchangeable |
| Method provenance | State when a value is bias-corrected (for example, QDM-corrected wet-bulb metrics) and what that means in one plain sentence |

**Where rules live.** Keep them declarative and versioned beside the metric registry
(`india_resilience_tool/config/metrics_registry.py` is the source of truth for metrics).
Either add an optional field to `MetricSpec` or keep a separate declarative module keyed by
slug and family; config modules must stay free of import-time side effects. Coverage facts
are computed from the bundle when the catalogue is built, not typed by hand, so they cannot
drift.

**How the model receives them.** Send only the rules relevant to the current request: global
rules always, plus rules for the metrics and families in the candidate plan. CRAVIS loaded
about 26,000 characters of schema on every turn; scoping keeps prompts small and the
relevant rules prominent.

**Writing style.** One fact per rule, imperative, with a reason; plain words a user would
also understand, since `disclose` text reaches the user.

**Quality gates.**

- A test checks that every assistant-eligible metric has at least a meaning rule, a
  temporal-meaning rule (or inherits a global one) and computed coverage.
- Each rule cites its source; only `reviewed` rules count toward the gate.
- A rule change is a config change: run the registry tests and record it in the change log.

**First step.** Draft global rules (temporal meaning, comparison population, aggregation,
uncertainty) and family rules for heat-stress metrics (WBGT, wet-bulb, temperature
thresholds), since heat questions dominate the probes and representative questions, then
send them for scientific review.

**Prototype status (CHG-0864..0871, after the CHG-0863 assessment).** Prompt instructions alone
did not stop the prototype calling a hazard count "risk" (R03, R05). These rules are now
enforced in code in `india_resilience_tool/assistant/`, and all are still `draft`:

| Rule or check | How code enforces it |
|---|---|
| `R-HAZARD-NOT-RISK` | A question about risk, vulnerability or deaths gets a code-written opening line: no approved heat-risk index exists, and the answer shows one named hazard metric. Any "risk" in the model's text is sent back once, then flagged in the notes. Place comparisons carry a code-written finding scoped to the one metric. |
| Unspecified period on a risk question | The opening line names the default future period used and offers the 1990-2010 reference climate. `rank` and `compare_places` may now run on `historical` 1990-2010. |
| Heat-only profile | A profile opens with "Heat indicators only". Calling the indicators "climate concerns", or saying "will appear" from a baseline of about zero, is sent back. |
| Outdoor work | The plan must use outdoor WBGT, or record in its assumptions why it does not. |
| Readable clarifications | Metric ids in clarifying questions and errors are replaced with their labels. |
| Declines | A decline names the data that is missing: a °C threshold with no metric, rainfall, drought, flood, observed records or blocks. A °C threshold with no metric is pointed to the closest temperature metrics as different questions, never as substitutes. |
| `R-NO-ADVICE` | An advice question about one uniquely named district is declined, with that district's heat profile attached. The decline says projections alone cannot show heat deaths or which interventions work. This is option A of decision D3. |

**Round-2 follow-ups (CHG-0872..0875, after the round-2 assessment in `evaluations/irt_vs_cravis_assessment.md` §10).**
The live re-run showed that checks keyed to what the model wrote can be bypassed by the model.
These changes move each decision onto the user's request:

| Assessment item | How code enforces it |
|---|---|
| R2-P01 request context | Each scenario, period and statistic carries an origin decided from the question wording, the conversation and the defaults (`context.py`). A period the user did not state is named in the opening line even if the model filled it in. Districts the model omits are recovered from the question; shared or several names are never reduced to one. Advice evidence uses the user's selections. |
| R2-P02 typed, resumable clarification | Missing district or metric, ambiguous or several places, and a clarify carrying a full plan become typed clarifications written by code, with the operation's limit (model agreement: one district and one indicator, never which districts rank highest). `Answer.pending` lets a reply resume the original question; the operation is kept. A malformed clarify is no longer run as an analysis. |
| R2-P03 every public field checked | Decline reasons are written by code per category; model-written assumptions are no longer published; every public field is audited for risk or vulnerability claims, with stated limits allowed (`checks.py`); an explanation that fails its checks twice is replaced by a code-written finding. |
| R2-P05 reference period is not today | "Today" questions are told current observations are unavailable; the 1990-2010 historical runs are labelled a model reference period and are used only when asked for. |

Still open from the same review: typed scientific facts (R2-P04), coverage-aware headlines and model spread
(R2-P06), methodology lookup (R2-P07).

### 15.8 Methodology retrieval

**Source.** `docs/technical_guidance_note.md` (about 15,000 words: framing, data sources,
downscaling, compute, metric definitions, Appendix A metric reference, references), which
also builds the in-dashboard Read the Docs view. One curated, versioned note is a stronger
base than the generic documents CRAVIS retrieved from.

**Gap found (checked 2026-11-13 by text search).** The note does not cover every published
metric: sea-level rise (0 mentions), rural facilities (0), population (1), and QDM bias
correction (1, although wet-bulb metrics are QDM-corrected). Retrieval would have nothing to
cite for these.

**Proposal.**

- No vector database: the note is small. Split it by heading into sections with stable ids
  and tag each section with the metric slugs it explains.
- Retrieval: for a metric, look up its tagged sections directly; for a general question,
  keyword (BM25) search across sections.
- Answers cite section ids, linked into the Read the Docs view.
- Coverage test: every assistant-eligible metric maps to at least one section; otherwise the
  assistant says no methodology note is available for that metric rather than improvising.
  The current gaps become a to-do list for the note.
- Methodology text explains but never supplies numbers (section 5); retrieved text is data,
  not instructions (section 11); the note version is recorded in provenance.

### 15.9 Visual output chosen by result type

Code chooses the visual from the result type; the model cannot omit or invent one. CRAVIS left
visuals to the model's choice and produced none in ten answers.

| Result type | Visual |
|---|---|
| Place profile | Indicator table, with small yearly sparklines where series exist |
| Ranking or shortlist | Ranked table and a map highlighting the shortlist within its comparison population |
| Time series or threshold crossing | Line chart: ensemble median, model spread band, threshold line, crossing marker |
| Period or scenario comparison | Dot or grouped-bar chart with spread |
| Model agreement | Map or bar of the share of models agreeing |
| Methodology answer | No chart; cited sections |

- The result contract (section 9) carries a `visual_spec` (type, data references,
  encodings) produced by code; the interface renders it.
- Reuse the dashboard's palettes and legend conventions so assistant maps match the dashboard.
- Every visual has a table equivalent and a short text description.

### 15.10 Clarification policy

Ask only when the possible readings would materially change the answer and no reviewed default
covers it; otherwise proceed with a disclosed default. CRAVIS never clarified, and R03 needed a
follow-up to correct its reading.

| Situation | Behaviour |
|---|---|
| Place name matches several units (for example, the same district name in two states) | Always ask, offering the options |
| Ambiguous intent with a reviewed default | Proceed and say so ("I used X; you can switch to Y or Z"), with one-tap alternatives |
| Ambiguous intent without a reviewed default | Ask, offering 2-3 options rather than an open question |
| One permitted metric clearly fits best (amended 2026-11-24) | Use it, state which metric and why, and offer to switch |
| Screen or filter without a stated cutoff (amended 2026-11-24) | Ask for the cutoff, or help the user choose one; never invent it |
| Scenario or period not given | Use the global default and disclose it |
| Unsupported request | Say so and offer the nearest supported alternative |

- At most one clarifying question per turn; never ask what conversation state already answers.
- Settle the policy in delivery step 1 (section 13), together with the first interpretation
  entries (15.3b); each entry states whether its intent requires a question.
- Acceptance cases (section 12) include ambiguous questions with the expected behaviour.

### 15.11 Latency and cost targets

Targets to confirm after measuring a first prototype; they are not estimates. CRAVIS answered
in 15-60 s.

| Answer type | Target p50 / p90 |
|---|---|
| Methodology answer | 10 s / 20 s |
| Lookup or ranking | 15 s / 30 s |
| Analysis on yearly series | 30 s / 60 s |
| Nationwide block analysis | May exceed; shows progress and allows cancellation (section 11) |

- Expected cost of time: calculations on district yearly Parquet should take seconds; the
  2-4 model calls (resolve, explain, possibly revise) are expected to dominate. Confirm by
  measurement.
- Levers: cache the stable prompt and global rules; send only relevant rules (15.7); keep
  structured results small; stream the explanation; cache results by input signature
  (section 11); consider a cheaper model for the resolve step only if evaluation shows
  quality holds.
- Cost: log tokens per step; budget per completed answer, not per call; set a monthly ceiling
  before deployment.
- Benchmark: R01-R10 and the representative questions, timed on each build.

### 15.12 Further points from the discussion

**How IRT as designed would answer the ten probes** (data availability provisional, not
checked against the bundle when written):

| Probe | IRT as designed | Compared with CRAVIS |
|---|---|---|
| R01 Nagpur concerns | Place profile of available indicators with gaps | Better: no invented causes |
| R02 How is the index built | Answerable through methodology retrieval (15.8) | Gap until 15.8 exists |
| R03 Top-5 heat risk | Clarify the heat measure, or rank one disclosed metric with ties | Better |
| R04 Humid heat for outdoor workers | Published wet-bulb or WBGT metrics, bias-corrected | Much better if those metrics are eligible |
| R05 Why Nagpur above Wardha | Compare values; no causal claims | Better |
| R06 When more than 30 days above 40 C | Needs a yearly series and a threshold-crossing operation, plus a days-above-40 C metric (15.2) | Gap until 15.2-15.3 |
| R07 Rainfall more erratic | Needs yearly series, variability operations, and observed data that IRT does not hold (15.2) | Gap; observed-record questions are unsupported |
| R08 Heat and drought | Explicit two-filter shortlist; no weighted score | More honest, less complete |
| R09 Do models agree | Share of models agreeing, from `yearly_models` | Much better |
| R10 Advice for the administration | Out of initial scope (section 1); needs a designed, helpful decline | Gap in experience, not correctness |

The gaps fall where CRAVIS was strongest: calculations made on the spot. Sections 15.2-15.3
and 15.6 are the response. Keep R01-R10 among the acceptance cases (section 12), recording
CRAVIS's answers (`assistant/evaluations/cravis/REFERENCE_PROBE_FINDINGS.md`) as the baseline
to beat.

**Patterns to adopt from CRAVIS** (not covered above):

- A one-sentence statement of what the assistant will do, shown before results arrive.
- One or two suggested follow-up questions, limited to analyses the data supports.
- A stored, structured record of every answer (steps, plan, results, timing), which section
  11's logging should produce.

**Patterns to avoid** (not covered above):

- Hiding truncation or partial results. CRAVIS's instructions say never to mention truncation
  or row limits; IRT states the opposite as a principle: always disclose truncation,
  partial coverage and exclusions (section 9).
- Unstated weights. If a composite answer is ever approved, its weights appear in the answer.
- Pairing daily maximum temperature with daily mean humidity in any heat-stress calculation.
  Record as a usage rule (15.7) for heat-stress metrics: use humidity at the time of Tmax or
  the published bias-corrected metric.
- Using personal profile data without a stated purpose. CRAVIS greets users by name from a
  stored profile; decide whether the IRT assistant uses names or organisation details at all.
- Web-sourced answers with generic citations (R10).

**Open decisions raised by the probes** (add to section 13 when adopted):

| # | Decision | Where discussed |
|---|---|---|
| D1 | When to clarify versus use a disclosed default. **Decided 2026-11-24:** use the best-fitting permitted metric with disclosure; ask when readings differ materially or a cutoff is missing | 15.10 and Direction |
| D2 | Whether assistant-computed metrics are ever allowed, and only through reviewed operations | 15.2-15.3 |
| D3 | Advice questions such as R10: decline politely with pointers, or answer only from curated documents with full citations; either way, separate data findings from general guidance. **Decided 2026-11-24:** option A now; curated, situation-specific guidance is the long-term goal (BL-0039) | This section || D4 | Visual output policy | 15.9 |
| D5 | Disclosure of limits (truncation, coverage, exclusions) | This section and section 9 |
| D6 | Use of personal profile data | This section |

