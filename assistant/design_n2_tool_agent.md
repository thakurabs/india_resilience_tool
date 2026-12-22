# N2 design: Ask IRT as a tool-using assistant (draft for review, 2026-12-20)

**Status (2026-12-22):** approved 2026-12-20 (CHG-1187). Phase 0 built (CHG-1188..1201). Phase 1 under way
(`design_n2_phase1.md`): foundations A1-A5 done (CHG-1205..1211); tools `compare_places` (CHG-1214),
`change_over_time` (CHG-1215) and `list_measures` (CHG-1216) built; `daily_calculation` dropped (user, 2026-12-21).
The as-built summary is in `ARCHITECTURE.md`, "Current architecture". User direction 2026-12-20: "I would prefer we do
N2" and "We will develop only in the direction aligned with N2 from now". **No switch-over step:** N2 is the
direction; the current assistant (baseline `a2b7505`) is kept only as the comparison baseline.

## 1. Why

Ask IRT today is a slot-filling dialogue manager with an LLM as the parser (rulings of 2026-11-24):
every message must fit one of a fixed set of tasks, code runs the conversation as a state machine (clarifying
questions, guided slots, pending replies), and code writes most of the visible text. That keeps every number
honest, but anything outside the task list falls through or is forced into the nearest task. Live examples,
2026-12-19/20: "Hi can you tell me about IRT" was trapped in a guided question asking for a district; a
"top 5" reply was dropped between two clarifying questions; "coastal metropolitan cities" was silently ignored.

## 2. What changes and what stays

| | Today | N2 |
|---|---|---|
| Who runs the conversation | Code state machine (task, pending, guided slots) | The model, with the chat history |
| How data is fetched | The model fills one task form; code plans and runs it | The model calls IRT tools; code validates each call and runs it |
| Who writes the reply | Code templates plus a checked model finding | The model, from tool results; code checks every number and claim |
| Greetings, "what is IRT", "why did you ask that", changes of mind | Forced into a task or fall through | Ordinary conversation |
| Numbers, methods, coverage, scenarios | Computed by code | **Unchanged: computed by code, never by the model** |

What stays exactly as it is: the published-data readers, every computation (`operations.py`, ranking,
fingerprint, sites, daily series, briefings), the selection rules (defaults, disclosure of what the user did not
state), the reviewed term explanations, the number and claim checks, the conversation log and the CLI with its
live view. N2 replaces the planner and the dialogue state machine, not the analysis.

## 3. Tools (first version)

Each tool takes structured arguments, is validated by code (published names, published selections, counts),
and returns a result the model must use: values, the table, code-written findings and disclosures.

| Tool | Covers today's tasks | Key arguments |
|---|---|---|
| `find_places` | place and block resolution, sites by coordinates | names or coordinates, optional state |
| `list_measures` | metric cards | hazard family or words; returns published measures with plain descriptions |
| `place_profile` | profile, single-place fingerprint | place, scenario, period, statistic |
| `compare_places` | compare_places, all-hazard fingerprint | 2-5 places, measures or "all hazards" |
| `change_over_time` | compare_periods, threshold crossing, model agreement | place, measure, periods or a user threshold |
| `rank_places` | rank, screen, spatial agreement | area (state, district or India), level, measures, conditions, limit |
| `daily_calculation` | daily pilot | place, variable, condition, years |
| `explain_term` | reviewed explanations (C-14a) and an "About IRT" text | term id |
| `write_up` | briefings, memo, shortlist note, citizen card | the previous result, template, audience |

Selections the user did not state are filled by code with IRT's standard choices and returned as disclosures the
model must pass on, as today.

## 4. Guardrails (what keeps it honest)

1. **No data without a tool.** A reply that states a value, a place's rank or a trend must cite tool results from
   this turn or earlier turns; numbers not in any tool result are refused and the reply rewritten (today's
   `analysis_claim_errors` and allowed-numbers check, applied to the whole reply).
2. **Disclosures are mandatory.** Code-written disclosures returned by a tool (defaults used, coverage, "not
   published", the river flood substitution) must appear; code appends any the model left out.
3. **Declines stay rulings.** Attribution, policy views, advice and overall-risk scores are still declined; the
   system prompt states them, and a check flags replies that give them.
4. **Reviewed text only for explanations.** Terms and "About IRT" come from `explain_term`; the model may rephrase
   but not add methods.
5. **Bounded loop.** At most a fixed number of tool calls per turn (proposed 6) and a time budget; on failure the
   reply says what it could not do.

## 5. How it is built and judged (no replacement until it wins)

- **Phase 0, spike (about a day of building):** a `--agent` mode in the CLI with three tools (`find_places`,
  `place_profile`, `rank_places`) and the number check. Judge by hand on 10-15 conversations written by a separate
  session, both models. Stop here if tool calling is unreliable.
- **Phase 1, full tool set** behind the same flag, the current assistant untouched as the default and baseline.
- **Evaluation:** the same development sets, the messy-language probe and the held-out sets, scored for outcomes
  (right data, right disclosures, no invented numbers), not for the old task labels; plus a **conversational probe**
  (greetings, about IRT, changes of mind, multi-turn follow-ups, off-topic) written by a separate session before
  phase 1. Both models. Totals only for sealed and probe sets.
- **Switch-over** only when N2 matches or beats the current assistant on data correctness and disclosure, and
  clearly beats it on the conversational probe, with latency within budget (each tool call is a model round trip).

## 6. Risks

- The model skips a tool and answers from memory: guardrail 1, measured as "invented numbers" per run.
- Wrong tool or wrong arguments: code validation returns errors the model must act on; measured.
- Latency: several round trips per turn; Qwen median today is about 7-8 s for 3-4 calls.
- Evaluation rework: the old scorer checks task labels; outcome scoring needs a new scorer (part of phase 1).
- Rulings: N2 needs a fresh look at the 2026-11-24 rulings that the model never writes method text and that code
  writes key text; this design keeps their intent (no invented methods or numbers) but not their form.

## 7. Decisions (user, 2026-12-20)

- **N2-D1 approved:** phase 0 as described (spike behind `--agent`).
- **N2-D2 approved:** the model may write the reply, provided every number and method comes from a tool or a reviewed
  text and the checks pass (relaxes the form of the 2026-11-24 rulings, keeps their intent).
- **N2-D3:** CHG-1184..1186 committed as the baseline (`a2b7505`), W2-41 label fixed.
- **No switch-over:** development continues only in the N2 direction; §5's switch-over criterion becomes the bar for
  calling a phase done, not a gate for replacing the old assistant.

## 8. Original decision list


- **N2-D1.** Approve phase 0 as described (spike behind `--agent`, current assistant stays the default).
- **N2-D2.** The rulings in §6: the model may write the reply, provided every number and method comes from a tool
  or a reviewed text and the checks pass.
- **N2-D3.** What happens to the uncommitted consolidation changes (CHG-1184..1186): commit them so the current
  assistant is the best possible baseline, or park them.
