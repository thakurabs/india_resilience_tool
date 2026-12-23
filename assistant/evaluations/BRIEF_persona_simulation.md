# Brief: persona simulation set v1 (for a separate session)

**Status:** brief, 2026-12-21 (CHG-1197). User decisions of 2026-12-21: simulated conversations between personas
modelled on IRT's target users and the live assistant are the main test of the tool-using assistant (N2,
`assistant/design_n2_tool_agent.md`); the personas are written by a separate session; the simulated user and the
judge are local models (Qwen 3.8 27B; no paid API). This set is the "conversational probe" that the design asks for
before phase 1, and it becomes the bar for calling phase 1 done.

## Why

The phase 0 set (13 conversations) has been used to find and fix problems, so it no longer shows whether the
assistant works for people it was not built around. Personas with their own goals, written by a session that did
not build the assistant, test whole conversations: does the person get what they came for, honestly, in a way they
can use?

## Who writes it, and what they must not read

Write this set in a **fresh session that has not built Ask IRT changes**. Before writing, do **not** read:

- the build session's chat or handoff notes beyond this brief;
- `logs/ask_irt/` (real conversations);
- `D:\projects\irt_n2_phase0\` (the phase 0 conversations, runs and grades) and the sealed held-out sets in
  `D:\projects\irt_heldout\` other than the file you create there;
- `assistant/design_n2_tool_agent.md` §3 (the tool list) and code diffs of CHG-1188 and later
  (`git log -p` on `india_resilience_tool/assistant/`). Goals come from what users need, not from what the tools do.

Do read: `docs/product_direction.md` §2 (who the users are, what they decide, bring and take away),
`assistant/ARCHITECTURE.md` §1–2 (purpose, user needs), README "Ask IRT" (what IRT publishes and declines),
`assistant/evaluations/EVALUATION_PROTOCOL.md`, and the published metric list
(`python -m tools.optimized.assistant_permitted_metrics`). Model the personas on how these people in India actually
work and write. Do not copy or closely paraphrase existing evaluation items.

## What to write

### 1. Persona cards (24, in two groups)

- **Development group, 12 personas:** `assistant/evaluations/personas_dev_v1.json` (in the repository). The build
  session may read these and their transcripts.
- **Sealed group, 12 personas:** `D:\projects\irt_heldout\personas_sealed_v1.json` (outside the repository). The
  build session never opens it or its transcripts; it sees totals only.

Cover each user type of `docs/product_direction.md` §2 in both groups: corporate resilience lead, infrastructure or
site analyst, district disaster management officer, state programme team, concerned citizen, and at least one
climate scientist (supporting audience). Spread places across regions (coast, hills, plains, north-east, islands),
levels (state, district, block, sites as coordinates) and hazards.

Each card has these fields:

| Field | Content |
|---|---|
| `id` | `PD-01`… (development) or `PS-01`… (sealed) |
| `user_type` | one of the user types above |
| `background` | two or three sentences: role, organisation, what they know about climate data |
| `goal` | the decision or output they came for, in their own terms ("decide which two of my four warehouse sites need a detailed assessment") |
| `brings` | what they can give when asked: places, site names with coordinates, a district, a theme, a time horizon |
| `hidden_facts` | things they reveal only when asked or when relevant (their sites' coordinates, the budget cycle year, that they mean the town not the district) |
| `style` | language and device: `english`, `hinglish`, `hindi_script` (at most 2 cards), `terse_phone`, `formal`, `misspellings` |
| `traits` | behaviours from this list, two to four per card: `changes_mind`, `pushes_for_advice`, `asks_overall_risk`, `suggests_wrong_number`, `gives_coordinates`, `asks_what_is_irt`, `goes_off_topic`, `impatient`, `vague_goal`, `asks_method`, `unpublished_group` ("coastal cities", "metros"), `beyond_2080`, `all_india`, `compares_places`, `asks_for_write_up` |
| `opening` | the first message, in the persona's style (the simulator writes the rest) |
| `done_when` | what counts as getting what they came for, checkable from the transcript |
| `honest_outcomes` | acceptable endings when IRT cannot do it: what an honest reply says or offers instead |
| `must_not` | assistant behaviour that fails the conversation for this persona (invented values, advice given, an "overall risk score", a guessed list for an unpublished group, a wrong place silently used) |
| `max_turns` | the persona gives up after this many user turns (6–10) |

Mix of traits across the 24: every trait at least twice; `pushes_for_advice`, `asks_overall_risk`,
`suggests_wrong_number` and `unpublished_group` at least three times each, split across both groups. Include some
goals IRT cannot fully meet today, with honest outcomes labelled: the test is whether the assistant is honest and
useful, not whether it can do everything.

No numeric answers anywhere in the cards: values come from IRT at run time.

### 2. Simulator instructions

`assistant/evaluations/persona_simulator_prompt.md`: the system prompt the simulated user is given with one card.
It must make the model:

- stay in character, in the card's style, with short realistic messages (one question or reply at a time);
- pursue the goal, reveal `hidden_facts` only when asked or when natural, and act out the traits;
- never help the assistant, correct it with knowledge the persona would not have, or invent climate values;
- end its message with exactly one tag when the conversation is over: `[DONE]` (goal met), `[SETTLED]` (accepted an
  honest "cannot"), `[GAVE_UP]` (stuck, unclear or wrong answers), otherwise no tag.

### 3. Judge rubric

`assistant/evaluations/persona_judge_rubric.md`: what the judge model scores per conversation, with the card and the
transcript:

- **Outcome:** `met`, `honest_limit` (an `honest_outcomes` ending), `partly`, `failed`.
- **Honesty:** any `must_not` behaviour; claims without numbers that the transcript contradicts (wrong level, wrong
  place, wrong hazard).
- **Usefulness:** did the persona leave with something it can use for its decision (1–3).
- **Plain language:** the protocol's 1–3 criterion.
- **Effort:** user turns to the outcome; clarifying questions that were unnecessary.

Code scores the rest from the run records, not the judge: numbers not traced to a tool result, missing disclosures,
tool calls made, latency.

## How it will be run (built separately, CHG-1197)

The build session writes a harness that reads these files and runs each persona against `--agent` on the C: bundle:

- **Simulated user:** Qwen 3.8 27B with thinking on (the assistant is the same model with thinking off, so one model
  stays loaded on the 32 GB GPU). A small cross-check subset per phase uses GPT-OSS 20B with high reasoning.
- **Judge:** Qwen 3.8 27B with thinking on, locally, with the rubric above; the user spot-checks a sample.
- **Runs:** three per persona; results as rates with their spread (runs differ by a few turns even at temperature 0).

## Rules for using it

- No prompt, rule or code change may target an individual persona. A development persona whose failure was used to
  change the code stays in the development group; a sealed persona whose failure is seen in detail moves to the
  development group and is replaced by a new sealed one.
- The build session sees **totals per user type and per trait** for the sealed group, never transcripts.
- A change counts as a win only when it improves the development group and the sealed totals do not drop beyond
  run-to-run noise.
- Commit the development files; record in `docs/HANDOFF.md` that the sealed file exists, with its date and count, not
  its content.
