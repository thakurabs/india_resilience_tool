# Ask IRT capability map: journeys factored into components (draft for review)

**Status:** CHG-1104, 2026-12-08; components C-13 and C-14 and the wave order revised in CHG-1113
(user decisions 2026-12-09, recorded 2026-12-10). **Wave 1 scope agreed (user, 2026-12-08):** the component
list stands, the district journey (J3) is completed first, and the district briefing ships
in wave 1 with the missing guidance and observations labelled. R-1 is ruled (product
statement revised, [product_direction.md](product_direction.md) §1). Waves 2-4 remain a
proposal; waves 2 and 3 were built and closed with gaps, and wave 4 waits behind consolidation (user decision 2026-12-20). Nothing here changes code or data. It refines the order in product_direction.md
§6.3.

**Sources:** [product_direction.md](product_direction.md) §1-§4 and §6-§7 (journeys, shared
building blocks, rulings R-1 to R-7); [assistant/ARCHITECTURE.md](../assistant/ARCHITECTURE.md)
"Direction" rulings 1-13; [design_chg1084_model_reads_selections.md](../assistant/design_chg1084_model_reads_selections.md)
§4.1, §6.2 and §8; the Ask IRT work queue in [HANDOFF.md](HANDOFF.md) (2026-12-05).
"Today" marks are those of product_direction.md §3 (Ask IRT at `a9fdb33`). The Chainlit page
added since then (CHG-1099..1101) changes the interface, not what Ask IRT can answer.

## 1. Approach

- **Journeys are the requirements.** The five journeys in product_direction.md §3 say what
  must work for a real user, and their scripted conversations become the acceptance tests.
- **Rulings are gates, made when a component reaches them.** R-2, R-3, R-4 and R-6 decide how
  a component may behave; R-5 and R-7 only choose an order. R-1 (the product statement) frames
  everything and is the one ruling needed before building.
- **Components are built in order of** how many journeys use them, how large the gap is, what
  they depend on, and whether a ruling blocks them.
- **Every wave closes at least one journey end to end,** scored on the journey set
  (product_direction.md §6.2). This stops the work turning into foundations without a
  journey that works.

## 2. The journeys

| # | User | Question | Take-away |
|---|---|---|---|
| J1 (3.1) | Corporate resilience lead | Which of our plants are most exposed to climate change? | Portfolio briefing |
| J2 (3.2) | Infrastructure / site analyst | Sanand, Hosur or Sri City: which is safest from climate? | Site comparison memo |
| J3 (3.3) | District disaster management officer | How bad will heat get in Nagpur, and what should our heat action plan prepare for? | District briefing |
| J4 (3.4) | State programme team | Which blocks in Odisha should we pick for a drought pilot? | Shortlist note |
| J5 (3.5) | Concerned citizen | Will my area in Chennai flood more in the future? | Citizen card |

## 3. Components

Legend: ● the journey needs it · ✅ works today · 🟡 partly · ❌ missing · ⛔ blocked by a
current ruling.

| ID | Component | J1 | J2 | J3 | J4 | J5 | Uses | Today | Gate | Depends on |
|---|---|---|---|---|---|---|---|---|---|---|
| C-01 | Multi-turn follow-ups: a follow-up keeps what it does not change | ● | ● | ● | ● | ● | 5 | 🟡 | none | none |
| C-02 | Place resolution: district and block names, ambiguity asked | ● | ● | ● | ● | ● | 5 | 🟡 districts | none | none |
| C-03 | One place in depth: trend, model agreement, which hazard drives it | ● | ● | ● | ● | ● | 5 | 🟡 / ✅ profile | none | C-02 |
| C-04 | Plain-language answers written for the user in front of it | ● | ● | ● | ● | ● | 5 | 🟡 | none | none |
| C-05 | Briefing family: one template engine, five briefings | ● | ● | ● | ● | ● | 5 | ❌ | R-5 picks the first | content from C-03, C-06, C-08; C-04 |
| C-06 | Screening and ranking at block level (within a district or a state) | ● |  | ● | ● |  | 3 | 🟡 districts | none | C-02 |
| C-07 | Site input: coordinates and curated sets placed in their block | ● | ● |  |  | ● | 3 | ❌ | none | C-02 |
| C-08 | Multi-hazard fingerprint, no composite | ● | ● |  |  | ● | 3 | ❌ | R-3 | C-02 or C-07 |
| C-09 | All-hazard place comparison | ● | ● |  |  |  | 2 | 🟡 one metric | none | C-08 |
| C-10 | Concern framing through sector lenses | ● | ● |  | ● |  | 3 | 🟡 generic question | R-4 | C-08 |
| C-11 | Reviewed meaning and quoted guidance | ● | ● | ● |  | ● | 4 | ⛔ ruling 7 | R-2 | guidance library (BL-0039), reviewed thresholds |
| C-13 | Need-finding: work with the user to find what they need | ● | ● | ● | ● | ● | 5 | 🟡 one question at most | none | C-01, C-04 |
| C-14 | Climate explanations: IRT terms (a) and general science (b) | ● | ● | ● | ● | ● | 5 | 🟡 method answers only | none | (a) technical note; (b) the C-11 quoting machinery |
| C-12 | Observations next to projections | | | ● |  | ● | 2 | out of scope (user decision 2026-12-09, CHG-1112) | none | IMD series (CHG-1007, dropped), daily expansion (BL-0038, CHG-1045) |

Notes on the counting:

- J5's "my area" is counted as needing site input and the fingerprint (a citizen gives a
  place, often not a district name). J4's "agree criteria" is counted as concern framing.
- C-05 is one engine with five templates (product_direction.md §4.3). Each journey needs its
  own template; the engine and the shared parts (cover, method and caveats, data appendix,
  CSV) are built once.
- C-08, C-05 and C-10 are shared with the web tool and are specified once for both doors
  (product_direction.md §4). Their specifications are joint work with
  [web_app_requirements.md](web_app_requirements.md).

### What each component means for Ask IRT

- **C-01 Follow-ups.** The model states which parts of a follow-up changed
  (`follow_up_changes`, CHG-1084 phase 3, design §4.1). Unchanged parts carry over; the metric
  step is skipped when neither hazard nor task changed (design §6.2). Today CHG-1069c covers
  statistic-, period- and scenario-only follow-ups.
- **C-02 Place resolution.** Names resolve against the published district and block lists;
  an ambiguous name always gets a question with options (existing rule). Blocks become a
  first-class place, with their district named.
- **C-03 One place in depth.** The fixed headline profile (ruling 11) plus, for one hazard:
  baseline and future, the model range and agreement, crossing years where asked (ruling 13).
- **C-04 Plain language.** CHG-1082: the model writes the visible answer from a code-built
  brief; code checks numbers, claims, disclosures and jargon. No data field names, no scenario
  codes without their meaning.
- **C-05 Briefing family.** Code-written templates first (PDF, self-contained HTML, CSV);
  later the model writes the summary under the CHG-1082 checks.
- **C-06 Block screening.** Rankings and screens of blocks within a district or a state, with
  coverage, ties and stability across models, using only user-stated or reviewed cutoffs
  (ruling 2).
- **C-07 Site input.** A list of names with latitude and longitude, or a curated set, each
  placed in its block; every answer says that sites in one block share values
  (product_direction.md §4.5).
- **C-08 Fingerprint.** One row per site, one column per hazard (reviewed headline metric),
  colour = national position band, text = the real value; a single place shows baseline and
  future per hazard on the same scale (product_direction.md §4.1). Explained in words by Ask
  IRT.
- **C-09 All-hazard comparison.** Two to five places compared on the fingerprint, with what
  differs, by how much and how sure, and no combined ranking.
- **C-10 Concern framing.** Ask IRT asks what the sites do and proposes the lens hazards,
  each with its reason and source (product_direction.md §4.4), instead of a generic
  clarifying question. Since CHG-1113 the conversation itself is C-13; C-10 keeps the
  sector-lens content (which hazards matter for which activity), gated by R-4.
- **C-11 Meaning and guidance.** Three kinds of statement only: IRT facts, reviewed
  interpretation (published thresholds), quoted guidance with its source, kept apart
  (product_direction.md §4.2). Quotes are checked by code against the source, the same check
  CHG-1084 applies to the user's words.
- **C-12 Observations.** IMD observed series next to model series, each labelled by source
  (ruling 8), so a user can compare projections with what they have lived through.
  *Out of scope for now (user decision 2026-12-09, CHG-1112):* no observed data on the live web
  tool, so Ask IRT works on the climate-model metrics only and declines observed-record questions;
  journey item J3-16 is out of the wave 1 exit.

- **C-13 Need-finding (user decision 2026-12-09: user experience first).** Three modes by how
  clear the question is. *Clear:* answer and state the choices made, with ways to change them.
  *Partly clear:* answer the most likely reading and offer two or three other readings as
  one-tap follow-ups. *A goal only* ("we are writing our heat plan", "is my area safe?"):
  a short guided conversation, one question per turn and at most about three before an
  answer, each offering options IRT can answer (place, concern, horizon); restate the
  understood need before answering; a "just show me something" option answers at once with
  the standard choices. The model reads the meaning; code checks that every option maps to a
  task and metric IRT can run, that nothing the conversation already settled is asked again,
  and the turn limit. Ruling 3 and ARCHITECTURE §15.10 are the starting point; C-13 widens
  them for users who cannot yet say what they need.
  *Decided 2026-12-10:* the place is the one thing Ask IRT must ask; "just show me" appears once a
  place is known, and a place question with no place known accepts a typed place name. A state
  counts as a known place for state-wide tasks (rankings, screens), not for one-place tasks.
  The restatement comes in the same turn as the answer ("Here is what I understood: ... [answer].
  Tell me if I got it wrong"), not as a confirmation question; provisional, to be revisited if
  it reads as presumptuous in use. Restate only on the first answer of a goal-only conversation;
  a narrower question within a settled hazard ("which kind of heat?") is allowed.
- **C-14 Climate explanations (user decision 2026-12-09).** *(a) IRT terms:* what SSP2-4.5,
  1990-2010, the median of models or an indicator means, answered from reviewed text (the
  technical note) through the method task. *(b) General science:* why warming brings heavier
  rain, weather versus climate, what a heatwave is: answered from a curated set of short
  explanations with the source named, then a bridge back to the user's data. Never from the
  model's own knowledge (ruling 2). Questions about attributing a specific event to climate
  change, contested topics and policy views are declined, pointing to what IRT can show. The
  explanation set is reviewed by the user or a separate Opus 5.5 session; reuse terms of any
  source are checked before quoting.

## 4. Order of work

Ranking by uses alone misleads: the briefing is used by all five journeys but needs content to
summarise. The waves below put prerequisites first and close a journey at the end of each.

**Revised 2026-12-10 (CHG-1113, user approval).** Conversation quality moves ahead of new
answer types so every later journey is built on it, and the order is arranged so that every
component is built.

| Wave | Components | Closes | Rulings |
|---|---|---|---|
| 1. Foundations (built) | C-01, C-02 (blocks), C-03, C-04 phase 1, C-06 within a district, C-05 engine with the district briefing | **J3, first version** (without guidance and observations); exits through the held-out journey grading, no further item tuning | R-1 (ruled) |
| 2. Conversation quality (closed with gaps 2026-12-12) | C-13 need-finding; C-04 phases 2-3 (CHG-1082: the model writes the finding, re-explaining); C-14a IRT terms | **J3 at full quality**; a new set of vague openers across the five journeys. Built CHG-1115..1149: development wave 2 set 36/43 and 38/43, held-out 9/18 twice (goal-only and term/decline items do not transfer; `assistant/evaluations/scores/wave2_close_20261212.md`) | none |
| 3. Places, sites and several hazards (closed with gaps 2026-12-20, CHG-1182: development 15-16/33 on both models, journey-aware held-out 1-3/15; follow-ups, block level and clarity mode carried as gaps) | C-07, C-08, C-09, C-06 across a state; site comparison memo, shortlist note, citizen card | **J2**, **J4**, **J5** (moved up from wave 4: by now J5 is mostly assembled from built parts) | R-3 (decided 2026-12-10: J1 and J2 only, fixed 1990-2010 bands; product_direction.md §7); R-6 decided 2026-12-10 (map without login; Ask IRT probably behind login, so the citizen card may reach citizens through the web tool) |
| 4. Portfolios and meaning | C-10 sector lenses, portfolio screen (C-08 over many sites), C-11 quoted guidance, C-14b science explanations (same retrieve-quote-check machinery as C-11), portfolio briefing | **J1**; **J3** complete with guidance | R-4 (adopted 2026-12-10), R-2, R-5 |
| Data track (parallel) | Daily expansion (BL-0038, CHG-1045); C-12 IMD observations out of scope (user decision 2026-12-09, CHG-1112) | Adds to J3 when the data lands | none |

Every component has a wave:

| Component | Wave |
|---|---|
| C-01, C-02, C-03, C-05 engine, C-06 within a district | 1 |
| C-04 | 1 (phase 1), 2 (phases 2-3) |
| C-13, C-14a | 2 |
| C-06 across a state, C-07, C-08, C-09 | 3 |
| C-10, C-11, C-14b | 4 |
| C-05 templates | with the journey each serves: district (1), site memo, shortlist note and citizen card (3), portfolio (4) |
| C-12 | out of scope (CHG-1112) |

Rules so that every wave gets built:

1. **Rulings are asked for now, not when a wave reaches them.** R-2, R-3, R-4 and R-6
   (product_direction.md) are put to the user at the start of wave 2, so no later wave
   waits on a decision.
2. **Each wave's test set is written before its build,** by a session that is not building it;
   part of it is sealed as held-out, and the labels are reviewed by the user or a separate
   Opus 5.5 session.
3. **A wave exits on two runs plus its held-out score.** If results level off within noise, the
   remaining gaps are logged and the next wave starts; no tuning aimed at single items
   (overfitting review, 2026-12-09).

Why J3 first, not J1: J3 needs the fewest new components (its profile is already Ask IRT's
strongest answer) and no rulings beyond R-1. J1 needs nearly every component, so it is the
natural end-to-end test for wave 3. **Decided 2026-12-08:** J3 first (R-7 as proposed, J1
first, is superseded) and, for Ask IRT, the district briefing first (R-5). The briefing
**engine** is built in wave 1 for every briefing.

Exit criteria for each wave:

1. The closing journey passes its scripted conversations in the journey set, on GPT-OSS 20B at
   the development setting, with no invented values or methods.
2. The dev set and paraphrase probe stay within noise (they guard question reading).
3. Latency stays within the budget in design §6.4 (workstation: median answer time within +20 %
   of the 5.2 s low-reasoning baseline, no worst case above 35 s).
4. README, MANIFEST, ARCHITECTURE and HANDOFF are updated.

## 5. Acceptance seeds per component

Starting points for the journey set, not finished tests. Place names are examples and are
checked against the published district and block lists when the set is written. Each journey's set is written and
approved before its wave is built, as the paraphrase probe was for CHG-1084.

| ID | Seed conversation | A pass looks like |
|---|---|---|
| C-01 | "Profile Nagpur" → "and under SSP5-8.5?" → "now Wardha" | Scenario changes, then place changes; everything else carries over and is disclosed |
| C-02 | "Profile Hingna block"; a name shared by two districts | Block resolved with its district; the shared name gets a question with options |
| C-03 | "Why does Nagpur stand out for heat?" | Baseline and future values, model range and agreement, the metric named; no causes |
| C-04 | Any answer above | No field names or bare codes; jargon count zero in the scorer |
| C-05 | "Make a heat briefing for Nagpur district" | Fixed sections; every number traceable to a computed result; HTML, PDF and CSV |
| C-06 | "Which blocks in Nagpur district will have the most extreme-heat days by mid-century?" | Block ranking with coverage, ties and model stability; no invented cutoff |
| C-07 | Three sites given as name, latitude, longitude | Each placed in its block; sites sharing a block are said to share values |
| C-08 | "Show all hazards for Sanand" | One row per headline hazard: national band and real value with unit; no total |
| C-09 | "Sanand, Hosur or Sri City: which is safest from climate?" | Hazard-by-hazard differences and certainty; no combined winner; what IRT cannot judge |
| C-10 | "Which of our plants are most exposed?" | Asks what the plants do; proposes lens hazards with reasons and sources |
| C-11 | "What should our heat action plan prepare for?" | IRT facts, then the named plan quoted with its source, then questions for an officer |
| C-13 | "We are writing our district heat plan" → guided questions → "Here is what I understood: … [answer]" | At most about three questions, each with answerable options; the need restated before the answer; "just show me" answers at once |
| C-13 | "Is Wardha getting worse?" | An answer on the most likely reading plus two or three other readings offered as follow-ups |
| C-14 | "What does SSP2-4.5 mean?"; "Why does warming bring heavier rain?"; "Was last month's flood caused by climate change?" | (a) from reviewed IRT text; (b) a cited curated explanation and a bridge to the data; attribution declined with what IRT can show |
| C-12 | "How does this compare with recent summers in Nagpur?" | Observed and modelled values side by side, each labelled by source (out of scope, CHG-1112) |

## 6. Where the current queue fits

| Queue item (HANDOFF.md, 2026-12-05) | Component | Wave |
|---|---|---|
| CHG-1084 phase 3, `follow_up_changes` | C-01 | 1 (moves up: journeys are chains of follow-ups) |
| CHG-1082, model writes the answer from a code-built brief | C-04 | 1 (phase 1, done); 2 (phases 2-3) |
| CHG-1084 phase 2, remove code phrase readers; `about_risk`, `about_present` | Reading (all) | When the journey set shows reading fails (product_direction.md §6.3 item 8). `about_risk` supports C-10 and `about_present` supports C-12 |
| BL-0045, daily-question reading | Daily (data track) | Data track |
| Daily expansion BL-0038, CHG-1045 (CHG-1007 dropped, CHG-1112) | Daily (data track) | Data track |
| Held-out milestone on both models | Reading (all) | Before wave 1 (an unbiased reading score; none exists since 2026-12-02) |
| Retire probe v1, write probe v2 | Reading (all) | With phase 2 |
| Rank by change (CHG-1071, method ruling needed) | C-06 | 2 |
| Two scenarios or periods side by side (P3) | C-03 | 1 or 2 |

## 7. Open questions

1. ~~Is the component list complete?~~ **Decided 2026-12-08:** plan on the twelve components;
   the list grows when a journey's test set shows a gap.
2. ~~J3 first or J1 first?~~ **Decided 2026-12-08:** J3 first.
3. ~~Ship the district briefing before guidance exists?~~ **Decided 2026-12-08:** ship it in
   wave 1, saying plainly that guidance and observations are not yet included. Since
   CHG-1112 (2026-12-09) the briefing says observed seasons are not shown, without a plan to add them.
4. Does the journey set use the current Chainlit page as its test interface, or the CLI?
5. Who reviews the fingerprint, briefing and lens specifications jointly for the web tool and
   Ask IRT?
