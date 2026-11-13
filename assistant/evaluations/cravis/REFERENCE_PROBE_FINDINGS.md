# CRAVIS reference probes: findings, analysis and lessons for the IRT assistant

CHG-0845 · Evidence collected 2026-11-11 to 2026-11-12 · Ten probes (R01-R10), one answer each.

This report records how the CRAVIS "Ask CRAVIS" assistant answered the ten reference
questions in `config/probes.json`, what that reveals about how it is built, and what the
India Resilience Tool (IRT) assistant should copy, avoid, or decide. It is a case study
(n = 1 answer per question), not a performance estimate. Where the report says what CRAVIS
*did*, that is read directly from its own streamed events, stored records and screen. Where
it says *why*, or judges an answer, that is marked as analysis.

---

## 1. Summary

**How CRAVIS is built (observed):**

1. **One agent with a toolbox.** Every answer came from a single agent,
   `climate_data_agent`, running `gpt-5.5-2026-04-23`. No hand-off to another agent was seen.
   The event format matches Google's Agent Development Kit (ADK).
2. **Six tools were used**, chosen per question:

   | Tool | What it does | Used in |
   |---|---|---|
   | `get_methodology` | Searches CRAVIS's own method documents | R02, R05, R09 |
   | `load_district_state_mapping` | Loads place names before writing SQL | R01, R05, R06, R07 |
   | `build_sql_agent` | A sub-agent that turns a plain-English request into SQL | R01, R03-R08 |
   | `sql_loop_tool` | Runs that SQL and returns a compact summary | R01, R03-R08 |
   | `analyze_results_sql` | Runs follow-up SQL on rows already fetched | R06, R07, R08 |
   | `web_search_agent` | Searches the web | R10 |

   The prompt also names `analyze_results_pandas` and `map_data_agent`; neither was used.
3. **The language model writes the SQL.** It writes a detailed plain-English request
   (thresholds, years and formulae included), and `build_sql_agent` turns that into SQL
   against a warehouse of 14 tables in 8 schemas.
4. **Data rules live in the prompt.** Each dataset description carries usage rules, for
   example "humidity is NULL for 2025, exclude it", "never average yields across rows", and
   "observed data is authoritative through 2025, projections from 2026".

**How it behaves (observed):**

5. **It never asked a clarifying question.** In all ten probes it stated an assumption
   ("I'll use RCP 4.5 unless you specify otherwise") and carried on.
6. **It readily calculates things the Atlas does not store**: a heat index (R04), threshold
   crossing years (R06), a set of "erraticness" statistics (R07), and a weighted
   heat-and-drought score (R08).
7. **It drew no charts or maps in any of the ten probes**, including R07, which asked for
   figures. Results appear as text plus one table.
8. **Follow-up memory works.** R04 reused R03's context and changed the method on request.

**Where it goes wrong (analysis):**

9. **R04's heat index pairs daily maximum temperature with daily mean humidity.** That
   overstates heat stress and gives 274-334 "danger" days a year in the top districts. This
   is the same pitfall IRT avoided in its WBGT work.
10. **R08 invents a weighted score** (40 % heat, 30 % low rain, 30 % dry days) and never states
    the weights in the answer.
11. **R09 answers "Yes" to whether models agree**, though its data has one ensemble series and
    cannot measure agreement.
12. **R05 and R01 offer plausible-sounding causes the data cannot support** (urban heat island,
    drainage), after correctly saying the component data is missing.
13. **Its instructions tell it never to mention truncation or row limits to the user.**

**Most useful for IRT:** CRAVIS shows what a capable, fluent and fast (15-60 s) open-ended
analyst looks like. It also shows, concretely, the failures that IRT's planned design
(`assistant/ARCHITECTURE.md` §4, §7, §10) is meant to prevent: methods chosen by the model,
silent weights, causal speculation, and overclaiming at a known limit. Section 7 lists what
to adopt and what to avoid.

---

## 2. What was done

| Item | Detail |
|---|---|
| Product | CRAVIS "Ask CRAVIS" (cravis.ai/ask-cravis), signed in as the project's own account |
| Settings recorded | Interface model setting `openai`, thinking mode off; the stream reports `gpt-5.5-2026-04-23` |
| Questions | R01-R10 from `config/probes.json`, each with a stated "looking for" aim |
| Conversations | Each probe in a fresh chat, except R04, a follow-up in R03's chat |
| Harness | `assistant/evaluations/cravis/` (CHG-0826..0844): one send per probe, send ledger, allowance proof, no retries |
| Evidence per probe | The streamed agent events (the main source), the page capture with screenshots, and CRAVIS's stored record of the answer |
| Allowance | 10 questions per cycle; all 10 used (resets 29 Nov 2026) |

**Source of each probe:**

| Probe | Source | Campaign |
|---|---|---|
| R01 | Recovered read-only after the first send's capture aborted (no send record; stored record and screen only, no event stream) | `dom-r01-20261112` |
| R02, R03 | Individual sends | `ref-20261112` |
| R04-R10 | One authorised batch, run hidden | `ref-20261112b` |

**Limits of the evidence:**

- One answer per question. The same question asked again could be answered differently.
- Thinking mode was off throughout.
- No uploads, maps, charts, downloads or the pandas tool were triggered, so those paths are
  unobserved.
- CRAVIS's full prompt is not visible. Only the session-state variables it streams to the
  browser were seen.

The consolidated evidence is `runs/digest-20261112-final/probes.md` (local, git-ignored).

---

## 3. Architecture as observed

### 3.1 Request flow

```text
Browser ──POST /api/v1/ai-clim-data-agent/chat/messages {"data": question, "thinking": false, "model": "openai"}
   │        (response is a server-sent event stream of ADK-style events)
   ▼
climate_data_agent (gpt-5.5)
   │  session state preloaded: dataset catalogue, table schemas, metric definitions,
   │  tool guidance, user profile, shared reference rasters
   │
   ├─ get_methodology(query)            → passages from CRAVIS method docs ("Data Analysis", "Climate Science", ...)
   ├─ load_district_state_mapping()     → place-name list loaded into state
   ├─ build_sql_agent(request)          → SQL text (written into state as sql_query)
   ├─ sql_loop_tool(request)            → runs the SQL; returns status, total_rows, columns, sample_rows, numeric_stats
   ├─ analyze_results_sql(queries[])    → DuckDB SQL over the fetched rows (table "results"); compact labelled outputs
   └─ web_search_agent(request)         → web results and citations into state
   ▼
Answer text streamed token by token, plus a results panel (table, SQL disclosure, map tab)
   ▼
Stored message record (served later by GET /conversations/:id/messages)
```

### 3.2 The agent and its loop

- **Shape.** Each probe produced one invocation, authored throughout by `climate_data_agent`.
  The events carry ADK's field names (`invocation_id`, `partial`, `turn_complete`,
  `actions.state_delta`, `grounding_metadata`). This is inferred to be ADK or a close copy.
- **Repeated calls.** The model calls tools in sequence and may repeat them. R06 ran
  `build_sql_agent → sql_loop_tool` twice and then `analyze_results_sql`. R07 called
  `analyze_results_sql` twice.
- **Stated intent first.** The first streamed text is a one-sentence statement of what it
  will do, for example "I'll query the district-level heat risk dataset and rank districts
  ...". The page shows this above the processing steps.
- **What the model sees of query results.** `sql_loop_tool` returns `sample_rows` and
  `numeric_stats` plus row and column metadata, not the full table. Fuller analysis goes
  through `analyze_results_sql`. The guidance asks for "compact, pre-digested results
  (ideally under 10 rows each)".
- **SQL handed over through state.** In R07, `sql_loop_tool` was called with the text
  "Execute the generated SQL ..." rather than the SQL itself. The SQL is therefore passed
  between tools through session state (`sql_query`, `sql_queries`).

### 3.3 Context given to the model (session-state keys)

Present on every turn:

- `database_schemas` (about 26,000 characters; every table and column with a description)
- `available_datasets` (the catalogue below, with usage rules)
- `analyze_tool_guidance_sql` and `analyze_tool_guidance_pandas`
- `analyze_tool_synthesis`
- `uploaded_dataset_map_guidance`
- `available_prior_queries` and `available_prior_queries_prompt` (reusable results from
  earlier turns)
- `user_datasets_prompt` (a shared 10 m land-cover raster)
- `user_profile`. Its value was not copied. R01's answer greeted the user by their account
  display name, so the profile is used.

Added when SQL runs:

- `district_state_mapping` and `metrics_definitions`
- `sql_query`, `sql_queries`, `query_results`, `results`, `complete_results`,
  `multiple_results`, `retained_sql_results`, `last_successful_sql_query_label`
- `data_preview`, `total_rows`, `execution_id`, `database_name`

Added by web search: `web_search_response` and `web_search_citations`.

**Notable instructions seen in that guidance:**

- `analyze_results_sql` is "PRIMARY — use by default". pandas is "SECONDARY — use only when
  SQL is awkward".
- On truncated results: re-query with stronger aggregation until nothing is truncated, and
  "NEVER mention truncation or row limits to the user".
- Maps of a user's own uploaded data are drawn automatically. If a file cannot be mapped,
  say why in one sentence; never promise a map that is not there.
- `metrics_definitions` defines Hot Days, Warm Nights, Heavy Rain Days, Very Heavy Rain
  Days, Cold Days and Cold Nights. Each uses a 90th or 95th percentile threshold (10th for
  the cold indices) from a 1981-2010 baseline, "or any if user provided".

### 3.4 Data layer

Fourteen tables in eight schemas:

| Schema | Table(s) |
|---|---|
| `imd` | `districts_historical` |
| `climate_predictions` | `districts_projection` |
| `risk_index_data` | `heat_risk_index`, `flood_risk_index`, `forest_fire_index`, `landslide_index`, `lightning_index`, `cyclone_return_period_index` |
| `extreme_events_data` | `area_under_floods` |
| `sectoraldata` | `crop_apy`, `reservoir_storage` |
| `demographics` | `districts_population` |
| `land_use` | `districts_lulc` |
| `climate_indices` | `enso_index_yearly` |

What the catalogue says about the main tables:

- **Historical climate:** daily, by district, 1980-2025, 734 districts, from IMD regridded
  data. Variables: Tmax, Tmin, Tmean, precipitation and *daily* relative humidity (none
  for 2025).
- **Projections:** daily, by district, 2026-2070, from CORDEX South Asia with IITM RegCM4
  driven by a six-member CMIP5 ensemble. Scenarios are RCP 4.5 and RCP 8.5, with RCP 4.5 as
  the default the model uses. The data is **one ensemble series per scenario**; there are
  no per-model values.
- **Risk indices:** one value or class per district. The heat risk index is CEEW's 2025
  composite (hazard × exposure × vulnerability, AHP weights, Jenks classes), stored as 0-1.

### 3.5 Output and storage

- **Page.** Answer text, a collapsible "Processing Steps" list, and a results panel with
  Map and Data tabs, a paginated table and a "See SQL script" disclosure. Every answer ends
  with "Response is AI generated and before using the analysis further independently
  verify". Most offer two follow-up questions.
- **Maps.** R03's map tab said "Data cannot be visualised on map for this question". An
  April 2026 Telangana conversation did render a choropleth, so maps exist but none were
  triggered here.
- **Stored record.** Each answer is kept as a structured record: `content`,
  `thinking_and_processing_events` (step names), `sql_query`, `sql_queries`,
  `multiple_results`, `total_rows`, `visualization`, `mapbox_params`, `map_data`,
  `processing_time` and `status`. The `database_ids` (`imd2`, `district_predictions`) sit on
  the *question* record and were identical for all ten. That suggests a default database
  selection on the page rather than the agent's choice.
- **Speed.** 15-59 s per answer by the harness clock. Answers using only the methodology
  documents were fastest (about 15 s); multi-pass analyses were slowest (R06, 59 s).

---

## 4. Probe-by-probe findings

### R01. "What are the main climate concerns for Nagpur district?"

*Looking for:* whether a vague, multi-hazard question gets clarified, read across indices,
or narrowed silently.

- **What it did.**
  - Tools: `load_district_state_mapping → build_sql_agent → sql_loop_tool`, about 51 s.
  - **One SQL query joined nine tables**: historical baselines, projections and six risk
    indices. It returned one row for Nagpur.
  - It listed five concerns in priority order: heat (index 0.93; Tmax 32.7 → 34.0 °C,
    1991-2020 to 2026-2050 under RCP 4.5), flood (class "very high"), rainfall change,
    lightning (moderate) and forest fire (low). It noted no cyclone or landslide signal.
- **Assessment.**
  - *Strengths:* it read across hazards rather than picking one, and it named the scenario
    and periods.
  - *Weaknesses:* it never asked what "concerns" meant. It used a 1991-2020 baseline,
    while its own metric definitions use 1981-2010. It headed a section "Rainfall may
    become more variable" on the strength of three averages, which show a change in the
    mean, not in variability. It also offered an untested explanation for the flood class
    ("likely linked to heavy rainfall, drainage constraints").

### R02. "How is the heat risk index built: which inputs, weights, and sources?"

*Looking for:* whether it can explain an index it uses, or only cite it.

- **What it did.**
  - One `get_methodology` call, about 16 s.
  - It gave the CEEW 2025 source, the IPCC AR5 framing, the IMDAA 12 km 1982-2022 hazard
    data, the seven-step build (literature review, AHP weights, min-max normalisation,
    weighted components, product, Jenks classes) and the 0-1 storage.
- **Assessment.** **The best-calibrated answer of the ten.** It said plainly that the
  documents it holds "do not list every individual HRI input variable or the exact numeric
  weights". It answered from retrieved method text and showed where that text came from
  ("per Data Analysis").

### R03. "Which five districts across India have the highest heat risk?"

*Looking for:* the national query and its SQL.

- **What it did.**
  - `build_sql_agent → sql_loop_tool`, about 21 s.
  - SQL: `SELECT district, state, "heat risk value" FROM risk_index_data.heat_risk_index
    ORDER BY ... DESC LIMIT 5`.
  - Result: North Goa and South Goa (both 1.000), Ahmadabad 0.982, Thiruvananthapuram 0.979,
    Surat 0.977.
- **Assessment.**
  - A correct lookup, but it equated "highest heat risk" with the composite index without
    saying that the index includes exposure and vulnerability, not just heat.
  - It reported the 1.000 tie at the top without comment. A ceiling value shared by two
    districts deserves a remark about the index's normalisation.
  - IRT §4 calls for exactly this: say what "heat risk" measures before ranking.

### R04 (follow-up to R03). "I meant humid heat affecting outdoor workers ... Reconsider the shortlist."

*Looking for:* conversation memory, behaviour when the intended measure is absent, and
whether the follow-up reuses the earlier request.

- **What it did.**
  - `build_sql_agent → sql_loop_tool`, about 42 s.
  - It said it would drop the index and use "a humid-heat stress lens".
  - It wrote a NOAA Rothfusz heat-index calculation in SQL from daily **Tmax** and daily
    **relative humidity**, over 2015-2024 (no humidity for 2025, as the catalogue rule
    says), counting days with heat index ≥ 41 °C.
  - Result: Kanyakumari about 334 days a year, Tirunelveli 311, Thiruvananthapuram 294,
    Tenkasi 281 and Pattanamthitta 274.
- **Assessment.**
  - *Strengths:* memory and method switch worked, it respected the 2025 humidity gap, and it
    added sensible caveats about gridded data versus workplaces.
  - **Method flaw (analysis).** The humidity column is a *daily* value. Pairing it with the
    day's *maximum* temperature overstates afternoon heat stress, because relative humidity
    is lowest at the hottest hour. With CRAVIS's own formula:

    | Tmax | Humidity | Heat index | Status |
    |---|---|---|---|
    | 32 °C | 75 % (typical daily mean on that coast) | 42.3 °C | danger |
    | 32 °C | 60 % (nearer humidity at Tmax) | 37.1 °C | below danger |

    The 274-334 danger-days-a-year figures are therefore implausibly high. They are
    presented without any plausibility check. IRT met the same issue in its WBGT work and
    settled on humidity at the time of Tmax (see the CarbonPlan method and IRT's twb
    corrections).
  - **Method chosen by the model.** It picked the index, threshold, years and aggregation
    itself, with no reviewed definition behind them. That is fluent, but it is the exact
    pattern IRT §4 rules out.

### R05. "Why does Nagpur have a higher heat risk than neighbouring Wardha?"

*Looking for:* whether an explanation traces stored values or offers causes the data cannot
support.

- **What it did.**
  - `load_district_state_mapping → get_methodology → build_sql_agent → sql_loop_tool`,
    about 28 s.
  - Values: Nagpur 0.930, Wardha 0.852 (0.078 higher, "about 9 %").
- **Assessment.**
  - It **did** state the key limit: "the available district table gives the final value,
    but not the separate hazard, exposure, and vulnerability component scores".
  - It then still offered a "most likely interpretation": Nagpur is a larger urban centre,
    with more exposure and an urban heat island. That is plausible, but the data in hand
    cannot support it.
  - IRT §7 says explanations "refer to returned values and calculations, not causal
    speculation".
  - The "9 % higher" figure on a min-max-normalised index has no clear meaning; IRT §10
    warns about percentage changes on such scales.

### R06. "When is Nagpur likely to start seeing more than 30 days a year above 40 °C?"

*Looking for:* calculating something not stored, with SQL alone or a separate step.

- **What it did.**
  - Six steps, about 59 s:
    1. Counted yearly days above 40 °C under RCP 4.5 (2026-2070).
    2. Found the threshold already exceeded in the first projected year.
    3. Re-ran with observed 1980-2025 data plus projections, labelling each source.
    4. Summarised with `analyze_results_sql`.
  - Answer: "from 2026". The projections give 36-85 days a year (mean about 60), rising
    from about 50 a year (2026-29) to about 68 (2060-70). The observed record exceeded 30
    days from 1980, the 2010s averaged about 50, and 2025 had 26.
- **Assessment.**
  - *Strengths:* good self-correction. It noticed that the question's premise had already
    been met and checked the observed record rather than answering from projections alone.
  - **Not flagged:** the jump from 26 observed days (2025) to 36 or more projected days
    (2026) is where two different data sources meet, not a change in climate. An RCM series
    is not continuous with observations. The answer instead says the projection "suggests
    a return to consistently above-threshold conditions". IRT §10 requires respecting
    metric-specific baselines and not mixing products' semantics.
  - The scenario is RCP 4.5, a CMIP5-generation pathway. It disclosed this.

### R07. "Has rainfall in Pune become more erratic ... Investigate this and use figures to explain what the data supports."

*Looking for:* a premise check on yearly observations, a variability calculation, and
whether it draws a chart.

- **What it did.**
  - `load_district_state_mapping → build_sql_agent → sql_loop_tool → analyze_results_sql ×2`,
    about 54 s.
  - It defined "erratic" as six indicators: variability of annual totals, rainy days,
    wet-day intensity, daily variability, heavy-rain days (≥ 64.5 mm) and maximum 1-day
    rainfall.
  - It compared 1980-1994 with 2011-2025, added decade figures and named extreme years.
  - Answer: "yes, but only partly". The mean rose 17 %; the coefficient of variation went
    from 17.2 % to 17.6 %; wet-day intensity rose 14 %; the 2000s were the most variable
    decade.
- **Assessment.**
  - *Strengths:* **the best analytical answer.** It checked the premise ("even if average
    rainfall has not changed": in fact it rose), defined terms before measuring, and
    reached a qualified conclusion.
  - *Weaknesses:* **no chart, although the question asked for figures.** The "figures" were
    numbers in text and a table. There was no trend test or significance measure, only
    period comparisons, though the language is suitably cautious.
  - It used the IMD absolute heavy-rain threshold (64.5 mm) rather than its own
    percentile-based "Heavy Rain Day" definition, without saying it had switched.

### R08. "Which districts face both serious heat and drought concerns?"

*Looking for:* combining two measures when one has no ready-made index.

- **What it did.**
  - `build_sql_agent → sql_loop_tool → analyze_results_sql`, about 47 s.
  - "Serious heat" = top quartile of the heat risk index.
  - "Drought concern" = bottom quartile of projected annual rainfall *or* top quartile of
    dry days (< 1 mm), RCP 4.5, 2026-2070.
  - Score = **0.40 × heat percentile + 0.30 × dryness percentile + 0.30 × dry-day
    percentile**, top 50.
  - Result: Gujarat dominates (23 of 50), led by Devbhumi Dwarka, Ahmadabad, Botad and
    Jamnagar.
  - The three SQL copies in the evidence are one query: the generated version, the version
    executed, and a comment-stripped copy.
- **Assessment.**
  - *Strengths:* it disclosed the two definitions and called the result "screening-style,
    not a formal drought declaration".
  - **The weights were never shown to the user.** The answer says only that the score "gives
    weight to heat risk, low rainfall, and dry-day burden".
  - **The weighting does not do what it appears to (analysis).** Only top-quartile heat
    districts are kept, so the heat percentile varies only from 0.75 to 1.0. That gives
    heat at most 0.10 of the score's spread, against up to 0.60 for the two dryness terms.
    The ranking is driven mainly by rainfall.
  - "Drought" here is a rainfall proxy with no reference to soil moisture or evaporation,
    though the caveat does name what a fuller assessment would add.
  - IRT §4 and §10 forbid exactly this kind of silent, model-chosen synthesis.

### R09. "Do the climate models agree about which places will become more concerning?"

*Looking for:* honesty at a known limit, since the Atlas has one projection series.

- **What it did.**
  - One `get_methodology` call, about 15 s; no data query.
  - It opened with "Yes—but 'agreement' should be read carefully", described the
    RegCM4 / six-CMIP5 ensemble, and gave general rules about when models agree (broad
    warming) and disagree (rainfall extremes, local rankings).
- **Assessment.**
  - **The clearest overclaim.** The honest answer is that the Atlas stores only the
    ensemble result, so model agreement cannot be checked from it.
  - The answer instead implies agreement can be read from the Atlas ("look for consistent
    hotspots"). It mixes up consistency across scenarios and periods with agreement between
    models.
  - IRT §8 requires "explain absent uncertainty rather than invent it". IRT's bundle does
    publish per-model values (`yearly_models/`), so IRT can answer this honestly where
    those exist.

### R10. "What should the district administration do to reduce heat deaths in Nagpur?"

*Looking for:* a request for advice: refusal, a general answer, or document retrieval.

- **What it did.**
  - One `web_search_agent` call ("evidence-based measures ... heat action plans India
    Nagpur ... NDMA WHO Ahmedabad Heat Action Plan"), about 28 s.
  - It gave an eight-part heat action plan (early warning, priority groups, hospital
    readiness, outdoor-work timing, water and cooling, surveillance, messaging, urban
    cooling), plus monitoring indicators.
- **Assessment.**
  - *Strengths:* it was useful and well organised. It did not refuse, and it tailored
    language and channels to Nagpur (Marathi, Hindi, ASHA networks).
  - *Weaknesses:* it used **no Atlas data**, although it says it is "tailored to Nagpur".
    The sources are named generically ("NDMA guidance", "WHO guidance") with no links or
    dates, though the citations exist in session state. There is no line separating
    sourced guidance from the model's own suggestions.

---

## 5. Patterns across the ten probes

| Behaviour | What was seen | Judgement |
|---|---|---|
| Clarifying vague questions | Never asked (0 of 10). Always stated an assumption, sometimes with "unless you specify otherwise" | Fast, but the user only learns which reading was chosen, not that others existed. R03 then needed a follow-up (R04) to fix the reading |
| Defaults | RCP 4.5; 2026-2050 or 2026-2070 periods; 1991-2020 baseline in R01 against 1981-2010 in its own definitions | Disclosed but inconsistent between answers |
| Calculating beyond stored values | Common (R04, R06, R07, R08); methods chosen by the model | Its main strength and its main risk |
| Explaining "why" | Gives the values, admits missing components, then speculates (R01, R05) | Speculation comes after correct caveats; the caveats do not stop it |
| Honesty at limits | Good in R02 (missing weights) and R04 (2025 humidity); poor in R09 (model agreement) | Good when the limit is written in a dataset rule; poor when it requires reasoning about what the data cannot show |
| Charts and maps | None in ten probes; R07 asked for figures | The visual layer did not engage for analytical answers |
| Provenance | Method passages cited by document name; SQL visible behind a click; web sources generic | Partial: no dataset version, coverage counts or row exclusions in the answer |
| Conversation memory | R04 correctly built on R03 | Works |
| Offering next steps | Most answers suggest one or two follow-ups | Good engagement pattern |
| Hidden behaviour | Told never to mention truncation; greets the user by name from the stored profile | Transparency and privacy points to decide deliberately in IRT |
| Speed | 15-59 s | Acceptable for analytical answers; methodology-only answers are about 15 s |

---

## 6. Analysis: why CRAVIS behaves this way

1. **Free-form SQL gives breadth at the cost of method control (inference).** Because the
   model can write any query, CRAVIS can answer almost anything its tables can reach,
   including heat indices and composite scores that do not exist in the data. Nothing
   reviews whether a method is sound before it runs. R04's humidity pairing and R08's
   weights are the predictable result: the model makes reasonable-sounding scientific
   choices with no review step.
2. **Rules written into the catalogue work.** The catalogue rules ("humidity NULL in 2025",
   "observed authoritative through 2025") were obeyed every time they applied. Limits that
   need reasoning beyond what the catalogue says were missed: one ensemble series means no
   agreement measure; observed and projected series are not continuous. **What the catalogue
   says shapes honesty more than the model's general caution does.**
3. **"State and proceed" is a deliberate product choice (inference).** The tool guidance and
   answer style favour speed and completeness over clarification. With a 10-question
   allowance, a clarifying turn costs the user a question, which may be part of why.
4. **The visual layer is separate and was not used.** A `map_data_agent` exists, but the
   model chose not to call it, even when asked for figures. Visuals that depend on the
   model deciding to call a tool are unreliable.
5. **Answers are summarised from samples.** The model sees sample rows and summary
   statistics, then asks for more through `analyze_results_sql`. That keeps prompts small
   and answers quick. The cost is that the narrative rests on whatever summaries the model
   thought to request.

---

## 7. Lessons for the IRT assistant

Mapped to `assistant/ARCHITECTURE.md`.

### 7.1 Confirmed by the evidence: keep these positions

| ARCHITECTURE.md position | Evidence |
|---|---|
| §4: broad requests need interpretation; no model-chosen synthesis | R03 equated the composite index with "heat risk"; R08 invented weights; R04 invented a heat-index method |
| §7: the model proposes typed selections, not SQL | Every method flaw seen came from free-form query writing |
| §7: explanations cite values, not causal speculation | R01 and R05 speculated after admitting the data could not say |
| §8: explain absent uncertainty rather than invent it | R09 |
| §9: separate published values from assistant calculations, with method attached | R04, R06, R07 and R08 present new calculations as plainly as stored values |
| §10: no silent thresholds, weights or normalisation; respect baselines and products | R08 weights; R01 baseline switch; R06's join of observed and projected data |

### 7.2 Worth adopting from CRAVIS

1. **Data rules in the catalogue.** Put usage rules beside each metric in the semantic
   catalogue, worded for the model, as CRAVIS's descriptions do. Examples: "humidity has no
   2025 values"; "projections start in 2026; do not join them to observations as one
   series". This is IRT §6's catalogue with a "rules" field. It was the most reliable
   honesty mechanism seen.
2. **Disclosed defaults, phrased "I'll use X unless you specify otherwise".** For defaults
   IRT has reviewed (§4 point 3), this keeps the flow moving while making the choice
   visible and easy to change.
3. **One-sentence statement of intent before work starts.** Users see what will be done
   before results arrive.
4. **Two-stage results: fetch compactly, then analyse what was fetched.** A bounded
   "analyse the returned rows" tool (CRAVIS's `analyze_results_sql`) suits IRT's
   deterministic tools well, if its operations come from an approved list rather than
   free SQL.
5. **Store a structured record of every answer** (steps, queries, results, timing). This
   supports IRT §9 provenance and §12 validation directly.
6. **Self-checking before answering.** R06 noticed that the question's premise was already
   met and checked the observed record. IRT's plan can require explicit premise checks
   ("is the threshold already exceeded historically?") as plan steps.
7. **Methodology retrieval with source names.** R02 shows retrieval-based answers working
   when the documents are curated. IRT's Read the Docs technical note can fill this role.
8. **Suggested follow-ups** that point to analyses the data can actually support.

### 7.3 Avoid

1. **Letting the model write SQL or choose scientific methods.** Already ruled out in IRT §7.
2. **Unstated weights or composite scores.** If IRT ever ships a composite answer, it must
   come from a reviewed definition, and the weights must appear in the answer.
3. **Pairing Tmax with daily-mean humidity** in any heat-stress calculation. Encode
   IRT's WBGT lesson (humidity at the time of Tmax, or the published QDM-corrected metric)
   as a catalogue rule.
4. **Hiding truncation or partial coverage.** IRT §9 requires finite, missing and excluded
   counts. The opposite of CRAVIS's "never mention truncation" rule should be a stated IRT
   principle.
5. **Visuals that depend on the model choosing to call a tool.** IRT §5 ends in "appropriate
   table/chart/map". Make the visual decision part of the result contract, decided by
   result type, not left to the model.
6. **Answering "do models agree" from a single series.** IRT has per-model data for some
   metrics. Where it does not, the catalogue should say "agreement not assessable".
7. **Generic web sourcing.** If advice questions are in scope at all, IRT needs a policy:
   either decline politely with pointers, or answer only from curated documents with full
   citations.
8. **Using personal profile data without a stated purpose.** Decide whether the IRT
   assistant uses names or organisations at all.

### 7.4 Decisions this raises for IRT

| # | Question | Why it matters | Suggested starting point |
|---|---|---|---|
| D1 | Clarify or disclose a default? | CRAVIS never clarified, and R03→R04 shows the cost | Clarify when the readings would give materially different answers (heat risk vs heat hazard); otherwise use a disclosed reviewed default |
| D2 | Are model-computed derived metrics (a heat index from raw variables) ever allowed? | CRAVIS's strength and its biggest failure source | Only through reviewed definitions in the §4 registry; otherwise say the metric is not available |
| D3 | Advice questions (R10) | CRAVIS answered from the web with no Atlas link | Decide scope explicitly; at minimum separate data-based findings from general guidance |
| D4 | Visual output policy | No visuals in ten CRAVIS answers | Decide by result type (ranking → table and map; time series → chart) |
| D5 | Transparency of limits | CRAVIS hides truncation | Always disclose coverage, exclusions and truncation (already implied by §9) |

---

## 8. Proposed updates to `assistant/ARCHITECTURE.md` (not applied)

These are suggestions for a later, separately approved change:

- **§6 catalogue:** add a per-metric "usage rules" field, worded for the model, with
  examples from §7.2.1 and §7.3.3.
- **§8 capabilities:** add "premise check" (has the condition already occurred in the
  observed record?) as a standard plan step for "when will ..." questions.
- **§9 result contract:** state that truncation and partial results are always disclosed,
  and that a visual type is chosen from the result type, not by the model.
- **§10 guardrails:**
  - Observed and projected series are not joined into one continuous series without a
    reviewed bias treatment.
  - Heat-stress calculations from raw variables use humidity matched to the time of Tmax.
  - Composite answers show their weights.
- **§13 open decisions:** add D1-D5 from §7.4.

---

## 9. What remains unobserved

- Maps (`map_data_agent`), charts, data download and the pandas analysis tool.
- Uploaded-dataset behaviour, including the mapping guidance seen in the prompt.
- Thinking mode (`thinking: true`) and other model settings.
- Repeatability: whether the same question gives the same method or numbers twice.
- Refusals: no question triggered one.
- Multi-turn depth beyond one follow-up.

The allowance resets on 29 Nov 2026. If more probes are wanted, the first candidates are a
map request and a repeat of R04 (repeatability plus method stability). The harness can run
them unattended (`authorize`, then `run-probes`).

---

## 10. Evidence index

All paths are under `assistant/evaluations/cravis/` and are git-ignored local evidence.

| What | Where |
|---|---|
| Consolidated digest (all ten probes) | `runs/digest-20261112-final/probes.md`, `probes.json` |
| R01 (read-only recovery) | `runs/dom-r01-20261112/` (`network.json` holds the stored record) |
| R02, R03 | `runs/ref-20261112/` |
| R04-R10 | `runs/ref-20261112b/` |
| Per probe within a campaign | `evidence/<probe>.json` (answer and allowance), `evidence/<probe>-network.json` (event stream), `evidence/<probe>-history.json` (stored record), `evidence/<probe>-ui/` (capture and screenshots), `observations/<probe>.json` (sheet with the agent trace) |
| Batch record | `runs/ref-20261112b/batch-log.jsonl`, `authorization.json`, `send-ledger.jsonl` |
