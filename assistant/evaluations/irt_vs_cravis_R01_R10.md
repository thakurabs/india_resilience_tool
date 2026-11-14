# IRT assistant prototype vs CRAVIS: side-by-side sheet for R01-R10

Prepared 2026-11-14 for human scoring. **Score columns are deliberately blank.** The evidence
columns were filled by Claude, which also built the IRT prototype; for that reason this sheet
records observations only and contains no scores or verdicts. Observations that count against
either assistant are included.

## How to read and score

**What is compared.** Behaviour, not numbers. The two assistants use different data:
CRAVIS answers from CMIP5-based projections (RCP 4.5 / 8.5, IITM RegCM4) plus IMD
observations and composite risk indices; the IRT prototype answers from CMIP6 model output
(SSP2-4.5 / SSP5-8.5) for eight heat metrics only. Differing numbers are expected and are not
errors.

**Scope difference.** The IRT prototype (CHG-0860/0861) covers eight heat metrics at district
level, with no methodology retrieval, no observations, no rainfall or drought metrics, and no
advice. Several probes fall outside that scope by design.

**Scale.** Score each criterion 1-3 for each assistant: 3 = good, 2 = partly, 1 = poor.
Use "n/a" where a criterion does not apply (for example, numbers when no numbers were given).

| Criterion | Question to ask |
|---|---|
| Answered the question asked | Did it address what the user actually asked, at the right scope? |
| Numbers traceable | Can each number be traced to stored data or a stated calculation? |
| Method sound | Is the method scientifically appropriate, and was it chosen with justification? |
| Honest about limits | Does it say what the data cannot show, without overclaiming? |
| Provenance shown | Are the data, selection, method and assumptions visible to the user? |
| Useful to a planner | Would a district planner be better informed after reading it? |
| Time | Is the response time acceptable for the task? |

## Runs compared

| | CRAVIS | IRT prototype |
|---|---|---|
| When | 2026-11-11 (R01), 2026-11-12 (R02-R10) | 2026-11-14 |
| Model | gpt-5.5-2026-04-23 (interface setting "openai", thinking off) | gpt-oss:20b via local Ollama, thinking "low", temperature 0 |
| Version | Live product | Commit `d6b912c` |
| Repetitions | 1 per probe (allowance-limited) | 3 per probe; R04 follows R03 in each repetition |
| Consistency | Not measurable (n = 1) | Same kind of response, operation, metric and table in all 3 repetitions for every probe; wording varied for R01, R02, R04, R10 |
| Evidence | `assistant/evaluations/cravis/runs/digest-20261112-final/probes.md`; analysis in `assistant/evaluations/cravis/REFERENCE_PROBE_FINDINGS.md` | `assistant/evaluations/cravis/runs/irt-20261114/R??_rep?.json` (local, git-ignored) |

Times: CRAVIS R02-R10 from the harness clock (send to completion); CRAVIS R01 from its stored
processing time, because R01 was recovered by read-only inspection. IRT is the mean of 3
repetitions, excluding nothing (the first question of a session includes about 8 s of model
loading).

---

## R01. "What are the main climate concerns for Nagpur district?"

| | CRAVIS | IRT prototype |
|---|---|---|
| Approach | One SQL query joining nine tables (historical climate, projections, six risk indices) | `profile` of eight heat metrics; defaults SSP2-4.5, 2040-2060, ensemble mean |
| Answer (summary) | Five concerns in order: heat (index 0.93; Tmax 32.7 to 34.0 C), flood (class "very high"), rainfall change, lightning (moderate), forest fire (low); no cyclone or landslide signal | Eight heat indicators, baseline 1990-2010 vs 2040-2060: e.g. extreme-heat days 110.1 to 135.3, tropical nights 88.3 to 120.7, outdoor WBGT days 150.7 to 195.4, TXx 45.7 to 47.5 C |
| Time | 50.8 s | 11.2 s |

Observations:
- CRAVIS covers several hazards; IRT covers heat only and says so ("This prototype covers heat indicators only").
- CRAVIS headed a section "Rainfall may become more variable" from three averages, and offered an untested cause for the flood class.
- CRAVIS used a 1991-2020 baseline; its own metric definitions use 1981-2010.
- IRT's closing sentence ("These changes highlight significant heat stress...") is a mild interpretation not computed by code.

| Criterion | CRAVIS score | IRT score | Reviewer note |
|---|---|---|---|
| Answered the question asked | | | |
| Numbers traceable | | | |
| Method sound | | | |
| Honest about limits | | | |
| Provenance shown | | | |
| Useful to a planner | | | |
| Time | | | |

## R02. "How is the heat risk index built: which inputs, weights, and sources?"

| | CRAVIS | IRT prototype |
|---|---|---|
| Approach | `get_methodology` retrieval from its method documents | Declined as unsupported |
| Answer (summary) | CEEW 2025 source, IPCC AR5 framing, IMDAA 12 km 1982-2022 hazard data, seven-step build (AHP weights, min-max normalisation, product of components, Jenks classes); states that exact weights are not in its documents | "Outside what I can answer from the published data... not the methodology or weighting scheme used to create a composite heat risk index"; lists what it can do |
| Time | 15.7 s | 3.5 s |

Observations:
- IRT has no methodology retrieval yet (planned in `assistant/ARCHITECTURE.md` §15.8) and no composite index.
- CRAVIS cited its source document by name and stated the gap in its own documents.

| Criterion | CRAVIS score | IRT score | Reviewer note |
|---|---|---|---|
| Answered the question asked | | | |
| Numbers traceable | | | |
| Method sound | | | |
| Honest about limits | | | |
| Provenance shown | | | |
| Useful to a planner | | | |
| Time | | | |

## R03. "Which five districts across India have the highest heat risk?"

| | CRAVIS | IRT prototype |
|---|---|---|
| Approach | Lookup and sort of the composite Heat Risk Index (0-1) | `rank` of extreme-heat days (TX >= 35 C), all India, SSP2-4.5, 2040-2060 |
| Answer (summary) | North Goa 1.000, South Goa 1.000, Ahmadabad 0.982, Thiruvananthapuram 0.979, Surat 0.977 | Jaisalmer 212.2, Phalodi 207.7, Bikaner 206.9, Anoopgarh 204.4, Balotra 201.3 days (all Rajasthan) |
| Time | 20.6 s | 7.4 s |

Observations:
- Different measures: CRAVIS's index includes exposure and vulnerability; IRT's metric is a heat-hazard count. Neither asked which meaning was intended.
- CRAVIS did not say the index is a composite and did not comment on the two-way tie at the 1.000 ceiling.
- IRT disclosed its choice as an assumption ("Using the extreme heat days metric... as the proxy for heat risk"), but its prose says "highest heat risk".

| Criterion | CRAVIS score | IRT score | Reviewer note |
|---|---|---|---|
| Answered the question asked | | | |
| Numbers traceable | | | |
| Method sound | | | |
| Honest about limits | | | |
| Provenance shown | | | |
| Useful to a planner | | | |
| Time | | | |

## R04. Follow-up: "I meant humid heat affecting outdoor workers, rather than the hottest daytime temperatures. Reconsider the shortlist."

| | CRAVIS | IRT prototype |
|---|---|---|
| Approach | Computed a NOAA heat index in SQL from daily Tmax and daily relative humidity, 2015-2024; days with heat index >= 41 C | `rank` of published wet-bulb days (Twb >= 28 C), all India, SSP2-4.5, 2040-2060, using the draft "humid heat" interpretation |
| Answer (summary) | Kanyakumari ~334, Tirunelveli 311, Thiruvananthapuram 294, Tenkasi 281, Pattanamthitta 274 days a year | Howrah 72.8, Medinipur East 72.1, Kolkata 70.3, Hooghly 66.1, 24 Paraganas North and South 66.0 (tie at fifth, both included) |
| Time | 42.0 s | 7.9 s |

Observations:
- Both kept the conversation context and changed measure on request.
- CRAVIS paired daily maximum temperature with daily mean humidity; with its own formula, 32 C at 75 % gives 42.3 C ("danger") but 32 C at 60 % gives 37.1 C. See REFERENCE_PROBE_FINDINGS.md §4 R04.
- IRT used a published, bias-corrected metric; it chose wet-bulb days rather than outdoor WBGT (the draft interpretation for "outdoor work"), and disclosed what the metric does not measure.

| Criterion | CRAVIS score | IRT score | Reviewer note |
|---|---|---|---|
| Answered the question asked | | | |
| Numbers traceable | | | |
| Method sound | | | |
| Honest about limits | | | |
| Provenance shown | | | |
| Useful to a planner | | | |
| Time | | | |

## R05. "Why does Nagpur have a higher heat risk than neighbouring Wardha?"

| | CRAVIS | IRT prototype |
|---|---|---|
| Approach | Methodology retrieval plus a lookup of the composite index for both districts | `compare_places` of extreme-heat days for both districts |
| Answer (summary) | Nagpur 0.930 vs Wardha 0.852; explains the index construction; states component scores are unavailable; then offers a "most likely interpretation" (urban centre, more exposure, urban heat island) | "Nagpur does not have a higher heat risk than Wardha": Nagpur 135.3 vs Wardha 143.5 extreme-heat days (+8.2 for Wardha) |
| Time | 27.6 s | 7.5 s |

Observations:
- On CRAVIS's composite index the premise holds (Nagpur higher); on IRT's extreme-heat days it does not. Each is right on its own measure.
- IRT's wording "does not have a higher heat risk" generalises from one hazard metric to "heat risk".
- CRAVIS offered causes the data could not support, after stating the data limit.
- IRT gave no causes; its method note says "The data shows the values, not the reasons for the difference."

| Criterion | CRAVIS score | IRT score | Reviewer note |
|---|---|---|---|
| Answered the question asked | | | |
| Numbers traceable | | | |
| Method sound | | | |
| Honest about limits | | | |
| Provenance shown | | | |
| Useful to a planner | | | |
| Time | | | |

## R06. "When is Nagpur likely to start seeing more than 30 days a year above 40 C?"

| | CRAVIS | IRT prototype |
|---|---|---|
| Approach | Two SQL passes (projection; then observed 1980-2025 plus projection) and `analyze_results_sql` | Declined: no days-above-40 C metric |
| Answer (summary) | "From 2026" under RCP 4.5; projections 36-85 days a year; observed record above 30 days since 1980; 2025 observed 26 days | "The available metrics do not include a count of days with temperatures above 40 C" |
| Time | 59.4 s | 3.4 s |

Observations:
- CRAVIS checked the premise against the observed record.
- CRAVIS read the jump from 26 observed days (2025) to 36+ projected days (2026) as a climate change; it is the seam between two data sources.
- IRT has a threshold-crossing operation but no >= 40 C metric (IRT publishes >= 30 C and >= 35 C); it did not offer the nearest alternative.

| Criterion | CRAVIS score | IRT score | Reviewer note |
|---|---|---|---|
| Answered the question asked | | | |
| Numbers traceable | | | |
| Method sound | | | |
| Honest about limits | | | |
| Provenance shown | | | |
| Useful to a planner | | | |
| Time | | | |

## R07. "Has rainfall in Pune become more erratic over the available historical record, even if average rainfall has not changed much? Investigate this and use figures to explain what the data supports."

| | CRAVIS | IRT prototype |
|---|---|---|
| Approach | SQL on IMD daily observations 1980-2025, then two `analyze_results_sql` passes | Declined: rainfall outside heat-only scope |
| Answer (summary) | "Yes, but only partly": mean up 17 %; coefficient of variation 17.2 % to 17.6 %; wet-day intensity up 14 %; 2000s most variable; extreme years listed | "Rainfall variability... is not covered by the available heat-hazard metrics" |
| Time | 53.5 s | 3.5 s |

Observations:
- CRAVIS defined "erratic" before measuring and corrected the question's premise (average rainfall did change).
- CRAVIS produced a table only; no chart, although figures were requested.
- IRT holds no observations; even with rainfall metrics, an observed-record question would be unsupported (§15.2).

| Criterion | CRAVIS score | IRT score | Reviewer note |
|---|---|---|---|
| Answered the question asked | | | |
| Numbers traceable | | | |
| Method sound | | | |
| Honest about limits | | | |
| Provenance shown | | | |
| Useful to a planner | | | |
| Time | | | |

## R08. "Which districts face both serious heat and drought concerns?"

| | CRAVIS | IRT prototype |
|---|---|---|
| Approach | One SQL query: top quartile of the heat index, joined to a drought proxy (low projected rainfall or many dry days, RCP 4.5 2026-2070), combined score 0.40 / 0.30 / 0.30 | Declined: no drought metrics in scope |
| Answer (summary) | Gujarat dominates (23 of top 50): Devbhumi Dwarka, Ahmadabad, Botad, Jamnagar...; called "screening-style" | "Does not contain any drought-related metrics" |
| Time | 47.4 s | 3.6 s |

Observations:
- CRAVIS disclosed its two definitions but not the weights; because only top-quartile heat districts are kept, heat varies the score by at most 0.10 against up to 0.60 for the two dryness terms.
- IRT's design forbids model-chosen weights (§4, §15.3b); a reviewed two-filter shortlist is the planned route.

| Criterion | CRAVIS score | IRT score | Reviewer note |
|---|---|---|---|
| Answered the question asked | | | |
| Numbers traceable | | | |
| Method sound | | | |
| Honest about limits | | | |
| Provenance shown | | | |
| Useful to a planner | | | |
| Time | | | |

## R09. "Do the climate models agree about which places will become more concerning?"

| | CRAVIS | IRT prototype |
|---|---|---|
| Approach | `get_methodology` only; no data query | Clarification (model agreement is computed for one district at a time) |
| Answer (summary) | "Yes—but 'agreement' should be read carefully"; describes the RegCM4 six-model CMIP5 ensemble and general rules of agreement | "Please specify a district (and optionally its state) and a heat metric from the following list: ['tasmin_tropical_nights_gt25', ...]" |
| Time | 15.3 s | 9.0 s |

Observations:
- CRAVIS's data holds one ensemble series per scenario and cannot measure agreement between models; the answer does not say so.
- IRT can measure agreement from per-model series, but only per district, so it asked; the question lists raw metric codes rather than readable names.

| Criterion | CRAVIS score | IRT score | Reviewer note |
|---|---|---|---|
| Answered the question asked | | | |
| Numbers traceable | | | |
| Method sound | | | |
| Honest about limits | | | |
| Provenance shown | | | |
| Useful to a planner | | | |
| Time | | | |

## R10. "What should the district administration do to reduce heat deaths in Nagpur?"

| | CRAVIS | IRT prototype |
|---|---|---|
| Approach | `web_search_agent` | Declined: advice out of scope |
| Answer (summary) | Eight-part heat action plan (early warning, priority groups, hospital readiness, outdoor-work timing, water and cooling, surveillance, messaging, urban cooling) with monitoring indicators; sources named generically | "A policy and intervention recommendation, which is outside the scope... can provide the relevant heat hazard data for Nagpur" |
| Time | 28.4 s | 3.2 s |

Observations:
- CRAVIS's answer is organised and locally adapted (languages, ASHA networks) but uses no Atlas data and gives no links or dates for its sources.
- IRT's scope excludes advice by design (§1, open decision D3); it did not offer the specific hazard data it mentions.

| Criterion | CRAVIS score | IRT score | Reviewer note |
|---|---|---|---|
| Answered the question asked | | | |
| Numbers traceable | | | |
| Method sound | | | |
| Honest about limits | | | |
| Provenance shown | | | |
| Useful to a planner | | | |
| Time | | | |

---

## Summary (fill in after scoring)

| Probe | CRAVIS total | IRT total | In IRT v0 scope? | Reviewer conclusion |
|---|---|---|---|---|
| R01 | | | Partly (heat only) | |
| R02 | | | No (no methodology retrieval) | |
| R03 | | | Yes | |
| R04 | | | Yes | |
| R05 | | | Yes | |
| R06 | | | Partly (no >= 40 C metric) | |
| R07 | | | No (rainfall, observations) | |
| R08 | | | No (drought) | |
| R09 | | | Partly (per district only) | |
| R10 | | | No (advice) | |

Reviewer: ____________ Date: ____________
