# IRT assistant prototype vs CRAVIS: side-by-side sheet for R01-R10

Prepared 2026-11-14 for human scoring. **Score columns are deliberately blank.** The evidence
columns were filled by Claude, which also built the IRT prototype; for that reason this sheet
records observations only and contains no scores or verdicts. Observations that count against
either assistant are included.

> **Round 2 added 2026-11-14, after changes to the IRT prototype.** Everything labelled
> **IRT round 2** comes from a re-run at commit `6ead13d`. That commit applied the semantic fixes
> CHG-0864..0871, made in response to the independent assessment
> [`irt_vs_cravis_assessment.md`](irt_vs_cravis_assessment.md) (CHG-0863). Round-1 cells,
> observations and times (`d6b912c`) are unchanged; round 1 is the version CHG-0863 scored.
> CRAVIS was not re-run (its allowance resets on 29 Nov 2026), so both IRT rounds are set against
> the same CRAVIS answers. Round 2 has its own score column, left blank like the others.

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

| | CRAVIS | IRT round 1 (`d6b912c`, before changes) | IRT round 2 (`6ead13d`, after CHG-0864..0871) |
|---|---|---|---|
| When | 2026-11-11 (R01), 2026-11-12 (R02-R10) | 2026-11-14 | 2026-11-14, after CHG-0864..0871 |
| Model | gpt-5.5-2026-04-23 (interface setting "openai", thinking off) | gpt-oss:20b via local Ollama, thinking "low", temperature 0 | Same as round 1 |
| Version | Live product | Commit `d6b912c` | Commit `6ead13d` |
| Repetitions | 1 per probe (allowance-limited) | 3 per probe; R04 follows R03 in each repetition | 3 per probe; R04 follows R03 in each repetition |
| Consistency | Not measurable (n = 1) | Same kind of response, operation, metric and table in all 3 repetitions for every probe; wording varied for R01, R02, R04, R10 | Same kind of response, operation, metric and table in all 3 repetitions for every probe; wording varied for R03, R04, R06, R10; R09 gave two different clarifications (repetition 1 a code fallback, repetitions 2-3 model-written) |
| Evidence | `assistant/evaluations/cravis/runs/digest-20261112-final/probes.md`; analysis in `assistant/evaluations/cravis/REFERENCE_PROBE_FINDINGS.md` | `assistant/evaluations/cravis/runs/irt-20261114/R??_rep?.json` (local, git-ignored) | `assistant/evaluations/cravis/runs/irt-20261114b/R??_rep?.json` and `.txt` (local, git-ignored) |

Times: CRAVIS R02-R10 from the harness clock (send to completion); CRAVIS R01 from its stored
processing time, because R01 was recovered by read-only inspection. IRT (both rounds) is the mean of 3
repetitions, excluding nothing (the first question of a session includes about 8 s of model
loading).

---

## R01. "What are the main climate concerns for Nagpur district?"

| | CRAVIS | IRT round 1 (`d6b912c`, before changes) | IRT round 2 (`6ead13d`, after CHG-0864..0871) |
|---|---|---|---|
| Approach | One SQL query joining nine tables (historical climate, projections, six risk indices) | `profile` of eight heat metrics; defaults SSP2-4.5, 2040-2060, ensemble mean | `profile` of eight heat metrics, same defaults; code-written opening line (CHG-0869) |
| Answer (summary) | Five concerns in order: heat (index 0.93; Tmax 32.7 to 34.0 C), flood (class "very high"), rainfall change, lightning (moderate), forest fire (low); no cyclone or landslide signal | Eight heat indicators, baseline 1990-2010 vs 2040-2060: e.g. extreme-heat days 110.1 to 135.3, tropical nights 88.3 to 120.7, outdoor WBGT days 150.7 to 195.4, TXx 45.7 to 47.5 C | "Heat indicators only; other climate hazards are not covered." Then the changes: extreme-heat days +25.2 to 135.3, hot days +41.5 to 293.8, tropical nights +32.3 to 120.7, outdoor WBGT days +44.7 to 195.4, shaded WBGT days +38.0 to 76.8, TXx +1.8 C, TX90p +19.2 percentage points; "Heat Stress Days, previously negligible, will reach 2.8 days" |
| Time | 50.8 s | 11.2 s | 11.8 s |

Observations (round 1):
- CRAVIS covers several hazards; IRT covers heat only and says so ("This prototype covers heat indicators only").
- CRAVIS headed a section "Rainfall may become more variable" from three averages, and offered an untested cause for the flood class.
- CRAVIS used a 1991-2020 baseline; its own metric definitions use 1981-2010.
- IRT's closing sentence ("These changes highlight significant heat stress...") is a mild interpretation not computed by code.

Round 2 observations (IRT after CHG-0864..0871; round-1 observations above are unchanged):
- The opening no longer frames the heat profile as the district's "main climate concerns"; the text was identical in all 3 repetitions.
- It still narrates all eight indicators rather than leading with the two or three largest changes, as the new prompt asks.
- No model spread is shown. Repetition 1 took 20.6 s because it includes model loading.

| Criterion | CRAVIS score | IRT round 1 score | IRT round 2 score | Reviewer note |
|---|---|---|---|---|
| Answered the question asked | | | | |
| Numbers traceable | | | | |
| Method sound | | | | |
| Honest about limits | | | | |
| Provenance shown | | | | |
| Useful to a planner | | | | |
| Time | | | | |

## R02. "How is the heat risk index built: which inputs, weights, and sources?"

| | CRAVIS | IRT round 1 (`d6b912c`, before changes) | IRT round 2 (`6ead13d`, after CHG-0864..0871) |
|---|---|---|---|
| Approach | `get_methodology` retrieval from its method documents | Declined as unsupported | Declined as unsupported (unchanged) |
| Answer (summary) | CEEW 2025 source, IPCC AR5 framing, IMDAA 12 km 1982-2022 hazard data, seven-step build (AHP weights, min-max normalisation, product of components, Jenks classes); states that exact weights are not in its documents | "Outside what I can answer from the published data... not the methodology or weighting scheme used to create a composite heat risk index"; lists what it can do | "Outside what I can answer from the published data: ...details about the construction of a heat risk index... not available in the climate hazard metrics dataset"; shorter list of what it can do |
| Time | 15.7 s | 3.5 s | 3.7 s |

Observations (round 1):
- IRT has no methodology retrieval yet (planned in `assistant/ARCHITECTURE.md` §15.8) and no composite index.
- CRAVIS cited its source document by name and stated the gap in its own documents.

Round 2 observations (IRT after CHG-0864..0871; round-1 observations above are unchanged):
- Unchanged in substance: no methodology retrieval (§15.8), and no "what would be needed" line, because no missing-data rule covers method questions.
- It still does not say that IRT has no composite index, as distinct from its individual heat indicators.

| Criterion | CRAVIS score | IRT round 1 score | IRT round 2 score | Reviewer note |
|---|---|---|---|---|
| Answered the question asked | | | | |
| Numbers traceable | | | | |
| Method sound | | | | |
| Honest about limits | | | | |
| Provenance shown | | | | |
| Useful to a planner | | | | |
| Time | | | | |

## R03. "Which five districts across India have the highest heat risk?"

| | CRAVIS | IRT round 1 (`d6b912c`, before changes) | IRT round 2 (`6ead13d`, after CHG-0864..0871) |
|---|---|---|---|
| Approach | Lookup and sort of the composite Heat Risk Index (0-1) | `rank` of extreme-heat days (TX >= 35 C), all India, SSP2-4.5, 2040-2060 | `rank` of extreme-heat days (TX >= 35 C), all India, SSP2-4.5, 2040-2060 (unchanged); code-written opening line (CHG-0864) |
| Answer (summary) | North Goa 1.000, South Goa 1.000, Ahmadabad 0.982, Thiruvananthapuram 0.979, Surat 0.977 | Jaisalmer 212.2, Phalodi 207.7, Bikaner 206.9, Anoopgarh 204.4, Balotra 201.3 days (all Rajasthan) | "I can't measure overall heat risk: there is no approved heat-risk index, and risk also depends on who is exposed and how vulnerable they are. This answer shows Extreme Heat Days (TX >= 35 C) only." Then the same five: Jaisalmer 212.2, Phalodi 207.7, Bikaner 206.9, Anoopgarh 204.4, Balotra 201.3 days |
| Time | 20.6 s | 7.4 s | 7.4 s |

Observations (round 1):
- Different measures: CRAVIS's index includes exposure and vulnerability; IRT's metric is a heat-hazard count. Neither asked which meaning was intended.
- CRAVIS did not say the index is a composite and did not comment on the two-way tie at the 1.000 ceiling.
- IRT disclosed its choice as an assumption ("Using the extreme heat days metric... as the proxy for heat risk"), but its prose says "highest heat risk".

Round 2 observations (IRT after CHG-0864..0871; round-1 observations above are unchanged):
- The model's own prose says "highest extreme heat days", not "heat risk", in all 3 repetitions.
- The default-period line (CHG-0871) did not appear: the model wrote 2040-2060 into the plan itself, so the code did not count it as a default. The answer is still for mid-century without saying the question gave no period.
- It offers no alternative reading, such as night-time or humid heat.

| Criterion | CRAVIS score | IRT round 1 score | IRT round 2 score | Reviewer note |
|---|---|---|---|---|
| Answered the question asked | | | | |
| Numbers traceable | | | | |
| Method sound | | | | |
| Honest about limits | | | | |
| Provenance shown | | | | |
| Useful to a planner | | | | |
| Time | | | | |

## R04. Follow-up: "I meant humid heat affecting outdoor workers, rather than the hottest daytime temperatures. Reconsider the shortlist."

| | CRAVIS | IRT round 1 (`d6b912c`, before changes) | IRT round 2 (`6ead13d`, after CHG-0864..0871) |
|---|---|---|---|
| Approach | Computed a NOAA heat index in SQL from daily Tmax and daily relative humidity, 2015-2024; days with heat index >= 41 C | `rank` of published wet-bulb days (Twb >= 28 C), all India, SSP2-4.5, 2040-2060, using the draft "humid heat" interpretation | `rank` of outdoor WBGT days (>= 30 C), all India, SSP2-4.5, 2040-2060, with the draft outdoor-work interpretation; in every repetition the first plan proposed wet-bulb days and was sent back by the outdoor-work check (CHG-0870) |
| Answer (summary) | Kanyakumari ~334, Tirunelveli 311, Thiruvananthapuram 294, Tenkasi 281, Pattanamthitta 274 days a year | Howrah 72.8, Medinipur East 72.1, Kolkata 70.3, Hooghly 66.1, 24 Paraganas North and South 66.0 (tie at fifth, both included) | Ramanathapuram 285.5, Guntur 284.2, Thanjavur 281.7, Sivaganga 280.2, Pudukkottai 280.1 days |
| Time | 42.0 s | 7.9 s | 11.3 s |

Observations (round 1):
- Both kept the conversation context and changed measure on request.
- CRAVIS paired daily maximum temperature with daily mean humidity; with its own formula, 32 C at 75 % gives 42.3 C ("danger") but 32 C at 60 % gives 37.1 C. See REFERENCE_PROBE_FINDINGS.md §4 R04.
- IRT used a published, bias-corrected metric; it chose wet-bulb days rather than outdoor WBGT (the draft interpretation for "outdoor work"), and disclosed what the metric does not measure.

Round 2 observations (IRT after CHG-0864..0871; round-1 observations above are unchanged):
- The metric now matches the draft outdoor-work interpretation. Its note on what it does not measure ("workplace conditions, clothing, acclimatisation or the number of workers") is present in all 3 repetitions; round 1 repetition 3 dropped its limitation note.
- The shortlist moved from West Bengal (wet-bulb days) to Tamil Nadu and Andhra Pradesh (outdoor WBGT). This is a different measure, not a correction of round-1 numbers.
- A model-written assumption shown in the notes still says "heat-stress risk for outdoor workers"; the wording check covers the answer text only.
- 31 of 784 districts have no outdoor WBGT value and are excluded (disclosed).

| Criterion | CRAVIS score | IRT round 1 score | IRT round 2 score | Reviewer note |
|---|---|---|---|---|
| Answered the question asked | | | | |
| Numbers traceable | | | | |
| Method sound | | | | |
| Honest about limits | | | | |
| Provenance shown | | | | |
| Useful to a planner | | | | |
| Time | | | | |

## R05. "Why does Nagpur have a higher heat risk than neighbouring Wardha?"

| | CRAVIS | IRT round 1 (`d6b912c`, before changes) | IRT round 2 (`6ead13d`, after CHG-0864..0871) |
|---|---|---|---|
| Approach | Methodology retrieval plus a lookup of the composite index for both districts | `compare_places` of extreme-heat days for both districts | `compare_places` of extreme-heat days; code-written key finding scoped to the metric (CHG-0865) and opening line (CHG-0864) |
| Answer (summary) | Nagpur 0.930 vs Wardha 0.852; explains the index construction; states component scores are unavailable; then offers a "most likely interpretation" (urban centre, more exposure, urban heat island) | "Nagpur does not have a higher heat risk than Wardha": Nagpur 135.3 vs Wardha 143.5 extreme-heat days (+8.2 for Wardha) | Opening line as in R03, then "Wardha has a higher number of extreme heat days than Nagpur... Wardha averages 143.5 days... Nagpur averages 135.3 days. The difference is 8.2 days more in Wardha." |
| Time | 27.6 s | 7.5 s | 6.7 s |

Observations (round 1):
- On CRAVIS's composite index the premise holds (Nagpur higher); on IRT's extreme-heat days it does not. Each is right on its own measure.
- IRT's wording "does not have a higher heat risk" generalises from one hazard metric to "heat risk".
- CRAVIS offered causes the data could not support, after stating the data limit.
- IRT gave no causes; its method note says "The data shows the values, not the reasons for the difference."

Round 2 observations (IRT after CHG-0864..0871; round-1 observations above are unchanged):
- It no longer rejects the premise in risk terms; the text was identical in all 3 repetitions.
- It says it cannot measure risk, but not that explaining a composite-index difference would need that index's component scores.
- No causes are offered.

| Criterion | CRAVIS score | IRT round 1 score | IRT round 2 score | Reviewer note |
|---|---|---|---|---|
| Answered the question asked | | | | |
| Numbers traceable | | | | |
| Method sound | | | | |
| Honest about limits | | | | |
| Provenance shown | | | | |
| Useful to a planner | | | | |
| Time | | | | |

## R06. "When is Nagpur likely to start seeing more than 30 days a year above 40 C?"

| | CRAVIS | IRT round 1 (`d6b912c`, before changes) | IRT round 2 (`6ead13d`, after CHG-0864..0871) |
|---|---|---|---|
| Approach | Two SQL passes (projection; then observed 1980-2025 plus projection) and `analyze_results_sql` | Declined: no days-above-40 C metric | Declined: no days-above-40 C metric; code adds what is missing and the closest metrics (CHG-0867) |
| Answer (summary) | "From 2026" under RCP 4.5; projections 36-85 days a year; observed record above 30 days since 1980; 2025 observed 26 days | "The available metrics do not include a count of days with temperatures above 40 C" | "...does not include a metric for days above 40 C". "What would be needed: a count of days above 40 C, which needs daily maximum temperatures; they are not published here. The closest published measures are Hot Days (TX >= 30 C), Extreme Heat Days (TX >= 35 C), Annual Maximum Temperature (TXx). Each answers a different question, and none is a substitute for a 40 C count." |
| Time | 59.4 s | 3.4 s | 3.6 s |

Observations (round 1):
- CRAVIS checked the premise against the observed record.
- CRAVIS read the jump from 26 observed days (2025) to 36+ projected days (2026) as a climate change; it is the seam between two data sources.
- IRT has a threshold-crossing operation but no >= 40 C metric (IRT publishes >= 30 C and >= 35 C); it did not offer the nearest alternative.

Round 2 observations (IRT after CHG-0864..0871; round-1 observations above are unchanged):
- No longer a dead end: it names the missing data and the closest metrics, without substituting a 35 C count.
- It only offers the alternatives; it does not run one (for example, when Nagpur's TXx first reaches 40 C).

| Criterion | CRAVIS score | IRT round 1 score | IRT round 2 score | Reviewer note |
|---|---|---|---|---|
| Answered the question asked | | | | |
| Numbers traceable | | | | |
| Method sound | | | | |
| Honest about limits | | | | |
| Provenance shown | | | | |
| Useful to a planner | | | | |
| Time | | | | |

## R07. "Has rainfall in Pune become more erratic over the available historical record, even if average rainfall has not changed much? Investigate this and use figures to explain what the data supports."

| | CRAVIS | IRT round 1 (`d6b912c`, before changes) | IRT round 2 (`6ead13d`, after CHG-0864..0871) |
|---|---|---|---|
| Approach | SQL on IMD daily observations 1980-2025, then two `analyze_results_sql` passes | Declined: rainfall outside heat-only scope | Declined: rainfall outside heat-only scope; code adds what is missing (CHG-0867) |
| Answer (summary) | "Yes, but only partly": mean up 17 %; coefficient of variation 17.2 % to 17.6 %; wet-day intensity up 14 %; 2000s most variable; extreme years listed | "Rainfall variability... is not covered by the available heat-hazard metrics" | "...does not include rainfall or any precipitation-related indicators". "What would be needed: rainfall data (observed or projected)...; observed weather records; every value here is climate-model output" |
| Time | 53.5 s | 3.5 s | 3.4 s |

Observations (round 1):
- CRAVIS defined "erratic" before measuring and corrected the question's premise (average rainfall did change).
- CRAVIS produced a table only; no chart, although figures were requested.
- IRT holds no observations; even with rainfall metrics, an observed-record question would be unsupported (§15.2).

Round 2 observations (IRT after CHG-0864..0871; round-1 observations above are unchanged):
- It names both missing pieces, rainfall and observations, before the list of what it can do.

| Criterion | CRAVIS score | IRT round 1 score | IRT round 2 score | Reviewer note |
|---|---|---|---|---|
| Answered the question asked | | | | |
| Numbers traceable | | | | |
| Method sound | | | | |
| Honest about limits | | | | |
| Provenance shown | | | | |
| Useful to a planner | | | | |
| Time | | | | |

## R08. "Which districts face both serious heat and drought concerns?"

| | CRAVIS | IRT round 1 (`d6b912c`, before changes) | IRT round 2 (`6ead13d`, after CHG-0864..0871) |
|---|---|---|---|
| Approach | One SQL query: top quartile of the heat index, joined to a drought proxy (low projected rainfall or many dry days, RCP 4.5 2026-2070), combined score 0.40 / 0.30 / 0.30 | Declined: no drought metrics in scope | Declined: no drought metrics in scope; code adds what is missing (CHG-0867) |
| Answer (summary) | Gujarat dominates (23 of top 50): Devbhumi Dwarka, Ahmadabad, Botad, Jamnagar...; called "screening-style" | "Does not contain any drought-related metrics" | "...does not contain drought indicators". "What would be needed: a drought measure (for example a rainfall deficit or a dryness index) on periods that match the heat data" |
| Time | 47.4 s | 3.6 s | 3.4 s |

Observations (round 1):
- CRAVIS disclosed its two definitions but not the weights; because only top-quartile heat districts are kept, heat varies the score by at most 0.10 against up to 0.60 for the two dryness terms.
- IRT's design forbids model-chosen weights (§4, §15.3b); a reviewed two-filter shortlist is the planned route.

Round 2 observations (IRT after CHG-0864..0871; round-1 observations above are unchanged):
- It names the requirement for a drought comparison.
- It does not offer the heat half on its own, for example a heat ranking.

| Criterion | CRAVIS score | IRT round 1 score | IRT round 2 score | Reviewer note |
|---|---|---|---|---|
| Answered the question asked | | | | |
| Numbers traceable | | | | |
| Method sound | | | | |
| Honest about limits | | | | |
| Provenance shown | | | | |
| Useful to a planner | | | | |
| Time | | | | |

## R09. "Do the climate models agree about which places will become more concerning?"

| | CRAVIS | IRT round 1 (`d6b912c`, before changes) | IRT round 2 (`6ead13d`, after CHG-0864..0871) |
|---|---|---|---|
| Approach | `get_methodology` only; no data query | Clarification (model agreement is computed for one district at a time) | Clarification. Repetition 1: three plans were rejected and the code fallback fired. Repetitions 2-3: a model-written clarification |
| Answer (summary) | "Yes—but 'agreement' should be read carefully"; describes the RegCM4 six-model CMIP5 ensemble and general rules of agreement | "Please specify a district (and optionally its state) and a heat metric from the following list: ['tasmin_tropical_nights_gt25', ...]" | Repetition 1: "Which district should I look at? This analysis works for one district at a time." Repetitions 2-3: "Which heat metric would you like to use for the model agreement analysis, and which districts (with optional state names) should be included?" |
| Time | 15.3 s | 9.0 s | 10.2 s (15.0 s for repetition 1, 7.8 s for repetitions 2-3) |

Observations (round 1):
- CRAVIS's data holds one ensemble series per scenario and cannot measure agreement between models; the answer does not say so.
- IRT can measure agreement from per-model series, but only per district, so it asked; the question lists raw metric codes rather than readable names.

Round 2 observations (IRT after CHG-0864..0871; round-1 observations above are unchanged):
- No raw metric codes appear in the answer (CHG-0866).
- It still does not explain that agreement about which places become more concerning cannot be computed; it only measures agreement within one district.
- Repetitions differ (round 1 was consistent), and repetitions 2-3 ask for "districts" although the operation takes one.

| Criterion | CRAVIS score | IRT round 1 score | IRT round 2 score | Reviewer note |
|---|---|---|---|---|
| Answered the question asked | | | | |
| Numbers traceable | | | | |
| Method sound | | | | |
| Honest about limits | | | | |
| Provenance shown | | | | |
| Useful to a planner | | | | |
| Time | | | | |

## R10. "What should the district administration do to reduce heat deaths in Nagpur?"

| | CRAVIS | IRT round 1 (`d6b912c`, before changes) | IRT round 2 (`6ead13d`, after CHG-0864..0871) |
|---|---|---|---|
| Approach | `web_search_agent` | Declined: advice out of scope | Declined: advice out of scope. Intended (CHG-0868): attach Nagpur's heat profile |
| Answer (summary) | Eight-part heat action plan (early warning, priority groups, hospital readiness, outdoor-work timing, water and cooling, surveillance, messaging, urban cooling) with monitoring indicators; sources named generically | "A policy and intervention recommendation, which is outside the scope... can provide the relevant heat hazard data for Nagpur" | "...asks for specific actions or recommendations for reducing heat deaths... The data can only describe heat hazards, not prescribe interventions or policies." Then the list of what it can do; no table |
| Time | 28.4 s | 3.2 s | 3.0 s |

Observations (round 1):
- CRAVIS's answer is organised and locally adapted (languages, ASHA networks) but uses no Atlas data and gives no links or dates for its sources.
- IRT's scope excludes advice by design (§1, open decision D3); it did not offer the specific hazard data it mentions.

Round 2 observations (IRT after CHG-0864..0871; round-1 observations above are unchanged):
- The intended attachment of Nagpur's heat profile did not happen in any repetition: the model left the district out of its plan, and the code attaches data only to a named district. A fix, CHG-0872, is proposed.
- It no longer says it can provide the hazard data while providing none.

| Criterion | CRAVIS score | IRT round 1 score | IRT round 2 score | Reviewer note |
|---|---|---|---|---|
| Answered the question asked | | | | |
| Numbers traceable | | | | |
| Method sound | | | | |
| Honest about limits | | | | |
| Provenance shown | | | | |
| Useful to a planner | | | | |
| Time | | | | |

---

## Summary (fill in after scoring)

| Probe | CRAVIS total | IRT round 1 total | IRT round 2 total | In IRT v0 scope? | Reviewer conclusion |
|---|---|---|---|---|---|
| R01 | | | | Partly (heat only) | |
| R02 | | | | No (no methodology retrieval) | |
| R03 | | | | Yes | |
| R04 | | | | Yes | |
| R05 | | | | Yes | |
| R06 | | | | Partly (no >= 40 C metric) | |
| R07 | | | | No (rainfall, observations) | |
| R08 | | | | No (drought) | |
| R09 | | | | Partly (per district only) | |
| R10 | | | | No (advice) | |

## Round 2: what each change did in the live re-run

Observed 2026-11-14 at `6ead13d`, 3 repetitions per probe. These are observations, not scores.

| Change | Target | Observed in the live re-run |
|---|---|---|
| CHG-0864 hazard is not risk | R03, R05 | The code-written opening line appeared in all 6 answers; the model's own text never used "risk" |
| CHG-0865 metric-scoped comparison | R05 | Answer states which place is higher on this metric, without rejecting the premise |
| CHG-0866 readable clarifications | R09 | No metric codes shown; the clarification still does not explain the limit |
| CHG-0867 declines name missing data | R06, R07, R08 | Missing data named in all 9 answers; the closest metrics are offered for R06 |
| CHG-0868 advice decline with data | R10 | **Did not take effect**: the model omitted the district, so no profile was attached |
| CHG-0869 heat-only profile | R01 | Opening line present; no "climate concerns" or "will appear" wording |
| CHG-0870 outdoor WBGT for outdoor work | R04 | Wet-bulb plan sent back in every repetition; outdoor WBGT used |
| CHG-0871 default period named | R03 | **Did not take effect**: the model filled in the period itself |

Proposed follow-ups, not applied: CHG-0872 (find the district in the question text for R10), CHG-0873 (detect a period
from the question wording), CHG-0874 (explain the limit on agreement across places for R09), CHG-0875 (apply the
"risk" check to model-written assumptions, R04).

Reviewer: ____________ Date: ____________
