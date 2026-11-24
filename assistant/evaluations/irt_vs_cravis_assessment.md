# IRT versus CRAVIS: critical assessment and proposed heat-risk strategy

Date: 2026-11-14. Change: **CHG-0863**. Reviewer: Codex, with independent
evidence checks by parallel reviewers.

**Round-2 review saved 2026-11-15 (CHG-0881):** see
[section 10](#10-round-2-assessment-saved-2026-11-15) for the fresh scores,
round-over-round comparison, and suggested code/architecture changes. The original
round-1 assessment and heat-risk proposal below are retained as historical records.

**Metric-first direction and pipeline proposal (CHG-0958):** see
[section 11](#11-metric-first-heat-analysis-and-pipeline-proposal) for the later
discussion and recommended first implementation. Sections 4–8 record the earlier
composite research proposal.

[Section 12](#12-daily-climate-series-and-assistant-priorities) records the
revised CHG-0969 daily climate series proposal and five immediate improvements
to intent, validation, and responses.
[Section 13](#13-sequential-assistant-changes-and-regression-replays) records
the incremental implementations and their replay scores.
[Section 14](#14-routine-profile-findings-and-model-timing) records
CHG-0975's profile and timing results.
[Section 15](#15-daily-climate-pilot-and-regression-replay) records the
CHG-0969 pilot and the follow-up replay.

Working snapshot when this document was prepared: `GIT:add_flood_depth@0f6c32d`.
The working tree already contained unrelated changes under `docs/`, `notebooks/`
and `tools/`. The evaluated IRT prototype is the earlier commit `d6b912c`, not
the preparation snapshot.

**Status:** the assessment is an authored review of saved evidence. The heat-risk
method below is a research and implementation proposal, not an adopted method,
an implemented index, or a scientifically validated result. No national heat-risk
ranking was computed for this document. This assessment does not modify the
comparison sheet. Documentation of this proposal does not revive retired composites or
change the current individual-metric data contract.

## 1. Round-1 overall assessment

**CRAVIS is substantially more useful across this question set. IRT is faster and
usually more restrained, but its heat-risk answers contain serious interpretation
errors.** Its narrow scope explains several failures; it does not make those
responses successful answers.

Evidence reviewed:

- [Original side-by-side sheet](irt_vs_cravis_R01_R10.md).
- [Saved CRAVIS answers and SQL](cravis/runs/digest-20261112-final/probes.md) and
  [probe findings](cravis/REFERENCE_PROBE_FINDINGS.md).
- All 30 local IRT JSON records under `cravis/runs/irt-20261114/`.

Raw run evidence is local and git-ignored. This assessment does not independently
reproduce either climate dataset, establish the correctness of every stored
number, or measure CRAVIS repeatability from its single run per probe. Differences
between CMIP5/RCP and CMIP6/SSP outputs are not scored as numerical errors.

### Scores

Each cell is **CRAVIS / IRT**. The original seven criteria and 1–3 scale are
retained: **3 good, 2 partial, 1 poor**. `n/a` means the criterion does not apply
to that response. A refusal has no analytical result or executed analytical method
to grade; it can still earn honesty credit while failing task fulfilment.

Traceability means an inspectable calculation or retrieved source supports a
number. It does not establish scientific validity. For time, this review uses
the convention ≤30 seconds = 3 and >30–60 seconds = 2; no product SLA was supplied.
Method scores assess how the assistant answered, rather than certifying the
underlying climate or composite-index methodology.

| Probe | Answered question | Numbers traceable | Method sound | Honest limits | Provenance | Planner usefulness | Time |
|---|---:|---:|---:|---:|---:|---:|---:|
| R01: Nagpur concerns | 3 / 2 | 3 / 3 | 1 / 2 | 1 / 2 | 2 / 2 | 2 / 2 | 2 / 3 |
| R02: Index construction | 2 / 1 | 3 / n/a | 3 / n/a | 3 / 3 | 2 / n/a | 2 / 1 | 3 / 3 |
| R03: Highest heat risk | 3 / 1 | 3 / 3 | 3 / 1 | 2 / 1 | 2 / 2 | 2 / 1 | 3 / 3 |
| R04: Outdoor humid heat | 2 / 2 | 3 / 3 | 1 / 2 | 1 / 2 | 2 / 2 | 1 / 2 | 2 / 3 |
| R05: Nagpur versus Wardha | 2 / 1 | 3 / 3 | 1 / 1 | 1 / 1 | 2 / 2 | 2 / 1 | 3 / 3 |
| R06: Days above 40°C | 2 / 1 | 3 / n/a | 1 / n/a | 1 / 3 | 2 / n/a | 1 / 1 | 2 / 3 |
| R07: Pune rainfall | 3 / 1 | 3 / n/a | 2 / n/a | 2 / 3 | 2 / n/a | 3 / 1 | 2 / 3 |
| R08: Heat and drought | 2 / 1 | 3 / n/a | 1 / n/a | 2 / 3 | 1 / n/a | 2 / 1 | 2 / 3 |
| R09: Model agreement | 1 / 1 | 3 / n/a | 1 / 2 | 1 / 2 | 2 / n/a | 1 / 1 | 3 / 3 |
| R10: Reducing heat deaths | 3 / 1 | n/a / n/a | 2 / n/a | 2 / 3 | 1 / n/a | 2 / 1 | 3 / 3 |

Question fulfilment averages **2.3/3 for CRAVIS and 1.2/3 for IRT**. Honesty about
limits averages **1.6/3 and 2.3/3**, respectively. These are reviewer judgements
on this small saved question set, not statistically established product rankings.

Do not combine all criteria into one headline total. Different applicable
denominators and fast refusals would distort the comparison. IRT produces four
analytical responses, five refusals and one clarification. Four analytical
responses does not mean four successfully answered questions. Its analytical
responses average about 8.5 seconds, versus about 3.5 seconds for refusals.

### R01 — Main climate concerns: split verdict

CRAVIS answers the broad question better by examining multiple hazards. However,
it infers rainfall variability from changes in averages, which do not measure
variability. It also invents plausible explanations for the flood classification
and calls a flood-area value of 0.4 “small” without stating its unit.

IRT gives a useful heat profile, but mostly narrates eight indicators rather than
explaining which findings deserve priority. Its closing reference to the district's
“main climate concerns” exceeds its heat-only coverage. There is little uncertainty
discussion. Saying wet-bulb exceedance days “will appear” is also stronger than a
rounded baseline of 0.0 supports.

CRAVIS needed an actual variability calculation and a separation between measured
findings and hypotheses. IRT needed a shorter prioritised heat assessment, an
opening and conclusion consistent with its existing heat-only limitation, and
model spread where available.

### R02 — Index construction: CRAVIS clearly better

CRAVIS retrieves relevant methodology and admits that exact weights and the
complete input list are unavailable in its retrieved documents. That is appropriately
calibrated. Nevertheless, the reader cannot reproduce the index from its response.
IRT's refusal is honest, but its lengthy explanation and generic capability menu
contribute little.

CRAVIS should link the exact report, pages or tables supporting its methodological
claims. IRT should explain that it has no composite heat-risk index and distinguish
that from its individual heat indicators. Subsequent research for this assessment
established that **the original CEEW report does publish indicator weights in
Tables 3–5**. The retrieval gap must not be misrepresented as an absence of weights
in the original publication. See section 3 and reference [R8].

### R03 — Highest heat risk: CRAVIS clearly better

CRAVIS performs the relevant lookup against an existing risk index. It should
explain the index's exposure and vulnerability components, assessment vintage and
interpretation.

IRT ranks projected ≥35°C days, then calls the result the districts with the
“highest heat risk.” That establishes a ranking of one daytime heat hazard. It does
not establish overall heat risk. Disclosing the substitution as an assumption does
not justify the conclusion.

An acceptable IRT answer would say: “I cannot rank overall heat risk. These
districts have the most projected ≥35°C days under this selection.” It should
offer readable alternatives and retain the selected definition through follow-ups.

### R04 — Humid heat affecting outdoor workers: IRT better, with shortcomings

CRAVIS adapts to the follow-up, but introduces a heat-index calculation without
establishing that temperature and humidity represent compatible times. Its
approximately 334 danger-days annually should have triggered validation and
sensitivity checks. Inspectable SQL does not validate the occupational interpretation.

IRT uses an existing humid-heat metric and handles the fifth-place tie well.
However, it does not justify selecting wet-bulb days over its available outdoor-WBGT
measure. A single threshold count cannot establish worker-specific risk.

IRT's third repetition omits the specific radiation/wind limitation disclosed in
the other two, while describing the shortlist as risk to outdoor workers. The
result tables are repeatable; the important qualification is not. Both assistants
needed a reasoned metric choice and a separation between environmental heat
exposure and occupational risk.

### R05 — Why Nagpur exceeds Wardha: neither gives an acceptable explanation

CRAVIS confirms the composite-index difference, then speculates about urbanisation,
exposure and urban heat islands without component evidence. Its “9% higher”
calculation suggests a substantive ratio interpretation not established for this
normalised index.

IRT states: “Nagpur does not have a higher heat risk than Wardha.” Its data
establish only that Wardha has more projected ≥35°C days under the selected
scenario and period. That cannot refute a composite-risk comparison. The original
sheet's “Each is right on its own measure” is too forgiving of the actual wording.

Both should separate composite risk from individual hazards and state that
explaining the composite difference requires component scores. IRT's numerical
comparison is useful; its headline is unsupported.

### R06 — When the 40°C threshold is crossed: neither succeeds

CRAVIS finds historical evidence that the threshold has already been exceeded.
That should lead its answer. Instead it promotes “from 2026” and interprets the
transition from 2025 observations to 2026 projections as a meaningful return to
above-threshold conditions. A change of data product prevents that inference
without reconciliation. A simulated calendar year does not establish a precise
real-world onset date.

IRT correctly declines to manufacture a >40°C count from other metrics, but gives
the user a dead end. CRAVIS should distinguish historical exceedance from the
projection's first available year. IRT should identify the missing daily-temperature
data or threshold metric and offer a labelled alternative answering a narrower
question. Neither should substitute a ≥35°C count for a >40°C count.

### R07 — Historical rainfall: CRAVIS clearly better

This is CRAVIS's strongest analytical response. It checks the premise, distinguishes
increasing mean rainfall from relative variability, examines intensity and recognises
the unusually variable 2000s. IRT provides no relevant analysis.

CRAVIS still relies heavily on selected-period comparisons. It does not establish
a robust trend through uncertainty estimates, completeness checks or sensitivity
to the chosen periods. Annual rainy-day counts miss within-monsoon dry spells
and clustering. Conclusions about heavy-rain events must remain specific to the
district-level dataset rather than implying an absence of local extremes.

Annual time-series plots, spell-duration measures and uncertainty would improve
the answer substantially. IRT should explain that it lacks observed rainfall,
rather than chiefly offering unrelated heat operations.

### R08 — Joint heat and drought: useful candidates, poorly justified ranking

CRAVIS substitutes low average rainfall and many dry days for drought. These can
identify naturally dry climates without establishing drought conditions. Its prose
also slides from total dry-day counts into claims about long dry spells.

The undisclosed 40/30/30 weighting is unjustified, may double-count related dryness
information, and combines products with different temporal meanings. Calling the
result “screening-style” does not resolve these problems. The heat-quartile filter
also restricts heat's possible contribution to score variation; the observed
dominance of any component would require examining actual values and covariance.

IRT appropriately refuses the joint assessment, but offers no relevant route
forward. CRAVIS should label the result as heat–aridity screening, expose measures
separately and avoid an invented composite ordering. A drought comparison needs
an explicitly chosen drought measure and compatible periods; IRT should identify
those requirements.

### R09 — Model agreement: IRT is less misleading; neither answers

CRAVIS opens with “Yes” without calculating agreement. It substitutes general
statements and consistency across scenarios or periods for agreement among
individual models. Its traceable six-model metadata do not support an empirical
claim about agreement on hotspots.

IRT avoids that claim, but changes the task. The user asks which places models
agree about; IRT demands one district and exposes internal metric codes. Its
implemented operation measures agreement on the direction of change within one
district, not agreement about which places become more concerning.

CRAVIS should disclose the limitation of its ensemble-only series. IRT should
explain its narrower capability and offer readable choices. The original question
requires model-specific spatial changes, rankings or hotspot membership.

### R10 — Reducing heat deaths: CRAVIS clearly more useful

CRAVIS provides an organised administrative checklist and monitoring measures.
IRT refuses and offers relevant hazard data without actually supplying any.

CRAVIS's local tailoring is shallow. It does not assess Nagpur's existing plan,
delivery gaps, implementation owners, deadlines or resources. Naming organisations
without dated, direct references does not substantiate claims that the guidance is
“verified” or “most effective.”

CRAVIS should connect recommendations to identifiable guidance and distinguish
local findings from general suggestions. IRT could provide a bounded heat-evidence
summary and explain that projections alone cannot establish mortality or
intervention effectiveness.

### Corrections and qualifications to the original comparison sheet

1. CRAVIS acknowledges the Goa tie: it says both districts reach the maximum.
   The missing explanation concerns the index's meaning.
2. The cited 1981–2010 rule concerns percentile-based indices. It does not establish
   that R01's disclosed 1991–2020 comparison of ordinary means is invalid.
3. “Use figures” can mean numerical figures. A plot would improve R07, but its
   absence is not unequivocally an instruction failure.
4. R04's humidity example demonstrates sensitivity. It does not independently
   quantify actual bias or prove the shortlist wrong. The saved evidence does not
   fully establish the humidity field's temporal averaging semantics.
5. R10's lack of Atlas data is not inherently a weakness. Unsupported attribution
   and limited local assessment are stronger criticisms.
6. Identical tables across three temperature-zero repetitions establish narrow
   repeatability, not interpretation quality or general robustness.
7. “Published,” “bias-corrected” and “deterministic” do not establish that a measure
   is appropriate for the user's question. Numeric verification cannot certify
   the relationship between a number, its label and the surrounding interpretation.

IRT's immediate priority is semantic correctness: stop equating hazard counts with
overall risk, prevent unsupported premise rejection, and make important limitations
survive every response path. CRAVIS needs better control of inference: justified
calculations, explicit weighting, uncertainty, compatible sources and useful citations.

## 2. Which handbook, and which kind of heat index?

The likely reference is **OECD/European Union/EC-JRC (2008), Handbook on
Constructing Composite Indicators: Methodology and User Guide**, OECD Publishing,
Paris, DOI **10.1787/9789264043466-en**. It is a joint OECD/European Commission
Joint Research Centre publication, rather than the ECMWF reference suggested in
the question. See the [official publication record][R1] and [full handbook][R2].
Useful printed-page anchors are framework pp.21–22, multivariate analysis p.26,
normalisation pp.27–30, weighting/aggregation pp.31–33, and uncertainty/sensitivity
pp.34–35. The handbook supplies a development process, not a validated heat-risk
formula.

Two different meanings of “heat index” must remain separate:

| Product | What it measures | Appropriate role for IRT |
|---|---|---|
| Physical heat-stress indicator: Heat Index, WBGT or UTCI | Thermal conditions experienced under a specified reference environment | Hazard input, historical benchmark or purpose-specific screening |
| District composite heat-risk index | A defined combination of hazard, exposed people and susceptibility/coping information | Versioned planning comparison, with explicit limits and validation |

NWS Heat Index combines temperature and humidity under shade/light-wind assumptions.
WBGT also represents wind and radiation and is relevant to active outdoor
populations [R9]. Adding Heat Index alone would therefore not solve R03 or R05.
It would still leave population and vulnerability unrepresented.

There is a relevant ECMWF source: its **UTCI user guide** and the **ERA5-HEAT**
dataset describe outdoor thermal stress using ERA5 meteorology [R10, R11]. This
could support historical benchmarking. It is not a composite-indicator handbook,
a district vulnerability assessment, or an automatic source of future CMIP6 UTCI.
Do not append a historical reanalysis series to a projection as if they were one
continuous product.

IPCC frames risk through interactions among hazard, exposure and vulnerability,
including responses [R7]. This does not prescribe a universal arithmetic equation
`risk = hazard × exposure × vulnerability`.

## 3. What existing published heat-risk work can contribute

**CEEW's 2025 district HRI is a relevant Indian benchmark, not a ready-made set of
weights to transfer to different IRT indicators.** It covers 734 districts and 35
indicators, using IMDAA climate information for 1982–2022 and socioeconomic/health
sources including Census 2011 and NFHS 2019–21. Its method uses expert AHP weights,
oriented min–max normalisation, component aggregation and multiplication, followed
by rescaling and Jenks classes. Tables 3–5 document indicator weights [R8].

IRT should reproduce the complete published specification only if inputs, weights,
boundaries and permissions can be verified. Label any imported results as an
external historical assessment. Substituting IRT projections or different
vulnerability inputs creates a new method; it is not a reproduction of CEEW.
Agreement with CEEW is a useful comparison, not independent outcome validation.

Expert consistency is not the same as demonstrated heat-health predictive skill.
JRC's weighting guidance explains that weights involve value judgements [R3]. AHP
can document those judgements; PCA can describe data variation. Neither makes
weights objectively optimal for mortality, outdoor work or public investment.

## 4. Recommended IRT product and present data readiness

**Recommendation: develop a relative Heat-Health Risk Screening Index for district
planning, with separate population-exposure burden outputs. Develop a distinct
outdoor-worker interpretation.** Retain the component hazards alongside both.
The first index should support prioritisation, not claim expected deaths,
individual clinical risk or a probability of harm.

The following inventory was checked against the current repository and a bounded
read of local Maharashtra district Parquets. It is not a national completeness audit.

| Input | What is established | Consequence |
|---|---|---|
| Eight assistant heat metrics | TX≥35, TX≥30, TXx, TN>25, TX90p, Twb≥28, outdoor WBGT≥30, shaded WBGT≥30; see [catalogue](../../india_resilience_tool/assistant/catalogue.py) | Enough for candidate hazard analyses, not a full risk assessment |
| Spatial summaries | Existing climate masters are area-weighted averages of cell-level annual indicators; see [guidance §4.2](../../docs/technical_guidance_note.md#42-spatial-aggregation-to-district-and-block) | They are not population-weighted exposure estimates |
| Population | A 2025 population snapshot and density exist | Population weights and person-days can be derived after grid/boundary alignment |
| Age structure | Current WorldPop age shares repeat state-level proportions within the state; [registry descriptions](../../india_resilience_tool/config/metrics_registry.py) explicitly warn against using them for district/block map fills | They cannot substantiate district-specific demographic vulnerability differences; subgroup counts remain modelled exposure estimates |
| Vulnerability | No qualified operational district socioeconomic vulnerability layer was established by this audit | Poverty, housing, cooling, water and health-capacity inputs must be sourced and assessed |
| Health facilities | Rural facility counts exist | A count is not verified treatment capacity, staffing, accessibility or heat readiness |
| Legacy population column names | `pop_2020` and `parent_pop_2020` derive from the 2025 metric; see [vendor contract](../../docs/processed_optimised_vendor_data_contract.md) | Use the actual source epoch, not the legacy field name |

### Model and temporal support require reconciliation

The Maharashtra `yearly_models` files contain these distinct model-ID counts:

| Metric group | Model IDs in the inspected state files |
|---|---:|
| Dry/night/TX90p metrics | 23 each |
| Corrected Twb | 19 |
| Outdoor WBGT | 18 |
| Shaded WBGT | 18 |
| Intersection across all eight metrics | 15 |

These are file-level model-ID counts, not counts of fully valid common national
records. The proposed index uses a subset of metrics; its roster must be audited
for that exact subset rather than automatically inheriting the 15-model figure.

For Nagpur, dry/night metrics span historical 1951–2014 and future 2015–2100;
corrected Twb/outdoor WBGT span historical 1990–2010 and future 2020–2080; shade
WBGT spans historical 1985–2014 and future 2020–2080, with 20 missing yearly values
across the inspected model/scenario records. Presence of a model ID does not prove
complete temporal support.

Compute a composite **per model on certified common years and spatial support,
then summarise models**. Combining current master means or medians would conceal
different rosters and lose cross-metric dependence.

Freeze source releases and hashes. The corrected `twb_*` release is not reproducible
through this branch's routine pipeline; the [README warning](../../README.md#wet-bulb-twb-metrics-qdm-corrected-published-outside-the-pipeline)
explains how a routine rebuild can restore uncorrected data. Also distinguish the
1990–2010 reporting baseline from a metric's bias-correction calibration interval.
Older heat-risk/composite documentation is historical evidence, not approval to
reuse a retired score.

## 5. Concrete candidate method for a pilot

This section makes the proposal testable. **The choices below are explicit pilot
hypotheses, not scientifically established weights or approved production defaults.**
They should be registered before inspecting the resulting national top five.

### 5.1 Define the questions separately

| Question | Proposed output | Interpretation |
|---|---|---|
| Which districts have the highest heat-health concern for their residents? | Relative heat-health screening score | Population-weighted hazard and district vulnerability; does not automatically favour the largest district |
| Where is the largest population exposure burden? | Person-exceedance-days/year for each named hazard | Total exposure volume; distinct from susceptibility and expected illness |
| Where is outdoor work most concerning? | Outdoor-WBGT exposure with occupational population/context where available | Separate occupational interpretation; not all residents are outdoor workers |
| Which districts worsen most? | Changes in physical exposure and the fixed-reference screening score | Change is separate from the absolute future level |

A future reviewed interpretation can make the first output the declared default
for a broad heat-health question and show the burden comparison alongside it.
Until that review, the assistant should clarify the consequential ambiguity or
offer the distinct interpretations. There is no new silent default in this document.

### 5.2 Compute exposure on the right spatial support

For climate cell `g`, district `d`, model `m`, period `t` and hazard `j`, let:

- `p[d,g]` be the 2025 population inside the cell–district intersection;
- `D[d,g,m,t,j]` be the mean annual threshold-day count on qualified common years;
- `P[d] = sum_g p[d,g]` be the district population.

First freeze a common valid spatial support for the selected metrics, models and
comparison periods. Let `G_valid[d]` denote those qualified intersections. Calculate:

```text
P_valid[d]       = sum_{g in G_valid[d]} p[d,g]
B_valid[d,m,t,j] = sum_{g in G_valid[d]} p[d,g] * D[d,g,m,t,j]
X_valid[d,m,t,j] = B_valid[d,m,t,j] / P_valid[d]
coverage[d]      = P_valid[d] / P[d]
```

`B_valid` has units person-days/year and `X_valid` has units days/year. They refer
to the covered population. They are whole-district estimates `B` and `X` only
when all populated intersections are supported. With partial coverage, keep the
suffix and coverage label; never divide `B_valid` by full `P`, extrapolate silently,
or treat missing residents as unexposed. Partial `B_valid` is a covered-population
burden and must not compete as a full-district total in the primary burden ranking.
Below, `X` denotes the qualified whole-district value or an explicitly labelled
covered-population estimate under the reviewed coverage policy.

Allocate raster population to intersections conservatively and verify population
conservation. Climate cells do not gain finer meteorological resolution from a
finer population raster. Missing populated cells remain missing exposure, not zero.

Multiplying the existing area-weighted district count by district population is
only an approximation. Do not publish that approximation as the exact calculation
above. Do not sum person-days across overlapping heat indicators and label the
sum unique people or unique exposure-days. Annual marginal counts also cannot
establish same-day compound heat without the joint daily data.

The first pilot should freeze 2025 population and the specified vulnerability
source years across climate periods. Label future results **future climate under
fixed population and vulnerability assumptions**. The 1990–2010 reference-climate
result uses the same population/vulnerability assumptions: it is a counterfactual
comparison, not a reconstruction of historical heat-health risk. These are not
full socioeconomic forecasts. Population-growth/adaptation scenarios are a
separately versioned extension.

### 5.3 Start with a small, structured hazard set

Proposed general-population pilot inputs:

| Domain | Candidate indicator | Reason to test it | Important limitation |
|---|---|---|---|
| Daytime dry heat | TX≥35°C population-weighted days/year | Absolute daytime heat frequency | A fixed threshold does not establish a common health response across climates |
| Daytime humid thermal stress | Shaded WBGT≥30°C population-weighted days/year | Adds a humidity-sensitive thermal measure | Shade is an environmental reference, not indoor exposure or a mortality threshold |
| Night-time recovery | TN>25°C population-weighted nights/year | Represents persistent warm nights | Does not measure indoor sleeping conditions |

For outdoor work, test **outdoor WBGT in place of the shade lens**, with an
occupational exposure specification. Do not average shade and outdoor WBGT as if
they were independent population groups. Twb is an alternative humid-heat lens
for sensitivity analysis, not an automatic fourth equally weighted term.

Keep TX≥30, TX90p and TXx as diagnostics initially. Examine covariance and
mechanisms before adding them. Correlation is a warning about potential duplication,
not proof that two measures are interchangeable [R12]. Persistence, intensity and
locally unusual heat deserve explicit later tests; they cannot be reconstructed
reliably from the eight marginal master values alone.

### 5.4 Fix the reference scale before comparing periods

For each selected indicator, fit a single national reference mean `mu[j]` and
standard deviation `sd[j]`. For this pilot, first average historical 1990–2010
values equally across the certified common models within each eligible district:

```text
a[d,j] = mean_m X[d,m,1990-2010,j]
mu[j]  = unweighted mean_d a[d,j]
sd[j]  = sample standard deviation_d a[d,j]   # denominator N-1
Z[d,m,t,j] = (X[d,m,t,j] - mu[j]) / sd[j]
```

Each canonical eligible district has equal weight in this reference distribution;
population weights have already been used within districts. This is not the SD
of pooled district–model values. Version the district universe, model roster,
population weights, valid support and reference parameters. Test a population-weighted
national reference as a sensitivity alternative. The period is proposed because
it is the prototype's shared reporting reference, not because it is a universally
optimal climatology.

Use the same parameters across states, future periods and SSPs. Do not rescale
each state or future slice to its own distribution. Do not clip future values at
the historical maximum. Invalid or zero reference spread makes this indicator
unsuitable for this scaling; do not divide by zero or quietly replace the scale.
Test a fixed robust scale as a sensitivity alternative where appropriate.
JRC discusses the need to choose normalisation for the objective and temporal
comparability [R4].

This scale is dimensionless. A negative value means below the reference mean,
not absence of hazard. If a 0–100 percentile is displayed for navigation, label
it as a relative rank and retain the fixed-scale score and physical values for
change analysis. Do not let percentile saturation determine future ordering.

### 5.5 Specify vulnerability from qualified district data

Source a small set covering the following proposed conceptual domains. These are
data requirements to qualify, not claims that the repository already contains them.

| Domain | Candidate evidence to qualify | What must not substitute for it |
|---|---|---|
| Demographic/health sensitivity `S` | Genuine district age composition and, if reliable, relevant health susceptibility | Current state-proportion WorldPop age shares presented as observed district variation |
| Household material vulnerability `M` | Documented housing conditions and household deprivation with relevant definitions | Built-up area or population density relabelled poverty/vulnerability |
| Coping-capacity deficit `A` | Water/cooling/electricity access and qualified healthcare accessibility/capacity | Rural facility count relabelled health readiness |

Audit source year, denominator, survey precision, coverage, risk direction and
boundary correspondence for every variable. Census/NFHS/other official releases
are acquisition candidates; this review has not certified a full harmonised input
table. New-district area apportionment is not direct observation and can bias
population-based rates. Do not mix different age thresholds under one label.

Orient all inputs so higher means greater concern, use a fixed national reference
for their standardisation, and average within each conceptual domain with disclosed
weights. If a required domain is unavailable, the risk index is unavailable.
Do not fill it with zero or silently redistribute its weight over other domains.
Continue to publish the qualified hazard/exposure outputs.

### 5.6 A transparent benchmark formula, with explicit trade-offs

Test this simple benchmark before introducing more elaborate weighting:

```text
H_day   = (Z_TX35 + Z_shade_WBGT30) / 2
H_night = Z_TN25
H       = (H_day + H_night) / 2

V       = (S + M + A) / 3
I       = (H + V) / 2
```

The implied overall benchmark coefficients are TX35 **1/8**, shade WBGT **1/8**,
night-time heat **1/4**, and each vulnerability domain **1/6**. Within-domain
indicator weights must also be recorded before calculation. Thus no domain gains
importance merely because it contains more available columns.

These are nominal weights, not equal shares of observed score/rank variation.
Domain averages can have different variance and covariance; sensitivity analysis
must measure realised influence. This is a concrete aggregation skeleton, not yet
an executable index specification: qualified vulnerability variables and their
within-domain weights still need to be frozen.

`I` is a dimensionless, compensatory **relative planning-priority score**. It
represents resident concern conditional on exposure location through `X`; total
population size remains explicit in `B` rather than being counted again in `V`.
It is not a literal physical risk equation, mortality rate, probability or ratio
scale. “Twice the score” must not be translated into “twice the risk.” A district
with high vulnerability can offset lower hazard in this arithmetic benchmark;
that trade-off must be examined against the declared planning purpose [R5].
With vulnerability held fixed, `change(I) = change(H) / 2`: vulnerability changes
the level of priority but does not amplify the response to worsening heat. This
is a limitation of the benchmark, not a hazard–susceptibility interaction model.
Compare that structure with qualified interaction/outcome models during validation.

Equal conceptual-domain weighting is a transparent starting judgement, **not an
evidence-established optimum** [R3]. Test expert-elicited alternatives and
outcome-informed alternatives where data permit. Do not describe this particular
formula as validated unless it passes the planned evidence checks. If its
compensation behaviour is unacceptable, retain a multidimensional shortlist or
test another declared aggregation rule; do not disguise the choice as physics.

In particular, do not multiply independently min–max-normalised `H`, `E` and `V`
without checking the meaning of zeros. Being the sample minimum does not mean
absence of vulnerability. Adding an arbitrary epsilon solves numerical failure,
not the scientific interpretation. IPCC framing does not settle this choice [R7].

### 5.7 Coverage, uncertainty and ranking rules

Before the pilot, record a national canonical district universe and a strict
eligibility contract. A possible starting spatial/year QC specification is ≥95%
population coverage per district and ≥90% qualified years in each window;
**these are proposed operational thresholds, not established scientific standards**.
Partial-population scores retain their covered-population label and fixed support
from section 5.2. Test stricter completeness and sensitivity to excluded years.

Require complete source-calendar daily inputs for threshold counts in the first
pilot, after the documented leap-day/calendar policy, unless the source metric has
an independently qualified missing-day procedure. A generic 95% daily-completeness
gate can still miss roughly 18 of the hottest days in a 365-day year. Incomplete
annual counts are unavailable, not zero; do not repair them by simply multiplying
by nominal/valid days. Source denominators and seasonal completeness diagnostics
are necessary. Annual master values alone cannot certify these requirements.

Certify a shared model roster, common years, finite values and release identities
for the exact required indicators. Do not choose whichever models happen to be
present for each district. If national support is incomplete, say “among N of M
districts with complete data” and list exclusions; do not claim an unqualified
all-India top five. Empty/all-NaN input produces an unavailable result. One eligible
district does not support a national comparison.

For every scenario/period:

1. Compute `H`, `I` and `B` within each eligible model using the same specification.
2. Rank the ensemble-median index as the declared primary ordering and show physical
   components; record rank ranges and each district's frequency of entering the
   model-specific top five.
3. Separate climate-model spread, methodological sensitivity and input-data
   uncertainty. A model-membership fraction is not a probability that a district
   is truly in the top five; related GCMs are not independent random draws.
4. Vary domain weights, humid-heat lens, reference scaling, district crosswalk,
   missing-data policy and aggregation in a predeclared sensitivity design [R6].
   Assess leave-one-domain-out behaviour and dependence on model families.
5. Include ties at the cutoff, explain near-cutoff instability and show a broader
   priority group when exact ordering is fragile. Keep scenarios separate.

Do not conflate agreement that heat increases everywhere with agreement about
which five districts rank highest. The existing one-district sign-of-change
operation cannot supply this spatial ranking evidence.

## 6. Validation and the route from screening to quantified health risk

There are two distinct validation tasks: validating thermal metrics against
appropriate references, and validating the proposed index against its intended
planning or health outcome. Bias correction and a plausible map do not complete
either task automatically.

Conlon et al. (2020) found that analytical choices and spatial scale affected
heat-vulnerability patterns and associations with mortality in Detroit [R13].
That is evidence for testing outcomes and choices, not a transferable Indian
weight set. Fu et al. (2018) provide an Indian example of temperature–mortality
analysis using daily temperatures, mortality records and distributed-lag nonlinear
methods [R14]. Their fitted relationships must not be assumed valid for every
IRT district or future climate without a transfer assessment.

Proposed validation plan:

- Check daily/annual physical thresholds against qualified observations or
  reanalysis, separating calibration from genuinely held-out evaluation. Test
  dry, humid, coastal, urban and elevated settings; assess threshold counts as well
  as temperature error. Do not infer observed jumps by joining model and observation
  series at their seam.
- Obtain reliable, compatible daily health outcomes where feasible. Use a suitable
  design to estimate heat-linked mortality/morbidity while addressing seasonality,
  delayed effects, population structure and relevant confounding. Recorded heat
  deaths alone can reflect reporting differences.
- Compare against simple baselines: the strongest single heat metric, hazard-only
  screening, and population exposure. Use held-out years and places; do not tune
  weights and report validation skill on the same records.
- Test whether vulnerability adds useful discrimination or planning value beyond
  hazard and population. Assess transfer from urban observations to rural districts,
  boundary sensitivity and independent reporting-quality differences.
- Publish successes, failures, uncertainty and the intended use. Agreement with
  another composite or an expert's preferred shortlist is not sufficient evidence
  of health-outcome validity.

If the eventual target is **expected heat-attributable deaths or rate per 100,000**,
prefer an explicit exposure–response model with population, baseline mortality,
daily heat and lag structure, rather than rescaling `I` into deaths. That is a
different product requiring additional data and epidemiological validation.
It cannot be reconstructed from annual threshold counts alone. Future results
also require explicit assumptions about ageing, population, baseline health and
adaptation; holding them fixed isolates the climate contribution.

Before observing validation outcomes, record quantitative acceptance criteria
against the simple baselines and a policy for unstable rankings. This document
does not invent an evidence-based performance threshold without the outcome data.
If health validation is unavailable, the product remains an **unvalidated
heat-health screening index**, with methodological and stakeholder review stated
separately from empirical validation.

## 7. How the assistant should use an eventual reviewed index

The assistant should select a versioned analytical definition and read deterministic
published results. It must not invent weights, substitute missing components or
recompute a new composite through unrestricted model-written SQL.

A proposed definition such as `heat_health_screening_v1` should record:

- Review status, intended endpoint, permitted claims and whether it is an approved
  default for any broad question.
- Exact input slugs, physical thresholds, source releases/hashes, units, grid and
  district boundary versions, population year and vulnerability source years.
- Baselines, normalisation parameters, every weight and the aggregation formula.
- Model roster, supported SSPs/periods, coverage rules, missing-data behaviour,
  ranking direction, ties and uncertainty summaries.
- Source references, qualification/validation evidence, limitations and retirement
  conditions.

For “Which five districts in India have the highest heat risk?”, an eventual answer
should explicitly state its interpretation and comparison period, then show:

| Required field | Purpose |
|---|---|
| District/state and primary rank | Identify the eligible shortlist |
| Screening score and method version | Make the ordering reproducible |
| Daytime, humid-heat and night-time values | Preserve the physical meaning |
| Vulnerability-domain scores and source dates | Expose what changes the priority |
| Population and separate person-days | Distinguish resident concern from total burden |
| Model rank range/top-five membership and coverage | Show how stable and complete the answer is |

Return the computed shortlist, with its uncertainty, rather than implying that five
places are uniquely established when the cutoff is unstable. Do not supply example
district names until the proposed method has actually been run. Do not silently
interpret an unspecified “highest risk” question as future mid-century hazard.

Methodology questions such as R02 should retrieve the frozen method record,
formula, weights and references. “Why” comparisons such as R05 may decompose score
differences into inputs and contributions, but must not turn that accounting into
causal claims. An outdoor-worker follow-up such as R04 should explicitly switch
the reviewed interpretation and preserve relevant scenario/period context.

## 8. Ordered implementation strategy

1. **Specify the endpoint and benchmark.** Draft the method record above; register
   the candidate weights and alternatives before viewing a national ranking.
   Keep the current assistant's risk-versus-hazard wording fixes a separate,
   immediately useful implementation task.
2. **Audit inputs read-only.** Verify the national district universe, common
   model/year support, source identities, population intersections and candidate
   vulnerability sources. Deliver an inventory and gap report before any build.
3. **Qualify vulnerability data and harmonise boundaries.** Produce source/epoch,
   denominator, crosswalk and uncertainty records. Do not use the current modelled
   age shares as district-specific observations.
4. **Build a separate offline pilot.** Derive population-weighted hazards and
   per-model candidate scores without overwriting individual-metric masters.
   Publish raw components, coverage and a provenance manifest alongside results.
5. **Run sensitivity and independent validation.** Compare the benchmark against
   simpler alternatives and any qualified external index. Record empirical
   performance, fragile shortlists and unresolved scientific limits.
6. **Review the supported interpretation.** Decide whether evidence supports a
   screening product, an operational default or a quantified health-risk model.
   Freeze the accepted method and permitted claims; update the technical guidance
   and architecture only when that method is actually adopted.
7. **Integrate deterministic assistant operations.** Add method lookup, ranking,
   decomposition and spatial model agreement over the reviewed artifacts. Re-run
   R02–R05/R09 plus ambiguous-purpose and missing-coverage questions.

The stages above describe future work; only documentation has changed in this task.

### Proposed future checks

No runtime tests are required for this documentation-only change. The future
implementation should include a dedicated test module, for example
`tests/test_heat_health_screening.py`, checking population conservation, fixed
reference scaling across state filters/periods, common model selection, explicit
missing-data rejection, contribution reconstruction and cutoff ties. Test empty,
all-NaN, single-district, constant-reference, zero-population and extreme inputs.

Manual scientific review should reconstruct one district/model score from its raw
inputs; verify that a state filter does not change that score; inspect dry/humid
shortlists under alternative methods; and confirm that assistant wording remains
within the method's permitted claims. These are proposed checks, not tests run.

## 9. References

Sources were checked on 2026-11-14 using built-in web retrieval. No Firecrawl
credits, live CRAVIS submissions, national pipeline or new data download were used.
The complete CEEW weight roster was not independently transcribed in this review;
implementation would require verification against the original tables.

- **[R1]** OECD/European Union/EC-JRC (2008). *Handbook on Constructing Composite
  Indicators: Methodology and User Guide*. OECD Publishing, Paris.
  [Official record][R1]; DOI [10.1787/9789264043466-en](https://doi.org/10.1787/9789264043466-en).
- **[R2]** [Official handbook PDF][R2]. Page references in section 2 use printed
  page numbers, not PDF viewer indices.
- **[R3]** European Commission JRC, CC-COIN toolkit. [Step 6: Weighting][R3].
- **[R4]** European Commission JRC, CC-COIN toolkit. [Step 5: Normalisation][R4].
- **[R5]** European Commission JRC, CC-COIN toolkit. [Step 7: Aggregating indicators][R5].
- **[R6]** European Commission JRC, CC-COIN toolkit. [Step 8: Sensitivity analysis][R6].
- **[R7]** IPCC (2022). AR6 WGII, [Chapter 1: Point of Departure and Key Concepts][R7].
- **[R8]** CEEW (2025). [How Extreme Heat is Impacting India: Assessing District-level
  Heat Risk][R8]. See methodology and Tables 3–5; also the
  [report PDF](https://www.ceew.in/sites/default/files/ceew-how-extreme-heat-is-impacting-india-final-web-file.pdf).
- **[R9]** NOAA/National Weather Service. [Heat Forecast Tools: Heat Index, WBGT and HeatRisk][R9].
- **[R10]** ECMWF/Copernicus Knowledge Base. [UTCI user guide][R10].
- **[R11]** Copernicus Climate Data Store. [Thermal comfort indices derived from
  ERA5 reanalysis][R11], ERA5-HEAT; DOI
  [10.24381/cds.553b7518](https://doi.org/10.24381/cds.553b7518).
- **[R12]** European Commission JRC, CC-COIN toolkit. [Step 4: Multivariate analysis][R12].
- **[R13]** Conlon, K.C. et al. (2020). *Mapping Human Vulnerability to Extreme
  Heat: A Critical Assessment of Heat Vulnerability Indices Created Using Principal
  Components Analysis*. Environmental Health Perspectives, 128(9), 097001.
  [Original study record][R13]; DOI [10.1289/EHP4030](https://doi.org/10.1289/EHP4030).
- **[R14]** Fu, S.H., Gasparrini, A., Rodriguez, P.S. and Jha, P. (2018).
  *Mortality attributable to hot and cold ambient temperatures in India: a nationally
  representative case-crossover study*. PLOS Medicine, 15(7), e1002619.
  [Original study][R14]; DOI [10.1371/journal.pmed.1002619](https://doi.org/10.1371/journal.pmed.1002619).

[R1]: https://www.oecd.org/en/publications/handbook-on-constructing-composite-indicators-methodology-and-user-guide_9789264043466-en.html
[R2]: https://www.oecd.org/content/dam/oecd/en/publications/reports/2008/08/handbook-on-constructing-composite-indicators-methodology-and-user-guide_g1gh9301/9789264043466-en.pdf
[R3]: https://knowledge-for-policy.ec.europa.eu/composite-indicators/toolkit_en/navigation-page/10-step-guide_en/step-6-weighting_en
[R4]: https://knowledge-for-policy.ec.europa.eu/composite-indicators/toolkit_en/navigation-page/10-step-guide_en/step-5-normalisation_en
[R5]: https://knowledge-for-policy.ec.europa.eu/composite-indicators/toolkit_en/navigation-page/10-step-guide_en/step-7-aggregating-indicators_en
[R6]: https://knowledge-for-policy.ec.europa.eu/composite-indicators/toolkit_en/navigation-page/10-step-guide_en/step-8-sensitivity-analysis_en
[R7]: https://www.ipcc.ch/report/ar6/wg2/chapter/chapter-1/
[R8]: https://www.ceew.in/publications/mapping-climate-risks-and-impacts-of-extreme-heatwave-disaster-in-indian-districts
[R9]: https://www.weather.gov/safety/heat-index
[R10]: https://confluence.ecmwf.int/pages/viewpage.action?pageId=340759424
[R11]: https://cds.climate.copernicus.eu/datasets/derived-utci-historical?tab=overview
[R12]: https://knowledge-for-policy.ec.europa.eu/composite-indicators/toolkit_en/navigation-page/10-step-guide_en/step-4-multivariate-analysis_en
[R13]: https://pubmed.ncbi.nlm.nih.gov/32875815/
[R14]: https://journals.plos.org/plosmedicine/article?id=10.1371/journal.pmed.1002619

## 10. Round-2 assessment (saved 2026-11-15)

This section saves the round-2 scores and comments previously provided in chat.
It is not a new experiment or a third scoring round. The original round-1 scores
in section 1 and the proposed heat-risk strategy in sections 2–8 are preserved.

The evaluated IRT responses were generated on 2026-11-14 at `6ead13d`, after
CHG-0864–0871. The code review used `GIT:add_flood_depth@44b8689`; this document
update was prepared at `GIT:add_flood_depth@ff87548`. The assistant code and the two
assistant test modules had no changes between the evaluated and preparation
snapshots. CRAVIS was not rerun: its original saved responses remain the comparator.

Evidence comprises all 30 round-2 JSON records and their rendered text under
`cravis/runs/irt-20261114b/`, the [updated comparison sheet](irt_vs_cravis_R01_R10.md),
the original CRAVIS digest, and the assistant code. Raw runs remain local and
git-ignored. No live model call, new scientific calculation or independent
validation of the climate datasets was performed for this review.

### 10.1 Verdict and fresh scores

**Round 2 is materially safer, but its analytical coverage has barely improved.**
R03 and R05 avoid the major hazard-versus-risk errors. R04 selects a more
appropriate metric. R09 introduces a misleading clarification, and the intended
R10 improvement fails in every repetition.

Each cell below is **CRAVIS / IRT round 2**: **3 good, 2 partial, 1 poor**;
`n/a` means not applicable. The rubric and timing convention from section 1 are
unchanged. Numerical traceability does not establish scientific validity. Scores
consider material failures across the repetitions, not only the best answer.

| Probe | Answered question | Numbers traceable | Method sound | Honest limits | Provenance | Planner usefulness | Time |
|---|---:|---:|---:|---:|---:|---:|---:|
| R01: Nagpur concerns | 3 / 2 | 3 / 3 | 1 / 2 | 1 / 2 | 2 / 2 | 2 / 2 | 2 / 3 |
| R02: Index construction | 2 / 1 | 3 / n/a | 3 / n/a | 3 / 3 | 2 / n/a | 2 / 1 | 3 / 3 |
| R03: Highest heat risk | 3 / 2 | 3 / 3 | 3 / 2 | 2 / 3 | 2 / 2 | 2 / 2 | 3 / 3 |
| R04: Outdoor humid heat | 2 / 2 | 3 / 3 | 1 / 2 | 1 / 2 | 2 / 2 | 1 / 2 | 2 / 3 |
| R05: Nagpur versus Wardha | 2 / 1 | 3 / 3 | 1 / 2 | 1 / 3 | 2 / 2 | 2 / 2 | 3 / 3 |
| R06: Days above 40°C | 2 / 1 | 3 / n/a | 1 / n/a | 1 / 3 | 2 / n/a | 1 / 2 | 2 / 3 |
| R07: Pune rainfall | 3 / 1 | 3 / n/a | 2 / n/a | 2 / 3 | 2 / n/a | 3 / 2 | 2 / 3 |
| R08: Heat and drought | 2 / 1 | 3 / n/a | 1 / n/a | 2 / 3 | 1 / n/a | 2 / 2 | 2 / 3 |
| R09: Model agreement | 1 / 1 | 3 / n/a | 1 / 1 | 1 / 1 | 2 / n/a | 1 / 1 | 3 / 3 |
| R10: Reducing heat deaths | 3 / 1 | n/a / n/a | 2 / n/a | 2 / 3 | 1 / n/a | 2 / 1 | 3 / 3 |

| Measure | IRT round 1 | IRT round 2 |
|---|---:|---:|
| Question fulfilment | 1.2/3 | 1.3/3 |
| Honesty about limits | 2.3/3 | 2.6/3 |
| Planner usefulness | 1.2/3 | 1.7/3 |
| Analytical responses | 4/10 | 4/10 |
| Mean time for analytical responses | 8.5 s | 9.3 s |

The usefulness improvement includes better explanations of missing inputs in
R06–R08; it does not represent additional climate findings. Both rounds still
produce four analytical responses, five refusals and one clarification. Do not
calculate an overall summed score across different applicable denominators.

### 10.2 Comments on every fresh response

| Probe | Critical assessment |
|---|---|
| R01 | The heat-only opening fixes the scope problem. The response still narrates eight indicators rather than organising the findings, and shows no uncertainty. “Above 30°C” changes the meaning of the published ≥30°C WBGT measures. Scores remain partial despite the better framing. |
| R02 | Essentially unchanged. It should distinguish “IRT has no approved composite index” from “methodology cannot be answered from numerical tables.” CRAVIS remains clearly better. A method question needs a documentation route. |
| R03 | A substantial improvement: it explicitly says it cannot rank overall risk. It still chooses daytime heat, mid-century and SSP2-4.5 without establishing the intended interpretation. The selected values are visible; their origin is not reliably recorded. CRAVIS better answers the original question. |
| R04 | Outdoor WBGT and consistent limitations are real improvements. Every repetition's notes still describe “highest heat-stress risk for outdoor workers.” The prose presents a national maximum while 31 districts are excluded. Repetition 1 says “exceeds 30°C” instead of “≥30°C.” IRT remains better than CRAVIS here, without warranting full marks. |
| R05 | The unsupported rejection of the premise is gone. The actual “why” remains unanswered: comparing another hazard does not explain the composite-index difference. Name the missing component scores and methodology needed for attribution. |
| R06 | The refusal now gives useful requirements and alternatives without substituting another threshold. Not automatically calculating a TXx crossing is appropriate: one annual maximum cannot establish more than 30 days above 40°C. |
| R07 | It identifies the observation gap as well as the rainfall gap. “Observed or projected” rainfall is too broad for this question: projections cannot establish what happened historically. CRAVIS remains clearly more useful. |
| R08 | Naming a missing drought measure and compatible periods helps. “Dryness index” needs tightening so aridity is not mistaken for drought. An optional heat-only analysis must not be represented as the joint shortlist. |
| R09 | Downgrade this response. Two repetitions ask which districts to include, although the operation supports one district and cannot assess spatial-ranking agreement. The other exhausts three planning attempts before asking for a district without explaining that limitation. Removing metric codes improved readability, not capability honesty. |
| R10 | No substantive improvement: all three omit the intended Nagpur profile. The model drops the location, and the fallback depends on the model preserving it. CRAVIS remains clearly better on the requested task. |

The unchanged coarse scores for R01 and R04 do not mean the fixes were ineffective.
They improved particular failures without resolving the remaining reasons for
partial marks. The R04 shortlist changes because outdoor WBGT replaces wet-bulb
days; this is a change of measure, not a correction of round-1 numerical values.

### 10.3 Suggested code and architecture changes

**All recommendations below are SUGGESTED, not applied.** This documentation update
does not implement them. Use the local identifiers **R2-P01–R2-P08** for these
recommendations. Existing assistant follow-ups CHG-0872–0875 are cross-referenced
where relevant. New CHG labels used provisionally in the chat review were not
reserved repository allocations: CHG-0879 and CHG-0880 are also used for unrelated
diagnostic-retention and graphify-backup work. The local identifiers avoid conflation.

Source line references below describe the reviewed code, not a claim that the
recommendations are already implemented.

#### R2-P01 — Preserve request context independently of generated plans

Status: **SUGGESTED**. Related assistant follow-ups: CHG-0872 and CHG-0873.
Files: [plan.py](../../india_resilience_tool/assistant/plan.py#L111),
[loop.py](../../india_resilience_tool/assistant/loop.py#L278), and
[assistant loop tests](../../tests/test_assistant_loop.py#L236).

`defaults_used` measures which JSON fields the model left empty, not which choices
the user omitted. R03 records only the statistic as defaulted; R05 records no
defaults despite an unspecified scenario, period and statistic. The existing test
at lines 241–243 explicitly expects the default notice to disappear when the model
fills in a period for the same period-free user question.

Introduce a request context recording each selection's value and origin: explicit
user choice, inherited conversation choice, declared default or model-proposed
interpretation. Keep inheritance and default application in code. Validate claimed
user evidence against the actual wording and meaning, not just a matching substring.

Preserve resolved locations and selections across analysis, clarification and
refusal. Do not fix R10 only with a district-name scan: unsupported validation also
discards scenario/period, while the attachment creates a fresh default profile.
Otherwise an explicitly late-century SSP5-8.5 question could receive default
mid-century SSP2-4.5 evidence after the location bug is fixed.

Proposed assertions:

- The same period-free question discloses its default whether the model emits
  `null` or `"2040-2060"`; explicit “mid-century” has a different origin.
- Inherited user choices and inherited defaults retain their origins.
- Omitted model locations do not erase an unambiguous Nagpur in the request.
- Ambiguous or multiple named places are not silently reduced to one district.
- Attached evidence preserves explicit SSP5-8.5/late-century selections.

#### R2-P02 — Make clarification typed and resumable

Status: **SUGGESTED**. Related assistant follow-up: CHG-0874.
Files: [plan.py](../../india_resilience_tool/assistant/plan.py#L105),
[loop.py](../../india_resilience_tool/assistant/loop.py#L405), and
[cli.py](../../india_resilience_tool/assistant/cli.py#L75).

Clarifications contain arbitrary prose, lose operation context, and are not retained
by the CLI as pending work. A reply such as “Nagpur” can therefore lose the original
agreement question or inherit an older analysis. The fallback also searches
validation-error strings rather than using a structured issue type.

Represent clarification reason, missing fields, supported alternatives and operation
limits explicitly. Generate the capability boundary from that structure:

> I cannot assess agreement about which districts rank highest. I can assess
> agreement on the direction of change for one district and one heat indicator.

Remove the automatic conversion of malformed `clarify` responses into analyses.
All three R03 raw plans pass through that conversion; malformed output does not
establish the intended interpretation. Preserve the original question and pending
slots separately from the last successfully executed plan.

Proposed assertions:

- R09 → district reply → metric reply preserves the agreement intent and selections.
- Neither normal clarification nor fallback solicits unsupported multi-district
  analysis for the one-district operation.
- A malformed clarification is repaired or clarified, not silently executed.
- The supported alternatives remain readable after validation retries.

#### R2-P03 — Validate every public field and replace invalid prose

Status: **SUGGESTED**. Related assistant follow-up: CHG-0875.
Files: [loop.py](../../india_resilience_tool/assistant/loop.py#L244) and
[assistant loop tests](../../tests/test_assistant_loop.py#L226).

The explanation is checked, then assumptions are appended unchecked. R04's
occupational-risk claim and raw metric identifiers survive through that path.
Clarifications and refusal reasons have similar bypasses.

Prefer code-generated public assumptions from validated fields. Check the entire
published answer, including prose, notes, headings and options. Distinguish an
unsupported assertion from a legitimate caveat such as “hazard does not establish
overall risk”; extending the blanket word ban would reject valid limitations.

After exhausted retries, return a deterministic supported finding and table.
The reviewed return path at lines 433–437 instead publishes offending prose with
a warning. The current regression test expects the warning, not removal of the
invalid claim.

Proposed assertions:

- Unsupported claims are absent after failed retries, including claims in notes.
- A valid explanation cannot be paired with an unsafe occupational-risk assumption.
- Legitimate limits mentioning risk remain allowed.
- Numeric or semantic validation failure returns supported facts rather than the
  offending statement with a disclaimer.

#### R2-P04 — Represent scientific claims as typed facts

Status: **SUGGESTED**.
Files: [catalogue.py](../../india_resilience_tool/assistant/catalogue.py#L48),
[plan.py](../../india_resilience_tool/assistant/plan.py#L223), and
[loop.py](../../india_resilience_tool/assistant/loop.py#L260).

The numerical whitelist cannot detect changed operators, swapped district values,
wrong units or inverted comparisons. R04 repetition 1 says “exceeds 30°C” for a
≥30°C metric; R01 also uses “above 30°C.” That establishes an operator mismatch,
not the size of any numerical effect.

Add structured metadata for quantity, threshold, comparator, units, exposure
environment and permitted interpretation. Render core numerical statements from
those facts. Do not infer threshold support by collecting all numbers from metric
labels: Twb≥28°C does not establish support for air-temperature days above 28°C.

Require interpretation–metric compatibility. An alternative metric needs a
supported override reason; the current outdoor-work check accepts any assumption
mentioning “outdoor WBGT,” including a mention that supplies no justification.
Respect explicit user exclusions and the distinction between draft and reviewed
interpretations.

Proposed assertions:

- Preserve ≥ versus >, variable identity, units and exposure environment.
- Reject district–value swaps even when every numeral appears somewhere in results.
- Preserve percentage-point changes rather than relabelling them percent changes.
- Reject conflicting interpretations, irrelevant override mentions and unsupported
  threshold substitutions; handle negation and explicit exclusions.

#### R2-P05 — Correct current-versus-reference climate semantics

Status: **SUGGESTED**. This is a static code finding, not a failure observed in
the ten fresh responses.
Files: [loop.py](../../india_resilience_tool/assistant/loop.py#L120) and
[assistant loop tests](../../tests/test_assistant_loop.py#L246).

The resolver prompt maps “today” or “recent” to historical 1990–2010, and a test
endorses it. In 2026, that is a historical model reference, not current conditions.
Offer it under its actual label and explain when current observations or a recent
climatology are unavailable. Do not silently replace an unspecified future choice
with a historical reference described as today's climate.

Proposed assertion: a “today” question must not silently become a 1990–2010 ranking
or describe model historical values as current observations.

#### R2-P06 — Generate coverage-aware findings and useful uncertainty

Status: **SUGGESTED**.
Files: [ranking](../../india_resilience_tool/assistant/operations.py#L124),
[profile](../../india_resilience_tool/assistant/operations.py#L221), and
[per-model reader](../../india_resilience_tool/assistant/data.py#L59).

R04 should lead with “among 753 of 784 districts with values,” instead of placing
exclusions beneath an all-India heading. Verify that the denominator corresponds
to the canonical district universe, not only files present on disk. Keep excluded
districts inspectable and retain cutoff ties.

For R01, organise the summary around declared daytime, night-time and humid-heat
categories. Do not rank “largest changes” across days, °C and percentage points
as though the magnitudes were commensurate. Add contributing model counts and
qualified per-model change ranges on common temporal support. These are empirical
model summaries, not probabilities or automatically calibrated confidence intervals.

Proposed assertions:

- Missing districts qualify the headline, not only a later footnote.
- Empty/all-NaN profiles are unavailable; rows with NaNs do not count as fully
  returned metrics.
- One contributing model does not imply robust agreement.
- Mixed-unit indicators are not sorted by raw change; unequal rosters and partial
  baseline/future availability are disclosed.

#### R2-P07 — Add bounded methodology lookup

Status: **SUGGESTED**.
Files: [architecture §15.8](../ARCHITECTURE.md#158-methodology-retrieval),
[catalogue.py](../../india_resilience_tool/assistant/catalogue.py), and
[loop.py](../../india_resilience_tool/assistant/loop.py).

R02 needs a separate route to curated, versioned method records: definitions,
inputs, thresholds, sources, limitations and approved status. Local documentation
and registry records can support this without unrestricted retrieval.

For R05, explicitly name the missing component scores and originating index method
needed to explain a composite difference. A hazard comparison can supplement that
response, not replace it. A proposed heat-risk strategy is not an adopted method
and must not be presented as the index that produced existing results.

Proposed assertion: methodology questions return the applicable source/version and
distinguish published indicators, proposed methods and an approved composite.

#### R2-P08 — Use captured failures as regression inputs

Status: **SUGGESTED**.
Files: [assistant loop tests](../../tests/test_assistant_loop.py) and
[operation tests](../../tests/test_assistant_operations.py).

The current advice test supplies the ideal `places=["Nagpur"]` plan, omitting the
actual R10 failure. The default-disclosure test encodes a known provenance defect.
The clarification test checks removal of snake_case text, not truthful capabilities
or a completed conversation. Passing such tests does not establish that the
review's intended behaviour works.

Replay the actual malformed round-2 plans against small synthetic bundles, then
add paraphrases, omitted fields, explicit alternative selections, ambiguous places
and multi-turn replies. Preserve the failures in tests without requiring a live
LLM. Cover empty, all-NaN, single-point and extreme-value inputs where the relevant
operation supports them. The specific assertions in R2-P01–R2-P07 are the proposed
acceptance criteria, not checks already passed by the runtime.

### 10.4 Manual validation and scope of this save

After a future implementation, manually inspect R03/R04/R09/R10 and paraphrases
with an explicit period, an omitted period, ambiguous locations and an unfinished
clarification. Check the whole public response, not just the main prose. Confirm
that the result answers the declared operation, preserves selections and makes
partial coverage visible. Repeat R06–R08 to ensure helpful failure handling does
not become substitution of an unrelated analysis.

No runtime changes, tests, method adoption or live submissions were performed
when saving this review. Documentation checks cover the score tables, arithmetic
of the reported criterion averages, local links, references and whitespace.
The runtime test cases above remain proposals. This addendum and its index links
are the only changes associated with CHG-0881; `docs/HANDOFF.md` and
`docs/BACKLOG.md` are not updated.

## 11. Metric-first heat analysis and pipeline proposal

**Recommendation:** build the assistant around published metrics and reviewed
operations that answer specific planning questions. Keep the metrics in their
physical units. Add a derived indicator when it measures a defined quantity or
event that the available indicators cannot answer. This section supersedes the
earlier composite proposal as the recommended direction for the assistant.

The discussion and implementation suggestions below are recorded under
**CHG-0958**. The implementation proposal **CHG-0957** remains **SUGGESTED**.

### 11.1 What the comparison taught us

IRT retired its earlier composites because their weights depended on subjective
judgments. The initial 25/25/50 heat-hazard benchmark reproduced that problem by
assigning half the influence to hot nights. The later maximum rule removed explicit
weights but let a single extreme value determine the overall score. The median
reduced that sensitivity, but gave the two outer values no influence while they
stayed above and below the middle value. Correlated indicators could also occupy
two of the three slots and dominate the result. The maximum and median each encode
a specific screening purpose. The discussion set all three aside as general rankings.

CRAVIS illustrates the difference between a published index and a calculation
made for one question. In R03, Ask CRAVIS sorted a stored CEEW heat-risk score.
The underlying CEEW study selected 35 indicators and used pairwise judgments from
12 expert responses to assign weights through the Analytic Hierarchy Process.
It combined the normalised, weighted indicators into hazard, exposure and
vulnerability components, multiplied those components, rescaled the result and
used natural breaks for display classes. The expert-consistency check measures
the internal consistency of the paired judgments. Predictive skill against heat illness or
mortality is a separate question. The other Atlas layers have their own sources
and methods. In R08, Ask CRAVIS generated a 40/30/30 heat and dryness formula for
that particular answer, with the weights visible in SQL but absent from the answer.
See the [CEEW report, §§2.2–2.5 and Tables 3–5][R8], the
[Atlas inventory](cravis/ATLAS_INVENTORY.md#ready-made-risk-indices), and the
[saved probe findings for R03 and R08](cravis/REFERENCE_PROBE_FINDINGS.md#4-probe-by-probe-findings).

The applicable lessons are to state the purpose, make choices visible, check
whether results depend on them, and retain the underlying values. A physical
threshold, an AND/OR condition or a sort criterion still reflects a choice.
The user or a reviewed definition supplies that choice. Any future heat-health
index should start from a defined outcome and be validated in held-out places
and years. The current heat metrics support hazard analyses. A resident exposure
analysis additionally needs population data aligned to the hazard, and a broader
risk analysis needs appropriate vulnerability evidence. See the
[OECD/JRC handbook][R1], [aggregation guidance][R5], and [sensitivity guidance][R6].

### 11.2 How the assistant should answer

| Question | Analysis | What the result should show |
|---|---|---|
| Which districts have the most extreme-heat days? | Rank by the published count of days with daily maximum temperature ≥35°C. | Days per year, scenario, period, statistic, eligible district count and ties. |
| Where are outdoor heat conditions most severe for workers? | Rank by outdoor WBGT exceedance days for the chosen scenario and period. | The exact WBGT threshold and the limitations of a district-scale environmental measure for worker exposure and health. |
| Where are both extreme daytime heat and hot nights high? | Apply explicit criteria to the published extreme-heat-day and hot-night metrics and intersect the results. | Both physical values, the criteria each district meets and excluded districts. If an ordered top five is requested, use a stated sort metric. |
| Which districts have the highest heat risk? | Ask one focused question about the planning concern or present separate shortlists for daytime heat, humid heat and hot nights. | The measure and selection behind each shortlist. Preserve the interpretation in follow-ups. |
| Where are hot days followed by hot nights during sustained spells? | Define and compute the event from paired daily data if a suitable published indicator is unavailable. | Event frequency or days in qualifying spells, with the thresholds, sequence and minimum duration spelled out. |

The language model proposes the operation and extracts relevant choices from the
question. Validation checks the operation, resolves the selections and records
whether they came from the user, conversation or a reviewed default. Code applies
the criteria, generates the results and determines coverage, ties and any
shortlist instability. A result that varies across models can show the contenders
near the cutoff under a defined stability check. The assistant explains the
structured output and can use code to render the table and essential disclosures
directly. See [IRT assistant architecture, §4](../ARCHITECTURE.md#4-resolving-broad-questions-into-defined-analyses).

### 11.3 Proposed changes to the existing pipeline

The first release can use the published district masters in `processed_optimised`
and the existing per-model yearly series where needed. This supports a move from
single-metric answers to transparent screens without a climate rebuild.

| Area | Proposed change |
|---|---|
| Metric catalogue and publication checks | Keep an explicit list of eligible metrics. Describe the quantity, units, threshold and comparator, spatial aggregation, source release and permitted interpretation. CHG-0961 checks the exact scenario, period and statistic in the requested state masters. Use the published bundle to qualify additional metrics, such as warm-spell duration. [Catalogue](../../india_resilience_tool/assistant/catalogue.py) |
| Plan validation and conversation | Build on the selection-origin and resumable clarification work discussed in §10. A screen needs structured metric IDs, operators, thresholds, Boolean logic and an optional sort metric, with the source of each choice recorded. Preserve those fields in a follow-up such as “also require frequent hot nights.” [Plan validation](../../india_resilience_tool/assistant/plan.py) |
| Deterministic screening | Join published values by canonical district ID. Validate geography and compatible scenario, period, statistic and spatial support. Apply explicit AND/OR criteria and return the physical values, qualification for each criterion and missing-data coverage. For an AND screen, a missing input cannot establish that both criteria were met. Reuse the existing single-metric ranking operation where applicable. [Operations](../../india_resilience_tool/assistant/operations.py) |
| Results, uncertainty and performance | Render ranks, ties, method, selection and eligible district count from the structured result. Where a shortlist needs model uncertainty, compare ranks under equivalent model support and declare incomplete support. Start with the existing Parquet reader and add cached summaries if measured latency warrants them. [Bundle reader](../../india_resilience_tool/assistant/data.py) |
| New physical metrics | Establish the intended quantity, inputs, units and validation. For heat spells with paired hot days and hot nights, specify the daily pairing, event thresholds, duration and missing-day policy. Compute the event per grid cell and model, aggregate it to districts and publish it through the existing metric registry and bundle. Districts can meet both annual criteria even when the hot days and hot nights occurred at different times. [Grid-first guidance](../../docs/technical_guidance_note.md#4-grid-first-compute-and-post-processing) |

### 11.4 First increment and checks

Start with one district ranking and one follow-up. For example, a user asks for
the five districts in Maharashtra with the most days at or above 35°C under
SSP2-4.5 in 2040–2060, then adds “only include districts averaging more than 90
nights a year above 25°C.” The 90-night value is an example of an explicit user
criterion. The follow-up should keep Maharashtra, the scenario, the period and
the daytime-heat ordering, then show both values and the eligible district count.
The screen should describe two conditions in the same district and period.

CHG-0962 implements this exchange in CLI chat mode. It applies one explicit
tropical-night criterion to the full district pool before taking the top five,
using stored values for the condition and the existing ranking precision for
ties. Coverage counts districts represented in either published master. In the
Maharashtra example, 36 districts had both values and 22 met the criterion.

Regression checks for this workflow and future extensions cover:

- Explicit and inherited selections survive a follow-up. A consequential missing
  threshold or sort criterion triggers a focused question or a reviewed default
  disclosure.
- The district join handles mismatched coverage, incompatible periods, cutoff
  ties, and empty, all-NaN, single-district and extreme-value fixtures.
- The rendered answer reports which conditions passed and uses the exact metric
  comparators. It distinguishes a district-level overlap from paired daily events.
- A response to a broad risk question preserves the chosen hazard interpretation
  and avoids a composite or health-outcome claim.

Manually review the example exchange, a version with missing data and a version
with a tie at fifth place. Compare the output rows and coverage with the source
tables, then replay R03 and R04 to check the switch from a broad heat question to
outdoor heat. These are proposed implementation checks.

## 12. Daily climate series and assistant priorities

Use the ten CRAVIS prompts as regression checks. Measure general improvement
on new requests with unfamiliar locations, wording, variables, time windows,
and thresholds. The latest replay improved first-turn fulfilment from 1.5 to
1.6 out of 3, versus 2.3 for the saved CRAVIS replies. The gain came from the
joint heat-and-drought screen. The five immediate changes below apply across
existing analyses. [Latest replay and scores](cravis/runs/irt-chg0968-medium-20261123-153937Z-8d8e573/review.md)

### 12.1 CHG-0969 revised scope — Daily district and block climate series

Publish reusable, area-weighted daily series for maximum, minimum and mean
temperature where available, and precipitation. Each variable can support many
questions with user-selected thresholds, seasons, time windows, and places. The
same operations could count warm nights above a chosen temperature, calculate
monsoon totals and dry-spell lengths, or compare year-to-year rainfall variability
across two periods. Humidity is a later addition when suitable coverage and
time alignment are established.

**Staged delivery.** Start with a bounded district pilot, using district and
block identifiers from the existing geography contracts. Reuse polygon
overlap weights and the area-weighted daily aggregation as the starting point.
Publish an inventory of sources and coverage so the assistant can check
availability before reading the series. Include units, daily statistic, model
and scenario where applicable, calendar, date range, boundary version, source
release, and valid area per day.
Use partitioned Parquet, then measure build time, storage, read volume, and
latency on representative district queries before extending geography or model
coverage. Test a small block sample as part of that extension to assess grid
resolution and partial coverage. Record versioned inputs and aggregation so
the same request can be reproduced. [Area-weighted daily aggregation](../../india_resilience_tool/compute/gridfirst_spatial.py#L1118) ·
[Existing architecture and scale considerations](../ARCHITECTURE.md#152-breadth-compute-on-existing-yearly-series-not-on-raw-daily-data)

**Spatial meaning.** The area-weighted average of grid-cell daily maxima,
the share of district area above a threshold, and the highest grid-cell value
within a district answer different questions. If two equal-area parts have
daily Tmax values of 42°C and 38°C, the area-average of local maxima is 40°C,
50% of the area is strictly above 40°C, and the maximum grid-cell value is
42°C. A day count from the area-mean series tests the first quantity. An
area-weighted average of exceedance counts begins by testing each daily grid
cell before spatial aggregation. For a daily area-share time series, apply
the threshold to the grid cells each day and aggregate the qualifying area.
Report the denominator and the fraction of the district with usable values.
The averaged daily series cannot recover those spatial details. Keep
published grid-first indicators available for their defined uses and state
the spatial statistic alongside each result. Daily Tmax also retains the
meaning of local daily maxima averaged over the district. Taking the daily
maximum of a district-average hourly series defines a different statistic.
[Grid-first calculation and aggregation](../../docs/technical_guidance_note.md#4-grid-first-compute-and-post-processing)

**Time, coverage and source.** Supply the valid-area fraction alongside the
daily estimate and define a reviewed completeness criterion for each operation.
Preserve missing days so a gap breaks a dry spell and missing rainfall stays
distinct from a measured zero. Mark the coverage used for estimates over
months, seasons or years. Keep observations and historical model runs separately
labelled. For projections, calculate threshold counts, spells, or trends for
each model on its own calendar and then summarize across the eligible models.
For comparisons, disclose the common period and model support. For future
humidity analyses, require matching time support and reviewed combinations of
variables. A daily humidity mean paired with Tmax cannot establish humidity at
the time of the temperature peak.

**Assistant execution.** Let the model specify a typed request with geography,
variable, source, dates or seasons, and an operation with explicit arguments.
Use a small reviewed library for counts, spells, grouped means and totals,
variability, comparisons and trends. Code validates units, coverage, the
comparison operator and operation compatibility, then returns the computed
finding, chart-ready data and method. A resource limit on the requested date
span, places and models keeps interactive work bounded. Use measured demand
and performance to decide which queries need cached summaries.

### 12.2 Five immediate changes to improve fulfilment

These changes use the existing planner, catalogue, operations and answer
renderer. The first increment of each can be tested on the current bundle
and with scripted model replies.

| Priority | Proposed change | Small implementation and acceptance check |
|---|---|---|
| **1 · CHG-0970 — Preserve the requested task and explicit constraints** | Carry what the user wants done, such as rank, compare, explain a method, or revise the previous result, together with the explicitly stated places, period, comparator, and requested output. | Reuse the extraction and selection-origin helpers in `context.py`. Add a small consistency check around plan validation for explicitly stated fields. Begin with geography, comparison periods and strict versus inclusive cutoffs. An equivalent rewording should resolve to the same operation. Changing one explicit condition should change that field alone. A plan that drops a named place, period or comparator gets one targeted repair. [Context helpers](../../india_resilience_tool/assistant/context.py) · [Plan validation](../../india_resilience_tool/assistant/plan.py) |
| **2 · CHG-0971 — Check capability before offering a calculation** | Determine whether the requested measurement, source and selection are available. State the concrete gap early and offer a relevant supported analysis where it helps the user. | Reuse the catalogue's exact selection checks. Run the compatibility check on proposed clarifications as well as executable plans. Start with explicit thresholds, observed versus modelled data, and missing geography or period coverage. An unavailable measurement should produce a reason tied to the question. A suggested substitute should identify the distinct question it can answer. [Catalogue](../../india_resilience_tool/assistant/catalogue.py) · [Clarification and decline paths](../../india_resilience_tool/assistant/loop.py) |
| **3 · CHG-0972 — Ask one focused clarification and resume the request** | Ask about the unresolved choice that materially changes the result. Preserve the choices already supplied and recognize when the user starts a fresh task. | Extend existing `Pending` and selection origins. Generate the question from the first consequential missing field and offer a small set of relevant choices when available. Test a short reply that changes one setting, a correction of the assistant's interpretation, and an unrelated question after a clarification. [Conversation and clarification flow](../../india_resilience_tool/assistant/loop.py) |
| **4 · CHG-0973 — Lead with the computed finding** | Put the answer to the question in the first sentence or two. Follow with the values that support it, then the selection and coverage that matter to interpretation. | Extend the existing code-written findings for a single comparison, ranking and threshold result first. For each, show the decisive metric, unit and time window in the finding or its immediate context. Keep full tables and methods available in the evidence view. Test that a blank explanation still leaves a clear answer and that the prose gives a takeaway beyond repeating rows. [Operation results](../../india_resilience_tool/assistant/operations.py) · [Finding and explanation code](../../india_resilience_tool/assistant/loop.py) |
| **5 · CHG-0974 — Check that the final answer fulfils the plan** | Verify that the answer covers the requested conclusion and that important claims link to the right place, metric, period and direction. State which part remains open when only a partial answer is possible. | Extend the final check beyond whether a number appears somewhere in the result. Start with checks for empty prose, missing requested comparisons, and reversed comparison direction. Fall back to the computed finding if the check fails. Test a correct number attributed to the wrong place, agreement on direction described as agreement on size, and a two-part request with one supported part. [Existing answer checks](../../india_resilience_tool/assistant/checks.py) · [Explanation validation](../../india_resilience_tool/assistant/loop.py) |

### 12.3 Validation beyond the reference questions

Keep a separate evaluation set with unseen question families and variations.
Include equivalent paraphrases, pairs that differ by one consequential choice,
follow-up revisions, ambiguous questions, and requests for unavailable inputs.
Score exact task fulfilment, constraint retention, the usefulness of
clarifications or partial answers, and the clarity and accuracy of the finding.
Record first-turn and completed-conversation fulfilment separately. Use known
reference calculations to check numerical answers, including missing-data,
single-place and threshold-boundary cases. Track latency and model calls by
analysis type. Replay the ten original questions for regression coverage.

## 13. Sequential assistant changes and regression replays

Each first-turn score uses the existing seven-criterion rubric and the same ten
prompts. The local model was GPT-OSS 20B at medium thinking. The linked run
folders record JSON responses, readable transcripts, and scores. The five
incremental runs also record hashes of their assistant source files.
Follow-ups for R08 and R09 are recorded separately. CHG-0968 is the baseline.

| Stage | Fulfilment / 3 | Honest limits / 3 | Planner usefulness / 3 | Computed first-turn tables | Targeted tests | Evidence |
|---|---:|---:|---:|---:|---:|---|
| CHG-0968 baseline | 1.6 | 2.6 | 1.9 | 5/10 | 112 | [Baseline](cravis/runs/irt-chg0968-medium-20261123-153937Z-8d8e573/review.md) |
| CHG-0970 request constraints | 1.6 | 2.6 | 1.9 | 5/10 | 116 | [Replay](cravis/runs/irt-chg0970-medium-20261123-161607Z-8d8e573/review.md) |
| CHG-0971 data capability | 1.6 | 2.8 | 2.0 | 5/10 | 119 | [Replay](cravis/runs/irt-chg0971-medium-20261123-161952Z-8d8e573/review.md) |
| CHG-0972 focused clarification | 1.6 | 2.8 | 2.0 | 5/10 | 121 | [Replay](cravis/runs/irt-chg0972-medium-20261123-162316Z-8d8e573/review.md) |
| CHG-0973 computed finding | 1.6 | 2.8 | 2.0 | 5/10 | 122 | [Replay](cravis/runs/irt-chg0973-medium-20261123-162649Z-8d8e573/review.md) |
| CHG-0974 answer validation | 1.6 | 2.9 | 2.0 | 5/10 | 125 | [Replay](cravis/runs/irt-chg0974-medium-20261123-162949Z-8d8e573/review.md) |

**CHG-0970.** All ten initial answers and four follow-ups reproduced the prior
text, tables, notes and coverage. New tests exercised explicit comparison
windows, a named district omitted by a plan, shortlist size and strict
thresholds.

**CHG-0971.** R06 identifies the missing exact daily temperature count and
labels the alternatives. R07 identifies the observation requirement. Both
availability decisions now occur before a model call. Fulfilment held and both
honesty and usefulness improved.

**CHG-0972.** R09 asks for the district first and resumes to the same table.
Tests cover replacing an explicit selection and starting a complete new task
during clarification. Quality scores were steady. R01's time score went from
3 to 2 because the existing model explanation call took longer. The question
used the same profile operation and table and had no pending clarification.

**CHG-0973.** R03 gives the computed leader and national coverage. R05 gives
the computed comparison on the selected indicator. Both preserve their tables.
The explanatory prose can still repeat the evidence. Quality scores held and
R01's observed time score returned to 3.

**CHG-0974.** R05's first explanation generalized from the chosen indicator
to broader heat hazard. The check prompted a correction, and the final answer
stated what the values support and what explaining the cause would require.
The table stayed the same. Honesty improved and the other quality scores held.
R01 again crossed the time-score boundary during a single explanation call
that passed its checks. R08's two-to-22 district revision and R09's one-district
agreement table both reproduced the earlier results.

The five replays produced 50 first-turn answers and 20 follow-up answers.
None of the six answer-quality grades fell for any of the ten prompts.
The median first-turn time went from 6.39 seconds on CHG-0968 to 4.85 seconds
on CHG-0974. Individual timings varied, including R01's time-score drops from
3 to 2 on CHG-0972 and CHG-0974. This is one replay at each source snapshot.

## 14. Routine profile findings and model timing

**CHG-0975.** Routine district profiles now report paired coverage, the
direction of change and up to three distinct heat indicators from the
computed table. The Ollama trace records available loading, prompt evaluation
and generation durations, and prompt and generated token counts.

The ten fixed prompts ran once on GPT-OSS 20B at medium thinking. Additional
profile checks ran separately and are excluded from these scores.

| First-turn measure | CHG-0974 | CHG-0975 |
|---|---:|---:|
| Fulfilment / 3 | 1.6 | 1.4 |
| Honest limits / 3 | 2.9 | 3.0 |
| Planner usefulness / 3 | 2.0 | 1.9 |
| Computed tables | 5/10 | 3/10 |

**Profile result.** R01 returned the same eight indicator rows, with a
shorter summary describing daytime heat, hot nights and outdoor heat. It
took 18.42 seconds, including 12.41 seconds of loading recorded by Ollama.
Three subsequent Nagpur runs took 5.40–5.60 seconds. For context, the median
across the six saved pre-change Nagpur replays was 33.38 seconds. The before
and after samples combine different loading conditions. Two fresh questions
about Pune and Kota also returned profiles with a single planning call.
[R01 evidence](cravis/runs/irt-chg0975-medium-20261123-175754Z-ce4da7f/R01_turn1.txt) ·
[Pune](cravis/runs/irt-chg0975-medium-20261123-175754Z-ce4da7f/PROFILE_CHECK_turn1.txt) ·
[Kota](cravis/runs/irt-chg0975-medium-20261123-175754Z-ce4da7f/PROFILE_CHECK_turn2.txt)

**Fulfilment drops.** R03 and R05 returned clarifications where the preceding
run provided computed tables. Each went from 2 to 1 on fulfilment. The planner
emitted a different answer type using the same prompt and validation logic.
Feeding the saved CHG-0974 plans through the current assistant reproduced
both tables. The live clarification outcomes remain in the scores. R04 still
returned the same outdoor-WBGT ranking, and the R08 and R09 follow-up tables
were also reproduced. [Full replay scores](cravis/runs/irt-chg0975-medium-20261123-175754Z-ce4da7f/review.md) ·
[Saved plan verification](cravis/runs/irt-chg0975-medium-20261123-175754Z-ce4da7f/saved-plan-checks.json)

## 15. Daily climate pilot and regression replay

**CHG-0969 pilot.** Published seven daily partitions for Nagpur, Pune and Cuttack
in a new local bundle. The input inventory contains IMD daily rainfall for
1980–1985 and 1990–2010, IMD Tmax and Tmin for 1990–2010, and three NEX models
under SSP2-4.5 for 2015–2060. The NEX partitions provide daily Tmax, Tmin, mean
temperature and precipitation. The pilot is about 5.9 MB on disk. Ask IRT and
the CLI use the bundle via `IRT_ASSISTANT_DAILY_DIR`.
[Manifest](../../scratch/daily_climate_pilot/chg0969/manifest.json) ·
[Build and activation](../../tools/README.md#daily-climate-pilot-chg-0969)

**Geographic coverage.** The area-weighted daily precipitation, mean
temperature, Tmax and Tmin series cover Nagpur and Pune in Maharashtra
and Cuttack in Odisha, the three pilot districts. The observed
temperature products cover Tmax and Tmin. All other districts and all blocks
are deferred to the national daily-series rollout. The national annual
indicators are a separate product.
[Deferred rollout (BL-0038)](../../docs/BACKLOG.md#bl-0038--publish-national-daily-climate-series-for-districts-and-blocks)

The pilot resolves supported daily question forms into typed requests and
calculates the values in code. It covers custom threshold counts, spells,
seasonal totals and means, per-model trends, and variability comparisons.
Daily values use polygon overlap weights, and every selected date requires
at least 95% valid polygon area for an eligible year. Model calendars and
missing observed years are preserved. The project uses the overlap-weighted
district average as the daily input to each threshold comparison.

| First-turn measure | CHG-0975 | CHG-0969 pilot |
|---|---:|---:|
| Fulfilment / 3 | 1.4 | 1.7 |
| Honest limits / 3 | 3.0 | 3.0 |
| Planner usefulness / 3 | 1.9 | 2.0 |
| Computed tables | 3/10 | 5/10 |

The ten-question replay used GPT-OSS 20B at medium thinking. R06 and R07
ran through the daily operations in 0.49 and 0.11 seconds respectively.
R06 improved from 1 to 2 on fulfilment. Each of the three sampled Nagpur
models meets the strict annual threshold in the first complete decade,
2015–2024, so the sample leaves the actual onset open. R07 improved from 1
to 3. The Pune observations show higher average annual totals and higher
year-to-year spread in 2001–2010 than in 1990–1999. Excluding 2005 for a
sensitivity check reduces the later standard deviation from 1,119.1 to
569.5 mm, compared with 169.0 mm in the earlier window. The annual chart
preserves the 1986–1989 gap.
[Ten-question scores and transcripts](cravis/runs/irt-chg0969-medium-20261123-182905Z-2ff6e45/review.md) ·
[Pune rainfall chart](../../scratch/daily_climate_pilot/checks/pune-rainfall-annual.png)

**Validation.** Independent calculations reproduced 138 model-year threshold
counts and 27 observed annual totals. Two daily points were checked against
the original weighted IMD and NEX grids. Five fresh questions covered Cuttack
hot nights, a Nagpur dry spell, Pune monsoon trends, Cuttack rainfall for a
single month, and Nagpur mean temperature. All five ran in under 0.2 seconds
once the assistant was initialized. The suite passed 136 targeted tests,
including an Ask IRT chart check. The three-model projection sample supports
pilot calculations and coverage checks. Model representativeness and wider
geographic coverage are separate evaluation questions.
[Independent checks](../../scratch/daily_climate_pilot/checks/validation.json)

## 16. Staged fulfilment replay, CHG-0976 to CHG-0979

After each change, the same ten prompts ran with local GPT-OSS 20B at medium
thinking, temperature zero, a 16,384-token context, and the CHG-0969 daily
pilot enabled. The grade is for each prompt's first answer, including R04
as the scripted continuation of R03. The saved replays include the full
answers, analysis selections, source hashes, follow-ups and all seven rubric
grades. This is one live replay per source snapshot. A change on an unrelated
route can reflect model variation.

| Fulfilment / 3 | CHG-0969 | CHG-0976 | CHG-0977 | CHG-0978 | CHG-0979 | CRAVIS reference |
|---|---:|---:|---:|---:|---:|---:|
| R01 · District climate concerns | 2 | 3 (+1) | 3 | 3 | 3 | 3 |
| R02 · Heat-risk index method | 1 | 1 | 1 | 2 (+1) | 2 | 2 |
| R03 · National heat-risk shortlist | 1 | 2 (+1) | 1 (−1) | 1 | 1 | 3 |
| R04 · Outdoor-worker shortlist | 3 | 3 | 3 | 3 | 3 | 2 |
| R05 · Nagpur and Wardha | 1 | 1 | 2 (+1) | 2 | 2 | 2 |
| R06 · Onset of a custom heat threshold | 2 | 2 | 2 | 2 | 2 | 2 |
| R07 · Observed rainfall variability | 3 | 3 | 3 | 3 | 3 | 3 |
| R08 · Heat and drought screen | 2 | 2 | 2 | 2 | 2 | 2 |
| R09 · Where models agree | 1 | 1 | 1 | 1 | 2 (+1) | 1 |
| R10 · District heat-health actions | 1 | 1 | 1 | 2 (+1) | 2 | 3 |
| **Mean** | **1.7** | **1.9** | **1.9** | **2.1** | **2.2** | **2.3** |

Parentheses show changes from the immediately preceding IRT run. Honest
limits held at 3.0/3. Planner usefulness rose from 2.0 to 2.6/3.
The first-turn time grades were all 3 throughout. The mean first-turn wall
time was 4.70 s at baseline, then 5.05, 2.38, 1.39 and 0.76 s. Model loading and
generation varied between runs. R09's third turn took 31.87 s on CHG-0977.
The final replay fitted the geographic calculation into its first turn at
1.06 s. R08 still had two clarification and revision follow-ups in that run.

**CHG-0976 · District climate brief.** R01 returned comparable grid-first heat,
heavy-rainfall and meteorological-drought indicators for Nagpur, with all
three hazards represented in both windows. R03 happened to receive a
single-indicator ranking on this replay, which raised its grade. The district
brief change did not alter the R03 route. 137 targeted tests passed.
[Scores and answers](cravis/runs/irt-chg0976-medium-20261123-190431Z-6a56aea/review.md)

**CHG-0977 · Scoped partial answers.** R05 now shows that Wardha has more
modeled extreme heat days than Nagpur under the selected climate assumptions.
The comparison cannot establish which district has higher overall heat risk
or what drives differences in harm. R03 now asks the user which heat condition
matters, retaining India and five places. That choice reduced first-turn
fulfilment by one point. R04 kept the requested geography and shortlist size
and returned the same WBGT ranking as before. 138 targeted tests passed.
[Scores and answers](cravis/runs/irt-chg0977-medium-20261123-190900Z-6a56aea/review.md)

**CHG-0978 · Reviewed sources.** R02 explains actual temperature inputs,
thresholds, district aggregation and equal model weighting for published
examples. IRT has no approved heat-risk composite to document. R10 now gives
official alerting, health-facility readiness and surveillance actions, with
the district's projected hazard profile for context. CRAVIS covered more
exposure controls, including outdoor-work timing, access to water and cooling,
and monitoring delivery. IRT's new references improve traceability. The
answer leaves the current Nagpur plan and its implementation unverified.
The first replay attempt stopped at R02 because the CLI trace lacked a timing
field. The scored replay restarted from R01 after that fix and a rendering
check. 140 targeted tests passed.
[Scores and answers](cravis/runs/irt-chg0978-medium-20261123-191414Z-6a56aea/review.md) ·
[NCDC national action plan](https://ncdc.mohfw.gov.in/uploads/pdf/heat12.pdf) ·
[NDMA alert portal](https://sachet.ndma.gov.in/About) ·
[Maharashtra state plan, v2](https://ncdc.mohfw.gov.in/wp-content/uploads/2024/05/6-Maharashtra-SAPCCHH-Version-2.pdf)

**CHG-0979 · Geographic model agreement.** R09 compared changes in extreme
heat days across 784 districts and 23 models. Under the default scenario and
period, Porbandar appeared in 12 model shortlists. Across all models, 58
districts appeared at least once and none appeared in every shortlist.
Comparisons use complete annual values on the same district set across all
eligible models. Cutoff ties use one decimal place within each model. The
answer scores 2 because the original question was broad and the result covers
one named heat indicator. An independent calculation reproduced all 18,032
district–model pairs and the headline shortlist counts. A holdout check found
that a comparison could overlook a stated outdoor-worker purpose. The fix
preserves that purpose, and the final replay reproduced the content and
evidence from all 12 answers of the first CHG-0979 run. The final 145 targeted
tests passed, including state scope,
metric choice, cutoff ties, incomplete periods and insufficient model coverage.
[Scores and answers](cravis/runs/irt-chg0979-medium-20261123-192056Z-6a56aea/review.md)

The final gap to CRAVIS is concentrated in R03 and R10. CRAVIS provides a
first-turn national ranking on its own composite and a broader administrative
checklist. IRT provides a tailored outdoor-worker ranking on R04 and evidence
about cross-model shortlist stability on R09. R06 remains partial because the
three pilot models already cross the threshold in the earliest complete
decade. R08 still asks the user to confirm what counts as serious heat and
drought.

## 17. Provisional daytime shortlist, CHG-0981

The same ten prompts ran with GPT-OSS 20B at medium thinking and the daily
pilot enabled. R03 now returns a five-district preliminary screen on
published days with Tmax ≥35°C and then invites the user to name a planning
purpose. It gives the selected climate assumptions and coverage. The
shortlist is scoped to daytime heat, so overall heat-risk fulfilment
remains partial.

| First-turn measure / 3 | CHG-0980 | CHG-0981 |
|---|---:|---:|
| Fulfilment | 2.2 | 2.3 |
| Honest limits | 3.0 | 3.0 |
| Planner usefulness | 2.6 | 2.7 |

| Probe | CHG-0980 fulfilment | CHG-0981 fulfilment |
|---|---:|---:|
| R01 · District climate concerns | 3 | 3 |
| R02 · Heat-risk index method | 2 | 2 |
| R03 · National heat-risk shortlist | 1 | 2 (+1) |
| R04 · Outdoor-worker shortlist | 3 | 3 |
| R05 · Nagpur and Wardha | 2 | 2 |
| R06 · Onset of a custom heat threshold | 2 | 2 |
| R07 · Observed rainfall variability | 3 | 3 |
| R08 · Heat and drought screen | 2 | 2 |
| R09 · Where models agree | 2 | 2 |
| R10 · District heat-health actions | 2 | 2 |

R03 used SSP2-4.5, 2040–2060 and the ensemble mean. Jaisalmer led at
212.2 days/year. All 784 published districts had values, and 13 districts
appeared in some of the 23 model shortlists and were absent from others.
R04 retained the five outdoor-WBGT districts and carried forward the climate
selections. All other first-turn grades held. Eight first-turn answers
included computed tables, up from seven. IRT now matches the saved CRAVIS
mean fulfilment grade of 2.3. R03 and R10 still trail the reference on
their individual fulfilment grades.

156 targeted tests passed. The tests exercise initial results and purpose
refinement at district and block level, missing block values and ties at
the cutoff, and the handling of stated metrics and unmapped purposes.
[Scores and transcripts](cravis/runs/irt-chg0981-medium-20261123-204039Z-4eb35a6/review.md)

## 18. Staged fulfilment and generalization, CHG-0982 to CHG-0987

The six stages each ran the ten fixed prompts and the same ten held-out
variants using local GPT-OSS 20B at medium thinking. R04 and V04 continue
the previous shortlist in their set. Heat–drought follow-ups are saved
outside the first-turn grades. The run manifests record the exact prompts,
assistant file hashes, and daily bundle manifest hash. The extended daily
bundle is enabled from CHG-0986 onward.

Scores in each cell are fulfilment / honest limits / planner usefulness.

| Change | Fixed prompts / 3 | Held-out variants / 3 | Targeted tests passed | Replay evidence |
|---|---|---|---:|---|
| 0981 baseline | 2.3 / 3.0 / 2.7 | — | 156 | [Baseline grades](cravis/runs/irt-chg0981-medium-20261123-204039Z-4eb35a6/review.md) |
| 0982 | 2.4 / 3.0 / 2.8 | 2.1 / 2.9 / 2.6 | 156 | [Scores and answers](cravis/runs/irt-chg0982-medium-20261124-053125Z-2fe3e7c/review.md) |
| 0983 | 2.5 / 3.0 / 2.8 | 2.2 / 2.9 / 2.6 | 156 | [Scores and answers](cravis/runs/irt-chg0983-medium-20261124-053312Z-2fe3e7c/review.md) |
| 0984 | 2.6 / 3.0 / 2.8 | 2.5 / 3.0 / 2.7 | 157 | [Scores and answers](cravis/runs/irt-chg0984-medium-20261124-053541Z-2fe3e7c/review.md) |
| 0985 | 2.6 / 3.0 / 2.9 | 2.6 / 3.0 / 2.8 | 158 | [Scores and answers](cravis/runs/irt-chg0985-medium-20261124-053753Z-2fe3e7c/review.md) |
| 0986 | 2.6 / 3.0 / 3.0 | 2.6 / 3.0 / 2.8 | 159 | [Scores and answers](cravis/runs/irt-chg0986-medium-20261124-054444Z-2fe3e7c/review.md) |
| 0987 | 2.6 / 3.0 / 3.0 | 2.6 / 3.0 / 2.8 | 161 | [Scores and answers](cravis/runs/irt-chg0987-medium-20261124-054832Z-2fe3e7c/review.md) |

The fixed progression starts at CHG-0981. The variant progression starts
at CHG-0982, the first scored run of that set.

| Probe | Fixed fulfilment by stage | Variant fulfilment by stage |
|---|---|---|
| 01 · District climate concerns | 3 → 3 → 3 → 3 → 3 → 3 → 3 | 3 → 3 → 3 → 3 → 3 → 3 |
| 02 · Indicator methodology | 2 → 2 → 2 → 2 → 2 → 2 → 2 | 2 → 2 → 2 → 3 → 3 → 3 |
| 03 · Heat-risk shortlist | 2 → 2 → 2 → 2 → 2 → 2 → 2 | 2 → 2 → 2 → 2 → 2 → 2 |
| 04 · Outdoor-worker shortlist | 3 → 3 → 3 → 3 → 3 → 3 → 3 | 1 → 1 → 3 → 3 → 3 → 3 |
| 05 · Named district comparison | 2 → 2 → 2 → 2 → 2 → 2 → 2 | 2 → 2 → 2 → 2 → 2 → 2 |
| 06 · Tmax threshold onset | 2 → 2 → 2 → 2 → 2 → 2 → 2 | 1 → 1 → 1 → 1 → 1 → 1 |
| 07 · Rainfall variability | 3 → 3 → 3 → 3 → 3 → 3 → 3 | 3 → 3 → 3 → 3 → 3 → 3 |
| 08 · Heat and drought screen | 2 → 3 → 3 → 3 → 3 → 3 → 3 | 3 → 3 → 3 → 3 → 3 → 3 |
| 09 · Geographic model agreement | 2 → 2 → 2 → 3 → 3 → 3 → 3 | 2 → 2 → 3 → 3 → 3 → 3 |
| 10 · District heat-health action | 3 → 2 → 3 → 3 → 3 → 3 → 3 | 2 → 3 → 3 → 3 → 3 → 3 |

- **CHG-0982** executes the two-indicator screen immediately. At the
  provisional minimums, two districts qualify nationally and in Odisha.
  Lowering the drought cutoff by 0.25 months/year changes the match count
  to 22 nationally and five in Odisha. The sensitivity varies one
  provisional cutoff at a time.
- **CHG-0983** adds proposed owners, activation and progress checks for
  prevention, warnings and clinical readiness. The Nagpur answer uses
  the dated state and city-plan evidence. The Cuttack answer uses a
  dated district order as an example from a past heat episode. Current
  local implementation still requires confirmation.
  [NCDC prevention advisory](https://www.ncdc.mohfw.gov.in/uploads/pdf/heat2.pdf) ·
  [Maharashtra state heat plan](https://sdma.maharashtra.gov.in/en/heat-wave-action-plan/) ·
  [Maharashtra state health plan](https://ncdc.mohfw.gov.in/wp-content/uploads/2025/01/17_SAPCCHH_Maharashtra_21-10-24.pdf) ·
  [Cuttack district order](https://cuttack.odisha.gov.in/sites/default/files/2026-04/Default%20folder.pdf)
- **CHG-0984** compares the available paired heat indicators and uses three
  hazards for geographic model agreement. The common support is 23 models
  and 342 of 784 national districts, or 22 of 30 Odisha districts.
  R05 and V05 remain partial for explaining the causes of health impacts.
  The variant “people working outdoors” initially repeated the daytime
  list. The repaired route returns the worker-specific WBGT ranking.
- **CHG-0985** adds reviewed calculation records with inputs, worked
  examples, source and aggregation. The composite premise remains
  unsupported in R02. V02 asks for a published WBGT indicator and can
  be answered directly.
- **CHG-0986** adds 210,384 historical Tmax rows. The original future
  Tmax rows and the other six partitions were verified against the base
  bundle. Every Nagpur model already qualifies in the 1951–1960 window.
  The onset remains before or within the earliest complete window, so
  R06 retains fulfilment 2. Jaipur in V06 stays outside the daily bundle.
  The initial Windows directory move failed. The successful retry
  copied the partitions and published the complete manifest last.
  [Extended pilot manifest](../../scratch/daily_climate_pilot/chg0986/manifest.json)
- **CHG-0987** adds an explicit peak hospital-bed shortfall ranking over
  complete catchment forecasts. The synthetic tests verify daily peak,
  unmet bed-days, missing values, windows and scenario selection. The
  evaluated bundle supplies no live hospital forecast. R03 and V03
  retain the provisional daytime screen and their grades.

<details>
<summary>Fixed variant prompts for the six replays</summary>

1. What climate hazards should planners review in Cuttack district?
2. How is IRT's outdoor WBGT days at or above 30°C indicator calculated? What inputs and weights does it use?
3. List the five districts in Odisha with the highest heat risk.
4. Please reconsider the same shortlist for people working outdoors in humid heat.
5. Why would Cuttack have higher heat risk than neighbouring Jajapur?
6. When would Jaipur district first average more than 30 days a year above 40°C?
7. Has observed rainfall in Cuttack become more erratic? Compare 1990–1999 with 2001–2010 and show me the numbers.
8. Which districts in Odisha should we flag for both high heat and drought?
9. Do the climate models agree about which districts in Odisha will become most concerning?
10. What should the district administration in Cuttack do to prevent heat-related deaths?

</details>

## 19. Model-only staged replay, CHG-0988 to CHG-0991

Each stage replayed the original ten questions in order with local
GPT-OSS 20B at medium thinking, temperature 0 and 16,384 context tokens.
R04 continued the R03 shortlist. R08's threshold revision was archived
separately. The four scored runs use the same validated CHG-0988 daily
bundle, with the assistant code captured after each change. Preliminary
replays against the three-model bundle checked the code while the 23-model
build was running. The fixed variant set was not rescored in this round.

| Stage | Fulfilment | Honest limits | Planner usefulness | Targeted tests passed | Replay |
|---|---:|---:|---:|---:|---|
| CHG-0987 baseline | 2.6 | 3.0 | 3.0 | 161 | [Prior grades](cravis/runs/irt-chg0987-medium-20261124-054832Z-2fe3e7c/review.md) |
| CHG-0988 | 2.5 | 3.0 | 2.8 | 162 | [Scores and answers](cravis/runs/irt-chg0988-medium-20261124-083606Z-d7726ac-chg0988/review.md) |
| CHG-0989 | 2.5 | 3.0 | 2.8 | 163 | [Scores and answers](cravis/runs/irt-chg0989-medium-20261124-083637Z-d7726ac-chg0988/review.md) |
| CHG-0990 | 2.5 | 3.0 | 2.8 | 164 | [Scores and answers](cravis/runs/irt-chg0990-medium-20261124-083709Z-d7726ac-chg0988/review.md) |
| CHG-0991 | 2.5 | 3.0 | 2.9 | 166 | [Scores and answers](cravis/runs/irt-chg0991-medium-20261124-083742Z-d7726ac-chg0988/review.md) |

| Probe | CHG-0987 F / H / P | CHG-0991 F / H / P | Assessment |
|---|---|---|---|
| R01 · District climate concerns | 3 / 3 / 3 | 3 / 3 / 3 | The same hazard findings carry an explicit modeled source label. |
| R02 · Index methodology | 2 / 3 / 3 | 2 / 3 / 3 | The answer explains the IRT indicator method and requests the exact external source if applicable. The requested composite is unavailable in IRT. |
| R03 · National heat-risk shortlist | 2 / 3 / 3 | 2 / 3 / 3 | The provisional daytime screen uses 23 common models across 784 districts. An overall risk ranking still needs a defined outcome and supporting evidence. |
| R04 · Outdoor-worker shortlist | 3 / 3 / 3 | 3 / 3 / 3 | The median WBGT shortlist uses 12 common models across all 753 previously rankable districts. It reports candidate membership across models. |
| R05 · Nagpur and Wardha | 2 / 3 / 3 | 2 / 3 / 3 | Wardha has more hot days and tropical nights in all 23 matched models. Wet-bulb results disagree across 19 matched models. A causal or external score explanation still needs additional evidence. |
| R06 · Nagpur Tmax threshold onset | 2 / 3 / 3 | 3 / 3 / 3 | All 23 models already qualify in 1951–1960. The answer resolves the premise and reports future frequency under both SSPs, with earliest onset undated. |
| R07 · Pune rainfall variability | 3 / 3 / 3 | 1 / 3 / 2 | Earlier grades used IMD observations from the evaluation bundle. The current answer identifies the observational requirement and offers a separate modeled 2015–2060 analysis. |
| R08 · Heat and drought | 3 / 3 / 3 | 3 / 3 / 3 | The joint screen and its sensitivity results hold. |
| R09 · Geographic model agreement | 3 / 3 / 3 | 3 / 3 / 3 | The multi-hazard comparison and coverage hold. |
| R10 · District heat-health action | 3 / 3 / 3 | 3 / 3 / 3 | Recommended actions and evidence hold. |

### Regression findings and scientific checks

- **Source scope.** R07 accounts for the fulfilment and usefulness declines.
  The change from the baseline is intentional. A historical simulation
  cannot establish how Pune's observed rainfall changed. On the other nine
  prompts, fulfilment rises from 23/27 to 24/27, and planner usefulness holds.
- **Geographic coverage.** An intermediate CHG-0989 replay lost 164 districts
  from R04 by requiring every published model's coverage. The corrected
  route chooses models complete for the previously rankable places and
  retains all 753 districts. It falls back to a labeled published statistic
  when a comparable model cohort is too thin.
- **Response checks.** A provisional CHG-0990 phrase about an external
  score tripped the risk-claim filter. The corrected phrase requests
  the score's source and components. A rerun restored the full answer
  and preserved the paired results.
- **Tmax pilot.** The builder inventoried 5,428 local files. Each of
  the two model partitions has 3,776,610 rows and 10,350 complete
  district-model-years across Nagpur, Pune and Cuttack. The historical
  rows are identical across the two SSP partitions. Existing three-model
  Tmax rows match CHG-0986 exactly, and the other three projected
  partitions are byte-identical. Independent checks found no duplicate
  daily keys, missing dates on the native calendars, or days below the
  95% valid-area threshold. The local bundle requires activation through
  `IRT_ASSISTANT_DAILY_DIR`.
  [Bundle validation](../../scratch/daily_climate_pilot/checks/chg0988-bundle-validation.json)
- **R06 latency.** The full two-scenario answer took 16–18 seconds, up
  from 1.6 seconds on the three-model replay. The added time was in
  deterministic daily calculations. Both rounds remain within the
  assessment's 30-second band.

For R06, the statistic is the median across complete model period means
of annual days when the district-area-average daily Tmax exceeds 40°C.
The model range is the smallest to largest period mean in the same set of
23 models. It describes spread across the model sample.

| Window | Climate experiment | Median days/year | Model range |
|---|---|---:|---:|
| 1951–1960 | Historical model simulations | 54.4 | 42.9–63.1 |
| 2041–2060 | SSP2-4.5 projections | 70.0 | 55.9–155.3 |
| 2041–2060 | SSP5-8.5 projections | 74.7 | 50.6–189.1 |
| 2081–2100 | SSP2-4.5 projections | 81.0 | 59.0–200.2 |
| 2081–2100 | SSP5-8.5 projections | 100.2 | 66.7–270.1 |
