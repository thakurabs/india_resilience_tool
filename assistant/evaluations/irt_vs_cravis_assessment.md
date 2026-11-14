# IRT versus CRAVIS: critical assessment and proposed heat-risk strategy

Date: 2026-11-14. Change: **CHG-0863**. Reviewer: Codex, with independent
evidence checks by parallel reviewers.

Working snapshot when this document was prepared: `GIT:add_flood_depth@0f6c32d`.
The working tree already contained unrelated changes under `docs/`, `notebooks/`
and `tools/`. The evaluated IRT prototype is the earlier commit `d6b912c`, not
the preparation snapshot.

**Status:** the assessment is an authored review of saved evidence. The heat-risk
method below is a research and implementation proposal, not an adopted method,
an implemented index, or a scientifically validated result. No national heat-risk
ranking was computed for this document. The original comparison sheet remains
unchanged. Documentation of this proposal does not revive retired composites or
change the current individual-metric data contract.

## 1. Overall assessment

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
