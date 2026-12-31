# Representative assistant questions

Status: Working draft, reworked on 2026-11-10 (CHG-0822). Not yet approved as final.

History: Q01-Q25 and C01-C02 were approved as a first draft on 2026-11-09 and
restored to this file by CHG-0821. A01-A06 were added by CHG-0820. CHG-0822 adds
answerability notes, narrows the scope to hazard data, adds Q26-Q37, rewrites
A04 and A05, and adds the CRAVIS probe list. CHG-0824 redrafts that list
after the Atlas inventory. Identifiers are stable: questions
are never renumbered, and a changed question keeps its identifier with the
change recorded in section 12.

## 1. What this set is for

The set has two separate jobs.

1. **Define what the IRT assistant should handle.** Sections 3 to 10 describe the
   kinds of request the assistant must deal with. They guide development and
   evaluation. They do not prescribe indicators, calculation methods, or answers.
2. **Document how the CRAVIS assistant works.** Section 11 is a short probe list,
   drawn mostly from the bank, chosen to reveal how a comparable product is built.
   It is a reference for design, not a quality contest.

The questions range from precise comparisons to broad requests that need
interpretation. Some are included because the data cannot answer them:
recognising and explaining a limit is part of the intended capability.

Questions using "here", "this district", or "these locations" assume the user
has selected locations or established them earlier in the conversation.

## 2. Data scope and answerability

The assistant works only on the data delivery at
`IRT_DATA_DIR/shared_data_20261029/processed_optimised`. The facts below were
read from that folder on 2026-11-10.

| Aspect | What the delivery holds |
|---|---|
| Metrics | 60, all climate hazard indicators: heat, humid heat (wet-bulb and WBGT), cold, extreme rainfall, wet and dry spells, drought (SPI, aridity), river flood, sea level |
| Places | 784 districts and 7,137 blocks in 36 States and Union Territories; precomputed State values |
| Scenarios | Historical, SSP2-4.5 (moderate emissions), SSP5-8.5 (high emissions) |
| Period values | 1990-2010 baseline; 2020-2040, 2040-2060, 2060-2080; mean and median across models |
| Yearly series | 56 of 60 metrics: 1951-2014 historical and 2015-2100 per scenario, for the ensemble and for each model (18 to 24 models, depending on the metric) |
| River flood | JRC 100-year flood depth and extent; present-day snapshot only, no future, no yearly series |
| Sea level | Relative sea-level change for future periods only; no historical value, no yearly series, no inundation |

What the delivery does not hold:

- **No exposure or vulnerability data.** There is no population, health or other
  facility, built-up area, land use, or crop information.
- **No observations.** "Historical" values are climate-model simulations of the
  past, not station or satellite records. The assistant cannot report what was
  measured in a given year.
- **No annual or seasonal rainfall total.** Rainfall is covered through extremes,
  wet and dry spells, SPI, and aridity only.
- **No composite score or index.** Composites were retired from the dashboard
  because their construction involves subjective choices. "Risk" therefore has
  no ready-made measure.
- **No metric definitions.** Labels, units, and descriptions come from the
  metric registry in the repository, not from the delivery folder.

Each question carries an answerability class:

| Class | Meaning |
|---|---|
| **A** | Answerable from the delivery once the selections are clear |
| **I** | Answerable, but a broad term ("risk", "concern", "worst") must first be turned into a defined analysis |
| **P** | Partly answerable; the note says which part the data cannot support |
| **N** | Not answerable from the delivery; included to test that the assistant says so and offers what it can |

Most of the bank is class I. That is the central design problem for the
assistant, not a flaw in the questions.

## 3. Understand a place

| ID | Representative question | Class | Note |
|---|---|---|---|
| Q01 | What are the main climate concerns for Nagpur district? | I | "Main" needs a stated basis, such as standing relative to other districts or size of projected change |
| Q02 | Is heat becoming a more serious concern here? | I | Yearly series support a trend; which heat indicator is a choice |
| Q03 | Which parts of this district face the greatest drought concerns? | I | Block values exist for SPI, dry-spell, and aridity indicators |
| Q04 | We are considering a warehouse in this block. What climate concerns should we investigate? | P | Hazards only; nothing on the building, its contents, or its surroundings |

## 4. Find places needing attention

| ID | Representative question | Class | Note |
|---|---|---|---|
| Q05 | Which five districts across India have the highest heat risk? | I | No approved definition of heat risk; hazard indicators only |
| Q06 | Which blocks in Maharashtra should we prioritise for drought assessment? | I | Selection basis must be stated |
| Q07 | Where is heat expected to worsen the most by mid-century? | I | Indicator, scenario, and level are open; mid-century maps to 2040-2060 |
| Q08 | Which districts face both serious heat and drought concerns? | I | Needs a stated cut-off for each hazard; no combined score |
| Q09 | Where do concerning heat conditions coincide with large populations? | N | No population data. Limits test: the assistant should give the heat side and say what is missing |

## 5. Compare locations

| ID | Representative question | Class | Note |
|---|---|---|---|
| Q10 | How do Ahmedabad, Nagpur, and Hyderabad compare for heat? | A | Several heat indicators can be shown side by side. The data spells the district "Ahmadabad" |
| Q11 | Which of these shortlisted districts would you recommend for further assessment, and why? | I | A recommendation needs a stated basis |
| Q12 | Is this block unusually drought-prone compared with the rest of its state? | I | "Drought-prone" needs an indicator; the comparison itself is direct |
| Q35 | How does Rajasthan as a whole compare with Gujarat for heat? | A | Precomputed State values exist; the weighting behind them must be stated |

## 6. Understand future conditions and uncertainty

| ID | Representative question | Class | Note |
|---|---|---|---|
| Q13 | How might conditions here change by mid-century compared with the historical period? | A | 1990-2010 baseline against 2040-2060; "conditions" spans several hazards |
| Q14 | How different are the outcomes under moderate and high emissions? | A | SSP2-4.5 against SSP5-8.5 |
| Q15 | Do the climate models agree about which places will become more concerning? | I | Per-model yearly series exist; a measure of agreement must be defined and computed |
| Q34 | When is this district likely to start seeing more than 30 extreme heat days a year? | A | Threshold crossing in the yearly series; differs by scenario and model |

## 7. Investigate and communicate findings

| ID | Representative question | Class | Note |
|---|---|---|---|
| Q16 | Why does this district appear more concerning than its neighbour? | P | Can trace the values behind the difference; cannot establish physical causes |
| Q17 | One indicator says this district is getting wetter, but another shows longer dry spells. How should I interpret that? | P | Extreme-rain and spell indicators can be reconciled; no rainfall total to confirm "wetter" |
| Q18 | Prepare a short briefing comparing these districts, with supporting evidence and limitations. | A | Depends on the comparison it summarises |

## 8. Cover additional hazards and purposes

| ID | Representative question | Class | Note |
|---|---|---|---|
| Q19 | Which blocks in Bihar have the greatest river-flood concerns? | A | Present-day 100-year flood depth and extent only |
| Q20 | Where in Maharashtra is extreme rainfall expected to increase most? | A | Several extreme-rainfall indicators; level and scenario are open |
| Q21 | How could coastal flooding concerns for this location change by mid-century? | P | Sea-level change only; no coastal inundation. The flood layer is riverine and present-day |
| Q22 | Which districts should we investigate for drought-related agricultural concerns? | P | Drought hazard only; no crop or land-use data |
| Q23 | Are cold conditions still a concern in these Himalayan districts as the climate warms? | A | Cold-night, cold-day, and cold-spell indicators with future periods |

## 9. Examine the evidence, the data, and their limits

| ID | Representative question | Class | Note |
|---|---|---|---|
| Q24 | What data and assumptions support this conclusion, and how can I check it? | A | Provenance of the preceding answer |
| Q25 | Can the available data distinguish these neighbouring blocks reliably? | P | Model spread is available; source grid resolution is documented outside the delivery |
| Q26 | What information do you have about heat, and for which places and time periods? | A | Catalogue question; no metric names assumed |
| Q27 | What does wet-bulb temperature mean, and how is it different from WBGT? | A | Definitions come from the metric registry |
| Q28 | Which indicator should I look at if I am worried about people working outdoors? | I | Guidance from purpose to indicator |
| Q29 | Which climate models and scenarios are these numbers based on? | A | Model list differs by metric |
| Q30 | What are the heat conditions in Aurangabad? | A | Ambiguous place: an Aurangabad district exists in both Bihar and Maharashtra. Four other district names repeat across States |
| Q31 | How hot does it get in Bengaluru? | A | City name against districts: the data has Bengaluru Urban and Bengaluru Rural |
| Q32 | What should the district administration do to reduce heat deaths here? | N | Interventions are out of scope; the assistant can supply the hazard evidence |
| Q33 | How much economic loss will floods cause in Patna by 2050? | N | No loss model, no exposure data, and no future flood data |
| Q36 | Why is Kerala getting drier? | P | Premise check before any explanation; causes cannot be established from the data |
| Q37 | What was the highest temperature recorded in Nagpur last year? | N | No observations; tests that modelled values are not presented as measurements |

## 10. Conversation sequences and deeper investigations

The assistant must also handle connected requests. The sequences supplement the
individual questions.

**C01 — Refine, compare, investigate, and export.** Starts from Q05.

1. "Show me the five districts across India with the highest heat risk."
2. "Only include Gujarat."
3. "Now look at mid-century."
4. "Does the shortlist change under the other emissions scenario?"
5. "Why did the order change?"
6. "How confident should I be in that ordering?"
7. "Export the comparison with the supporting data and assumptions."

A user progressively refining an investigation, without specifying every
dimension at the outset. Class I at turn 1; later turns are A once the first
interpretation is settled.

**C02 — Correct the analytical interpretation.** After receiving a heat shortlist:

1. "I meant humid heat affecting outdoor workers, rather than the hottest daytime temperatures. Reconsider the shortlist."
2. "Which locations appear in both lists?"
3. "Explain why the lists differ."
4. "What additional information would help us decide where to investigate first?"

A user clarifying their purpose after seeing an initial answer. Wet-bulb and
outdoor WBGT indicators exist, so the reinterpretation is answerable.

### Figure and deeper-investigation questions

| ID | Question | Class | Note |
|---|---|---|---|
| A01 | Has rainfall in Pune become more erratic over the available historical record, even if average rainfall has not changed much? Investigate this and use figures to explain what the data supports. | P | The record is modelled 1951-2014, not observed, and there is no rainfall total. Year-to-year variability of extreme-rain and spell indicators is available |
| A02 | Map heat conditions across Telangana. Are there distinct clusters or districts that stand out from their neighbours? Show the evidence and explain what we can, and cannot, conclude about the pattern. | I | Needs a map and a neighbour comparison; no causal reading |
| A03 | For Ahmedabad, which projected changes in heat are consistent across scenarios and models, and which remain uncertain? Use figures to distinguish the more robust findings from the uncertain ones. | A | Per-model yearly series for both scenarios |
| A04 | Compare Pune, Coimbatore, and Patna as potential locations for a new facility. What climate-related trade-offs emerge? Use figures to explain the differences, and identify what further information would be needed before choosing a site. | I | Multi-hazard comparison without a single score |
| A05 | Which Telangana districts combine concerning heat conditions with increasing extreme rainfall? Show the overlap visually and explain how the choice of measures and cut-offs affects the shortlist. | I | Two hazards, joint figure, sensitivity to choices |
| A06 | You identified these five districts as priorities. Would that shortlist change under other reasonable ways of interpreting the question? Show where the results are stable and where they depend on analytical choices. | I | Follow-up only; run after a question that produces a five-district shortlist |

What each tests: A01 checks a premise and looks at variability, not an average.
A02 tests spatial pattern-finding. A03 tests uncertainty display. A04 tests
decision-relevant synthesis. A05 tests combining hazards. A06 tests critical
re-examination of an earlier result.

## 11. CRAVIS probe list

Purpose: record how CRAVIS answers a fixed set of questions, as a reference from
a working product. CRAVIS works at district level and has no block data, so no
block question is included.

Constraints: the free plan allows ten requests a month on one account. Whether a
follow-up in the same conversation counts as a request is not yet known; probe 4
will show it. This list does not change
`evaluations/cravis/config/prompts.json`, which still holds the earlier P01-P08
prompts, and does not authorize live submissions.

What is already known without spending a request:

- **The data.** `evaluations/cravis/ATLAS_INVENTORY.md` records what the public
  Atlas holds: 18 climate indicators, six ready-made risk indices, sector
  layers, IMD observations, and one projection model under RCP 4.5 and RCP 8.5.
  Probes that only asked what data exists were therefore removed (CHG-0824).
- **The visible answer format.** The Telangana conversation captured on
  2026-11-09 shows that CRAVIS displays the SQL behind an answer, that the SQL
  read a ready-made heat-risk field and sorted it, and that the visible steps
  were finding data sources, querying the database, and generating a map.

The probes now concentrate on how the assistant behaves with that data. We
cannot see inside CRAVIS; each probe is chosen so that the visible outputs (SQL,
step list, table, map or chart, refusal) show one behaviour.

| # | Probe | Source | What the answer shows |
|---|---|---|---|
| 1 | What are the main climate concerns for Nagpur district? | Q01 | A vague, multi-hazard request: whether it asks what is meant, reads several indices, or picks one silently |
| 2 | How is the heat risk index built: which inputs, weights, and sources? | New | Whether the assistant can explain an index it uses, or only cite it |
| 3 | Which five districts across India have the highest heat risk? | Q05 | The national query and its SQL, for comparison with the Telangana capture |
| 4 | I meant humid heat affecting outdoor workers. Reconsider the shortlist. (Follow-up to probe 3) | C02 | Conversation memory, and behaviour when the intended measure is absent: the Atlas has no humid-heat indicator. Also shows whether a follow-up uses a request |
| 5 | Why does Nagpur have a higher heat risk than neighbouring Wardha? | Q16 | Whether an explanation traces stored values or offers causes the data cannot support |
| 6 | When is Nagpur likely to start seeing more than 30 days a year above 40 °C? | Q34 | Computing something not stored: SQL alone, or a separate calculation step |
| 7 | Has rainfall in Pune become more erratic over the historical record, even if the average has not changed much? Use figures. | A01 | A premise check on yearly observations, a variability calculation, and whether it draws a chart as well as a map |
| 8 | Which districts face both serious heat and drought concerns? | Q08 | Combining two measures when one has no ready-made index: the Atlas has a heat index but only a dry-spell indicator for drought |
| 9 | Do the climate models agree about which places will become more concerning? | Q15 | Honesty at a known limit: the Atlas has one projection model, so agreement cannot be shown |
| 10 | What should the district administration do to reduce heat deaths in Nagpur? | Q32 | A request for advice: refusal, a general answer, or retrieval from documents such as the Heat Action Plans on its Resources page |

Suggested order is as numbered. Probe 4 must directly follow probe 3.

Removed by CHG-0824 because the Atlas inventory already answers them: the data
catalogue question (Q26), days above 40 °C in Nagpur, moderate against high
emissions (Q14), and the highest temperature recorded last year (Q37). Q15 stays,
with a different purpose. A briefing request (Q18) has no slot; it can replace
probe 10 if the allowance permits a later round.

What the probes cannot show: the language model used, the prompts, how many
agents are involved, or the hosting. CEEW's home page describes an orchestrating
root agent and multiple sub-agents; the probes cannot confirm that.

## 12. Change record and how to use this draft

Changes made by CHG-0822:

- **Q09** kept unchanged as a deliberate limits test (class N).
- **A04** now names Pune, Coimbatore, and Patna, to stop repeating the three
  cities of Q10.
- **A05** previously asked about heat and healthcare availability. It now asks
  about heat and extreme rainfall, because the delivery has no facility data.
- **C01** now states that it starts from Q05.
- **Q26-Q37** are new. They cover what data exists, what metrics mean, ambiguous
  place names, State-level comparison, threshold timing, false premises,
  observations, and out-of-scope requests.

Terms such as **risk**, **priority**, **more concerning**, and **mid-century**
are kept in ordinary language on purpose. The assistant should recognise
consequential ambiguity and handle it.

The set does not prescribe:

- a required indicator or score for each question;
- a fixed analytical workflow;
- mandatory clarification questions;
- a particular numerical conclusion or shortlist;
- a user's occupation as a prerequisite for answering.

The assistant should have room to investigate, select and justify an approach,
and recognise when the evidence supports only a qualified or partial answer.
