# Representative assistant questions

Status: Q01-Q25 and C01-C02 approved by the user on 2026-11-09;
A01-A06 approved on 2026-11-10 (CHG-0820).

CHG-0821 restores the original 25 questions and two conversation sequences from
the local conversation record. The review draft was presented on 2026-11-09 at
03:46 UTC and approved at 04:01 UTC. Their wording and identifiers are preserved
below. The six additions retain A01-A06 so earlier references remain valid.

This question set describes the kinds of requests the assistant should handle. It will guide development and evaluation without prescribing indicators, calculation methods, or answers.

The questions intentionally range from precise comparisons to broad requests requiring interpretation. Inclusion does not imply that existing data can fully answer every question; recognising and explaining limitations is part of the intended capability.

Questions using “here,” “this district,” or “these locations” assume that the user has selected locations or established them earlier in the conversation.

## 1. Understand a place

| ID | Representative question |
|---|---|
| Q01 | What are the main climate concerns for Nagpur district? |
| Q02 | Is heat becoming a more serious concern here? |
| Q03 | Which parts of this district face the greatest drought concerns? |
| Q04 | We are considering a warehouse in this block. What climate concerns should we investigate? |

## 2. Find places needing attention

| ID | Representative question |
|---|---|
| Q05 | Which five districts across India have the highest heat risk? |
| Q06 | Which blocks in Maharashtra should we prioritise for drought assessment? |
| Q07 | Where is heat expected to worsen the most by mid-century? |
| Q08 | Which districts face both serious heat and drought concerns? |
| Q09 | Where do concerning heat conditions coincide with large populations? |

## 3. Compare locations

| ID | Representative question |
|---|---|
| Q10 | How do Ahmedabad, Nagpur, and Hyderabad compare for heat? |
| Q11 | Which of these shortlisted districts would you recommend for further assessment, and why? |
| Q12 | Is this block unusually drought-prone compared with the rest of its state? |

## 4. Understand future conditions and uncertainty

| ID | Representative question |
|---|---|
| Q13 | How might conditions here change by mid-century compared with the historical period? |
| Q14 | How different are the outcomes under moderate and high emissions? |
| Q15 | Do the climate models agree about which places will become more concerning? |

## 5. Investigate and communicate findings

| ID | Representative question |
|---|---|
| Q16 | Why does this district appear more concerning than its neighbour? |
| Q17 | One indicator says this district is getting wetter, but another shows longer dry spells. How should I interpret that? |
| Q18 | Prepare a short briefing comparing these districts, with supporting evidence and limitations. |

## 6. Cover additional hazards and purposes

| ID | Representative question |
|---|---|
| Q19 | Which blocks in Bihar have the greatest river-flood concerns? |
| Q20 | Where in Maharashtra is extreme rainfall expected to increase most? |
| Q21 | How could coastal flooding concerns for this location change by mid-century? |
| Q22 | Which districts should we investigate for drought-related agricultural concerns? |
| Q23 | Are cold conditions still a concern in these Himalayan districts as the climate warms? |

## 7. Examine the evidence and its limits

| ID | Representative question |
|---|---|
| Q24 | What data and assumptions support this conclusion, and how can I check it? |
| Q25 | Can the available data distinguish these neighbouring blocks reliably? |

## 8. Representative conversation sequences

The assistant must also handle connected requests. These sequences supplement the individual questions.

**C01 — Refine, compare, investigate, and export**

1. “Show me the five districts across India with the highest heat risk.”
2. “Only include Gujarat.”
3. “Now look at mid-century.”
4. “Does the shortlist change under the other emissions scenario?”
5. “Why did the order change?”
6. “How confident should I be in that ordering?”
7. “Export the comparison with the supporting data and assumptions.”

This sequence represents a user progressively refining an investigation rather than specifying every dimension at the outset.

**C02 — Correct the analytical interpretation**

After receiving a heat shortlist:

1. “I meant humid heat affecting outdoor workers, rather than the hottest daytime temperatures. Reconsider the shortlist.”
2. “Which locations appear in both lists?”
3. “Explain why the lists differ.”
4. “What additional information would help us decide where to investigate first?”

This sequence represents a user clarifying their purpose after seeing an initial answer.

## 9. How this draft should be used

Review the set for whether it captures realistic user requests, important omissions, unnecessary repetition, and useful breadth across locations, hazards, and decisions.

Terms such as **risk**, **priority**, **more concerning**, and **mid-century** are intentionally retained in ordinary language. The assistant should be able to recognise consequential ambiguity and handle it appropriately.

At this stage, the draft does **not** prescribe:

- A required indicator or score for each question.
- A fixed analytical workflow.
- Mandatory clarification questions.
- A particular numerical conclusion or shortlist.
- A user’s occupation as a prerequisite for answering.

The agent should have room to investigate, select and justify an analytical approach, and recognise when the evidence supports only a qualified or partial answer.

## Figure and deeper-investigation additions

## A01 — Understand change beyond an average

> Has rainfall in Pune become more erratic over the available historical record,
> even if average rainfall has not changed much? Investigate this and use figures
> to explain what the data supports.

Coverage: Temporal change, variability, figure selection, and checking rather
than accepting the question's premise.

## A02 — Explain a spatial pattern

> Map heat conditions across Telangana. Are there distinct clusters or districts
> that stand out from their neighbours? Show the evidence and explain what we
> can—and cannot—conclude about the pattern.

Coverage: Spatial visualization and investigation of patterns, with appropriate
limits on causal interpretation.

## A03 — Investigate robustness across futures

> For Ahmedabad, which projected changes in heat are consistent across scenarios
> and models, and which remain uncertain? Use figures to distinguish the more
> robust findings from the uncertain ones.

Coverage: Scenario and model comparisons, uncertainty visualization, and its
consequences for interpretation.

## A04 — Reveal trade-offs between locations

> Compare Nagpur, Hyderabad, and Ahmedabad as potential locations for a new
> facility. What climate-related trade-offs emerge? Use figures to explain the
> differences, and identify what further information would be needed before
> choosing a site.

Coverage: Multi-hazard comparison, clarification of consequential ambiguities,
and decision-relevant synthesis without assuming a universal score.

## A05 — Investigate overlapping concerns

> Which Telangana districts combine concerning heat conditions with limited
> healthcare availability? Show the overlap visually and explain how data
> coverage and the choice of measures affect the shortlist.

Coverage: Compatible contextual joins, joint visualization, data coverage, and
sensitivity to analytical choices.

## A06 — Challenge an earlier conclusion

> You identified these five districts as priorities. Would that shortlist change
> under other reasonable ways of interpreting the question? Show where the
> results are stable and where they depend on analytical choices.

Coverage: Follow-up continuity, sensitivity analysis, and critical examination
of an earlier result. Run after a question that actually produces a five-district
priority shortlist; it is not a standalone request.

## Relationship to the CRAVIS harness

The existing `evaluations/cravis/config/prompts.json` contains the earlier P01-P08
harness prompts, not this question bank. Saving these questions does not alter
executable campaign configuration or authorize live submissions.

This bank describes intended IRT assistant capabilities. Selecting CRAVIS requests
for architecture discovery is separate work: its allowance is ten requests per
month, and follow-ups should be selected only when they can resolve a consequential
architectural uncertainty. The bank and conversation sequences are not a plan to
submit every question to CRAVIS.
