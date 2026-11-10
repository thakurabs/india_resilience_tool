# Representative assistant questions

Status: Six additions approved by the user on 2026-11-10 (CHG-0820).

These questions extend the earlier 25-question set approved in conversation.
That base set has not yet been consolidated into this file; this document
preserves the six additions without reconstructing or renumbering the earlier
questions. A01-A06 are stable addition identifiers, not final combined-set numbers.

The questions describe user requests, not expected answers or fixed analytical
recipes. Indicator selection, calculations, and figure design remain open for
evaluation. The assistant should justify its choices, respect data availability
and scientific limits, and explain when the evidence cannot answer a request.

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
harness prompts, not the conversational 25-question set or these additions.
This question bank does not alter executable campaign configuration or authorize
live submissions. Choosing a limited pilot and adapting its configuration remain
separate work.
