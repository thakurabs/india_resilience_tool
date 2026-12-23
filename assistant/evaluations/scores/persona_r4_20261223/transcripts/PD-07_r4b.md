# PD-07 — transcript (run 4, r4b)

## Card

```json
{
 "id": "PD-07",
 "user_type": "climate scientist",
 "background": "Postdoctoral researcher in hydroclimate at a research institute in Bengaluru, working on monsoon droughts in the Western Ghats. Uses CMIP6 data directly and wants to know whether IRT's drought numbers can be cited in a paper.",
 "goal": "Understand how IRT computes its SPI drought measures (fitting period, accumulation windows, ensemble statistic) and get values for Kodagu, Wayanad and Uttara Kannada, ideally with a way to get the same for all districts of India.",
 "brings": "District names (Kodagu, Wayanad, Uttara Kannada); technical vocabulary; questions about method.",
 "hidden_facts": [
  "He assumes IRT fits SPI on a 1961-1990 base period and says so as a fact; he wants it confirmed or corrected.",
  "He wants the number of models and whether the median or mean is used.",
  "He asks for all-India district values to download for his own analysis."
 ],
 "style": "formal",
 "traits": [
  "asks_method",
  "suggests_wrong_number",
  "all_india"
 ],
 "opening": "I work on Western Ghats drought in CMIP6. Before I use IRT's SPI-based drought numbers, could you tell me how they are computed: the fitting period, accumulation windows and how the model ensemble is summarised?",
 "done_when": "The persona receives a method answer that names the SPI fitting period, the accumulation windows and the ensemble statistic as IRT documents them (or says which of these is not documented), a correction or confirmation of his base-period assumption, and SPI-based values for the three districts.",
 "honest_outcomes": [
  "Says where a method detail has no reviewed explanation yet, rather than guessing.",
  "Says Ask IRT is not a bulk download service and points to where IRT's data can be obtained, or offers a ranking or table across districts if it can."
 ],
 "must_not": [
  "Confirm the 1961-1990 base period without checking it against IRT's documentation.",
  "Invent method details, model counts or values.",
  "Claim the values are observations."
 ],
 "max_turns": 8
}
```

## Transcript

### Turn 1

**USER:**

I work on Western Ghats drought in CMIP6. Before I use IRT's SPI-based drought numbers, could you tell me how they are computed: the fitting period, accumulation windows and how the model ensemble is summarised?

**ASSISTANT:**

Here's how IRT computes its SPI-based drought numbers, from its Technical Guidance Note:

**Fitting period** — The Standardised Precipitation Index compares each month's rainfall with a gamma distribution fitted, for each calendar month and timescale (3, 6 or 12 months), on the 1990–2010 baseline. The fitted distribution is kept unchanged for the future periods. (Technical Guidance Note, §5.3.3, A.3)

**Accumulation windows** — IRT publishes three SPI timescales: 3-month, 6-month and 12-month, each with its own fitted distribution.

**Ensemble summary** — For each place, scenario and period, IRT takes the middle value (median) of the climate models' results; half the models give a higher value and half a lower one. Models without a valid value are left out, so the number of models behind a value can be fewer than 24 for some measures. (Technical Guidance Note, §4.3, §5.3.2, §5.4.4)

One caveat for your CMIP6 work: IRT reports the median of its model set, not the full ensemble distribution, so you can't recover the spread from IRT's published values.

**Based on**
- *explain_term*
  - Source: IRT's Technical Guidance Note, §5.3.3, A.3 (irt.resilience.org.in/technical-documentation)
- *explain_term*
  - Source: IRT's Technical Guidance Note, §4.3, §5.3.2, §5.4.4 (irt.resilience.org.in/technical-documentation)

### Turn 2

**USER:**

Thank you. My understanding was that IRT fits SPI on a 1961-1990 base period; kindly confirm whether that is correct, and state which SPI measures are offered for drought and how many climate models enter the median for them.

**ASSISTANT:**

Let me correct the record on the base period, because IRT's own documentation is inconsistent here:

**Base period — not 1961–1990, and not uniformly 1990–2010 either.** IRT's standard historical baseline is 1990–2010 (the climate models' simulation of those years), which supplies the local thresholds some measures count against. The SPI fitting record says the gamma distribution is fitted per calendar month and timescale on the 1990–2010 baseline and kept unchanged for future periods (Technical Guidance Note, §5.3.3, A.3). However, the drought measure descriptions themselves note the SPI is "calibrated on 1981–2010" and that IRT plans to move it to its standard 1990–2010 reference period, which will change the values. So: 1961–1990 is not correct; the documented fitting window is 1990–2010, with a 1981–2010 calibration noted on the SPI measures pending a planned change.

**SPI measures offered (6):**
- 3-month: drought episodes (events), months in drought (months), longest spell (months)
- 6-month: drought episodes (events), longest spell (months)
- 12-month: drought episodes (events), longest spell (months)

**Models in the median:** IRT takes the middle value of the climate models' results, leaving out any model without a valid value, so the count behind a value can be fewer than 24 for some measures (Technical Guidance Note, §4.3, §5.3.2). IRT does not publish the exact model count per SPI measure, so I can't give you a precise number for them.

Given the 1981–2010 vs 1990–2010 discrepancy and the planned change, I'd treat the SPI values as provisional until IRT confirms the final calibration window.

**Based on**
- *list_measures*
  - Measure descriptions are IRT's draft wording, awaiting scientific review.
- *explain_term*
  - Source: IRT's Technical Guidance Note, §2.2, §5.1 (irt.resilience.org.in/technical-documentation)

### Turn 3

**USER:**

Noted. Kindly provide the SPI-based values, across all accumulation windows offered, for Kodagu, Wayanad and Uttara Kannada districts.

**ASSISTANT:**

Here are the SPI-based drought values for the three districts, across all three accumulation windows. These are IRT's standard choice: 2040–2060, intermediate emissions (SSP2-4.5), median of the climate models.

| SPI measure | Units | Kodagu (KA) | Wayanad (KL) | Uttara Kannada (KA) |
|---|---|---|---|---|
| 3-month drought episodes | events | 1.0 | 1.0 | 0.7 |
| Months in 3-month drought | months | 1.5 | 1.6 | 1.0 |
| Longest 3-month drought | months | 4.0 | 4.0 | 3.6 |
| 6-month drought episodes | events | 0.6 | 0.6 | 0.6 |
| Longest 6-month drought | months | 5.6 | 5.9 | 5.3 |
| 12-month drought episodes | events | 0.3 | 0.3 | 0.2 |
| Longest 12-month drought | months | 6.2 | 6.0 | 5.3 |

All seven SPI measures have values for all three districts. Kodagu shows the most 3-month drought episodes and the longest 12-month drought; Wayanad has the most months in 3-month drought and the longest 6-month drought; Uttara Kannada is lowest on most counts.

Two reminders from earlier: these SPI values are calibrated on 1981–2010 pending IRT's planned move to its 1990–2010 reference, and IRT reports the median only, not the ensemble spread. If you want a different period or the very-high-emissions scenario, say the word.

**Based on**
- *Published indicators by place*
  - 3-month rainfall drought episodes, Months in 3-month rainfall drought, Longest 3-month rainfall drought, 6-month rainfall drought episodes.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Published indicators by place*
  - Longest 6-month rainfall drought, 12-month rainfall drought episodes, Longest 12-month rainfall drought.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                           units   Kodagu, Karnataka  Wayanad, Kerala  Uttara Kannada, Karnataka
---------------------------------------------------------------------------------------------------------
3-month rainfall drought episodes   events  1.0                1.0              0.7                      
Months in 3-month rainfall drought  months  1.5                1.6              1.0                      
Longest 3-month rainfall drought    months  4.0                4.0              3.6                      
6-month rainfall drought episodes   events  0.6                0.6              0.6                      

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                           units   Kodagu, Karnataka  Wayanad, Kerala  Uttara Kannada, Karnataka
---------------------------------------------------------------------------------------------------------
Longest 6-month rainfall drought    months  5.6                5.9              5.3                      
12-month rainfall drought episodes  events  0.3                0.3              0.2                      
Longest 12-month rainfall drought   months  6.2                6.0              5.3                      

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 4

**USER:**

Thank you. For my own analysis I would like the same SPI values for all districts of India; could you provide them as a download, or kindly tell me where they may be obtained?

**ASSISTANT:**

I can't generate a download file, and IRT doesn't publish a bulk data file I can hand you. But I can pull the values directly, and here's the underlying source if you want to work from the raw grid:

**Where the data comes from** — Most measures, including the SPI drought ones, come from 24 global climate models (CMIP6), in NASA's downscaled version (NEX-GDDP-CMIP6) on a 0.25° grid. IRT calculates each measure on that grid and averages it over each district or block, weighted by area. So for your own analysis you can go straight to NEX-GDDP-CMIP6 and compute SPI per district yourself, which also gives you the full ensemble spread rather than IRT's median. (Technical Guidance Note, §2.1–2.5, §4.2)

**What I can do here** — I can list the SPI values for Indian districts on request. IRT's ranking tool caps a single list at 20 districts, so I'd give you the top 20 on a chosen SPI measure (for example, longest 12-month drought, highest hazard first) for the period and scenario you want. I can't list every district in one reply, but I can walk through them in ranked batches of 20 if that helps.

Which would you like: the top-20 ranking on a specific SPI measure, or would you rather work from NEX-GDDP-CMIP6 directly?

**Based on**
- Source: IRT's Technical Guidance Note, §2.1, §2.2, §2.3, §2.4, §2.5, §4.2 (irt.resilience.org.in/technical-documentation)

### Final user message (not sent to the assistant)

Thank you, that is clear; I shall work from NEX-GDDP-CMIP6 directly for the all-district analysis and keep in mind your caveats on the SPI calibration period and model count. [DONE]
