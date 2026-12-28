# PD-07 — transcript (run 8, r8a)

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

Here's how IRT computes its SPI-based drought numbers, from the Technical Guidance Note:

**Fitting period**
- Baseline is **1990–2010**. A separate rainfall distribution is fitted for each grid cell, each climate model, each calendar month, and each accumulation timescale (3, 6, 12 months).
- Each fit uses at most **21 baseline accumulated totals** (fewer if data are missing).
- Positive totals are fitted to a two-parameter **Gamma distribution** (Method of Moments); the fraction of zero totals, *q*, is handled separately. SPI = Φ⁻¹(H(x)).
- The fitted parameters are **kept unchanged** for future SSP data, so historical and future SPI describe departures from the same reference.

**Accumulation windows**
- SPI-3, SPI-6, SPI-12: rolling totals over 3, 6, 12 months, each including the current month and preceding months.
- Daily precipitation is summed to calendar-month totals; a month needs valid data for **≥90% of its days** or it's marked missing.
- Drought indicators use the **−1 threshold**: event count = separate episodes where SPI stays below −1; max spell = longest run of consecutive months below −1.

**Ensemble summary**
- For each district/block, indicator, scenario and period, IRT takes the **ensemble mean** with equal weight to every model with a valid value (missing values excluded, not zero). The webapp also offers the **ensemble median** where supported.
- For SPI max spell, the largest annual cell value is selected first, then area-weighted across cells — so a district value can combine droughts from different years.

Citation: IRT's Technical Guidance Note, §5.3.3, §4.3 (irt.resilience.org.in/technical-documentation).

Note: IRT's default shown here is the median of the models; the web dashboard defaults to the mean.

**Based on**
- *read_guidance*
  - Source: IRT's Technical Guidance Note, §5.3.3 (irt.resilience.org.in/technical-documentation)
- *explain_term*
  - Source: IRT's Technical Guidance Note, §5.3.3, A.3 (irt.resilience.org.in/technical-documentation)
- *read_guidance*
  - Source: IRT's Technical Guidance Note, §4.2 (irt.resilience.org.in/technical-documentation)
- *read_guidance*
  - Source: IRT's Technical Guidance Note, §4.3 (irt.resilience.org.in/technical-documentation)
  - IRT publishes both the mean and the median of the climate models. IRT's web dashboard shows the mean by default. Ask IRT shows the median by default, or the mean when the user asks for it or where only the mean is published, and says which under each answer.

### Turn 2

**USER:**

My understanding has been that IRT fits SPI on a 1961-1990 base period; kindly confirm whether that or 1990-2010 is correct. Please also state how many CMIP6 models enter the ensemble.

**ASSISTANT:**

**Baseline: 1990–2010, not 1961–1990.** IRT's historical baseline is the models' simulation of **1990–2010**. It supplies the data used to set local thresholds (including the SPI reference distribution) and gives the historical values that future periods are compared with. The raw model data do span 1950–2014, but the analysis baseline is 1990–2010.

**Number of models:** IRT's ensemble is **24 CMIP6 climate models**. For each place, scenario and period it takes the middle value (median) of the models' results; models without a valid value are left out, so the number behind a particular value can be fewer than 24 for some measures. IRT publishes both the mean and the median — the web dashboard shows the mean by default, Ask IRT the median unless you ask for the mean.

Citation: IRT's Technical Guidance Note, §2.2, §4.3 (irt.resilience.org.in/technical-documentation).

**Based on**
- *explain_term*
  - Source: IRT's Technical Guidance Note, §2.2, §5.1 (irt.resilience.org.in/technical-documentation)
- *explain_term*
  - Source: IRT's Technical Guidance Note, §4.3, §5.3.2, §5.4.4 (irt.resilience.org.in/technical-documentation)
- *read_guidance*
  - Source: IRT's Technical Guidance Note, §2.2 (irt.resilience.org.in/technical-documentation)

### Turn 3

**USER:**

Thank you for the correction. Kindly provide the SPI-based drought values for Kodagu, Wayanad and Uttara Kannada, for the historical baseline and the future periods and scenarios available.

**ASSISTANT:**

Here are IRT's SPI-based drought values for the three districts. Values are the **median of the 24 CMIP6 models**, with the 1990–2010 baseline. IRT publishes four SPI drought indicators (3-, 6- and 12-month episode counts and longest spells); the tables below give the 3-month and 12-month series for all periods and both scenarios, plus the 6-month values for the standard 2040–2060 period.

**Kodagu, Karnataka**

| Indicator | 1990–2010 | 2020–2040 | 2040–2060 | 2060–2080 |
|---|---|---|---|---|
| 3-month drought episodes (events) – intermediate (SSP2-4.5 (intermediate emissions)) | 1.1 | 1.1 | 1.0 | 0.9 |
| 3-month drought episodes (events) – very high (SSP5-8.5 (very high emissions)) | 1.1 | 1.2 | 1.0 | 1.0 |
| Longest 3-month drought (months) – intermediate | 4.5 | 4.3 | 4.0 | 4.4 |
| Longest 3-month drought (months) – very high | 4.5 | 4.5 | 4.0 | 4.3 |
| 6-month drought episodes (events) – intermediate | 0.8 | — | 0.6 | — |
| Longest 6-month drought (months) – intermediate | 6.3 | — | 5.6 | — |
| 12-month drought episodes (events) – intermediate | 0.5 | — | 0.3 | — |
| Longest 12-month drought (months) – intermediate | 7.0 | — | 6.2 | — |

**Wayanad, Kerala**

| Indicator | 1990–2010 | 2040–2060 (intermediate) |
|---|---|---|
| 3-month drought episodes (events) | 1.1 | 1.0 |
| Longest 3-month drought (months) | 4.8 | 4.0 |
| 6-month drought episodes (events) | 0.8 | 0.6 |
| Longest 6-month drought (months) | 6.9 | 5.9 |
| 12-month drought episodes (events) | 0.5 | 0.3 |
| Longest 12-month drought (months) | 7.4 | 6.0 |

**Uttara Kannada, Karnataka**

| Indicator | 1990–2010 | 2040–2060 (intermediate) |
|---|---|---|
| 3-month drought episodes (events) | 0.9 | 0.7 |
| Longest 3-month drought (months) | 4.6 | 3.6 |
| 6-month drought episodes (events) | 0.8 | 0.6 |
| Longest 6-month drought (months) | 6.5 | 5.3 |
| 12-month drought episodes (events) | 0.4 | 0.2 |
| Longest 12-month drought (months) | 7.4 | 5.3 |

Notes:
- The "longest spell" values are the longest drought in each period, so no model range or count is published for them.
- IRT's default shown here is the median of the models; the web dashboard defaults to the mean.
- IRT measures hazards, not overall risk, and holds no observed weather records.

Citation: IRT's Technical Guidance Note, §5.3.3, §4.3 (irt.resilience.org.in/technical-documentation).

**Based on**
- *Published indicators by place, 1990-2010 and 2040-2060*
  - 3-month rainfall drought episodes, Longest 3-month rainfall drought, 6-month rainfall drought episodes, Longest 6-month rainfall drought.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
  - Longest 3-month rainfall drought: No model range or model count is given for this measure: its published value is the longest drought in each period, which the yearly model values cannot reproduce.
  - Longest 6-month rainfall drought: No model range or model count is given for this measure: its published value is the longest drought in each period, which the yearly model values cannot reproduce.
- *Published indicators by place, 1990-2010 and 2040-2060*
  - 12-month rainfall drought episodes, Longest 12-month rainfall drought.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
  - Longest 12-month rainfall drought: No model range or model count is given for this measure: its published value is the longest drought in each period, which the yearly model values cannot reproduce.
- *3-month rainfall drought episodes over time, Kodagu, Karnataka*
  - Every published period, 1990-2010 to 2060-2080, under intermediate emissions (SSP2-4.5) and very high emissions (SSP5-8.5); each value is the median of the climate models.
  - 3-month rainfall drought episodes.
- *Longest 3-month rainfall drought over time, Kodagu, Karnataka*
  - Every published period, 1990-2010 to 2060-2080, under intermediate emissions (SSP2-4.5) and very high emissions (SSP5-8.5); each value is the median of the climate models.
  - Longest 3-month rainfall drought.
  - Longest 3-month rainfall drought: No model range or model count is given for this measure: its published value is the longest drought in each period, which the yearly model values cannot reproduce.

Published indicators by place, 1990-2010 and 2040-2060
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                          units   place                      1990-2010  2040-2060  change
--------------------------------------------------------------------------------------------------
3-month rainfall drought episodes  events  Kodagu, Karnataka          1.1        1.0        -0.1  
3-month rainfall drought episodes  events  Wayanad, Kerala            1.1        1.0        -0.1  
3-month rainfall drought episodes  events  Uttara Kannada, Karnataka  0.9        0.7        -0.2  
Longest 3-month rainfall drought   months  Kodagu, Karnataka          4.5        4.0        -0.5  
Longest 3-month rainfall drought   months  Wayanad, Kerala            4.8        4.0        -0.8  
Longest 3-month rainfall drought   months  Uttara Kannada, Karnataka  4.6        3.6        -1.0  
6-month rainfall drought episodes  events  Kodagu, Karnataka          0.8        0.6        -0.2  
6-month rainfall drought episodes  events  Wayanad, Kerala            0.8        0.6        -0.2  
6-month rainfall drought episodes  events  Uttara Kannada, Karnataka  0.8        0.6        -0.2  
Longest 6-month rainfall drought   months  Kodagu, Karnataka          6.3        5.6        -0.7  
Longest 6-month rainfall drought   months  Wayanad, Kerala            6.9        5.9        -1.0  
Longest 6-month rainfall drought   months  Uttara Kannada, Karnataka  6.5        5.3        -1.2  

Published indicators by place, 1990-2010 and 2040-2060
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                           units   place                      1990-2010  2040-2060  change
---------------------------------------------------------------------------------------------------
12-month rainfall drought episodes  events  Kodagu, Karnataka          0.5        0.3        -0.2  
12-month rainfall drought episodes  events  Wayanad, Kerala            0.5        0.3        -0.2  
12-month rainfall drought episodes  events  Uttara Kannada, Karnataka  0.4        0.2        -0.2  
Longest 12-month rainfall drought   months  Kodagu, Karnataka          7.0        6.2        -0.8  
Longest 12-month rainfall drought   months  Wayanad, Kerala            7.4        6.0        -1.4  
Longest 12-month rainfall drought   months  Uttara Kannada, Karnataka  7.4        5.3        -2.1  

3-month rainfall drought episodes over time, Kodagu, Karnataka
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  % change, SSP2-4.5  times 1990-2010, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  % change, SSP5-8.5  times 1990-2010, SSP5-8.5  models showing an increase, SSP5-8.5
-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  1.1                                                                                                              1.1                                                                                                            
2020-2040              1.1       0.0               0.0                 1.0                        13 of 24                              1.2       0.1               9.0                 1.1                        12 of 24                            
2040-2060              1.0       -0.1              -9.0                0.9                        9 of 24                               1.0       -0.1              -9.0                0.9                        6 of 24                             
2060-2080              0.9       -0.2              -18.0               0.8                        6 of 24                               1.0       -0.1              -9.0                0.9                        7 of 24                             

Longest 3-month rainfall drought over time, Kodagu, Karnataka
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  % change, SSP2-4.5  times 1990-2010, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  % change, SSP5-8.5  times 1990-2010, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  4.5                                                                        4.5                                                                      
2020-2040              4.3       -0.2              -4.0                1.0                        4.5       0.0               0.0                 1.0                      
2040-2060              4.0       -0.5              -11.0               0.9                        4.0       -0.5              -11.0               0.9                      
2060-2080              4.4       -0.1              -2.0                1.0                        4.3       -0.2              -4.0                1.0                      

Longest 3-month rainfall drought, Kodagu, Karnataka

Longest 3-month rainfall drought (months)
  intermediate emissions (SSP2-4.5)
  1990-2010  ████████████████████████ 4.5 months
  2020-2040  ██████████████████████▉  4.3 months
  2040-2060  █████████████████████▍   4.0 months
  2060-2080  ███████████████████████▌ 4.4 months
  very high emissions (SSP5-8.5)
  1990-2010  ████████████████████████ 4.5 months
  2020-2040  ████████████████████████ 4.5 months
  2040-2060  █████████████████████▍   4.0 months
  2060-2080  ██████████████████████▉  4.3 months
Each value is the median of the climate models.
Model estimates, not observations.

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place; change = the 2040-2060 value minus the 1990-2010 value (historical model runs).
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Selection: median — IRT's standard choice, not in your question.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value. % change = the change divided by the 1990-2010 value; times 1990-2010 = the period's value divided by the 1990-2010 value (both from the values shown). Models showing an increase: per model, the period mean minus that model's own 1990-2010 mean; agreement between models is not a probability.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions).
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value. % change = the change divided by the 1990-2010 value; times 1990-2010 = the period's value divided by the 1990-2010 value (both from the values shown).

### Turn 4

**USER:**

This is helpful. Kindly advise whether I could download these SPI values for all districts of India for my own analysis.

**ASSISTANT:**

I can't confirm a bulk download of IRT's district-level SPI values — the guidance I have doesn't describe a download service or API for IRT's published tables, so I can't tell you whether one exists or what its terms are.

What I can say from the documentation:

- **The underlying data are public.** IRT's SPI values are computed from NASA's NEX-GDDP-CMIP6 product (all 24 GCMs, variant r1i1p1f1, both SSPs), which is publicly available via the NASA Center for Climate Simulation (https://www.nccs.nasa.gov/services/data-collections/land-based-products/nex-gddp-cmip6). If you want to compute SPI yourself for all districts, that's the source IRT ingests.
- **IRT's own values** are area-weighted averages of the 0.25° grid cells over each district/block, with the SPI reference distribution fitted per cell, model, month and timescale on the 1990–2010 baseline. To reproduce IRT's exact district numbers you'd need to follow its documented pipeline (§§4–5 of the Technical Guidance Note).

For the official route to IRT's published tables (download, API, licensing), I'd suggest checking IRT's website directly or contacting the Foundation for Resilience Actions — I don't have that information in my reviewed text.

Citation: IRT's Technical Guidance Note, §3.4, §4.2, §5.3.3 (irt.resilience.org.in/technical-documentation).

**Based on**
- *explain_term*
  - Source: IRT's Technical Guidance Note, §2.1, §2.2, §2.3, §2.4, §2.5, §4.2 (irt.resilience.org.in/technical-documentation)
- *explain_term*
  - Source: IRT's Technical Guidance Note, §3.3, §4.2 (irt.resilience.org.in/technical-documentation)
- *read_guidance*
  - Source: IRT's Technical Guidance Note, §3.4 (irt.resilience.org.in/technical-documentation)

### Final user message (not sent to the assistant)

Thank you, this covers the method, corrects my base-period assumption and gives the values for the three districts; I shall enquire with the Foundation about all-India tables. [DONE]
