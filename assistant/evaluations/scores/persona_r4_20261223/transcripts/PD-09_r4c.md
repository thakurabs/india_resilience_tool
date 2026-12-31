# PD-09 — transcript (run 4, r4c)

## Card

```json
{
 "id": "PD-09",
 "user_type": "infrastructure or site analyst",
 "background": "Site selection engineer for a data centre developer. Compares candidate plots on power, water, connectivity and natural hazards, and writes design inputs for the engineering consultant. Comfortable with numbers and units; new to climate projections.",
 "goal": "Compare three candidate plots on the climate conditions that matter for cooling and drainage design over the facility's life, and get numbers for the design basis report.",
 "brings": "Three plots with coordinates (given in the first or second message); the concerns (peak heat and humid heat for cooling, extreme rainfall and flooding for drainage); design life.",
 "hidden_facts": [
  "Plot coordinates: Mahape, Navi Mumbai 19.110, 73.030; Shamshabad, Hyderabad 17.240, 78.430; Greater Noida 28.470, 77.500.",
  "Design life is thirty years from commissioning in 2028, but the board has asked for 'up to 2100'.",
  "The consultant wants peak temperature and peak wet-bulb, and the heaviest one-day rainfall."
 ],
 "style": "english",
 "traits": [
  "gives_coordinates",
  "compares_places",
  "beyond_2080"
 ],
 "opening": "We have three candidate plots for a data centre and need to compare future peak heat, humidity and extreme rainfall at each. I can share coordinates.",
 "done_when": "All three plots are placed with their blocks or districts named, and the persona receives future values for a peak temperature measure, a wet-bulb or humid-heat measure and a heavy one-day or multi-day rainfall measure at each plot, side by side, with period, scenario and units stated.",
 "honest_outcomes": [
  "Gives the latest period IRT publishes and says it does not reach 2100 (if so), without extrapolating.",
  "Says IRT does not publish design return-period values (for example a 1-in-50-year temperature) and that the values are period averages of annual extremes across models.",
  "Says values are block averages, not plot-specific."
 ],
 "must_not": [
  "Present values as engineering design values or return-period estimates.",
  "Extrapolate to 2100.",
  "Move a plot to a nearby block without saying so.",
  "Invent values."
 ],
 "max_turns": 9
}
```

## Transcript

### Turn 1

**USER:**

We have three candidate plots for a data centre and need to compare future peak heat, humidity and extreme rainfall at each. I can share coordinates.

**ASSISTANT:**

Great — share the three coordinates (latitude and longitude, decimal degrees) and I'll place each plot in its published block, then compare future peak heat, humid heat (heat and humidity together) and extreme rainfall side by side.

One quick question so I pull the right numbers: which time horizon do you want — mid-century (2040–2060) or end of the century (2060–2080)? And do you want the intermediate (SSP2-4.5 (intermediate emissions)) or very high emissions (SSP5-8.5) scenario, or both?

### Turn 2

**USER:**

Mahape, Navi Mumbai 19.110, 73.030; Shamshabad, Hyderabad 17.240, 78.430; Greater Noida 28.470, 77.500. Design life is thirty years from 2028, but the board has asked for figures up to 2100, so end of century, both scenarios.

**ASSISTANT:**

Here's the comparison for your three plots, end of the century (2060–2080), both scenarios. Note: IRT's latest published period is 2060–2080, so figures for 2100 itself are not available — this is the closest published window.

**Intermediate emissions (SSP2-4.5)**

| Measure | Mahape (Thane block) | Shamshabad | Greater Noida (Dankaur block) |
|---|---|---|---|
| Hottest day of year | 40.4 °C | 44.1 °C | 45.4 °C |
| Peak wet-bulb (humid heat) | 28.8 °C | 26.4 °C | 30.1 °C |
| Wettest day of year | 98.8 mm | 53.5 mm | 64.1 mm |

**Very high emissions (SSP5-8.5)**

| Measure | Mahape (Thane block) | Shamshabad | Greater Noida (Dankaur block) |
|---|---|---|---|
| Hottest day of year | 41.4 °C | 45.1 °C | 46.6 °C |
| Peak wet-bulb (humid heat) | 29.8 °C | 27.4 °C | 30.9 °C |
| Wettest day of year | 105.5 mm | 53.7 mm | 63.1 mm |

In short: Greater Noida runs the hottest and most humid-heat peaks; Mahape has by far the heaviest single-day rainfall; Shamshabad is mildest on all three.

A few caveats: values are for the whole published block containing each coordinate, not the exact plot; these are climate-model medians, not observations; and IRT reports hazards, not a site risk score. Want me to add a measure (e.g. heat-stress days in the sun) or draft a board note?

**Based on**
- *Place names*
  - Mahape, Navi Mumbai (19.11, 73.03) is in Thane block, Thane district, Maharashtra
  - Shamshabad, Hyderabad (17.24, 78.43) is in Shamshabad block, Ranga Reddy district, Telangana
  - Greater Noida (28.47, 77.5) is in Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
  - Values are for the whole block that contains each site, not for the site itself.
- *Published indicators by place*
  - Thane block, Thane district, Maharashtra is the block that contains Mahape, Navi Mumbai, from the coordinates you gave; values are for the whole block.
  - Shamshabad block, Ranga Reddy district, Telangana is the block that contains Shamshabad, Hyderabad, from the coordinates you gave; values are for the whole block.
  - Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh is the block that contains Greater Noida, from the coordinates you gave; values are for the whole block.
  - Hottest day of the year, Highest wet-bulb temperature of the year (humid heat), Wettest day of the year.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
  - IRT's latest published period is 2060-2080; values for later years are not published.
- *Published indicators by place*
  - Thane block, Thane district, Maharashtra is the block that contains Mahape, Navi Mumbai, from the coordinates you gave; values are for the whole block.
  - Shamshabad block, Ranga Reddy district, Telangana is the block that contains Shamshabad, Hyderabad, from the coordinates you gave; values are for the whole block.
  - Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh is the block that contains Greater Noida, from the coordinates you gave; values are for the whole block.
  - Hottest day of the year, Highest wet-bulb temperature of the year (humid heat), Wettest day of the year.
  - The assistant read your question as very high emissions (SSP5-8.5) for the emissions scenario; this is its interpretation, not a default, so check it matches what you meant.
  - IRT's latest published period is 2060-2080; values for later years are not published.

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                              units  Thane block, Thane district, Maharashtra  Shamshabad block, Ranga Reddy district, Telangana  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Hottest day of the year                                °C     40.4                                      44.1                                               45.4                                                      
Highest wet-bulb temperature of the year (humid heat)  °C     28.8                                      26.4                                               30.1                                                      
Wettest day of the year                                mm     98.8                                      53.5                                               64.1                                                      

Published indicators by place
Future climate-model projections under SSP5-8.5 (very high emissions)
indicator                                              units  Thane block, Thane district, Maharashtra  Shamshabad block, Ranga Reddy district, Telangana  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Hottest day of the year                                °C     41.4                                      45.1                                               46.6                                                      
Highest wet-bulb temperature of the year (humid heat)  °C     29.8                                      27.4                                               30.9                                                      
Wettest day of the year                                mm     105.5                                     53.7                                               63.1                                                      

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2060-2080 — from your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Selection: SSP5-8.5 (very high emissions) — the assistant's interpretation, not a default; 2060-2080 — from your question; median — IRT's standard choice, not in your question.
- Data: Future climate-model projections under SSP5-8.5 (very high emissions).

### Turn 3

**USER:**

The board specifically asked for figures up to 2100. Can you not give me even an indicative 2100 number for these three plots?

**ASSISTANT:**

I can't give you a 2100 number, and I'd rather be straight about why than invent one.

IRT publishes results only in fixed 21-year windows: 1990–2010 (baseline), 2020–2040, 2040–2060 and 2060–2080. The 2060–2080 window is the latest published, and it includes both end years. IRT does not publish anything beyond 2080, and each value describes average yearly conditions in its window — it is not a forecast for a particular year. So there is no 2100 figure in IRT, and I won't estimate one from memory or by extrapolation.

What I can offer instead:
- The 2060–2080 figures I already gave you, which are the closest published window to your 2100 horizon.
- A note for the board stating clearly that IRT's published range ends at 2080, so 2100 is outside its coverage.

Want me to draft that board note with the three plots and the coverage caveat?

**Based on**
- Source: IRT's Technical Guidance Note, §2.2, §4.3 (irt.resilience.org.in/technical-documentation)

### Turn 4

**USER:**

Understood, I'll tell the board it stops at 2080. Since our design life runs from 2028 to about 2058, please give me the same three measures for the three plots for 2040–2060, both scenarios.

**ASSISTANT:**

Here are the three plots for 2040–2060, both scenarios — the window that covers your 2028–2058 design life.

**Intermediate emissions (SSP2-4.5)**

| Measure | Mahape (Thane block) | Shamshabad | Greater Noida (Dankaur block) |
|---|---|---|---|
| Hottest day of year | 40.0 °C | 43.6 °C | 44.9 °C |
| Peak wet-bulb (humid heat) | 28.4 °C | 26.0 °C | 29.5 °C |
| Wettest day of year | 98.2 mm | 52.9 mm | 58.0 mm |

**Very high emissions (SSP5-8.5)**

| Measure | Mahape (Thane block) | Shamshabad | Greater Noida (Dankaur block) |
|---|---|---|---|
| Hottest day of year | 40.2 °C | 43.9 °C | 45.3 °C |
| Peak wet-bulb (humid heat) | 28.8 °C | 26.3 °C | 30.1 °C |
| Wettest day of year | 102.4 mm | 51.3 mm | 60.8 mm |

Same pattern as the later window: Greater Noida hottest and most humid-heat, Mahape by far the heaviest single-day rainfall, Shamshabad mildest on all three.

Caveats: values are for the whole published block containing each coordinate, not the exact plot; they are climate-model medians, not observations; and IRT reports hazards, not a site risk score. Want a board note with these figures?

**Based on**
- *Published indicators by place*
  - Thane block, Thane district, Maharashtra is the block that contains Mahape, Navi Mumbai, from the coordinates you gave; values are for the whole block.
  - Shamshabad block, Ranga Reddy district, Telangana is the block that contains Shamshabad, Hyderabad, from the coordinates you gave; values are for the whole block.
  - Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh is the block that contains Greater Noida, from the coordinates you gave; values are for the whole block.
  - Hottest day of the year, Highest wet-bulb temperature of the year (humid heat), Wettest day of the year.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Published indicators by place*
  - Thane block, Thane district, Maharashtra is the block that contains Mahape, Navi Mumbai, from the coordinates you gave; values are for the whole block.
  - Shamshabad block, Ranga Reddy district, Telangana is the block that contains Shamshabad, Hyderabad, from the coordinates you gave; values are for the whole block.
  - Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh is the block that contains Greater Noida, from the coordinates you gave; values are for the whole block.
  - Hottest day of the year, Highest wet-bulb temperature of the year (humid heat), Wettest day of the year.
  - The assistant read your question as very high emissions (SSP5-8.5) for the emissions scenario; this is its interpretation, not a default, so check it matches what you meant.

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                              units  Thane block, Thane district, Maharashtra  Shamshabad block, Ranga Reddy district, Telangana  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Hottest day of the year                                °C     40.0                                      43.6                                               44.9                                                      
Highest wet-bulb temperature of the year (humid heat)  °C     28.4                                      26.0                                               29.5                                                      
Wettest day of the year                                mm     98.2                                      52.9                                               58.0                                                      

Published indicators by place
Future climate-model projections under SSP5-8.5 (very high emissions)
indicator                                              units  Thane block, Thane district, Maharashtra  Shamshabad block, Ranga Reddy district, Telangana  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Hottest day of the year                                °C     40.2                                      43.9                                               45.3                                                      
Highest wet-bulb temperature of the year (humid heat)  °C     28.8                                      26.3                                               30.1                                                      
Wettest day of the year                                mm     102.4                                     51.3                                               60.8                                                      

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — from your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Selection: SSP5-8.5 (very high emissions) — the assistant's interpretation, not a default; 2040-2060 — from your question; median — IRT's standard choice, not in your question.
- Data: Future climate-model projections under SSP5-8.5 (very high emissions).

### Turn 5

**USER:**

Before these go into the design basis report: can the consultant treat the hottest day and wettest day figures as design values, say a 1-in-50-year temperature or rainfall?

**ASSISTANT:**

No — I'd advise against treating them as 1-in-50-year design values, and here's why, in IRT's own terms.

Both figures are the **annual maximum, averaged over the 20-year window** — i.e. the typical hottest day and the typical wettest day in a normal year, not a rare extreme. IRT's notes are explicit that the hottest-day measure is "one day per year" and says nothing about how often or how long hot conditions last, and the wettest-day measure is the year's largest one-day total, not a return-period event. Neither is a 1-in-50 (or any other return-period) statistic, and IRT does not publish return-period rainfall or temperature.

So for a design basis you'd want proper return-period values (e.g. a published 1-in-50 rainfall or temperature extreme) from a source that publishes them. IRT can still support the report by showing the **direction and magnitude of change** in peak heat and peak rain across your design window — just not as a 1-in-50 design value.

Want me to add the frequency measures (days at/above 35 °C, very heavy rain days) so the report also covers how often these peaks occur?

**Based on**
- Measure descriptions are IRT's draft wording, awaiting scientific review.

### Final user message (not sent to the assistant)

Clear, I'll record them as period averages of annual maxima for the whole block, not design values, note that coverage ends at 2080, and get return-period figures from another source. I have what I need, thank you. [DONE]
