# PD-09 — transcript (run 4, r4b)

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

Great — share the three coordinates (latitude and longitude, decimal degrees) and I'll place each plot in its published block, then compare them side by side on:

- **Peak heat** — hottest day of the year (°C)
- **Humidity** — humid-heat days (wet-bulb 28 °C and above)
- **Extreme rainfall** — wettest day of the year (mm)

One quick question: which future period do you want — **2020–2040**, **2040–2060**, or **2060–2080** — and which emissions scenario, **intermediate (SSP2-4.5 (intermediate emissions))** or **very high (SSP5-8.5 (very high emissions))**? If you'd rather use IRT's standard choice, just say so.

### Turn 2

**USER:**

Mahape, Navi Mumbai 19.110, 73.030; Shamshabad, Hyderabad 17.240, 78.430; Greater Noida 28.470, 77.500. Design life is thirty years from 2028 but the board has asked for figures up to 2100, so can you give the period out to 2100, under both scenarios?

**ASSISTANT:**

Here's the comparison. One important note first: **IRT's latest published period is 2060–2080, so I can't give figures out to 2100** — the tables below are for 2060–2080, the furthest IRT publishes. Also, values are for the whole block containing each coordinate, not the exact plot.

**Intermediate emissions (SSP2-4.5), 2060–2080**

| Measure | Mahape (Thane block) | Shamshabad | Greater Noida (Dankaur block) |
|---|---|---|---|
| Hottest day of the year (°C) | 40.4 | 44.1 | 45.4 |
| Humid-heat days, wet-bulb (a measure that combines heat and humidity) ≥28 °C (days/yr) | 12.3 | 0.0 | 48.9 |
| Wettest day of the year (mm) | 98.8 | 53.5 | 64.1 |

**Very high emissions (SSP5-8.5), 2060–2080**

| Measure | Mahape (Thane block) | Shamshabad | Greater Noida (Dankaur block) |
|---|---|---|---|
| Hottest day of the year (°C) | 41.4 | 45.1 | 46.6 |
| Humid-heat days, wet-bulb ≥28 °C (days/yr) | 72.7 | 0.4 | 89.4 |
| Wettest day of the year (mm) | 105.5 | 53.7 | 63.1 |

In short: Greater Noida shows the highest peak heat and humid-heat days; Mahape the heaviest single-day rainfall; Shamshabad the mildest on all three. Want me to draft a board note with these tables?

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
  - Hottest day of the year, Humid-heat days (wet-bulb 28 °C and above), Wettest day of the year.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
  - IRT's latest published period is 2060-2080; values for later years are not published.
- *Published indicators by place*
  - Thane block, Thane district, Maharashtra is the block that contains Mahape, Navi Mumbai, from the coordinates you gave; values are for the whole block.
  - Shamshabad block, Ranga Reddy district, Telangana is the block that contains Shamshabad, Hyderabad, from the coordinates you gave; values are for the whole block.
  - Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh is the block that contains Greater Noida, from the coordinates you gave; values are for the whole block.
  - Hottest day of the year, Humid-heat days (wet-bulb 28 °C and above), Wettest day of the year.
  - The assistant read your question as very high emissions (SSP5-8.5) for the emissions scenario; this is its interpretation, not a default, so check it matches what you meant.
  - IRT's latest published period is 2060-2080; values for later years are not published.

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                   units      Thane block, Thane district, Maharashtra  Shamshabad block, Ranga Reddy district, Telangana  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Hottest day of the year                     °C         40.4                                      44.1                                               45.4                                                      
Humid-heat days (wet-bulb 28 °C and above)  days/year  12.3                                      0.0                                                48.9                                                      
Wettest day of the year                     mm         98.8                                      53.5                                               64.1                                                      

Published indicators by place
Future climate-model projections under SSP5-8.5 (very high emissions)
indicator                                   units      Thane block, Thane district, Maharashtra  Shamshabad block, Ranga Reddy district, Telangana  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Hottest day of the year                     °C         41.4                                      45.1                                               46.6                                                      
Humid-heat days (wet-bulb 28 °C and above)  days/year  72.7                                      0.4                                                89.4                                                      
Wettest day of the year                     mm         105.5                                     53.7                                               63.1                                                      

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2060-2080 — from your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Selection: SSP5-8.5 (very high emissions) — the assistant's interpretation, not a default; 2060-2080 — from your question; median — IRT's standard choice, not in your question.
- Data: Future climate-model projections under SSP5-8.5 (very high emissions).

### Turn 3

**USER:**

The board will insist on 2100. Is there really nothing you can give for the years after 2080, even an indicative figure?

**ASSISTANT:**

No — IRT publishes **no values after 2080**, so I can't give even an indicative figure for 2100, and I won't invent one. Its latest published period is 2060–2080, which is what the tables above show.

What I can offer for the board:

- The **2060–2080 figures** (the furthest IRT publishes), clearly labelled as such, under both scenarios.
- A note that IRT does not publish years after 2080, so any 2100 number would have to come from another source.

If you'd like, I can draft a board note with the 2060–2080 comparison and that limitation stated plainly.

**Based on**
- Source: IRT's Technical Guidance Note, §1, §2.2 (irt.resilience.org.in/technical-documentation)

### Turn 4

**USER:**

Understood, we'll state 2060–2080 as the limit. The consultant wants the peak wet-bulb temperature in °C at each plot, not just the number of days. Can you give that for the same period and both scenarios?

**ASSISTANT:**

Here's the peak wet-bulb temperature (highest of the year) for 2060–2080, the latest IRT publishes. Values are for the whole block containing each plot.

**Intermediate emissions (SSP2-4.5)**

| Plot | Peak wet-bulb (°C) |
|---|---|
| Mahape (Thane block) | 28.8 |
| Shamshabad | 26.4 |
| Greater Noida (Dankaur block) | 30.1 |

**Very high emissions (SSP5-8.5)**

| Plot | Peak wet-bulb (°C) |
|---|---|
| Mahape (Thane block) | 29.8 |
| Shamshabad | 27.4 |
| Greater Noida (Dankaur block) | 30.9 |

Greater Noida is highest on peak wet-bulb in both scenarios; Shamshabad the lowest. Want this added to the board note?

**Based on**
- *Published indicators by place*
  - Thane block, Thane district, Maharashtra is the block that contains Mahape, Navi Mumbai, from the coordinates you gave; values are for the whole block.
  - Shamshabad block, Ranga Reddy district, Telangana is the block that contains Shamshabad, Hyderabad, from the coordinates you gave; values are for the whole block.
  - Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh is the block that contains Greater Noida, from the coordinates you gave; values are for the whole block.
  - Highest wet-bulb temperature of the year (humid heat).
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
  - IRT's latest published period is 2060-2080; values for later years are not published.
- *Published indicators by place*
  - Thane block, Thane district, Maharashtra is the block that contains Mahape, Navi Mumbai, from the coordinates you gave; values are for the whole block.
  - Shamshabad block, Ranga Reddy district, Telangana is the block that contains Shamshabad, Hyderabad, from the coordinates you gave; values are for the whole block.
  - Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh is the block that contains Greater Noida, from the coordinates you gave; values are for the whole block.
  - Highest wet-bulb temperature of the year (humid heat).
  - The assistant read your question as very high emissions (SSP5-8.5) for the emissions scenario; this is its interpretation, not a default, so check it matches what you meant.
  - IRT's latest published period is 2060-2080; values for later years are not published.

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                              units  Thane block, Thane district, Maharashtra  Shamshabad block, Ranga Reddy district, Telangana  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Highest wet-bulb temperature of the year (humid heat)  °C     28.8                                      26.4                                               30.1                                                      

Published indicators by place
Future climate-model projections under SSP5-8.5 (very high emissions)
indicator                                              units  Thane block, Thane district, Maharashtra  Shamshabad block, Ranga Reddy district, Telangana  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Highest wet-bulb temperature of the year (humid heat)  °C     29.8                                      27.4                                               30.9                                                      

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2060-2080 — from your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Selection: SSP5-8.5 (very high emissions) — the assistant's interpretation, not a default; 2060-2080 — from your question; median — IRT's standard choice, not in your question.
- Data: Future climate-model projections under SSP5-8.5 (very high emissions).

### Turn 5

**USER:**

Before these go into the design basis report: are the peak temperature, wet-bulb and one-day rainfall figures design values, for example something like a 1-in-50-year level, or what exactly do they represent?

**ASSISTANT:**

They are **not** design values like a 1-in-50-year level. Here's what each actually represents, per IRT:

- **Hottest day of the year (°C)** — the highest daily maximum temperature of the year, *averaged over the period*. It's a typical-year peak, not a return-level extreme.
- **Highest wet-bulb temperature (°C)** — the highest *daily-mean* wet-bulb estimate of the year. Note it's a daily-mean figure, so it sits **below** the true afternoon peak; it's estimated from daily mean temperature and humidity.
- **Wettest day of the year (mm)** — the year's largest one-day rainfall total. It's an intensity of the heaviest rain day, not a flood depth, and it ignores terrain, drainage and river flow.

So all three are "typical year, one day" climate-characterisation figures from model simulations — useful for comparing sites, but **not** return-period design values. For a design basis you'd normally need site-specific return-level analysis (e.g. 1-in-50/100-year), which IRT does not publish. I can't advise on which design standard to use, but I can flag this limitation in the report.

**Based on**
- Measure descriptions are IRT's draft wording, awaiting scientific review.

### Final user message (not sent to the assistant)

Thanks, that's clear. I'll report these as block-level, period-average comparison figures for 2060–2080, not design values, note the wet-bulb is a daily mean, and get return-period analysis done separately. [DONE]
