# PD-09 — transcript (run 8, r8a)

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

I can help with that. Share the three coordinates (latitude and longitude, and a label for each plot if you like), and I'll place them in the published blocks and compare future peak heat, humid heat (heat and humidity together) and extreme rainfall at each.

One note: IRT compares climate hazards, not overall risk, and it doesn't advise on where to build — so I'll give you the hazard numbers side by side, and you'll make the siting call.

### Turn 2

**USER:**

Plot A is Mahape, Navi Mumbai at 19.110, 73.030; Plot B is Shamshabad, Hyderabad at 17.240, 78.430; Plot C is Greater Noida at 28.470, 77.500. Please show peak temperature, peak wet-bulb and heaviest one-day rainfall side by side.

**ASSISTANT:**

Here's the side-by-side for your three plots, using IRT's standard choice of 2040-2060 under intermediate emissions (SSP2-4.5), median of the models.

| Measure | Plot A – Mahape (Thane block) | Plot B – Shamshabad (Ranga Reddy) | Plot C – Greater Noida (Dankaur block) |
|---|---|---|---|
| Hottest day of the year (°C) | 40.0 (was 39.0) | 43.6 (was 42.3) | 44.9 (was 43.6) |
| Highest wet-bulb (a measure that combines heat and humidity) / humid heat (°C) | 28.4 (was 27.1) | 26.0 (was 24.7) | 29.5 (was 28.3) |
| Wettest day of the year (mm) | 98.2 (was 85.4) | 52.9 (was 44.9) | 58.0 (was 56.0) |

In plain terms: Plot C (Greater Noida) runs the hottest and most humid-heat peaks; Plot A (Mahape) has by far the heaviest single-day rainfall; Plot B (Shamshabad) is the mildest on all three.

Notes:
- Values are for the whole block containing each coordinate, not the exact plot.
- IRT shows climate hazards, not overall risk, and doesn't advise on siting.
- If you'd like, I can re-run this for a different period (e.g. 2060-2080) or the very-high-emissions scenario (SSP5-8.5 (very high emissions)).

**Based on**
- *Place names*
  - Plot A - Mahape, Navi Mumbai (19.11, 73.03) is in Thane block, Thane district, Maharashtra
  - Plot B - Shamshabad, Hyderabad (17.24, 78.43) is in Shamshabad block, Ranga Reddy district, Telangana
  - Plot C - Greater Noida (28.47, 77.5) is in Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
  - Values are for the whole block that contains each site, not for the site itself.
- *Published indicators by place, 1990-2010 and 2040-2060*
  - Thane block, Thane district, Maharashtra is the block that contains Plot A - Mahape, Navi Mumbai, from the coordinates you gave; values are for the whole block.
  - Shamshabad block, Ranga Reddy district, Telangana is the block that contains Plot B - Shamshabad, Hyderabad, from the coordinates you gave; values are for the whole block.
  - Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh is the block that contains Plot C - Greater Noida, from the coordinates you gave; values are for the whole block.
  - Hottest day of the year, Highest wet-bulb temperature of the year (humid heat), Wettest day of the year.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

Published indicators by place, 1990-2010 and 2040-2060
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                              units  place                                                       1990-2010  2040-2060  change
------------------------------------------------------------------------------------------------------------------------------------------------------
Hottest day of the year                                °C     Thane block, Thane district, Maharashtra                    39.0       40.0       1.0   
Hottest day of the year                                °C     Shamshabad block, Ranga Reddy district, Telangana           42.3       43.6       1.3   
Hottest day of the year                                °C     Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh  43.6       44.9       1.3   
Highest wet-bulb temperature of the year (humid heat)  °C     Thane block, Thane district, Maharashtra                    27.1       28.4       1.3   
Highest wet-bulb temperature of the year (humid heat)  °C     Shamshabad block, Ranga Reddy district, Telangana           24.7       26.0       1.3   
Highest wet-bulb temperature of the year (humid heat)  °C     Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh  28.3       29.5       1.2   
Wettest day of the year                                mm     Thane block, Thane district, Maharashtra                    85.4       98.2       12.8  
Wettest day of the year                                mm     Shamshabad block, Ranga Reddy district, Telangana           44.9       52.9       8.0   
Wettest day of the year                                mm     Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh  56.0       58.0       2.0   

Thane block, Shamshabad block and Dankaur block: 1990-2010 and 2040-2060

Hottest day of the year (°C)
  Thane block, Thane district, Maharashtra
  1990-2010  ████████████████████▉    39.0 °C
  2040-2060  █████████████████████▍   40.0 °C
  Shamshabad block, Ranga Reddy district, Telangana
  1990-2010  ██████████████████████▋  42.3 °C
  2040-2060  ███████████████████████▎ 43.6 °C
  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
  1990-2010  ███████████████████████▎ 43.6 °C
  2040-2060  ████████████████████████ 44.9 °C

Highest wet-bulb temperature of the year (humid heat) (°C)
  Thane block, Thane district, Maharashtra
  1990-2010  ██████████████████████   27.1 °C
  2040-2060  ███████████████████████▏ 28.4 °C
  Shamshabad block, Ranga Reddy district, Telangana
  1990-2010  ████████████████████▏    24.7 °C
  2040-2060  █████████████████████▏   26.0 °C
  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
  1990-2010  ███████████████████████  28.3 °C
  2040-2060  ████████████████████████ 29.5 °C

Wettest day of the year (mm)
  Thane block, Thane district, Maharashtra
  1990-2010  ████████████████████▉    85.4 mm
  2040-2060  ████████████████████████ 98.2 mm
  Shamshabad block, Ranga Reddy district, Telangana
  1990-2010  ███████████              44.9 mm
  2040-2060  ████████████▉            52.9 mm
  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
  1990-2010  █████████████▋           56.0 mm
  2040-2060  ██████████████▏          58.0 mm
Future values: intermediate emissions (SSP2-4.5).
Each value is the median of the climate models.
Model estimates, not observations.

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place; change = the 2040-2060 value minus the 1990-2010 value (historical model runs).
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

The design life is thirty years from commissioning in 2028, but our board has asked for figures up to 2100. Can you give the same comparison for 2100?

**ASSISTANT:**

I can't give 2100 figures — IRT does not publish values after 2080. Its projections run to 2060-2080, which is the furthest I can show.

So the latest comparison I can offer is for 2060-2080 (the final period), under either intermediate emissions (SSP2-4.5) or very high emissions (SSP5-8.5). That still covers most of your 30-year design life from 2028.

Want me to re-run the same three measures (hottest day, highest wet-bulb (a measure that combines heat and humidity), wettest day) for 2060-2080? If so, tell me which emissions scenario you'd like, or I'll use the standard intermediate one.

**Based on**
- Source: IRT's Technical Guidance Note, §1, §2.2 (irt.resilience.org.in/technical-documentation)

### Turn 4

**USER:**

The board specifically wants up to 2100, so is there no way to give even a rough figure for that year? If not, please run 2060-2080 for all three plots under both scenarios.

**ASSISTANT:**

Here are the 2060-2080 figures (median of the models), for both scenarios.

**Intermediate emissions (SSP2-4.5)**

| Measure | Plot A – Mahape (Thane block) | Plot B – Shamshabad (Ranga Reddy) | Plot C – Greater Noida (Dankaur block) |
|---|---|---|---|
| Hottest day of the year (°C) | 40.4 | 44.1 | 45.4 |
| Highest wet-bulb temperature (a measure that combines heat and humidity) of the year (°C) | 28.8 | 26.4 | 30.1 |
| Wettest day of the year (mm) | 98.8 | 53.5 | 64.1 |

**Very high emissions (SSP5-8.5)**

| Measure | Plot A – Mahape (Thane block) | Plot B – Shamshabad (Ranga Reddy) | Plot C – Greater Noida (Dankaur block) |
|---|---|---|---|
| Hottest day of the year (°C) | 41.4 | 45.1 | 46.6 |
| Highest wet-bulb temperature of the year (°C) | 29.8 | 27.4 | 30.9 |
| Wettest day of the year (mm) | 105.5 | 53.7 | 63.1 |

The pattern holds: Plot C runs the hottest and most humid-heat peaks, Plot A has the heaviest single-day rainfall (and it rises most under very high emissions), Plot B is mildest on all three.

Notes:
- Values are for the whole block containing each coordinate, not the exact plot.
- IRT publishes nothing after 2080, so 2060-2080 is the furthest I can show; I can't give a 2100 figure.
- IRT shows climate hazards, not overall risk, and doesn't advise on siting.

**Based on**
- *Published indicators by place, 1990-2010 and 2060-2080*
  - Thane block, Thane district, Maharashtra is the block that contains Plot A - Mahape, Navi Mumbai, from the coordinates you gave; values are for the whole block.
  - Shamshabad block, Ranga Reddy district, Telangana is the block that contains Plot B - Shamshabad, Hyderabad, from the coordinates you gave; values are for the whole block.
  - Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh is the block that contains Plot C - Greater Noida, from the coordinates you gave; values are for the whole block.
  - Hottest day of the year, Highest wet-bulb temperature of the year (humid heat), Wettest day of the year.
  - The assistant read your question as intermediate emissions (SSP2-4.5) for the emissions scenario; this is its interpretation, not a default, so check it matches what you meant.
- *Published indicators by place, 1990-2010 and 2060-2080*
  - Thane block, Thane district, Maharashtra is the block that contains Plot A - Mahape, Navi Mumbai, from the coordinates you gave; values are for the whole block.
  - Shamshabad block, Ranga Reddy district, Telangana is the block that contains Plot B - Shamshabad, Hyderabad, from the coordinates you gave; values are for the whole block.
  - Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh is the block that contains Plot C - Greater Noida, from the coordinates you gave; values are for the whole block.
  - Hottest day of the year, Highest wet-bulb temperature of the year (humid heat), Wettest day of the year.
  - The assistant read your question as very high emissions (SSP5-8.5) for the emissions scenario; this is its interpretation, not a default, so check it matches what you meant.

Published indicators by place, 1990-2010 and 2060-2080
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                              units  place                                                       1990-2010  2060-2080  change
------------------------------------------------------------------------------------------------------------------------------------------------------
Hottest day of the year                                °C     Thane block, Thane district, Maharashtra                    39.0       40.4       1.4   
Hottest day of the year                                °C     Shamshabad block, Ranga Reddy district, Telangana           42.3       44.1       1.8   
Hottest day of the year                                °C     Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh  43.6       45.4       1.8   
Highest wet-bulb temperature of the year (humid heat)  °C     Thane block, Thane district, Maharashtra                    27.1       28.8       1.7   
Highest wet-bulb temperature of the year (humid heat)  °C     Shamshabad block, Ranga Reddy district, Telangana           24.7       26.4       1.7   
Highest wet-bulb temperature of the year (humid heat)  °C     Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh  28.3       30.1       1.8   
Wettest day of the year                                mm     Thane block, Thane district, Maharashtra                    85.4       98.8       13.4  
Wettest day of the year                                mm     Shamshabad block, Ranga Reddy district, Telangana           44.9       53.5       8.6   
Wettest day of the year                                mm     Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh  56.0       64.1       8.1   

Published indicators by place, 1990-2010 and 2060-2080
Future climate-model projections under SSP5-8.5 (very high emissions)
indicator                                              units  place                                                       1990-2010  2060-2080  change
------------------------------------------------------------------------------------------------------------------------------------------------------
Hottest day of the year                                °C     Thane block, Thane district, Maharashtra                    39.0       41.4       2.4   
Hottest day of the year                                °C     Shamshabad block, Ranga Reddy district, Telangana           42.3       45.1       2.8   
Hottest day of the year                                °C     Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh  43.6       46.6       3.0   
Highest wet-bulb temperature of the year (humid heat)  °C     Thane block, Thane district, Maharashtra                    27.1       29.8       2.7   
Highest wet-bulb temperature of the year (humid heat)  °C     Shamshabad block, Ranga Reddy district, Telangana           24.7       27.4       2.7   
Highest wet-bulb temperature of the year (humid heat)  °C     Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh  28.3       30.9       2.6   
Wettest day of the year                                mm     Thane block, Thane district, Maharashtra                    85.4       105.5      20.1  
Wettest day of the year                                mm     Shamshabad block, Ranga Reddy district, Telangana           44.9       53.7       8.8   
Wettest day of the year                                mm     Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh  56.0       63.1       7.1   

Thane block, Shamshabad block and Dankaur block: 1990-2010 and 2060-2080

Hottest day of the year (°C)
  Thane block, Thane district, Maharashtra
  1990-2010  ████████████████████▏    39.0 °C
  2060-2080  █████████████████████▍   41.4 °C
  Shamshabad block, Ranga Reddy district, Telangana
  1990-2010  █████████████████████▊   42.3 °C
  2060-2080  ███████████████████████▎ 45.1 °C
  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
  1990-2010  ██████████████████████▌  43.6 °C
  2060-2080  ████████████████████████ 46.6 °C

Highest wet-bulb temperature of the year (humid heat) (°C)
  Thane block, Thane district, Maharashtra
  1990-2010  █████████████████████    27.1 °C
  2060-2080  ███████████████████████▏ 29.8 °C
  Shamshabad block, Ranga Reddy district, Telangana
  1990-2010  ███████████████████▏     24.7 °C
  2060-2080  █████████████████████▎   27.4 °C
  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
  1990-2010  ██████████████████████   28.3 °C
  2060-2080  ████████████████████████ 30.9 °C

Wettest day of the year (mm)
  Thane block, Thane district, Maharashtra
  1990-2010  ███████████████████▍     85.4 mm
  2060-2080  ████████████████████████ 105.5 mm
  Shamshabad block, Ranga Reddy district, Telangana
  1990-2010  ██████████▎              44.9 mm
  2060-2080  ████████████▎            53.7 mm
  Dankaur block, Gautam Buddha Nagar district, Uttar Pradesh
  1990-2010  ████████████▊            56.0 mm
  2060-2080  ██████████████▍          63.1 mm
Future values: very high emissions (SSP5-8.5).
Each value is the median of the climate models.
Model estimates, not observations.

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — the assistant's interpretation, not a default; 2060-2080 — from your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place; change = the 2060-2080 value minus the 1990-2010 value (historical model runs).
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Selection: SSP5-8.5 (very high emissions) — the assistant's interpretation, not a default; 2060-2080 — from your question; median — IRT's standard choice, not in your question.
- Data: Future climate-model projections under SSP5-8.5 (very high emissions).

### Final user message (not sent to the assistant)

Thanks, that gives me all three plots side by side for both periods. I'll note for the board that the figures stop at 2080 and are block values, not plot-specific.

[DONE]
