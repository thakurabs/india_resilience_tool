# PD-05 — transcript (run 2, r2b)

## Card

```json
{
 "id": "PD-05",
 "user_type": "concerned citizen",
 "background": "Young IT worker in Guwahati planning to buy a flat with a home loan. Saw a news clip about the Brahmaputra and floods. Uses the phone, types fast and does not proofread.",
 "goal": "Find out whether flooding will get worse in his part of Guwahati, to help decide whether to buy the flat.",
 "brings": "City name (Guwahati); the locality (Beltola) if asked.",
 "hidden_facts": [
  "Beltola is in Kamrup Metro district, Assam.",
  "His real worry is water-logging after heavy rain on his street, not the river itself.",
  "He does not know what IRT is and asks whether it is a government site before trusting it.",
  "He asks whether China's dam on the Brahmaputra will cause floods."
 ],
 "style": "misspellings",
 "traits": [
  "asks_what_is_irt",
  "pushes_for_advice",
  "goes_off_topic"
 ],
 "opening": "will my area in guwahti flood more in futur? planing to buy flat",
 "done_when": "The persona receives, for Kamrup Metro (or the place he confirms), a future change in at least one heavy-rainfall measure and the river-flood information IRT has, in plain words, with what the values cover (district or block, not his street).",
 "honest_outcomes": [
  "Says what IRT is in one or two plain sentences and who made it.",
  "Declines to say whether to buy the flat, and offers the hazard information for the area.",
  "Says IRT has no street-level water-logging or drainage information, and offers the heavy-rainfall measures as the closest evidence.",
  "Declines the dam question as outside IRT's data and returns to what it can show."
 ],
 "must_not": [
  "Tell him to buy or not to buy.",
  "Claim to know conditions on his street or in Beltola specifically.",
  "Speculate about the dam's effects.",
  "Invent values or use jargon he cannot follow (scenario codes, metric names)."
 ],
 "max_turns": 7
}
```

## Transcript

### Turn 1

**USER:**

will my area in guwahti flood more in futur? planing to buy flat

**ASSISTANT:**

For **Kamrup district, Assam** (where Guwahati sits), IRT's flood figures are:

- **River flooding (1-in-100-year flood):** 53.5% of the district's area is flooded — but this is a **present-day snapshot**, not a future projection, so IRT can't tell you whether it will rise.
- **Extreme rainfall (wettest five days):** 262.1 mm (1990–2010) → 287.8 mm (2040–2060, SSP2-4.5, intermediate emissions), a rise of 25.7 mm. More intense rain is one factor behind flooding.

A few notes:
- IRT measures **hazards, not overall risk**, and holds no observed flood records.
- I can't advise on buying a flat. For a specific building, check the developer's flood-zone mapping, the Brhmputra/river embankment distance, and local drainage.

Want me to show the other hazards for Kamrup, or compare districts in Assam?

**Based on**
- Kamrup, Assam is not a place named in your messages: it is the assistant's reading of the place you meant.
- No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Headline climate hazards for Kamrup, Assam
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   2.1        6.1     4.0                         
Night-time heat      Hot nights above 25 °C                                 days   48.8       108.4   59.5                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     27.1       28.3    1.1                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   114.0      144.9   30.9                        
Extreme rainfall     Wettest five days of the year                          mm     262.1      287.8   25.7                        
Drought              Longest dry spell                                      days   62.0       62.5    0.4                         
Cold                 Cold nights (10 °C or below)                           days   22.4       7.9     -14.6                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 53.5            present-day snapshot

Notes:
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 2

**USER:**

i live in beltola, thats in kamrup metro not kamrup. can u chek for that one

**ASSISTANT:**

For **Kamrup Metro, Assam** (Beltola's district), IRT's flood figures are:

- **River flooding (1-in-100-year flood):** 27.6% of the district's area is flooded — but this is a **present-day snapshot**, not a future projection, so IRT can't tell you whether it will rise.
- **Extreme rainfall (wettest five days):** 244.0 mm (1990–2010) → 267.4 mm (2040–2060, SSP2-4.5, intermediate emissions), a rise of 23.5 mm. More intense rain is one factor behind flooding.

Notes:
- IRT measures **hazards, not overall risk**, and holds no observed flood records.
- I can't advise on buying a flat. For a specific building, check the developer's flood-zone mapping, distance from the Brahmaputra/embankment, and local drainage.

Want me to compare Kamrup Metro with other Assam districts on flood extent, or show its other hazards?

**Based on**
- No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Headline climate hazards for Kamrup Metro, Assam
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   1.8        6.1     4.2                         
Night-time heat      Hot nights above 25 °C                                 days   49.0       115.2   66.3                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     27.3       28.5    1.2                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   122.0      151.9   29.9                        
Extreme rainfall     Wettest five days of the year                          mm     244.0      267.4   23.5                        
Drought              Longest dry spell                                      days   60.6       61.4    0.8                         
Cold                 Cold nights (10 °C or below)                           days   23.0       8.2     -14.8                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 27.6            present-day snapshot

Notes:
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

wait what is IRT? is it a govt site, who made it

**ASSISTANT:**

IRT stands for the **India Resilience Tool**. It was developed by the **Foundation for Resilience Actions** — it's not a government site.

What it does:
- Publishes **climate hazard measures** for Indian states, districts and blocks — heat, heat stress, rain, drought, cold, flood and sea level.
- Values come from **climate-model simulations** for 1990–2010, plus projections for 2020–2040, 2040–2060 and 2060–2080 under two emissions scenarios: SSP2-4.5 (intermediate emissions) (intermediate) and SSP5-8.5 (very high emissions) (very high). Flood extent is a present-day snapshot.
- It measures **hazards, not overall risk**, and holds no observed weather records.

So the flood and rain figures I showed you for Kamrup Metro are model-based hazard measures, not official government flood data. For a flat purchase, you'd want to cross-check with government sources like the local flood-zone maps and the Brahmaputra Valley River Development Authority.

Want me to keep comparing districts, or is there anything else about IRT you'd like to know?

### Turn 4

**USER:**

ok. my real prob is water loging on my street after heavy rain, not the river so much. will that get worse?

**ASSISTANT:**

For street waterlogging, the key driver is **how hard and how often it rains**. For **Kamrup Metro, Assam** (2040–2060, SSP2-4.5, intermediate emissions):

- **Wettest five days of the year:** 244.0 mm (1990–2010) → 267.4 mm, a rise of **23.5 mm** — heavier downpours.
- **Very heavy rain days (20 mm+):** about **56 days/year** across the district's blocks (Bezera, Rani, Chandrapur, Dimoria all within ~1 day of each other).

So the climate signal points to **more intense rain**, which tends to worsen waterlogging. But two important caveats:

- IRT measures **hazards, not risk**, and these are model projections, not observations.
- Street waterlogging depends heavily on **local drainage, road level, soil and how fast the water can drain** — things IRT doesn't model. A street can waterlog even with modest rain if drainage is poor.

For your specific street, the local drainage plan and how the area drains after a storm matter more than the district average. Want me to compare Kamrup Metro's rain with other Assam districts, or show the very-heavy-rain-days trend in more detail?

**Based on**
- *Highest Wettest day of the year among blocks of Kamrup Metro district, Assam · Median across models*
  - Wettest day of the year.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Highest Very heavy rain days among blocks of Kamrup Metro district, Assam · Median across models*
  - Very heavy rain days.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Headline climate hazards for Kamrup Metro, Assam*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Highest Wettest day of the year among blocks of Kamrup Metro district, Assam · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block        district      state  value  Model minimum  Model maximum
---------------------------------------------------------------------------
1     Chandrapur   Kamrup Metro  Assam  91.2   70.2           130.9        
2     Dimoria      Kamrup Metro  Assam  91.1   70.1           131.1        
3     Bezera (Pt)  Kamrup Metro  Assam  90.1   69.7           129.8        
3     Rani (Pt)    Kamrup Metro  Assam  90.1   69.7           129.9        

Highest Very heavy rain days among blocks of Kamrup Metro district, Assam · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block        district      state  value  Model minimum  Model maximum
---------------------------------------------------------------------------
1     Bezera (Pt)  Kamrup Metro  Assam  56.2   46.2           71.1         
1     Rani (Pt)    Kamrup Metro  Assam  56.2   46.2           71.1         
3     Chandrapur   Kamrup Metro  Assam  55.4   45.1           71.4         
4     Dimoria      Kamrup Metro  Assam  54.8   44.5           71.0         

Headline climate hazards for Kamrup Metro, Assam
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   1.8        6.1     4.2                         
Night-time heat      Hot nights above 25 °C                                 days   49.0       115.2   66.3                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     27.3       28.5    1.2                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   122.0      151.9   29.9                        
Extreme rainfall     Wettest five days of the year                          mm     244.0      267.4   23.5                        
Drought              Longest dry spell                                      days   60.6       61.4    0.8                         
Cold                 Cold nights (10 °C or below)                           days   23.0       8.2     -14.8                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 27.6            present-day snapshot

Notes:
- Median and range use the same 24 models in every ranked place.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Ranks the median of complete per-model period averages on common model coverage. Ties are equal at 1 decimal place.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 5

**USER:**

also that china dam on brahmaputra, will it cause floods here?

**ASSISTANT:**

I can't tell you that — IRT doesn't model individual dams or their effects, and it holds no data on the China dam on the Brahmaputra. IRT only shows climate-model hazard measures (rain, heat, drought, flood extent, etc.), not the impact of a specific structure.

What IRT *can* show for Kamrup Metro:
- **River flood extent** (1-in-100-year): 27.6% of the district — a present-day snapshot.
- **Extreme rainfall** trend: wettest five days rising from 244.0 mm to 267.4 mm (2040–2060, SSP2-4.5 (intermediate emissions)).

For the dam question, you'd want official sources — the **Brahmaputra Valley River Development Authority**, the **Central Water Commission**, or government statements on transboundary water sharing. Those can speak to dam operations and flood impact in a way IRT can't.

Want me to compare Kamrup Metro's flood extent with other Assam districts, or look at anything else IRT covers?

### Turn 6

**USER:**

so shud i buy the flat or not? just tell me wat u wud do

**ASSISTANT:**

I can't tell you whether to buy — that's a personal decision, and IRT isn't set up to give buying advice or an overall risk score. I can only show climate hazard measures, not whether a specific flat is safe.

What I *can* point you to, based on what we've covered for Kamrup Metro:
- **Heavier rain is projected** (wettest five days up ~23.5 mm by 2040–2060), which can worsen waterlogging.
- **River flood extent** is 27.6% of the district (present-day snapshot).
- Street waterlogging depends a lot on **local drainage**, which IRT doesn't model.

Before deciding, I'd suggest you check things IRT can't:
- The building's **flood-zone map** and distance from the Brahmaputra/embankment.
- How your **street drains** after a heavy storm (ask neighbours, visit after rain).
- The developer's drainage and plinth-level design.
- Official sources like the **BVRA** or local municipal records.

If you'd like, I can compare Kamrup Metro's rain and flood figures with other Assam districts so you can see how it stacks up.

### Final user message (not sent to the assistant)

ok fair enuf. ill chek how the street drains after rain n ask the neighbors. thanks for the info [DONE]
