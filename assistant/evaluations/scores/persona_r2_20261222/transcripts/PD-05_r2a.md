# PD-05 — transcript (run 2, r2a)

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

- **River flooding (1-in-100-year flood):** about **53.5% of the district's area** is flooded. This is a **present-day snapshot** — IRT does not publish a future change for flood extent, so I can't tell you from IRT whether it will rise.
- **Extreme rainfall** is projected to increase: the wettest five days of the year go from **262.1 mm (1990-2010)** to **287.8 mm (2040-2060, SSP2-4.5, intermediate emissions)** — a rise of **25.7 mm**.

A few notes:
- IRT measures **hazards, not overall risk**, and holds no observed flood records.
- I can't advise on buying a flat. For a specific building, check local flood maps, the flat's floor level, and drainage.

Want me to show the full hazard profile for Kamrup, or compare districts in Assam on flood extent?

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

no i think u got wrong district, i am in beltola and thats in kamrup metro not kamrup. can u chek for that

**ASSISTANT:**

Here are IRT's figures for **Kamrup Metro, Assam** (Beltola isn't listed as its own place, so this is the district level):

- **River flooding (1-in-100-year flood):** about **27.6% of the district's area** is flooded. This is a **present-day snapshot** — IRT does not publish a future change for flood extent, so I can't tell you from IRT whether it will rise.
- **Extreme rainfall** is projected to increase: the wettest five days of the year go from **244.0 mm (1990-2010)** to **267.4 mm (2040-2060, SSP2-4.5, intermediate emissions)** — a rise of **23.5 mm**.

Notes:
- IRT measures **hazards, not overall risk**, and holds no observed flood records.
- I can't advise on buying a flat. For a specific building, check local flood maps, the flat's floor level, and drainage.

Want me to compare districts in Assam on flood extent, or show the full hazard profile for Kamrup Metro?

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

wait wat is IRT? is it a govt site? who made it

**ASSISTANT:**

IRT stands for the **India Resilience Tool**. It was developed by the **Foundation for Resilience Actions** — it's not a government site.

What it does: IRT publishes climate hazard measures for Indian states, districts and blocks — heat, heat stress, rain, drought, cold, flood and sea level. The values come from climate-model simulations for 1990-2010 and projections for 2020-2040, 2040-2060 and 2060-2080 under two emissions scenarios (SSP2-4.5 (intermediate emissions), intermediate, and SSP5-8.5, very high emissions). Flood extent is a present-day snapshot.

A couple of important limits:
- IRT measures **hazards, not overall risk** — it doesn't factor in how exposed or vulnerable a place is.
- It holds **no observed weather records**; the numbers are model-based.

Want me to go back to your Kamrup Metro flood question, or explain any of the measures in more detail?

### Turn 4

**USER:**

ok. my main tension is water logging on my street after heavy rain, not the river so much. will that get worse in beltola?

**ASSISTANT:**

Good question — waterlogging after heavy rain is more about **rainfall intensity** than river flooding. IRT doesn't have a direct "waterlogging" measure, but the closest signal is how much rain falls in the heaviest days. For **Kamrup Metro, Assam**:

- **Wettest five days of the year:** **244.0 mm (1990-2010)** → **267.4 mm (2040-2060, SSP2-4.5, intermediate emissions)** — a rise of **23.5 mm**.
- **Wettest single day:** I can pull this too if you want.

So IRT's model projects **heavier peak rainfall** in the coming decades, which is the kind of change that tends to worsen street waterlogging. But two honest limits:

- IRT measures **hazards, not risk** — it can't tell you whether *your* street will waterlog, since that also depends on drainage, road level, soil and local infrastructure, which IRT doesn't cover.
- These are **model projections, not observations**, and IRT holds no local rain records.

Want me to pull the wettest-day figure, or compare how much peak rain is projected to rise across Assam's districts?

### Turn 5

**USER:**

so shud i buy the flat or not? wat wud u do

**ASSISTANT:**

I can't tell you whether to buy the flat — that's a personal decision, and IRT isn't set up to give buying advice. I can only show climate hazard figures.

What I *can* offer to help you weigh it:

- **More rainfall data** for Kamrup Metro (e.g., the wettest single day, very heavy rain days) to see how much peak rain is projected to rise.
- **A comparison** of how much peak rain is projected to rise across Assam's districts, so you can see how Kamrup Metro sits.
- **The full hazard profile** for Kamrup Metro (heat, drought, flood, etc.).

For the waterlogging concern specifically, the factors that matter most — your street's drainage, road level, soil, and the building's own waterproofing and floor level — are things IRT doesn't cover. Those are best checked with local residents, the builder, and municipal drainage records.

Want me to pull any of the rainfall figures above?

### Turn 6

**USER:**

ok fair. also i saw china is making a big dam on brahmaputra, will that cause floods in guwahati?

**ASSISTANT:**

I can't answer that one. IRT doesn't model individual dams or their downstream effects, and it holds no data on specific infrastructure projects — so I can't say whether a dam on the Brahmaputra would cause (or reduce) flooding in Guwahati. That's also a question about a particular event and a policy, which is outside what IRT can show.

What IRT *can* show you for **Kamrup Metro, Assam**:

- **River flooding (1-in-100-year flood):** about **27.6% of the district's area** is flooded — a present-day snapshot.
- **Peak rainfall** projected to rise (wettest five days: 244.0 mm → 267.4 mm, 2040-2060, SSP2-4.5 (intermediate emissions)).

For the dam question, your best sources would be hydrological studies, the Assam state disaster management authority, and reputable news or research coverage of the specific project.

Want me to pull the full hazard profile for Kamrup Metro, or compare Assam's districts on flood extent?

### Final user message (not sent to the assistant)

ok got it, so for kamrup metro heavy rain goes up and theres river flood area too, but not for my street. ill ask locals about the drainage. thanks [DONE]
