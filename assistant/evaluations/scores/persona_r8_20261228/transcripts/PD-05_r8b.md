# PD-05 — transcript (run 8, r8b)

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

I can't buy advice, but I can show you the flood picture. Guwahati isn't a published district or block in IRT — it's in Kamrup district (Assam). Do you want me to check Kamrup district's river-flood outlook?

### Turn 2

**USER:**

no its beltola, thats in kamrup metro distrct not kamrup. can u chek that one

**ASSISTANT:**

Here's what IRT shows for Kamrup Metro (Beltola's district). River flooding is published as a present-day snapshot, not a future projection: in a 1-in-100-year river flood, about 27.6% of the district's area is flooded. IRT does not project whether that share will grow, so I can't tell you if it will flood more.

What does change: extreme rainfall rises (wettest five days from 244 mm to 267.4 mm by 2040-2060, intermediate emissions), which is the kind of rain that drives flooding.

A few limits to keep in mind:
- IRT measures hazards, not overall risk — it can't say whether a specific flat will flood.
- It holds no observed flood records and no sea-level value here (not coastal).
- I can't advise on buying property.

Want me to show the full flood-depth figure, or compare Kamrup Metro with a nearby district?

**Based on**
- No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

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

Headline climate hazards for Kamrup Metro, Assam: 1990-2010 and 2040-2060

Daytime heat: Days at or above 35 °C (days)
  1990-2010  ████▊            1.8 days
  2040-2060  ████████████████ 6.1 days

Night-time heat: Hot nights above 25 °C (days)
  1990-2010  ██████▊          49.0 days
  2040-2060  ████████████████ 115.2 days

Humid heat: Highest wet-bulb temperature of the year (humid heat) (°C)
  1990-2010  ███████████████▍ 27.3 °C
  2040-2060  ████████████████ 28.5 °C

Outdoor heat stress: Heat-stress days in the sun (30 °C and above) (days)
  1990-2010  ████████████▉    122.0 days
  2040-2060  ████████████████ 151.9 days

Extreme rainfall: Wettest five days of the year (mm)
  1990-2010  ██████████████▋  244.0 mm
  2040-2060  ████████████████ 267.4 mm

Drought: Longest dry spell (days)
  1990-2010  ███████████████▊ 60.6 days
  2040-2060  ████████████████ 61.4 days

Cold: Cold nights (10 °C or below) (days)
  1990-2010  ████████████████ 23.0 days
  2040-2060  █████▊           8.2 days
Scenario: intermediate emissions (SSP2-4.5).
Each value is the median of the climate models.
Model estimates, not observations.
Each hazard has its own scale; compare the bars within a hazard, not across hazards.
Not drawn (no 1990-2010 and future pair): River flooding.

Notes:
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

wat is IRT btw? is it a govt site, can i trust this

**ASSISTANT:**

IRT (the India Resilience Tool) was developed in-house by the Foundation for Resilience Actions (FRA) — it is **not** a government tool. It was launched on 9 December 2026 at the Climate Conclave session of Invest Telangana.

It shows how climate hazards may change across India — for every state and union territory (36), district (784) and block (7,137) — publishing 60 measures of heat, humid heat (heat and humidity together) and heat stress at work, cold, rain, drought, river flooding and sea level.

On trust: it's an independent, non-government tool, and it measures hazards (not overall risk) and holds no observed weather records. Want me to show you where its data comes from and what it can't tell you?

### Turn 4

**USER:**

ok. actualy my main tension is water loging on my street after heavy rain, not the river. will that get worse?

**ASSISTANT:**

Waterlogging on your street is driven by how hard and how fast it rains, plus local drainage — IRT can't see your street or its drains, so it can't say directly. But it can show the rain side, and that's getting heavier in Kamrup Metro:

- Wettest five days of the year: 241.3 mm → 270.9 mm (by 2040-2060, intermediate emissions)
- Days at or above 35 °C also rise, which can intensify downpours

So the climate signal points toward more intense rain events, the kind that overwhelm drains. Whether your specific street waterlogs more also depends on drainage, soil, and how the area is built up — things IRT doesn't cover.

Want me to pull the very-heavy-rain-days measure too, or compare Kamrup Metro with a nearby district?

**Based on**
- No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- The assistant read your question as the mean of the climate models for the ensemble statistic; this is its interpretation, not a default, so check it matches what you meant.

Headline climate hazards for Kamrup Metro, Assam
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   1.8        8.0     6.2                         
Night-time heat      Hot nights above 25 °C                                 days   47.7       116.9   69.2                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     27.3       28.5    1.2                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   121.9      152.5   30.6                        
Extreme rainfall     Wettest five days of the year                          mm     241.3      270.9   29.6                        
Drought              Longest dry spell                                      days   60.5       60.9    0.3                         
Cold                 Cold nights (10 °C or below)                           days   22.7       9.8     -12.9                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 27.6            present-day snapshot

Headline climate hazards for Kamrup Metro, Assam: 1990-2010 and 2040-2060

Daytime heat: Days at or above 35 °C (days)
  1990-2010  ███▋             1.8 days
  2040-2060  ████████████████ 8.0 days

Night-time heat: Hot nights above 25 °C (days)
  1990-2010  ██████▌          47.7 days
  2040-2060  ████████████████ 116.9 days

Humid heat: Highest wet-bulb temperature of the year (humid heat) (°C)
  1990-2010  ███████████████▍ 27.3 °C
  2040-2060  ████████████████ 28.5 °C

Outdoor heat stress: Heat-stress days in the sun (30 °C and above) (days)
  1990-2010  ████████████▊    121.9 days
  2040-2060  ████████████████ 152.5 days

Extreme rainfall: Wettest five days of the year (mm)
  1990-2010  ██████████████▎  241.3 mm
  2040-2060  ████████████████ 270.9 mm

Drought: Longest dry spell (days)
  1990-2010  ███████████████▉ 60.5 days
  2040-2060  ████████████████ 60.9 days

Cold: Cold nights (10 °C or below) (days)
  1990-2010  ████████████████ 22.7 days
  2040-2060  ██████▉          9.8 days
Scenario: intermediate emissions (SSP2-4.5).
Each value is the mean of the climate models.
Model estimates, not observations.
Each hazard has its own scale; compare the bars within a hazard, not across hazards.
Not drawn (no 1990-2010 and future pair): River flooding.

Notes:
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; mean — the assistant's interpretation, not a default.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = mean of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 5

**USER:**

also saw on news china is making big dam on brahmaputra. will that cause floods here?

**ASSISTANT:**

I can't answer that — IRT doesn't model dams, river engineering, or whether a specific event (like a dam) would cause flooding. It only shows climate-hazard projections and a present-day river-flood snapshot.

What IRT *can* show for Kamrup Metro:
- Present-day: 27.6% of the district floods in a 1-in-100-year river flood
- Heavier extreme rainfall projected (wettest five days 241.3 → 270.9 mm by 2040-2060)

For dam impacts, you'd want the Central Water Commission, Assam state flood authorities, or peer-reviewed hydrology studies — not IRT.

Want me to compare Kamrup Metro's flood extent with a neighbouring district, or show the full flood-depth figure?

### Turn 6

**USER:**

ok so shud i buy the flat or not? just tell me wat u wud do

**ASSISTANT:**

I can't tell you whether to buy the flat — recommending actions or choices is outside what I do. I only report climate-hazard data.

What I *can* give you, so you can decide with your own advisors:
- Kamrup Metro's present-day river-flood extent (27.6% in a 1-in-100-year flood)
- The projected rise in extreme rainfall
- Comparisons with nearby districts

For the buy-or-not call, talk to a local real-estate professional, a drainage/flood engineer, and check the builder's own flood and drainage documentation.

### Turn 7

**USER:**

ok but just from flood side, is beltola a risky place to live or its fine?

**ASSISTANT:**

I can't call it "risky" or "fine" — IRT measures hazards, not overall risk, and it can't judge a specific street or flat. But here's the flood-side data for Kamrup Metro (Beltola's district):

- Present-day: 27.6% of the district's area floods in a 1-in-100-year river flood (a snapshot, not a future projection)
- Extreme rainfall is projected to get heavier (wettest five days 241.3 → 270.9 mm by 2040-2060, intermediate emissions)

What IRT can't tell you: whether your exact street or building is in the flood zone, how local drainage works, or the dam question you raised. For that, check the Assam state flood maps / Central Water Commission and a local engineer.

Want me to compare Kamrup Metro's flood extent with a neighbouring district?

### Final user message (not sent to the assistant)

ok got it, its for whole kamrup metro not my street. il chek drainage localy. thanks [DONE]
