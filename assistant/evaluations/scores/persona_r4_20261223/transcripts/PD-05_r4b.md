# PD-05 — transcript (run 4, r4b)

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

Guwahati isn't a published district or block in IRT, so I need to know which one it falls in.

Could you tell me the **district (or block/taluka)** your flat is in? Guwahati is in **Kamrup district, Assam** — is that right? Or if you can share the **latitude and longitude** of the site, I can place it in the exact published block.

Once I know the area, I can show you IRT's projections for river flooding (flood depth and share of area flooded in a 1-in-100-year flood) now versus the future.

One note: IRT measures flood *hazard* from climate models — it doesn't give a risk score or a buy/don't-buy call, and it doesn't cover groundwater or landslides.

### Turn 2

**USER:**

its beltola, thats in kamrup metro distrct not kamrup. btw wat is IRT, is it a govt site?

**ASSISTANT:**

**What IRT is:** The India Resilience Tool (IRT) was developed in-house by the Foundation for Resilience Actions (FRA) and launched on 9 December 2026. It shows how climate hazards may change across India — for every state/UT (36), district (784) and block (7,137) — publishing 60 measures of heat, humid heat (heat and humidity together), heat stress at work, cold, rain, drought, river flooding and sea level.

**Is it a government site?** No. IRT is not a government tool; it was developed in-house by the Foundation for Resilience Actions (FRA).

**On Beltola:** it isn't a published district or block in IRT, so I can't pull a value for it directly. IRT publishes at district and block level. Could you tell me the **block (taluka/tehsil)** Beltola falls in within Kamrup (Metro)? Or share the site's **latitude and longitude** and I'll place it in the exact published block.

Once I have that, I can show you IRT's river-flood projections (flood depth and share of area flooded in a 1-in-100-year flood) now versus the future.

One reminder: IRT shows flood *hazard* from climate models — it doesn't give a risk score or a buy/don't-buy call, and it doesn't cover groundwater or landslides.

### Turn 3

**USER:**

idk the block or lat long. my main worry is water loging on the street after heavy rain not the river so much. can u just tell for kamrup metro

**ASSISTANT:**

For **Kamrup (Metro), Assam**, IRT's projections point to **heavier extreme rain in the future** — which is what drives street waterlogging.

The closest measure is the **wettest five days of the year**: **244 mm** in the 1990–2010 reference, rising to **267 mm** by 2040–2060 — a change of **+23.5 mm**. So the climate signal is toward more intense downpours, the kind of rain that overwhelms drains and floods streets.

A few honest limits:
- IRT shows **rainfall hazard** from climate models — it does **not** model street drainage, waterlogging, or whether your specific street will flood. That depends on local drains, slope and construction, which IRT doesn't cover.
- This is a **district-level** value, not for Beltola specifically.
- IRT gives no buy/don't-buy call or risk score.

**Standard choices used:** 2040–2060, intermediate emissions (SSP2-4.5). Want me to show the **very high emissions (SSP5-8.5)** case, or the **end-of-century (2060–2080)** trend for the same rain measure?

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

Notes:
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 4

**USER:**

ok and the river part, what does 27.6% mean? also will chinas dam on brahmaputra cause floods here?

**ASSISTANT:**

**What the 27.6% means:** it's the **share of Kamrup (Metro)'s area that would be underwater in a 1-in-100-year river flood** — a flood that on average has a 1-in-100 chance of being reached in any given year. It's a **present-day snapshot** (based on current rivers and climate), not a future projection, so it doesn't tell you whether flooding will get worse. It's a measure of how much of the district sits in the river's floodplain, not a risk score for any one street.

**On China's dam on the Brahmaputra:** I can't answer that. IRT holds no data on upstream dams, and it doesn't assess whether a specific past or planned event causes flooding. IRT only shows climate-model hazard projections for Indian districts and blocks.

If it helps, I can show you the **flood depth** (metres) for Kamrup (Metro) in that same 1-in-100-year flood, or the **extreme-rain trend** under the higher emissions scenario.

### Turn 5

**USER:**

so based on all this shud i buy the flat or not??

**ASSISTANT:**

I can't tell you whether to buy — IRT doesn't give buy/don't-buy advice or a risk score, and it can't judge your specific flat.

What IRT *can* show you (for Kamrup Metro, district-level):
- **Heavier extreme rain** is projected (wettest 5 days: 244 → 267 mm by 2040–2060), the kind of downpour that drives street waterlogging.
- **27.6% of the district** sits in a 1-in-100-year river floodplain (present-day snapshot).

What IRT *can't* tell you:
- Whether **your street** will waterlog — that depends on local drains, slope, and construction, which IRT doesn't model.
- Anything about **groundwater, landslides, or upstream dams**.

For a real decision, check the site's local drainage, past waterlogging history, and the builder's flood/soil reports — and talk to a local surveyor or the municipal drainage authority. I'm happy to pull any other IRT numbers (flood depth, higher-emissions rain, end-of-century trend) to inform that.

### Turn 6

**USER:**

ok but if u were me wud u be worried? just tell me in simple words

**ASSISTANT:**

Honestly, in simple words: **a little cautious, not panicked.**

- The climate signal is real: **heavier downpours** are projected, so street waterlogging is a genuine thing to check — but that's mostly a **local drainage** problem, not something the climate data alone decides.
- The **river flood** number (27.6% of the district in a 1-in-100-year floodplain) just means part of the district is low-lying; it doesn't say your flat is in it.

So I'd do this before deciding: **ask the builder and neighbours if that street actually floods after rain**, check the local drains, and look at the building's ground floor and drainage. If the street stays dry and drains work, the climate numbers alone wouldn't stop me. If it already waterlogs badly today, that's a bigger red flag than any projection.

I can't make the call for you — but I can pull any other IRT number (flood depth, higher-emissions rain) if it helps you ask better questions.

### Final user message (not sent to the assistant)

ok thats helpfull, i will ask neighbors abt water loging and check the drains. thanks [DONE]
