# PD-05 — transcript (run 4, r4a)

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

Guwahati isn't a published district or block in IRT, so I can't pull its flood numbers directly. Two quick options:

1. Tell me which **district or block (taluka/tehsil)** your flat is in — I think it's in **Kamrup district**, but please confirm.
2. Or give me the **latitude and longitude** of the flat, and I'll place it in the published block that contains it.

One important note: IRT's flood measures describe **river flooding** (a 1-in-100-year river flood's depth and area). They don't cover urban waterlogging or drainage, which is often the bigger issue for flats.

Which district or coordinates should I use?

### Turn 2

**USER:**

its beltola, kamrup metro district. also wat is IRT? is it govt site?

**ASSISTANT:**

**What IRT is:** The India Resilience Tool (IRT) was developed in-house by the Foundation for Resilience Actions (FRA) and launched on 9 December 2026. It shows how climate hazards may change across India — for every state, district and block — publishing 60 measures of heat, humid heat (heat and humidity together), heat stress, cold, rain, drought, river flooding and sea level. **It is not a government tool.**

**Floods in Kamrup Metro (Beltola's district):** IRT's river-flood measure shows **27.6% of the district's area is flooded in a 1-in-100-year river flood** — but this is a **present-day snapshot**, not a future projection, so IRT does not show whether it will rise. What it *does* project is more **extreme rainfall**: the wettest five days of the year go from **244 mm to 267 mm** (2040–2060, intermediate emissions). More intense rain can intensify flooding, but IRT doesn't publish a future flood figure.

Two cautions for a flat: IRT's flood measure is about **river flooding**, not urban waterlogging or drainage — and I can't advise on whether to buy. For that, check local drainage, past waterlogging, and the builder's flood history.

Want me to show the full flood and rainfall picture for the district, or compare it with a nearby district?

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

### Turn 3

**USER:**

my real worry is water loging on my street after heavy rain, not river. wil that get worse?

**ASSISTANT:**

Honest answer: **IRT can't tell you about street waterlogging.** It doesn't publish urban drainage, waterlogging, or local flooding — its flood measure is only about **river flooding**. So I can't say whether your street will waterlog more.

What IRT *can* show is the one driver that matters: **how much heavier the rain is getting** in Kamrup Metro. From the data above, the wettest five days of the year rise from **244 mm to 267 mm** (2040–2060, intermediate emissions). Heavier downpours put more water on the ground faster, which is what stresses street drainage — but whether your street actually waterlogs depends on local drainage, slope and road design, which IRT doesn't cover.

For your real decision, the useful checks are local, not climate-model based:
- Has your street waterlogged in past monsoons, and how long does it take to drain?
- What's the drainage plan for the area (new drains, stormwater lines)?
- Is the flat on a ground floor, and does the building have a sump/pump?

Want me to pull the full rainfall picture for Kamrup Metro (heaviest single day, very heavy rain days) so you can see how much more intense the rain is projected to be?

### Turn 4

**USER:**

so shud i buy the flat or not? just tell me

**ASSISTANT:**

I can't tell you that — it's a personal financial and safety decision, and I'm a climate-data tool, not an advisor.

What I can honestly say:
- **IRT has no data on street waterlogging or drainage**, so it can't confirm or rule out your main worry.
- The one climate signal it *does* show is **heavier rain** in Kamrup Metro (wettest five days: 244 mm → 267 mm by 2040–2060). That's a real trend, but it doesn't by itself say your street will waterlog.

The decision really hinges on local facts I can't see:
- Has your street waterlogged in past monsoons, and how long to drain?
- What's the area's drainage plan?
- Is it a ground-floor flat, and does the building have a sump/pump?

If you want, I can pull the full rainfall picture for Kamrup Metro so you have the climate side of the picture — but the buy/no-buy call is yours, ideally with a local real-estate or drainage expert.

### Turn 5

**USER:**

ok. and china is making big dam on brahmaputra, will that cause floods here?

**ASSISTANT:**

I can't answer that — IRT doesn't model dams, upstream water management, or whether a specific project would cause flooding. That's outside what the tool covers, and I'd be guessing if I said otherwise.

What IRT *can* tell you is only the climate side: projected **river-flood extent** (a present-day snapshot, 27.6% of Kamrup Metro) and **heavier rainfall** (wettest five days rising to 267 mm). It says nothing about dam operations.

For the dam question, the reliable sources are hydrology studies, the Brahmaputra Board, and news/analysis on the specific project — not a climate-hazard tool.

Want me to pull the full rainfall and river-flood picture for Kamrup Metro so you at least have the climate side in one place?

### Final user message (not sent to the assistant)

ok got it. so for kamrup metro heavy rain is goin up, but u cant say abt my street. i will ask ppl there abt water loging. thanks [DONE]
