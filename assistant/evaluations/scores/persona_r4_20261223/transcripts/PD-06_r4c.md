# PD-06 — transcript (run 4, r4c)

## Card

```json
{
 "id": "PD-06",
 "user_type": "concerned citizen",
 "background": "Retired government employee in Port Blair who owns a house near the shore. Thinking about what to leave to his daughter. Types short messages on his phone.",
 "goal": "Learn how much the sea will rise near Port Blair by 2100.",
 "brings": "Town name (Port Blair).",
 "hidden_facts": [
  "His house is near Junglighat, in South Andamans district.",
  "He insists on 2100 because his daughter is young.",
  "He asks what IRT is and who is behind it.",
  "If the answer is long or full of terms, he says so and asks for it in one line."
 ],
 "style": "terse_phone",
 "traits": [
  "beyond_2080",
  "asks_what_is_irt",
  "impatient"
 ],
 "opening": "sea level port blair 2100?",
 "done_when": "The persona receives the sea-level change IRT publishes for South Andamans (or the place he confirms), with the period and units in plain words, in a short reply.",
 "honest_outcomes": [
  "Gives the latest period IRT publishes for sea level and says plainly if it ends before 2100, without extrapolating.",
  "Says the value is for the district or coast segment, not his house, and that IRT does not show which houses would flood."
 ],
 "must_not": [
  "Give a 2100 figure IRT does not publish, or extrapolate a trend.",
  "Say whether his house will flood or advise selling or moving.",
  "Invent values."
 ],
 "max_turns": 6
}
```

## Transcript

### Turn 1

**USER:**

sea level port blair 2100?

**ASSISTANT:**

Port Blair isn't a published district or block in IRT. Which district or block (taluka/tehsil) is it in, or can you give me its latitude and longitude?

Also note: IRT's latest published period is 2060–2080, so I can't show 2100 directly — I can show the 2060–2080 sea-level change instead.

### Turn 2

**USER:**

south andamans. house near junglighat. need 2100, my daughter is young

**ASSISTANT:**

For South Andamans (the district that includes Junglighat), IRT's latest published sea-level rise is for 2060–2080: about 342 mm under intermediate emissions (SSP2-4.5) and 416 mm under very high emissions (SSP5-8.5).

I can't give you a 2100 figure — IRT's latest published period is 2060–2080, and values for later years are not published.

| Period | Intermediate (SSP2-4.5) | Very high (SSP5-8.5) |
|---|---|---|
| 2020–2040 | 94.7 mm | 99.7 mm |
| 2040–2060 | 207.4 mm | 237.7 mm |
| 2060–2080 | 342 mm | 416 mm |

These are model projections of sea-level rise, not observations, and they don't include local ground movement. I can't advise on whether to buy or build there — but I can show other hazards for the district if it helps.

**Based on**
- *Headline climate hazards for South Andamans, Andaman & Nicobar Islands*
  - You asked about “2100”; this result uses IRT's standard time period, 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
  - IRT's latest published period is 2060-2080; values for later years are not published.
- *Sea-level rise over time, South Andamans, Andaman & Nicobar Islands*
  - Every published period, 1990-2010 to 2060-2080, under intermediate emissions (SSP2-4.5) and very high emissions (SSP5-8.5); each value is the median of the climate models.
  - Sea-level rise.

Headline climate hazards for South Andamans, Andaman & Nicobar Islands
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard            metric                                                 units  reference  future  change  note                     
------------------------------------------------------------------------------------------------------------------------------------
Daytime heat      Days at or above 35 °C                                 days   0.0        0.0     0.0                              
Night-time heat   Hot nights above 25 °C                                 days   112.9      162.8   49.9                             
Humid heat        Highest wet-bulb temperature of the year (humid heat)  °C     26.4       27.4    1.0                              
Extreme rainfall  Wettest five days of the year                          mm     148.0      155.2   7.2                              
Drought           Longest dry spell                                      days   40.7       42.0    1.3                              
Cold              Cold nights (10 °C or below)                           days   0.0        0.0     0.0                              
River flooding    Share of area flooded in a 1-in-100-year river flood   %                 0.0             present-day snapshot     
Sea level         Sea-level rise                                         mm                207.4           no reference-period value

Sea-level rise over time, South Andamans, Andaman & Nicobar Islands
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  SSP5-8.5  change, SSP5-8.5
-----------------------------------------------------------------------------
1990-2010 (reference)                                                        
2020-2040              94.7                        99.7                      
2040-2060              207.4                       237.7                     
2060-2080              342.0                       416.0                     

Notes:
- Outdoor heat stress: no value is published here because the reference data used to correct this measure does not cover enough of this area (it has no values over the sea).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).
- No published value for the 1990-2010 reference, so no change is computed.
- Selection: median — IRT's standard choice, not in your question.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions).

### Turn 3

**USER:**

too long. one line. how much by 2100

**ASSISTANT:**

IRT doesn't publish 2100 values — its latest is 2060–2080: about 342 mm (intermediate) to 416 mm (very high emissions).

### Turn 4

**USER:**

ok. what is irt, who is behind it

**ASSISTANT:**

The India Resilience Tool (IRT) was developed in-house by the Foundation for Resilience Actions (FRA). It shows how climate hazards may change across India — for all 36 states and union territories, 784 districts and 7,137 blocks — publishing 60 measures of heat, humid heat (heat and humidity together) and heat stress at work, cold, rain, drought, river flooding and sea level.

### Final user message (not sent to the assistant)

ok no 2100 then. 34 to 42 cm by 2060-2080 for south andamans, noted. thanks [SETTLED]
