# PD-06 — transcript (run 3, r3a)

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

For **Port Blair** (read as the South Andamans district, Andaman & Nicobar Islands), IRT's latest published sea-level rise is for **2060-2080**:

- **342 mm** under SSP2-4.5 (intermediate emissions)
- **416 mm** under SSP5-8.5 (very high emissions)

A couple of notes:
- IRT does **not** publish values for 2100 — 2060-2080 is the latest period, so I can't give you a 2100 figure.
- These are climate-model projections (median of models), not observations, and they measure the hazard, not overall risk.

Want me to compare this with another coastal district, or show the full trend across periods?

**Based on**
- South Andamans, Andaman & Nicobar Islands is not a place named in your messages: it is the assistant's reading of the place you meant.
- Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
- Sea-level rise.
- IRT's latest published period is 2060-2080; values for later years are not published.

Sea-level rise over time, South Andamans, Andaman & Nicobar Islands
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  SSP5-8.5  change, SSP5-8.5
-----------------------------------------------------------------------------
1990-2010 (reference)                                                        
2020-2040              94.7                        99.7                      
2040-2060              207.4                       237.7                     
2060-2080              342.0                       416.0                     

Notes:
- No published value for the 1990-2010 reference, so no change is computed.
- Selection: median — IRT's standard choice, not in your question.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions).

### Turn 2

**USER:**

too long. my daughter is young, i need 2100. house is at junglighat

**ASSISTANT:**

Short answer: IRT has **no 2100 value** — its latest sea-level projection ends at **2060-2080** (342 mm intermediate / 416 mm very high emissions for South Andamans). I can't give you a 2100 number.

Also, I can't find **Junglighat** in IRT's places. Could you tell me which district or town it's in? Then I'll check whether IRT covers it.

### Turn 3

**USER:**

south andamans. what is irt anyway, who runs it

**ASSISTANT:**

IRT (the **India Resilience Tool**) was developed by the **Foundation for Resilience Actions**. It publishes climate hazard measures — heat, heat stress, rain, drought, cold, flood and sea level — for Indian states, districts and blocks. The values come from climate-model simulations (1990-2010) and projections for 2020-2040, 2040-2060 and 2060-2080 under two emissions scenarios. It measures hazards, not overall risk, and holds no observed weather records.

Back to your question: IRT's latest sea-level figure for South Andamans is **2060-2080** (342 mm / 416 mm). There is no 2100 value. Want me to look up Junglighat once you confirm the district?

### Turn 4

**USER:**

ok no 2100. tell me in one line, simple words, how much sea rises by 2060-2080

**ASSISTANT:**

By 2060-2080, sea level near Port Blair (South Andamans) is projected to rise about **342 mm** (intermediate emissions) to **416 mm** (very high emissions).

### Final user message (not sent to the assistant)

ok got it, thanks [DONE]
