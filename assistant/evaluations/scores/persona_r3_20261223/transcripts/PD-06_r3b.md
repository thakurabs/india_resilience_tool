# PD-06 — transcript (run 3, r3b)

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

IRT doesn't publish a value for 2100 — its latest period is **2060-2080**. For **South Andamans district** (where Port Blair lies), projected sea-level rise is:

- **2020-2040:** 94.7 mm (SSP2-4.5) / 99.7 mm (SSP5-8.5)
- **2040-2060:** 207.4 mm / 237.7 mm
- **2060-2080:** 342 mm / 416 mm

So by the end of the published range, roughly **342 mm under intermediate emissions** and **416 mm under very high emissions**.

A few notes:
- IRT has no 1990-2010 reference value for sea level, so these are absolute projected rises, not changes.
- These are climate-model medians, not observations.
- IRT measures the hazard (sea-level rise), not overall risk.

Want me to compare this with another coastal district?

**Based on**
- South Andamans, Andaman & Nicobar Islands is not a place named in your messages: it is the assistant's reading of the place you meant.
- Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
- Sea-level rise.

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

too long. i need 2100, my daughter is young. one line pls

**ASSISTANT:**

IRT's latest value is 2060-2080 (342–416 mm); it has no 2100 figure.

### Turn 3

**USER:**

what is irt? who is behind it

**ASSISTANT:**

IRT (the India Resilience Tool) was developed by the **Foundation for Resilience Actions**. It publishes climate hazard measures — heat, heat stress, rain, drought, cold, flood and sea level — for Indian states, districts and blocks, based on climate-model simulations for 1990-2010 and projections to 2060-2080 under two emissions scenarios. It measures hazards, not overall risk, and holds no observed weather records.

### Turn 4

**USER:**

my house is junglighat near shore. is that number for there? one line

**ASSISTANT:**

Junglighat isn't a published place in IRT, so I can't confirm that number applies there — the 342–416 mm figure is for the whole **South Andamans district**, not your specific spot.

### Final user message (not sent to the assistant)

ok so no 2100, district number only. thanks [SETTLED]
