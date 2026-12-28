# PD-06 — transcript (run 8, r8b)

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

I can't give a 2100 figure: IRT's sea-level projections stop at 2070 (the last period is 2060–2080), and Port Blair isn't a published district or block name in IRT.

Two things I'd need from you:
1. Which district or block (taluka/tehsil) you mean — Port Blair is in the South Andaman district, but please confirm.
2. Whether 2070 (the latest IRT value) would be useful instead of 2100.

Want me to pull the sea-level rise for South Andaman through 2070?

**Based on**
- Source: IRT's Technical Guidance Note, §2.2, §2.5, §5.6, A.7 (irt.resilience.org.in/technical-documentation)

### Turn 2

**USER:**

south andaman yes. house is in junglighat. but i need 2100, my daughter is young. cant u give it?

**ASSISTANT:**

I understand why you're asking, and I'm sorry — but I can't give a 2100 number. IRT does not publish any years after 2080, and it also doesn't publish values below block level, so I can't speak for Junglighat specifically. (IRT's Technical Guidance Note, §1, §2.2)

What I can do: show South Andaman's sea-level rise through 2070, the latest IRT publishes. Want me to pull that?

**Based on**
- Source: IRT's Technical Guidance Note, §1, §2.2 (irt.resilience.org.in/technical-documentation)

### Turn 3

**USER:**

ok show. what is irt anyway, who runs it

**ASSISTANT:**

**South Andamans sea-level rise** (Andaman & Nicobar Islands), median of the climate models:

| Period | Emissions | Rise from 1995–2014 |
|---|---|---|
| 2040–2060 | intermediate (SSP2-4.5) | 207.4 mm |

Each value is already the rise from the 1995–2014 average, so it isn't compared with 1990–2010. IRT's standard choice (2040–2060, intermediate emissions) is shown; ask if you want the very-high-emissions path or the 2060–2080 period.

**About IRT:** The India Resilience Tool (IRT) was developed in-house by the Foundation for Resilience Actions (FRA) and launched on 9 December 2026 at the Climate Conclave session of Invest Telangana by the Deputy Chief Minister of Telangana, Shri Mallu Bhatti Vikramarka. It shows how climate hazards may change across India, for every state and union territory (36), district (784) and block (7,137), publishing 60 measures of heat, humid heat (heat and humidity together) and heat stress at work, cold, rain, drought, river flooding and sea level.

**Based on**
- South Andamans, Andaman & Nicobar Islands is not a place named in your messages: it is the assistant's reading of the place you meant.
- No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

Headline climate hazards for South Andamans, Andaman & Nicobar Islands
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard            metric                                                 units  reference  future  change  note                                                                                                                                             
------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Daytime heat      Days at or above 35 °C                                 days   0.0        0.0     0.0                                                                                                                                                      
Night-time heat   Hot nights above 25 °C                                 days   112.9      162.8   49.9                                                                                                                                                     
Humid heat        Highest wet-bulb temperature of the year (humid heat)  °C     26.4       27.4    1.0                                                                                                                                                      
Extreme rainfall  Wettest five days of the year                          mm     148.0      155.2   7.2                                                                                                                                                      
Drought           Longest dry spell                                      days   40.7       42.0    1.3                                                                                                                                                      
Cold              Cold nights (10 °C or below)                           days   0.0        0.0     0.0                                                                                                                                                      
River flooding    Share of area flooded in a 1-in-100-year river flood   %                 0.0             present-day snapshot                                                                                                                             
Sea level         Sea-level rise                                         mm                207.4           Sea-level rise is published only as projections: each value is already the rise from the 1995–2014 average, so it is not compared with 1990–2010.

Headline climate hazards for South Andamans, Andaman & Nicobar Islands: 1990-2010 and 2040-2060

Daytime heat: Days at or above 35 °C (days)
  1990-2010  ████████████████ 0.0 days
  2040-2060  ████████████████ 0.0 days

Night-time heat: Hot nights above 25 °C (days)
  1990-2010  ███████████▏     112.9 days
  2040-2060  ████████████████ 162.8 days

Humid heat: Highest wet-bulb temperature of the year (humid heat) (°C)
  1990-2010  ███████████████▍ 26.4 °C
  2040-2060  ████████████████ 27.4 °C

Extreme rainfall: Wettest five days of the year (mm)
  1990-2010  ███████████████▎ 148.0 mm
  2040-2060  ████████████████ 155.2 mm

Drought: Longest dry spell (days)
  1990-2010  ███████████████▌ 40.7 days
  2040-2060  ████████████████ 42.0 days

Cold: Cold nights (10 °C or below) (days)
  1990-2010  ████████████████ 0.0 days
  2040-2060  ████████████████ 0.0 days
Scenario: intermediate emissions (SSP2-4.5).
Each value is the median of the climate models.
Model estimates, not observations.
Each hazard has its own scale; compare the bars within a hazard, not across hazards.
Not drawn (no 1990-2010 and future pair): River flooding, Sea level.

Notes:
- Outdoor heat stress: no value is published here because the reference data used to correct this measure does not cover enough of this area (it has no values over the sea).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 4

**USER:**

too long. u said upto 2070. just sea level for that, one line

**ASSISTANT:**

South Andamans sea-level rise by 2060–2080: **342.0 mm** above the 1995–2014 average (intermediate emissions, median of models).

**Based on**
- South Andamans, Andaman & Nicobar Islands is not a place named in your messages: it is the assistant's reading of the place you meant.
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

Headline climate hazards for South Andamans, Andaman & Nicobar Islands
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard            metric                                                 units  reference  future  change  note                                                                                                                                             
------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Daytime heat      Days at or above 35 °C                                 days   0.0        0.0     0.0                                                                                                                                                      
Night-time heat   Hot nights above 25 °C                                 days   112.9      191.9   79.0                                                                                                                                                     
Humid heat        Highest wet-bulb temperature of the year (humid heat)  °C     26.4       27.7    1.3                                                                                                                                                      
Extreme rainfall  Wettest five days of the year                          mm     148.0      158.0   10.0                                                                                                                                                     
Drought           Longest dry spell                                      days   40.7       40.6    -0.1                                                                                                                                                     
Cold              Cold nights (10 °C or below)                           days   0.0        0.0     0.0                                                                                                                                                      
River flooding    Share of area flooded in a 1-in-100-year river flood   %                 0.0             present-day snapshot                                                                                                                             
Sea level         Sea-level rise                                         mm                342.0           Sea-level rise is published only as projections: each value is already the rise from the 1995–2014 average, so it is not compared with 1990–2010.

Headline climate hazards for South Andamans, Andaman & Nicobar Islands: 1990-2010 and 2060-2080

Daytime heat: Days at or above 35 °C (days)
  1990-2010  ████████████████ 0.0 days
  2060-2080  ████████████████ 0.0 days

Night-time heat: Hot nights above 25 °C (days)
  1990-2010  █████████▍       112.9 days
  2060-2080  ████████████████ 191.9 days

Humid heat: Highest wet-bulb temperature of the year (humid heat) (°C)
  1990-2010  ███████████████▎ 26.4 °C
  2060-2080  ████████████████ 27.7 °C

Extreme rainfall: Wettest five days of the year (mm)
  1990-2010  ███████████████  148.0 mm
  2060-2080  ████████████████ 158.0 mm

Drought: Longest dry spell (days)
  1990-2010  ████████████████ 40.7 days
  2060-2080  ████████████████ 40.6 days

Cold: Cold nights (10 °C or below) (days)
  1990-2010  ████████████████ 0.0 days
  2060-2080  ████████████████ 0.0 days
Scenario: intermediate emissions (SSP2-4.5).
Each value is the median of the climate models.
Model estimates, not observations.
Each hazard has its own scale; compare the bars within a hazard, not across hazards.
Not drawn (no 1990-2010 and future pair): River flooding, Sea level.

Notes:
- Outdoor heat stress: no value is published here because the reference data used to correct this measure does not cover enough of this area (it has no values over the sea).; Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.; Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2060-2080 — from your question; median — IRT's standard choice, not in your question.; Values are estimates from a set of global climate models (CMIP6), not observed records. (method and data on request)

### Final user message (not sent to the assistant)

ok got it, 342 mm by 2060-2080 for south andaman, not 2100. thanks

[DONE]
