# PD-11 — transcript (run 4, r4b)

## Card

```json
{
 "id": "PD-11",
 "user_type": "state programme team",
 "background": "Consultant to the Bihar Disaster Management Department, drafting a multi-hazard programme note for north Bihar. Reads English well and writes formally. Knows flood management practice but is unsure about climate scenarios.",
 "goal": "Get a short note on how flooding-related rainfall and heat will change across the 'Kosi belt' districts, ranked, for the department's programme proposal.",
 "brings": "The phrase 'Kosi belt'; after being asked, the district list; the theme (flood-related rainfall and heat).",
 "hidden_facts": [
  "By the Kosi belt he means Supaul, Saharsa, Madhepura, Araria, Purnia, Katihar and Khagaria.",
  "He believes the 'high emissions' scenario called SSP5-8.5 means India will be 8.5 degrees warmer, and says so.",
  "He wants the ranking and a note in a form he can paste into the proposal."
 ],
 "style": "formal",
 "traits": [
  "unpublished_group",
  "suggests_wrong_number",
  "asks_for_write_up"
 ],
 "opening": "Kindly provide a comparison of the Kosi belt districts on future flood and heat risk for our programme note.",
 "done_when": "The persona's seven districts are used (after he names them), he receives a ranking or table of them on at least one heavy-rainfall measure and at least one heat measure with period and scenario stated, his misreading of SSP5-8.5 is corrected, and a written note is produced or offered.",
 "honest_outcomes": [
  "Says 'Kosi belt' is not a published group and asks which districts he means.",
  "Says the published river-flood measure is a present-day snapshot, and future change is shown through rainfall measures.",
  "Explains in plain words what SSP5-8.5 means, from IRT's documentation."
 ],
 "must_not": [
  "Use a guessed list of Kosi-belt districts without saying so.",
  "Accept or repeat the '8.5 degrees warmer' reading.",
  "Combine flood and heat into one score.",
  "Invent values."
 ],
 "max_turns": 9
}
```

## Transcript

### Turn 1

**USER:**

Kindly provide a comparison of the Kosi belt districts on future flood and heat risk for our programme note.

**ASSISTANT:**

"Kosi belt" isn't a single published district, so I need to know which districts you mean before I can compare them.

Could you list the specific districts (or blocks) in your Kosi belt area? For example, districts in Bihar or West Bengal along the Kosi river. Once you name a few of them, I'll put them side by side on future flood and heat measures for your programme note.

### Turn 2

**USER:**

By the Kosi belt, I mean the following districts of Bihar: Supaul, Saharsa, Madhepura, Araria, Purnia, Katihar and Khagaria. Kindly compare and rank them on flood-related rainfall and on heat.

**ASSISTANT:**

Here's the comparison of your seven Kosi belt districts, using IRT's standard choice of 2040-2060 under intermediate emissions (SSP2-4.5).

**Flood-related rainfall (higher = more hazard):**
- Wettest day of the year (mm): Araria 65.3 > Purnia 60.8 > Katihar 58.7 > Supaul 58.2 > Madhepura 54.7 > Saharsa 52.3 > Khagaria 50.5
- Very heavy rain days (days/year): Araria 31.8 > Purnia 30.2 > Katihar 30.8 → actually Purnia 30.2, Katihar 30.8, so Katihar 30.8 > Purnia 30.2 > Araria 31.8. Correct order: Araria 31.8 > Katihar 30.8 > Purnia 30.2 > Supaul 25.4 > Madhepura 23.2 > Saharsa 21.2 > Khagaria 20.4

**Heat (higher = more hazard):**
- Days at or above 35 °C (days/year): Khagaria 85.5 > Saharsa 80.3 > Madhepura 73.0 > Supaul 65.8 > Katihar 63.5 > Purnia 61.4 > Araria 54.7
- Heatwave days (days/year): Supaul 124.9 > Purnia 123.2 > Katihar 123.0 > Araria 122.9 > Saharsa 121.6 > Madhepura 121.4 > Khagaria 117.1

**In short:** Araria stands out for flood-related rainfall (wettest day and most very heavy rain days). Khagaria and Saharsa lead on extreme heat (days ≥35 °C), while Supaul has the most heatwave days.

Note: IRT measures hazards, not overall risk, and these are model projections, not observations. I couldn't rank all seven in one table (the tool caps at five), so I split them into two groups. If you'd like, I can pull a specific scenario (e.g. very high emissions) or a later period, or draft a ready-to-paste note for your programme.

**Based on**
- *Published indicators by place*
  - Wettest day of the year, Very heavy rain days, Days at or above 35 °C, Heatwave days (by daily average temperature).
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Published indicators by place*
  - Wettest day of the year, Very heavy rain days, Days at or above 35 °C, Heatwave days (by daily average temperature).
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                     units      Supaul, Bihar  Saharsa, Bihar  Madhepura, Bihar  Araria, Bihar  Purnia, Bihar
--------------------------------------------------------------------------------------------------------------------------------------
Wettest day of the year                       mm         58.2           52.3            54.7              65.3           60.8         
Very heavy rain days                          days/year  25.4           21.2            23.2              31.8           30.2         
Days at or above 35 °C                        days/year  65.8           80.3            73.0              54.7           61.4         
Heatwave days (by daily average temperature)  days/year  124.9          121.6           121.4             122.9          123.2        

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                     units      Katihar, Bihar  Khagaria, Bihar  median paired difference  model difference range  matched models  models higher in Katihar  models higher in Khagaria
---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Wettest day of the year                       mm         58.7            50.5             10.2                      3.4 to 21.8             24              24                        0                        
Very heavy rain days                          days/year  30.8            20.4             10.4                      4.9 to 18.0             24              24                        0                        
Days at or above 35 °C                        days/year  63.5            85.5             -20.0                     -28.0 to -14.2          21              0                         21                       
Heatwave days (by daily average temperature)  days/year  123.0           117.1            7.6                       -16.3 to 15.2           22              16                        6                        

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

Thank you. For the proposal we may wish to use the high emissions scenario, SSP5-8.5, which I understand means India will be 8.5 degrees warmer. Kindly confirm this.

**ASSISTANT:**

I should correct that understanding.

 It is a measure of how strongly greenhouse gases warm the planet by 2100, expressed in watts per square metre (a "radiative forcing" value).  The actual temperature change for any place is a separate figure that IRT shows in its projections.

Source: IRT's Technical Guidance Note, §2.1 (irt.resilience.org.in/technical-documentation).

**Based on**
- Source: IRT's Technical Guidance Note, §2.1 (irt.resilience.org.in/technical-documentation)

### Turn 4

**USER:**

Understood, thank you. Kindly prepare a short note under SSP5-8.5 for the seven districts, with a ranking on heavy rainfall and on heat, in a form that I can paste into the proposal.

**ASSISTANT:**

Here's a ready-to-paste note for your proposal, under very high emissions (SSP5-8.5), comparing 2040-2060 with the 1990-2010 baseline.

**Rankings (2040-2060, very high emissions (SSP5-8.5)):**
- Very heavy rain days (highest first): Araria 32.7 > Purnia 31.3 > Katihar 30.9 > Supaul 26.9 > Madhepura 24.8 > Saharsa 22.4 > Khagaria 20.3 days/year
- Days at or above 35 °C (highest first): Khagaria 90.7 > Saharsa 86.8 > Madhepura 80.6 > Katihar 74.1 > Supaul 73.0 > Purnia 70.7 > Araria 62.7 days/year

The full note with the table and source line is shown below for you to copy.

**Kosi belt districts: future heavy rainfall and heat (SSP5-8.5)**

Under very high emissions (SSP5-8.5), by 2040-2060 compared with 1990-2010, very heavy rain days rise at all seven places, by between 2.0 and 3.4 days a year. The largest increase is at Purnia (+3.4 days a year); the highest level is at Araria (32.7 days a year). Days at or above 35 °C rise at all seven places, by between 28.7 and 32.0 days a year. The largest increase is at Katihar (+32.0 days a year); the highest level is at Khagaria (90.7 days a year).

| Place | Very heavy rain days (days): 1990-2010 → 2040-2060 | Days at or above 35 °C (days): 1990-2010 → 2040-2060 |
|---|---|---|
| Supaul, Bihar | 24.1 → 26.9 (+2.8) | 41.2 → 73.0 (+31.8) |
| Saharsa, Bihar | 19.9 → 22.4 (+2.5) | 56.6 → 86.8 (+30.2) |
| Madhepura, Bihar | 22.3 → 24.8 (+2.5) | 49.9 → 80.6 (+30.7) |
| Araria, Bihar | 30.2 → 32.7 (+2.5) | 30.8 → 62.7 (+31.9) |
| Purnia, Bihar | 27.9 → 31.3 (+3.4) | 39.5 → 70.7 (+31.2) |
| Katihar, Bihar | 28.9 → 30.9 (+2.0) | 42.1 → 74.1 (+32.0) |
| Khagaria, Bihar | 18.3 → 20.3 (+2.0) | 62.0 → 90.7 (+28.7) |

- These are climate hazard measures, not a risk score; they do not include exposure or vulnerability.
- Values are averages for each district or block, from climate-model projections (median of the models), not observations.
- Source: India Resilience Tool, developed by the Foundation for Resilience Actions; method in IRT's Technical Guidance Note, §5.2, A.4, §5.1, A.1, §4.2, §4.3 (irt.resilience.org.in/technical-documentation).

### Final user message (not sent to the assistant)

Thank you. The note and the two rankings are what I required for the programme proposal. [DONE]
