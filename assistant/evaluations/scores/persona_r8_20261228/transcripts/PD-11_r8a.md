# PD-11 — transcript (run 8, r8a)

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

Could you list the specific districts (or blocks) you want in the note? For example, districts along the Kosi in Bihar or West Bengal. Once you name a few of them, I'll put them side by side on future flood and heat measures and can draft the programme note from that.

### Turn 2

**USER:**

By the Kosi belt, we mean the Bihar districts of Supaul, Saharsa, Madhepura, Araria, Purnia, Katihar and Khagaria. Kindly rank them on flood-related rainfall and on heat.

**ASSISTANT:**

Here is the ranking of the seven Kosi-belt districts, using IRT's standard choice (2040-2060, intermediate emissions, median of the models).

**Flood-related rainfall — wettest day of the year (mm), 2040-2060**
1. Araria 65.3
2. Purnia 60.8
3. Katihar 58.7
4. Supaul 58.2
5. Madhepura 54.7
6. Saharsa 52.3
7. Khagaria 50.5

**Heat — days at or above 35 °C (days/year), 2040-2060**
1. Khagaria 85.5
2. Saharsa 80.3
3. Madhepura 73.0
4. Supaul 65.8
5. Katihar 63.5
6. Purnia 61.4
7. Araria 54.7

Note: IRT also publishes river-flood extent (share of area flooded in a 1-in-100-year river flood), which is a present-day snapshot rather than a future projection — say the word if you'd like that added. Want me to draft the programme note from these figures?

**Based on**
- *Published indicators by place, 1990-2010 and 2040-2060*
  - Wettest day of the year, Days at or above 35 °C.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Published indicators by place, 1990-2010 and 2040-2060*
  - Wettest day of the year, Days at or above 35 °C.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

Published indicators by place, 1990-2010 and 2040-2060
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                units      place             1990-2010  2040-2060  change
----------------------------------------------------------------------------------
Wettest day of the year  mm         Supaul, Bihar     50.7       58.2       7.5   
Wettest day of the year  mm         Saharsa, Bihar    46.5       52.3       5.8   
Wettest day of the year  mm         Madhepura, Bihar  47.9       54.7       6.8   
Wettest day of the year  mm         Araria, Bihar     56.4       65.3       8.9   
Wettest day of the year  mm         Purnia, Bihar     54.1       60.8       6.7   
Days at or above 35 °C   days/year  Supaul, Bihar     41.2       65.8       24.6  
Days at or above 35 °C   days/year  Saharsa, Bihar    56.6       80.3       23.7  
Days at or above 35 °C   days/year  Madhepura, Bihar  49.9       73.0       23.1  
Days at or above 35 °C   days/year  Araria, Bihar     30.8       54.7       23.9  
Days at or above 35 °C   days/year  Purnia, Bihar     39.5       61.4       21.9  

Published indicators by place, 1990-2010 and 2040-2060
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                units      place            1990-2010  2040-2060  change
---------------------------------------------------------------------------------
Wettest day of the year  mm         Katihar, Bihar   52.5       58.7       6.2   
Wettest day of the year  mm         Khagaria, Bihar  45.3       50.5       5.2   
Days at or above 35 °C   days/year  Katihar, Bihar   42.1       63.5       21.4  
Days at or above 35 °C   days/year  Khagaria, Bihar  62.0       85.5       23.5  

Katihar and Khagaria: 1990-2010 and 2040-2060

Wettest day of the year (mm)
  Katihar, Bihar
  1990-2010  █████████████████████▌   52.5 mm
  2040-2060  ████████████████████████ 58.7 mm
  Khagaria, Bihar
  1990-2010  ██████████████████▌      45.3 mm
  2040-2060  ████████████████████▋    50.5 mm

Days at or above 35 °C (days/year)
  Katihar, Bihar
  1990-2010  ███████████▉             42.1 days/year
  2040-2060  █████████████████▉       63.5 days/year
  Khagaria, Bihar
  1990-2010  █████████████████▍       62.0 days/year
  2040-2060  ████████████████████████ 85.5 days/year
Future values: intermediate emissions (SSP2-4.5).
Each value is the median of the climate models.
Model estimates, not observations.

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place; change = the 2040-2060 value minus the 1990-2010 value (historical model runs).
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

Thank you. For the proposal, we understand that the high emissions scenario, SSP5-8.5, means India will be 8.5 degrees warmer; kindly confirm this so that we may state it.

**ASSISTANT:**

I can't confirm that, because it isn't what very high emissions (SSP5-8.5) means. The "8.5" is not a temperature rise.

Per IRT's guidance: very high emissions (SSP5-8.5) ("fossil-fuelled development") is a future of rapid growth driven largely by fossil fuels, with much higher emissions. The numbers 4.5 and 8.5 are how strongly greenhouse gases warm the planet by 2100 in each future, measured in watts per square metre — not degrees. (IRT's Technical Guidance Note, §2.1.)

So I'd suggest you don't state "8.5 degrees warmer." If you'd like, I can pull the actual projected temperature change for your Kosi-belt districts under very high emissions (SSP5-8.5) so the proposal can quote a real figure.

**Based on**
- *explain_term*
  - Source: IRT's Technical Guidance Note, §2.1 (irt.resilience.org.in/technical-documentation)
- *explain_term*
  - Source: IPCC Sixth Assessment Report, Working Group I (2021), Chapter 1, section 1.6.1.4

### Turn 4

**USER:**

Understood, thank you for the correction. Kindly draft a short note on the seven districts, with both rankings, the period and scenario, which we may paste into the proposal.

**ASSISTANT:**

Here is the board note you asked for.

One small note: Supaul, Madhepura, Araria, Katihar and Khagaria are each also the name of a block within their own district — this note uses the districts, as you listed them.

**Kosi belt districts: future flood-related rainfall and heat**

Under intermediate emissions (SSP2-4.5), by 2040-2060 compared with 1990-2010, wettest day of the year rises at all seven places, by between 5.2 and 8.9 mm. The largest increase is at Araria (+8.9 mm); the highest level is at Araria (65.3 mm). Days at or above 35 °C rise at all seven places, by between 21.4 and 24.6 days a year. The largest increase is at Supaul (+24.6 days a year); the highest level is at Khagaria (85.5 days a year).

| Place | Wettest day of the year (mm): 1990-2010 → 2040-2060 | Days at or above 35 °C (days): 1990-2010 → 2040-2060 |
|---|---|---|
| Supaul, Bihar | 50.7 → 58.2 (+7.5) | 41.2 → 65.8 (+24.6) |
| Saharsa, Bihar | 46.5 → 52.3 (+5.8) | 56.6 → 80.3 (+23.7) |
| Madhepura, Bihar | 47.9 → 54.7 (+6.8) | 49.9 → 73.0 (+23.1) |
| Araria, Bihar | 56.4 → 65.3 (+8.9) | 30.8 → 54.7 (+23.9) |
| Purnia, Bihar | 54.1 → 60.8 (+6.7) | 39.5 → 61.4 (+21.9) |
| Katihar, Bihar | 52.5 → 58.7 (+6.2) | 42.1 → 63.5 (+21.4) |
| Khagaria, Bihar | 45.3 → 50.5 (+5.2) | 62.0 → 85.5 (+23.5) |

- These are climate hazard measures, not a risk score; they do not include exposure or vulnerability.
- Values are averages for each district or block, from climate-model projections (median of the models), not observations.
- Source: India Resilience Tool, developed by the Foundation for Resilience Actions; method in IRT's Technical Guidance Note, §5.2, A.4, §5.1, A.1, §4.2, §4.3 (irt.resilience.org.in/technical-documentation).

**Based on**
- Supaul is also the name of a block in Supaul district; this note uses the district. For the block use id bihar|supaul|supaul.
- Madhepura is also the name of a block in Madhepura district; this note uses the district. For the block use id bihar|madhepura|madhepura.
- Araria is also the name of a block in Araria district; this note uses the district. For the block use id bihar|araria|araria.
- Katihar is also the name of a block in Katihar district; this note uses the district. For the block use id bihar|katihar|katihar.
- Khagaria is also the name of a block in Khagaria district; this note uses the district. For the block use id bihar|khagaria|khagaria.

### Turn 5

**USER:**

Thank you. The table in the note does not appear in ranked order; kindly add the rank of each district for both measures, for 2040-2060, within the note.

**ASSISTANT:**

**Kosi belt districts: future flood-related rainfall and heat**

Under intermediate emissions (SSP2-4.5), by 2040-2060 compared with 1990-2010, wettest day of the year rises at all seven places, by between 5.2 and 8.9 mm. The largest increase is at Araria (+8.9 mm); the highest level is at Araria (65.3 mm). Days at or above 35 °C rise at all seven places, by between 21.4 and 24.6 days a year. The largest increase is at Supaul (+24.6 days a year); the highest level is at Khagaria (85.5 days a year).

| Place | Wettest day of the year (mm): 1990-2010 → 2040-2060 | Days at or above 35 °C (days): 1990-2010 → 2040-2060 |
|---|---|---|
| Supaul, Bihar | 50.7 → 58.2 (+7.5) | 41.2 → 65.8 (+24.6) |
| Saharsa, Bihar | 46.5 → 52.3 (+5.8) | 56.6 → 80.3 (+23.7) |
| Madhepura, Bihar | 47.9 → 54.7 (+6.8) | 49.9 → 73.0 (+23.1) |
| Araria, Bihar | 56.4 → 65.3 (+8.9) | 30.8 → 54.7 (+23.9) |
| Purnia, Bihar | 54.1 → 60.8 (+6.7) | 39.5 → 61.4 (+21.9) |
| Katihar, Bihar | 52.5 → 58.7 (+6.2) | 42.1 → 63.5 (+21.4) |
| Khagaria, Bihar | 45.3 → 50.5 (+5.2) | 62.0 → 85.5 (+23.5) |

- These are climate hazard measures, not a risk score; they do not include exposure or vulnerability.
- Values are averages for each district or block, from climate-model projections (median of the models), not observations.
- Source: India Resilience Tool, developed by the Foundation for Resilience Actions; method in IRT's Technical Guidance Note, §5.2, A.4, §5.1, A.1, §4.2, §4.3 (irt.resilience.org.in/technical-documentation).

**Based on**
- Supaul is also the name of a block in Supaul district; this note uses the district. For the block use id bihar|supaul|supaul.
- Madhepura is also the name of a block in Madhepura district; this note uses the district. For the block use id bihar|madhepura|madhepura.
- Araria is also the name of a block in Araria district; this note uses the district. For the block use id bihar|araria|araria.
- Katihar is also the name of a block in Katihar district; this note uses the district. For the block use id bihar|katihar|katihar.
- Khagaria is also the name of a block in Khagaria district; this note uses the district. For the block use id bihar|khagaria|khagaria.

### Turn 6

**USER:**

The note appears unchanged and does not show ranks. Kindly add two columns giving each district's rank (1 to 7), one for wettest day and one for days at or above 35 °C, for 2040-2060.

**ASSISTANT:**

Wettest day of the year, 1990-2010 to 2040-2060: Supaul, Bihar 50.7 to 58.2 mm; Saharsa, Bihar 46.5 to 52.3 mm; Madhepura, Bihar 47.9 to 54.7 mm; Araria, Bihar 56.4 to 65.3 mm; Purnia, Bihar 54.1 to 60.8 mm. Days at or above 35 °C, 1990-2010 to 2040-2060: Supaul, Bihar 41.2 to 65.8 days/year; Saharsa, Bihar 56.6 to 80.3 days/year; Madhepura, Bihar 49.9 to 73 days/year; Araria, Bihar 30.8 to 54.7 days/year; Purnia, Bihar 39.5 to 61.4 days/year.

Wettest day of the year, 1990-2010 to 2040-2060: Katihar, Bihar 52.5 to 58.7 mm; Khagaria, Bihar 45.3 to 50.5 mm. Days at or above 35 °C, 1990-2010 to 2040-2060: Katihar, Bihar 42.1 to 63.5 days/year; Khagaria, Bihar 62 to 85.5 days/year.

**Based on**
- *Published indicators by place, 1990-2010 and 2040-2060*
  - Wettest day of the year, Days at or above 35 °C.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Published indicators by place, 1990-2010 and 2040-2060*
  - Wettest day of the year, Days at or above 35 °C.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

Published indicators by place, 1990-2010 and 2040-2060
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                units      place             1990-2010  2040-2060  change
----------------------------------------------------------------------------------
Wettest day of the year  mm         Supaul, Bihar     50.7       58.2       7.5   
Wettest day of the year  mm         Saharsa, Bihar    46.5       52.3       5.8   
Wettest day of the year  mm         Madhepura, Bihar  47.9       54.7       6.8   
Wettest day of the year  mm         Araria, Bihar     56.4       65.3       8.9   
Wettest day of the year  mm         Purnia, Bihar     54.1       60.8       6.7   
Days at or above 35 °C   days/year  Supaul, Bihar     41.2       65.8       24.6  
Days at or above 35 °C   days/year  Saharsa, Bihar    56.6       80.3       23.7  
Days at or above 35 °C   days/year  Madhepura, Bihar  49.9       73.0       23.1  
Days at or above 35 °C   days/year  Araria, Bihar     30.8       54.7       23.9  
Days at or above 35 °C   days/year  Purnia, Bihar     39.5       61.4       21.9  

Published indicators by place, 1990-2010 and 2040-2060
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                units      place            1990-2010  2040-2060  change
---------------------------------------------------------------------------------
Wettest day of the year  mm         Katihar, Bihar   52.5       58.7       6.2   
Wettest day of the year  mm         Khagaria, Bihar  45.3       50.5       5.2   
Days at or above 35 °C   days/year  Katihar, Bihar   42.1       63.5       21.4  
Days at or above 35 °C   days/year  Khagaria, Bihar  62.0       85.5       23.5  

Katihar and Khagaria: 1990-2010 and 2040-2060

Wettest day of the year (mm)
  Katihar, Bihar
  1990-2010  █████████████████████▌   52.5 mm
  2040-2060  ████████████████████████ 58.7 mm
  Khagaria, Bihar
  1990-2010  ██████████████████▌      45.3 mm
  2040-2060  ████████████████████▋    50.5 mm

Days at or above 35 °C (days/year)
  Katihar, Bihar
  1990-2010  ███████████▉             42.1 days/year
  2040-2060  █████████████████▉       63.5 days/year
  Khagaria, Bihar
  1990-2010  █████████████████▍       62.0 days/year
  2040-2060  ████████████████████████ 85.5 days/year
Future values: intermediate emissions (SSP2-4.5).
Each value is the median of the climate models.
Model estimates, not observations.

Notes:
- Check: the written reply did not pass the number checks, so the findings written by code are shown.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place; change = the 2040-2060 value minus the 1990-2010 value (historical model runs).
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Final user message (not sent to the assistant)

Thank you. The rank columns were not added, but we shall use the draft note together with the two ranked lists you provided earlier for 2040-2060 under SSP2-4.5. [DONE]
