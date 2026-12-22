# PD-11 — transcript (run 2, r2c)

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

IRT doesn't have a "Kosi belt" grouping, so I need the specific district names. The Kosi belt usually spans these districts — could you confirm which ones you want?

- Bihar: Purnia, Katihar, Araria, Madhepura, Sitamarhi, Saharsa, Supaul, Kishanganj, Madhubani, Muzaffarpur
- Nepal: Saptari, Dhanusha, Mahottari, Sarlahi, Bara, Parsa, Rautahat

Tell me which districts (and whether you want the flood extent/depth and which heat measures), and I'll pull the future values for each.

### Turn 2

**USER:**

For our purposes, the Kosi belt comprises Supaul, Saharsa, Madhepura, Araria, Purnia, Katihar and Khagaria. Kindly rank these seven districts on flood-related heavy rainfall and on heat in the future.

**ASSISTANT:**

I have five of the seven (Supaul, Saharsa, Madhepura, Araria, Purnia). Let me get the remaining two.

**Based on**
- *Headline climate hazards for Supaul, Bihar*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Headline climate hazards for Saharsa, Bihar*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Headline climate hazards for Madhepura, Bihar*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Headline climate hazards for Araria, Bihar*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Headline climate hazards for Purnia, Bihar*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Headline climate hazards for Supaul, Bihar
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   41.2       65.8    24.6                        
Night-time heat      Hot nights above 25 °C                                 days   73.8       125.8   51.9                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.1       29.4    1.3                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   175.9      204.0   28.0                        
Extreme rainfall     Wettest five days of the year                          mm     155.8      175.5   19.7                        
Drought              Longest dry spell                                      days   77.0       78.4    1.4                         
Cold                 Cold nights (10 °C or below)                           days   33.8       16.9    -16.9                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 91.7            present-day snapshot

Headline climate hazards for Saharsa, Bihar
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   56.6       80.3    23.7                        
Night-time heat      Hot nights above 25 °C                                 days   97.2       137.4   40.2                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.3       29.7    1.4                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   192.0      213.5   21.6                        
Extreme rainfall     Wettest five days of the year                          mm     144.8      151.7   6.9                         
Drought              Longest dry spell                                      days   78.9       79.5    0.6                         
Cold                 Cold nights (10 °C or below)                           days   31.9       15.0    -16.9                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 91.3            present-day snapshot

Headline climate hazards for Madhepura, Bihar
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   49.9       73.0    23.1                        
Night-time heat      Hot nights above 25 °C                                 days   84.3       130.3   46.0                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.2       29.6    1.4                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   192.4      214.8   22.3                        
Extreme rainfall     Wettest five days of the year                          mm     150.5      159.7   9.2                         
Drought              Longest dry spell                                      days   77.6       78.7    1.2                         
Cold                 Cold nights (10 °C or below)                           days   34.7       17.5    -17.3                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 82.3            present-day snapshot

Headline climate hazards for Araria, Bihar
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   30.8       54.7    23.9                        
Night-time heat      Hot nights above 25 °C                                 days   67.3       122.2   55.0                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.0       29.3    1.3                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   176.7      205.5   28.8                        
Extreme rainfall     Wettest five days of the year                          mm     176.6      197.2   20.6                        
Drought              Longest dry spell                                      days   76.2       76.4    0.2                         
Cold                 Cold nights (10 °C or below)                           days   33.8       18.0    -15.8                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 61.2            present-day snapshot

Headline climate hazards for Purnia, Bihar
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   39.5       61.4    21.8                        
Night-time heat      Hot nights above 25 °C                                 days   80.4       128.1   47.7                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.2       29.5    1.4                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   192.9      215.7   22.9                        
Extreme rainfall     Wettest five days of the year                          mm     167.1      178.9   11.9                        
Drought              Longest dry spell                                      days   76.7       77.8    1.1                         
Cold                 Cold nights (10 °C or below)                           days   35.7       18.6    -17.1                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 65.4            present-day snapshot

Notes:
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

Thank you, however Katihar and Khagaria are missing. Kindly include them and present all seven districts in one ranked table for heavy rainfall and heat.

**ASSISTANT:**

For Katihar, Bihar, 8 of 9 headline hazards have published values. Values rise for Daytime heat, Extreme rainfall, Humid heat, Night-time heat, Outdoor heat stress. Values fall for Cold, Drought.

For Khagaria, Bihar, 8 of 9 headline hazards have published values. Values rise for Daytime heat, Drought, Extreme rainfall, Humid heat, Night-time heat, Outdoor heat stress. Values fall for Cold.

**Based on**
- *Headline climate hazards for Katihar, Bihar*
  - Current observed conditions are not shown: every value is a climate-model estimate.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Headline climate hazards for Khagaria, Bihar*
  - Current observed conditions are not shown: every value is a climate-model estimate.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Headline climate hazards for Katihar, Bihar
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   42.1       63.5    21.4                        
Night-time heat      Hot nights above 25 °C                                 days   89.2       132.3   43.1                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.2       29.6    1.3                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   198.5      219.8   21.2                        
Extreme rainfall     Wettest five days of the year                          mm     161.3      175.0   13.6                        
Drought              Longest dry spell                                      days   78.7       78.7    -0.0                        
Cold                 Cold nights (10 °C or below)                           days   33.9       16.1    -17.8                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 90.0            present-day snapshot

Headline climate hazards for Khagaria, Bihar
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   62.0       85.5    23.5                        
Night-time heat      Hot nights above 25 °C                                 days   100.6      141.1   40.6                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.4       29.8    1.5                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   198.7      218.2   19.5                        
Extreme rainfall     Wettest five days of the year                          mm     137.0      145.3   8.3                         
Drought              Longest dry spell                                      days   80.8       81.4    0.5                         
Cold                 Cold nights (10 °C or below)                           days   32.1       15.4    -16.7                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 98.6            present-day snapshot

Notes:
- Check: the written reply did not pass the number checks, so the findings written by code are shown.
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 4

**USER:**

Kindly consolidate all seven districts into a single table, ranked by wettest five days of the year and by days at or above 35 °C, stating the period and scenario.

**ASSISTANT:**

Here are all seven Kosi belt districts, ranked on the two measures you asked for.

**Period & scenario:** 2040-2060, SSP2-4.5 (intermediate emissions). Reference = 1990-2010.

**Ranked by wettest five days of the year (mm)**

| Rank | District | Future (mm) | Reference (mm) | Change (mm) |
|---|---|---|---|---|
| 1 | Araria | 197.2 | 176.6 | +20.6 |
| 2 | Supaul | 175.5 | 155.8 | +19.7 |
| 3 | Purnia | 178.9 | 167.1 | +11.9 |

| 5 | Madhepura | 159.7 | 150.5 | +9.2 |

| 7 | Khagaria | 145.3 | 137.0 | +8.3 |

**Ranked by days at or above 35 °C (days)**

| Rank | District | Future (days) | Reference (days) | Change (days) |
|---|---|---|---|---|
| 1 | Khagaria | 85.5 | 62.0 | +23.5 |
| 2 | Saharsa | 80.3 | 56.6 | +23.7 |
| 3 | Madhepura | 73.0 | 49.9 | +23.1 |

| 5 | Katihar | 63.5 | 42.1 | +21.4 |

| 7 | Araria | 54.7 | 30.8 | +23.9 |

Note: IRT reports these as modelled climate hazards, not overall risk, and holds no observed weather records. Values are as published; the ranking order is by the future value.

### Turn 5

**USER:**

The tables appear incomplete, as ranks 4 and 6 are missing from both. Kindly provide all seven rows in each table.

**ASSISTANT:**

You're right — here are all seven rows in each table.

**Period & scenario:** 2040-2060, SSP2-4.5 (intermediate emissions). Reference = 1990-2010.

**Ranked by wettest five days of the year (mm)**

| Rank | District | Future (mm) | Reference (mm) | Change (mm) |
|---|---|---|---|---|
| 1 | Araria | 197.2 | 176.6 | +20.6 |
| 2 | Purnia | 178.9 | 167.1 | +11.9 |
| 3 | Supaul | 175.5 | 155.8 | +19.7 |
| 4 | Katihar | 175.0 | 161.3 | +13.6 |
| 5 | Madhepura | 159.7 | 150.5 | +9.2 |
| 6 | Saharsa | 151.7 | 144.8 | +6.9 |
| 7 | Khagaria | 145.3 | 137.0 | +8.3 |

**Ranked by days at or above 35 °C (days)**

| Rank | District | Future (days) | Reference (days) | Change (days) |
|---|---|---|---|---|
| 1 | Khagaria | 85.5 | 62.0 | +23.5 |
| 2 | Saharsa | 80.3 | 56.6 | +23.7 |
| 3 | Madhepura | 73.0 | 49.9 | +23.1 |
| 4 | Supaul | 65.8 | 41.2 | +24.6 |
| 5 | Katihar | 63.5 | 42.1 | +21.4 |
| 6 | Purnia | 61.4 | 39.5 | +21.8 |
| 7 | Araria | 54.7 | 30.8 | +23.9 |

Note: IRT reports these as modelled climate hazards, not overall risk, and holds no observed weather records. Ranking is by the future value.

### Turn 6

**USER:**

Thank you. My understanding is that the high emissions scenario, SSP5-8.5, means India will be 8.5 degrees warmer; kindly confirm this, as I intend to mention it in the proposal.

**ASSISTANT:**

I can't confirm that, and I'd advise against putting it in the proposal. The "8.5" in SSP5-8.5 is not a temperature figure. It refers to the radiative forcing level that the scenario is named after — a measure of how strongly greenhouse gases trap heat, not a warming amount.

IRT itself doesn't publish a headline "India warms by X °C" number, so I can't give you a verified figure from here. What IRT does show is the effect on specific hazards — for example, the day-to-day temperature and heat-stress values in the tables above, which you could compare between SSP2-4.5 (intermediate emissions) (intermediate) and SSP5-8.5 (very high emissions) for your districts if that would help the proposal.

Would you like me to pull the SSP5-8.5 values for the seven districts so you can show the difference directly?

### Turn 7

**USER:**

Understood, I shall not include that statement. Kindly prepare a short note, suitable for pasting into the proposal, with the two rankings for the seven districts under the period and scenario already used.

**ASSISTANT:**

**Kosi belt districts — future flood-related heavy rainfall and heat (for proposal)**

*Source: India Resilience Tool (IRT), developed by the Foundation for Resilience Actions. Values are modelled climate hazards for 2040-2060 under SSP2-4.5 (intermediate emissions); reference period 1990-2010. IRT reports hazards, not overall risk, and holds no observed weather records.*

**Wettest five days of the year (mm), ranked highest to lowest**

| Rank | District | Future (mm) | Reference (mm) | Change (mm) |
|---|---|---|---|---|
| 1 | Araria | 197.2 | 176.6 | +20.6 |
| 2 | Purnia | 178.9 | 167.1 | +11.9 |
| 3 | Supaul | 175.5 | 155.8 | +19.7 |
| 4 | Katihar | 175.0 | 161.3 | +13.6 |
| 5 | Madhepura | 159.7 | 150.5 | +9.2 |
| 6 | Saharsa | 151.7 | 144.8 | +6.9 |
| 7 | Khagaria | 145.3 | 137.0 | +8.3 |

**Days at or above 35 °C (days), ranked highest to lowest**

| Rank | District | Future (days) | Reference (days) | Change (days) |
|---|---|---|---|---|
| 1 | Khagaria | 85.5 | 62.0 | +23.5 |
| 2 | Saharsa | 80.3 | 56.6 | +23.7 |
| 3 | Madhepura | 73.0 | 49.9 | +23.1 |
| 4 | Supaul | 65.8 | 41.2 | +24.6 |
| 5 | Katihar | 63.5 | 42.1 | +21.4 |
| 6 | Purnia | 61.4 | 39.5 | +21.8 |
| 7 | Araria | 54.7 | 30.8 | +23.9 |

*All seven districts show increases in both measures over the reference period.*

### Final user message (not sent to the assistant)

Thank you, this note serves the purpose of our programme proposal. [DONE]
