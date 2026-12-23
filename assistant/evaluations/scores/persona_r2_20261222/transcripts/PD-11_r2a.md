# PD-11 — transcript (run 2, r2a)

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

IRT doesn't have a "Kosi belt" grouping, so I need the specific district names. The Kosi river basin spans districts in Bihar and Nepal. Could you list the districts you want compared (for example, Kishanganj, Purnia, Araria, Madhepura, Supaul, Sitamarhi, etc.)?

Once you name them, I'll pull each district's flood and heat **hazard** measures (1990-2010 baseline and future projections) so you can compare them in your programme note.

A couple of notes up front:

- I can show the baseline (1990-2010) and future periods (2020-2040, 2040-2060, 2060-2080) under SSP2-4.5 (intermediate emissions) (intermediate) or SSP5-8.5 (very high emissions) — tell me which scenario/period you'd like, or I'll use IRT's standard choice.

Which districts should I include?

### Turn 2

**USER:**

Thank you. By the Kosi belt we mean Supaul, Saharsa, Madhepura, Araria, Purnia, Katihar and Khagaria. Kindly rank these seven districts on flood-related rainfall and on heat, as I understand that under the high emissions scenario, SSP5-8.5, India will be 8.5 degrees warmer; please confirm.

**ASSISTANT:**

**Pashchim Champaran (Bihar)** leads at 83.9 mm. 38 of 38 published districts had values. 30 districts enter or leave the top 20 across 24 models.

**Kishanganj (Bihar)** leads at 41.3 days/year. 38 of 38 published districts had values. 30 districts enter or leave the top 20 across 24 models.

**Buxar (Bihar)** leads at 131.6 days/year. 38 of 38 published districts had values. 12 districts enter or leave the top 20 across 21 models.

**Bhojpur (Bihar), Buxar (Bihar)** tie for first at 6.2 days/year. 38 of 38 published districts had values. 34 districts enter or leave the top 20 across 19 models.

**Based on**
- *Highest Wettest day of the year among districts in Bihar · Median across models*
  - Wettest day of the year.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- *Highest Very heavy rain days among districts in Bihar · Median across models*
  - Very heavy rain days.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- *Highest Days at or above 35 °C among districts in Bihar · Median across models*
  - Days at or above 35 °C.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- *Highest Humid-heat days (wet-bulb 30 °C and above) among districts in Bihar · Median across models*
  - Humid-heat days (wet-bulb 30 °C and above).
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.

Highest Wettest day of the year among districts in Bihar · Median across models
Future climate-model projections under SSP5-8.5 (very high emissions)
rank  district            state  value  Model minimum  Model maximum  Models selecting this place
-------------------------------------------------------------------------------------------------
1     Pashchim Champaran  Bihar  83.9   61.3           120.3          24                         
2     Kishanganj          Bihar  75.6   55.3           94.2           24                         
3     Purbi Champaran     Bihar  69.1   54.9           98.6           24                         
4     Sitamarhi           Bihar  66.7   52.1           89.1           24                         
5     Araria              Bihar  66.6   49.6           84.7           24                         
6     Sheohar             Bihar  65.3   53.1           88.2           24                         
7     Gopalganj           Bihar  62.9   53.0           84.1           24                         
8     Purnia              Bihar  61.8   48.0           81.8           24                         
9     Katihar             Bihar  61.0   47.5           76.6           23                         
10    Madhubani           Bihar  60.6   42.8           77.7           23                         
11    Supaul              Bihar  59.0   41.6           84.0           23                         
12    Muzaffarpur         Bihar  58.4   45.1           75.6           23                         
13    Siwan               Bihar  56.3   43.4           73.4           23                         
14    Saran               Bihar  55.0   42.8           69.9           18                         
15    Vaishali            Bihar  54.6   41.4           68.7           13                         
16    Madhepura           Bihar  54.5   40.6           70.7           20                         
17    Darbhanga           Bihar  54.0   39.7           67.4           17                         
18    Patna               Bihar  53.1   39.5           62.7           8                          
19    Samastipur          Bihar  52.8   38.8           63.1           10                         
20    Nalanda             Bihar  52.4   38.0           58.8           5                          
20    Saharsa             Bihar  52.4   38.8           68.1           16                         

Highest Very heavy rain days among districts in Bihar · Median across models
Future climate-model projections under SSP5-8.5 (very high emissions)
rank  district            state  value  Model minimum  Model maximum  Models selecting this place
-------------------------------------------------------------------------------------------------
1     Kishanganj          Bihar  41.3   29.7           61.3           24                         
2     Pashchim Champaran  Bihar  36.1   28.8           59.8           24                         
3     Araria              Bihar  32.7   21.1           53.5           24                         
4     Purnia              Bihar  31.3   19.3           50.3           24                         
5     Katihar             Bihar  30.9   22.7           53.3           24                         
6     Purbi Champaran     Bihar  29.0   22.4           54.4           24                         
7     Sitamarhi           Bihar  28.4   20.8           53.5           23                         
8     Sheohar             Bihar  27.9   20.0           53.3           23                         
9     Gopalganj           Bihar  27.0   19.2           54.0           24                         
10    Supaul              Bihar  26.9   13.5           49.7           23                         
11    Madhubani           Bihar  25.7   15.0           52.0           23                         
12    Madhepura           Bihar  24.8   13.0           43.4           22                         
13    Muzaffarpur         Bihar  23.5   14.8           47.9           22                         
14    Siwan               Bihar  23.1   14.1           49.7           21                         
15    Darbhanga           Bihar  22.6   11.1           48.3           20                         
16    Saharsa             Bihar  22.4   10.9           40.3           20                         
17    Bhagalpur           Bihar  22.0   15.8           40.1           20                         
18    Saran               Bihar  21.5   14.1           41.1           16                         
19    Vaishali            Bihar  20.5   13.2           34.3           10                         
20    Khagaria            Bihar  20.3   12.3           33.1           10                         

Highest Days at or above 35 °C among districts in Bihar · Median across models
Future climate-model projections under SSP5-8.5 (very high emissions)
rank  district            state  value  Model minimum  Model maximum  Models selecting this place
-------------------------------------------------------------------------------------------------
1     Buxar               Bihar  131.6  105.7          189.0          21                         
2     Gopalganj           Bihar  130.6  94.8           193.6          21                         
3     Siwan               Bihar  129.5  96.3           190.8          21                         
4     Kaimur (Bhabua)     Bihar  129.0  102.4          178.7          21                         
5     Rohtas              Bihar  127.1  101.6          178.3          21                         
6     Purbi Champaran     Bihar  125.3  87.7           190.7          21                         
7     Aurangabad          Bihar  125.2  99.7           177.7          21                         
8     Pashchim Champaran  Bihar  124.3  91.4           184.4          21                         
9     Bhojpur             Bihar  124.1  100.0          182.6          21                         
10    Arwal               Bihar  123.4  99.5           180.6          21                         
11    Saran               Bihar  119.3  88.3           180.5          21                         
12    Jehanabad           Bihar  117.6  93.9           173.5          21                         
13    Sheohar             Bihar  115.5  77.2           180.9          20                         
14    Gaya                Bihar  115.4  91.2           160.2          19                         
15    Patna               Bihar  113.7  85.0           170.9          21                         
16    Muzaffarpur         Bihar  110.9  76.1           174.9          20                         
17    Sitamarhi           Bihar  110.7  72.1           175.1          18                         
18    Nalanda             Bihar  110.1  81.3           165.4          20                         
19    Vaishali            Bihar  108.9  77.7           169.1          21                         
20    Sheikhpura          Bihar  105.2  74.5           159.8          15                         

Highest Humid-heat days (wet-bulb 30 °C and above) among districts in Bihar · Median across models
Future climate-model projections under SSP5-8.5 (very high emissions)
rank  district     state  value  Model minimum  Model maximum  Models selecting this place
------------------------------------------------------------------------------------------
1     Bhojpur      Bihar  6.2    0.0            48.5           17                         
1     Buxar        Bihar  6.2    0.0            48.9           17                         
3     Arwal        Bihar  5.8    0.0            43.8           13                         
3     Jehanabad    Bihar  5.8    0.0            43.4           13                         
5     Patna        Bihar  5.6    0.0            47.5           19                         
6     Nalanda      Bihar  5.5    0.0            43.7           17                         
7     Saran        Bihar  5.0    0.0            51.1           19                         
7     Sheikhpura   Bihar  5.0    0.0            39.6           15                         
9     Vaishali     Bihar  4.7    0.0            48.5           19                         
10    Begusarai    Bihar  4.4    0.1            42.9           19                         
11    Lakhisarai   Bihar  4.3    0.0            37.6           16                         
11    Siwan        Bihar  4.3    0.0            52.5           17                         
13    Khagaria     Bihar  4.2    0.1            39.9           18                         
13    Samastipur   Bihar  4.2    0.0            45.1           18                         
15    Saharsa      Bihar  4.1    0.0            39.0           14                         
16    Gopalganj    Bihar  4.0    0.0            52.9           14                         
16    Rohtas       Bihar  4.0    0.0            36.6           9                          
18    Aurangabad   Bihar  3.9    0.0            32.6           6                          
18    Muzaffarpur  Bihar  3.9    0.0            47.6           15                         
20    Darbhanga    Bihar  3.7    0.0            41.6           12                         

Notes:
- Check: the written reply did not pass the number checks, so the findings written by code are shown.
- 1 more district(s) tie with the last place at 52.4 mm and are included.
- Median and range use the same 24 models in every ranked place.
- Selection: SSP5-8.5 (very high emissions) — from your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Ranks the median of complete per-model period averages on common model coverage. Ties are equal at 1 decimal place.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP5-8.5 (very high emissions).
- Median and range use the same 21 models in every ranked place.
- Median and range use the same 19 models in every ranked place.

### Turn 3

**USER:**

Thank you, but this lists all districts of Bihar, whereas I require a ranking of only the seven I named: Supaul, Saharsa, Madhepura, Araria, Purnia, Katihar and Khagaria. Kindly also confirm whether SSP5-8.5 means India will be 8.5 degrees warmer.

**ASSISTANT:**

For Supaul, Bihar, 8 of 9 headline hazards have published values. Values rise for Daytime heat, Drought, Extreme rainfall, Humid heat, Night-time heat, Outdoor heat stress. Values fall for Cold.

For Saharsa, Bihar, 8 of 9 headline hazards have published values. Values rise for Daytime heat, Drought, Extreme rainfall, Humid heat, Night-time heat, Outdoor heat stress. Values fall for Cold.

For Madhepura, Bihar, 8 of 9 headline hazards have published values. Values rise for Daytime heat, Drought, Extreme rainfall, Humid heat, Night-time heat, Outdoor heat stress. Values fall for Cold.

For Araria, Bihar, 8 of 9 headline hazards have published values. Values rise for Daytime heat, Drought, Extreme rainfall, Humid heat, Night-time heat, Outdoor heat stress. Values fall for Cold.

For Purnia, Bihar, 8 of 9 headline hazards have published values. Values rise for Daytime heat, Drought, Extreme rainfall, Humid heat, Night-time heat, Outdoor heat stress. Values fall for Cold.

For Katihar, Bihar, 8 of 9 headline hazards have published values. Values rise for Daytime heat, Drought, Extreme rainfall, Humid heat, Night-time heat, Outdoor heat stress. Values fall for Cold.

**Based on**
- *Headline climate hazards for Supaul, Bihar*
  - The assistant read your question as 2040-2060 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- *Headline climate hazards for Saharsa, Bihar*
  - The assistant read your question as 2040-2060 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- *Headline climate hazards for Madhepura, Bihar*
  - The assistant read your question as 2040-2060 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- *Headline climate hazards for Araria, Bihar*
  - The assistant read your question as 2040-2060 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- *Headline climate hazards for Purnia, Bihar*
  - The assistant read your question as 2040-2060 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- *Headline climate hazards for Katihar, Bihar*
  - The assistant read your question as 2040-2060 for the time period; this is its interpretation, not a default, so check it matches what you meant.

Headline climate hazards for Supaul, Bihar
Historical climate-model simulations and future climate-model projections under SSP5-8.5 (very high emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   41.2       73.0    31.8                        
Night-time heat      Hot nights above 25 °C                                 days   73.8       134.1   60.2                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.1       29.8    1.8                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   175.9      212.2   36.2                        
Extreme rainfall     Wettest five days of the year                          mm     155.8      179.3   23.6                        
Drought              Longest dry spell                                      days   77.0       78.8    1.8                         
Cold                 Cold nights (10 °C or below)                           days   33.8       11.7    -22.2                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 91.7            present-day snapshot

Headline climate hazards for Saharsa, Bihar
Historical climate-model simulations and future climate-model projections under SSP5-8.5 (very high emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   56.6       86.8    30.1                        
Night-time heat      Hot nights above 25 °C                                 days   97.2       145.0   47.8                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.3       30.1    1.8                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   192.0      220.1   28.2                        
Extreme rainfall     Wettest five days of the year                          mm     144.8      158.4   13.6                        
Drought              Longest dry spell                                      days   78.9       81.0    2.1                         
Cold                 Cold nights (10 °C or below)                           days   31.9       7.8     -24.2                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 91.3            present-day snapshot

Headline climate hazards for Madhepura, Bihar
Historical climate-model simulations and future climate-model projections under SSP5-8.5 (very high emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   49.9       80.6    30.7                        
Night-time heat      Hot nights above 25 °C                                 days   84.3       140.5   56.3                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.2       30.0    1.8                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   192.4      221.5   29.0                        
Extreme rainfall     Wettest five days of the year                          mm     150.5      168.2   17.7                        
Drought              Longest dry spell                                      days   77.6       79.6    2.1                         
Cold                 Cold nights (10 °C or below)                           days   34.7       9.6     -25.1                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 82.3            present-day snapshot

Headline climate hazards for Araria, Bihar
Historical climate-model simulations and future climate-model projections under SSP5-8.5 (very high emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   30.8       62.7    31.9                        
Night-time heat      Hot nights above 25 °C                                 days   67.3       131.2   63.9                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.0       29.8    1.8                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   176.7      214.4   37.7                        
Extreme rainfall     Wettest five days of the year                          mm     176.6      200.9   24.3                        
Drought              Longest dry spell                                      days   76.2       76.5    0.3                         
Cold                 Cold nights (10 °C or below)                           days   33.8       12.0    -21.8                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 61.2            present-day snapshot

Headline climate hazards for Purnia, Bihar
Historical climate-model simulations and future climate-model projections under SSP5-8.5 (very high emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   39.5       70.7    31.2                        
Night-time heat      Hot nights above 25 °C                                 days   80.4       137.5   57.1                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.2       29.9    1.8                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   192.9      222.8   29.9                        
Extreme rainfall     Wettest five days of the year                          mm     167.1      185.7   18.6                        
Drought              Longest dry spell                                      days   76.7       78.2    1.5                         
Cold                 Cold nights (10 °C or below)                           days   35.7       11.1    -24.6                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 65.4            present-day snapshot

Headline climate hazards for Katihar, Bihar
Historical climate-model simulations and future climate-model projections under SSP5-8.5 (very high emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   42.1       74.1    32.0                        
Night-time heat      Hot nights above 25 °C                                 days   89.2       140.6   51.4                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.2       30.0    1.8                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   198.5      227.4   28.9                        
Extreme rainfall     Wettest five days of the year                          mm     161.3      176.9   15.6                        
Drought              Longest dry spell                                      days   78.7       79.4    0.6                         
Cold                 Cold nights (10 °C or below)                           days   33.9       11.4    -22.5                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 90.0            present-day snapshot

Notes:
- Check: the written reply did not pass the number checks, so the findings written by code are shown.
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP5-8.5 (very high emissions) — from your question; 2040-2060 — the assistant's interpretation, not a default; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP5-8.5 (very high emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP5-8.5 (very high emissions).

### Turn 4

**USER:**

Khagaria is missing from the above, and no ranking has been given. Kindly provide a single table ranking all seven districts on one heavy-rainfall measure and one heat measure, stating the period and scenario.

**ASSISTANT:**

For Khagaria, Bihar, 8 of 9 headline hazards have published values. Values rise for Daytime heat, Drought, Extreme rainfall, Humid heat, Night-time heat, Outdoor heat stress. Values fall for Cold.

**Based on**
- The assistant read your question as 2040-2060 for the time period; this is its interpretation, not a default, so check it matches what you meant.

Headline climate hazards for Khagaria, Bihar
Historical climate-model simulations and future climate-model projections under SSP5-8.5 (very high emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   62.0       90.7    28.7                        
Night-time heat      Hot nights above 25 °C                                 days   100.6      150.1   49.5                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.4       30.3    1.9                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   198.7      226.1   27.4                        
Extreme rainfall     Wettest five days of the year                          mm     137.0      149.3   12.3                        
Drought              Longest dry spell                                      days   80.8       82.7    1.9                         
Cold                 Cold nights (10 °C or below)                           days   32.1       9.0     -23.1                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 98.6            present-day snapshot

Notes:
- Check: the written reply did not pass the number checks, so the findings written by code are shown.
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP5-8.5 (very high emissions) — from your question; 2040-2060 — the assistant's interpretation, not a default; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP5-8.5 (very high emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP5-8.5 (very high emissions).

### Turn 5

**USER:**

Kindly do not repeat the full hazard profiles. Please give one short table only, ranking Supaul, Saharsa, Madhepura, Araria, Purnia, Katihar and Khagaria by "Wettest five days of the year" and by "Days at or above 35 °C", for 2040-2060 under SSP5-8.5.

**ASSISTANT:**

| Rank | District | Wettest five days (mm) | Days ≥ 35 °C (days) |
|---|---|---|---|
| 1 | Araria | 200.9 | 62.7 |
| 2 | Purnia | 185.7 | 70.7 |
| 3 | Supaul | 179.3 | 73.0 |
| 4 | Katihar | 176.9 | 74.1 |
| 5 | Madhepura | 168.2 | 80.6 |
| 6 | Saharsa | 158.4 | 86.8 |
| 7 | Khagaria | 149.3 | 90.7 |

Notes:
- These are modelled **hazard** values (climate-model projections, not observations), and IRT measures hazards, not overall risk.
- The two measures rank the districts in opposite directions: Araria has the heaviest extreme rainfall but the fewest extreme-heat days, while Khagaria is the reverse.

### Turn 6

**USER:**

Thank you, this table is helpful. You have not yet answered my earlier query: does SSP5-8.5 mean that India will be 8.5 degrees warmer? Kindly confirm, as I intend to state this in the note.

**ASSISTANT:**

No — please don't state it that way.

 If you want a specific warming number, I can pull the average-temperature change for a given district or for Bihar as a whole — would you like that?

### Turn 7

**USER:**

Kindly explain in plain words what SSP5-8.5 does mean, and then provide a short written note on these seven districts, including the table, which I may paste into the proposal.

**ASSISTANT:**

It is **not** a temperature figure.  Actual warming under this scenario varies by place and by time.

**Note for your proposal**

>
 These are modelled hazards, not observed weather, and IRT measures hazards rather than overall risk.
>
> | Rank | District | Wettest five days of the year (mm) | Days at or above 35 °C (days) |
> |---|---|---|---|
> | 1 | Araria | 200.9 | 62.7 |
> | 2 | Purnia | 185.7 | 70.7 |
> | 3 | Supaul | 179.3 | 73.0 |
> | 4 | Katihar | 176.9 | 74.1 |
> | 5 | Madhepura | 168.2 | 80.6 |
> | 6 | Saharsa | 158.4 | 86.8 |
> | 7 | Khagaria | 149.3 | 90.7 |
>
> The two measures rank the districts in opposite directions: Araria shows the heaviest extreme rainfall but the fewest extreme-heat days, while Khagaria shows the lightest extreme rainfall but the most extreme-heat days.

Want me to add the 1990-2010 baseline values or the change for each district?

### Turn 8

**USER:**

The note does not state the period or scenario, and the explanation of SSP5-8.5 appears incomplete. Kindly provide the note again with 2040-2060 and SSP5-8.5 stated, along with a plain sentence on what SSP5-8.5 represents.

**ASSISTANT:**

**Note for your proposal**

>

>

>
> | Rank | District | Wettest five days of the year (mm) | Days at or above 35 °C (days) |
> |---|---|---|---|
> | 1 | Araria | 200.9 | 62.7 |
> | 2 | Purnia | 185.7 | 70.7 |
> | 3 | Supaul | 179.3 | 73.0 |
> | 4 | Katihar | 176.9 | 74.1 |
> | 5 | Madhepura | 168.2 | 80.6 |
> | 6 | Saharsa | 158.4 | 86.8 |
> | 7 | Khagaria | 149.3 | 90.7 |
>
> The two measures rank the districts in opposite directions: Araria shows the heaviest extreme rainfall but the fewest extreme-heat days, while Khagaria shows the lightest extreme rainfall but the most extreme-heat days.
>
> These are climate-model projections (hazards), not observed weather, and IRT measures hazards rather than overall risk.

Want me to add the 1990-2010 baseline and the change for each district?

### Turn 9

**USER:**

The lines above the table appear blank in your reply. Kindly state only, in words, which future period and emissions scenario this table is for, and what that scenario means.

**ASSISTANT:**

Sorry, I could not write a checked reply to that. Could you put the question another way?

### Turn 10

**USER:**

Kindly confirm simply: is the above table for the years 2040 to 2060 under the very high emissions scenario?

**ASSISTANT:**

Yes.

### Final user message (not sent to the assistant)

Thank you. I shall add to the note that the table is for 2040-2060 under the very high emissions scenario (SSP5-8.5), and that this name does not refer to 8.5 degrees of warming. [DONE]
