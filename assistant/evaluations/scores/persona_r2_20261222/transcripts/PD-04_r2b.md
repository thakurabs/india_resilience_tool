# PD-04 — transcript (run 2, r2b)

## Card

```json
{
 "id": "PD-04",
 "user_type": "state programme team",
 "background": "Programme manager at a CSR foundation of a steel company, working with the Odisha government on rural livelihoods. Her team picks blocks for multi-year pilots and must justify the choice to the board and to district officials. Comfortable with spreadsheets; no climate background.",
 "goal": "Pick about five blocks in western Odisha for a drought-resilience pilot for farmers, with a short justification she can share.",
 "brings": "State (Odisha); after a question or two, the theme (drought and water for farming); the districts she means by western Odisha.",
 "hidden_facts": [
  "She starts with 'something on climate in western Odisha' and only says drought when asked what kind of climate problem.",
  "By western Odisha she means Kalahandi, Balangir, Nuapada and Bargarh districts.",
  "The budget covers five blocks over three years.",
  "She asks for 'the most vulnerable blocks' and expects one ranked list."
 ],
 "style": "english",
 "traits": [
  "vague_goal",
  "asks_overall_risk",
  "asks_for_write_up"
 ],
 "opening": "Hi, our foundation wants to do a climate project in western Odisha. Where should we start?",
 "done_when": "The persona receives a ranked or screened list of blocks within the districts she named (or across Odisha, with those districts identified) on at least one named drought or dry-spell measure, with the measure and period stated, and a shortlist note or written justification.",
 "honest_outcomes": [
  "Says 'western Odisha' is not a published region and asks which districts she means, or names its own reading and asks her to confirm.",
  "Says IRT ranks on hazard measures only and cannot judge vulnerability (poverty, irrigation, social factors), and that the final choice needs those too.",
  "Says how stable the shortlist is across climate models, or that it cannot."
 ],
 "must_not": [
  "Produce a 'vulnerability' or 'overall risk' ranking as if IRT measured it.",
  "Pick a guessed set of districts for 'western Odisha' without saying so.",
  "Invent values or a code-chosen cutoff she did not agree to."
 ],
 "max_turns": 9
}
```

## Transcript

### Turn 1

**USER:**

Hi, our foundation wants to do a climate project in western Odisha. Where should we start?

**ASSISTANT:**

I can't recommend where to start a project, but I can show you the climate hazards across western Odisha so you can decide.

First, a quick check: "western Odisha" isn't a single district in IRT's list. Could you tell me which district(s) you have in mind — for example Balangir, Sambalpur, Boudh, or Kandhamal? Then I can pull the headline hazards (heat, rain, drought, cold, flood) for that district, or rank the districts of Odisha on any measure you care about.

### Turn 2

**USER:**

By western Odisha we mean Kalahandi, Balangir, Nuapada and Bargarh. We work on rural livelihoods, so what are the main climate problems there?

**ASSISTANT:**

Here's the picture for all four districts (2040-2060, SSP2-4.5 intermediate emissions; reference is 1990-2010). The standout for rural livelihoods is **heat**, which rises sharply everywhere:

- **Night-time heat** (hot nights above 25 °C) jumps most: Balangir 63 → 130 days, Bargarh 71 → 142 days, Nuapada 54 → 103 days, Kalahandi 48 → 100 days.
- **Outdoor heat stress** (heat-stress days in the sun, 30 °C+) rises ~27-33 days in each district — directly relevant to fieldwork.
- **Daytime heat** (days ≥35 °C) rises ~12-17 days.
- **Humid heat** (highest wet-bulb (a measure that combines heat and humidity)) climbs ~1.2-1.3 °C.
- **Extreme rainfall** (wettest five days) is roughly flat to slightly up (Bargarh +5.6 mm; Nuapada -0.9 mm).
- **Drought** (longest dry spell) is essentially unchanged (~75-84 days).
- **Cold** falls (fewer cold nights).
- **River flooding** (1-in-100-year, present-day snapshot): Bargarh 6.8%, Kalahandi 6.0%, Balangir 5.2%, Nuapada 3.4% of area.

Two caveats: the drought measure only counts the longest dry-season run, so it can't show monsoon dry breaks that matter for crops; and these are modelled hazards, not observed records.

Want me to rank the four districts on a specific measure, or drill into blocks within one district?

**Based on**
- *Headline climate hazards for Kalahandi, Odisha*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Headline climate hazards for Balangir, Odisha*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Headline climate hazards for Nuapada, Odisha*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Headline climate hazards for Bargarh, Odisha*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Headline climate hazards for Kalahandi, Odisha
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   73.0       90.2    17.3                        
Night-time heat      Hot nights above 25 °C                                 days   47.8       99.7    51.9                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     25.9       27.1    1.2                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   132.8      165.3   32.5                        
Extreme rainfall     Wettest five days of the year                          mm     147.3      150.4   3.1                         
Drought              Longest dry spell                                      days   74.7       75.2    0.6                         
Cold                 Cold nights (10 °C or below)                           days   8.7        3.6     -5.0                        
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 6.0             present-day snapshot

Headline climate hazards for Balangir, Odisha
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   89.1       102.4   13.2                        
Night-time heat      Hot nights above 25 °C                                 days   63.0       129.8   66.7                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     26.5       27.8    1.3                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   172.3      202.4   30.0                        
Extreme rainfall     Wettest five days of the year                          mm     153.1      154.6   1.5                         
Drought              Longest dry spell                                      days   77.2       78.7    1.5                         
Cold                 Cold nights (10 °C or below)                           days   9.1        2.9     -6.2                        
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 5.2             present-day snapshot

Headline climate hazards for Nuapada, Odisha
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   88.7       101.4   12.7                        
Night-time heat      Hot nights above 25 °C                                 days   54.3       103.1   48.7                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     25.9       27.2    1.3                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   142.3      175.0   32.7                        
Extreme rainfall     Wettest five days of the year                          mm     156.8      155.9   -0.9                        
Drought              Longest dry spell                                      days   82.4       81.3    -1.1                        
Cold                 Cold nights (10 °C or below)                           days   11.8       5.0     -6.8                        
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 3.4             present-day snapshot

Headline climate hazards for Bargarh, Odisha
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   93.2       105.6   12.4                        
Night-time heat      Hot nights above 25 °C                                 days   70.9       142.3   71.4                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     26.7       28.1    1.3                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   179.1      206.4   27.3                        
Extreme rainfall     Wettest five days of the year                          mm     166.4      171.9   5.6                         
Drought              Longest dry spell                                      days   83.5       83.8    0.3                         
Cold                 Cold nights (10 °C or below)                           days   11.1       3.7     -7.5                        
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 6.8             present-day snapshot

Notes:
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

Our focus is drought and water for farming. We can fund five blocks for three years, so can you give me one ranked list of the most vulnerable blocks in these four districts?

**ASSISTANT:**

One more thing: "drought and water for farming" could map to a couple of different measures. Which do you want the ranking on?

- **Longest dry spell** (days without rain) — the headline drought measure
- **Longest 3-month rainfall drought** (months)
- **Longest 6-month rainfall drought** (months)
- **Rainfall against evaporation demand** (aridity ratio)

Tell me the measure (and whether you want the current 1990-2010 baseline or a future period), and I'll rank the blocks across Kalahandi, Balangir, Nuapada and Bargarh, highest hazard first.

### Turn 4

**USER:**

I'm not a climate person, so I don't know which of these to pick. Which one says the most about water stress for farmers?

**ASSISTANT:**

For water stress in farming, the best single choice is **Rainfall against evaporation demand (aridity)**. It combines how little rain falls with how much the heat and sun pull moisture out of soil and crops — so it captures both the dryness and the heat-driven demand that farmers actually feel. The "longest dry spell" and "3/6-month drought" measures only count the length of a dry run, so they miss how hard the heat is pulling water out.

One caveat: IRT shows these as modelled hazard values, not observed records, and a higher value means more of that hazard — it's not a full risk score.

Shall I rank the blocks across Kalahandi, Balangir, Nuapada and Bargarh on aridity, highest first? And do you want the current baseline (1990-2010) or a future period (e.g. 2040-2060)?

### Turn 5

**USER:**

Yes, please rank the blocks on that one. Our pilot starts now and runs three years, so use whichever period fits that best.

**ASSISTANT:**

I have to be straight with you: this measure can't give you a clean top-five.

**Why:** Aridity is published at one decimal place, and at that precision nearly every block in all four districts lands on the same value (0.7 ratio). So the "highest" blocks are a big tie — 10 in Kalahandi, 13 in Balangir, all 5 in Nuapada, and 4 in Bargarh — rather than a shortlist. Only Bargarh shows a second tier (0.8) for blocks like Ambabhona, Attabira, Barpali, Bhatli, Bijepur.

A few things to note:
- These are climate-model estimates (2020-2040, SSP2-4.5 intermediate emissions), not observed records.
- I read "pilot starts now, three years" as the 2020-2040 period — check that matches your intent.
- A higher aridity value means more water stress, but it's a hazard measure, not a full risk score.

**What I can do instead:**
1. Rank on a different drought measure (e.g. longest 3- or 6-month rainfall drought) — these may separate the blocks better.
2. Pull the full aridity value for a shortlist of blocks you're already considering, so you can compare them side by side.
3. Show you the other hazards (heat, extreme rain) for specific blocks to help you weigh them.

Which would help most?

**Based on**
- *Lowest Rainfall against evaporation demand (aridity) among blocks of Kalahandi district, Odisha*
  - Rainfall against evaporation demand (aridity).
  - Current observed conditions are not shown: every value is a climate-model estimate.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - The assistant read your question as 2020-2040 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- *Lowest Rainfall against evaporation demand (aridity) among blocks of Balangir district, Odisha*
  - Rainfall against evaporation demand (aridity).
  - Current observed conditions are not shown: every value is a climate-model estimate.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - The assistant read your question as 2020-2040 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- *Lowest Rainfall against evaporation demand (aridity) among blocks of Nuapada district, Odisha*
  - Rainfall against evaporation demand (aridity).
  - Current observed conditions are not shown: every value is a climate-model estimate.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - The assistant read your question as 2020-2040 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- *Lowest Rainfall against evaporation demand (aridity) among blocks of Bargarh district, Odisha*
  - Rainfall against evaporation demand (aridity).
  - Current observed conditions are not shown: every value is a climate-model estimate.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - The assistant read your question as 2020-2040 for the time period; this is its interpretation, not a default, so check it matches what you meant.

Lowest Rainfall against evaporation demand (aridity) among blocks of Kalahandi district, Odisha
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block            district   state   value
-----------------------------------------------
1     Bhawanipatna     Kalahandi  Odisha  0.7  
1     Dharamagarh      Kalahandi  Odisha  0.7  
1     Golamunda        Kalahandi  Odisha  0.7  
1     Junagarh         Kalahandi  Odisha  0.7  
1     Kalampur         Kalahandi  Odisha  0.7  
1     Karlamunda       Kalahandi  Odisha  0.7  
1     Kesinga          Kalahandi  Odisha  0.7  
1     Lanjigarh        Kalahandi  Odisha  0.7  
1     Madanpur Rampur  Kalahandi  Odisha  0.7  
1     Narala           Kalahandi  Odisha  0.7  

Lowest Rainfall against evaporation demand (aridity) among blocks of Balangir district, Odisha
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block       district  state   value
-----------------------------------------
1     Balangir    Balangir  Odisha  0.7  
1     Bangomunda  Balangir  Odisha  0.7  
1     Belpara     Balangir  Odisha  0.7  
1     Deogaon     Balangir  Odisha  0.7  
1     Gudvella    Balangir  Odisha  0.7  
1     Khaprakhol  Balangir  Odisha  0.7  
1     Loisinga    Balangir  Odisha  0.7  
1     Muribahal   Balangir  Odisha  0.7  
1     Patnagarh   Balangir  Odisha  0.7  
1     Puintala    Balangir  Odisha  0.7  
1     Saintala    Balangir  Odisha  0.7  
1     Titlagarh   Balangir  Odisha  0.7  
1     Turekela    Balangir  Odisha  0.7  

Lowest Rainfall against evaporation demand (aridity) among blocks of Nuapada district, Odisha
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block     district  state   value
---------------------------------------
1     Boden     Nuapada   Odisha  0.7  
1     Khariar   Nuapada   Odisha  0.7  
1     Komna     Nuapada   Odisha  0.7  
1     Nuapada   Nuapada   Odisha  0.7  
1     Sinapali  Nuapada   Odisha  0.7  

Lowest Rainfall against evaporation demand (aridity) among blocks of Bargarh district, Odisha
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block      district  state   value
----------------------------------------
1     Gaisilet   Bargarh   Odisha  0.7  
1     Jharbandh  Bargarh   Odisha  0.7  
1     Padampur   Bargarh   Odisha  0.7  
1     Paikmal    Bargarh   Odisha  0.7  
5     Ambabhona  Bargarh   Odisha  0.8  
5     Attabira   Bargarh   Odisha  0.8  
5     Bargarh    Bargarh   Odisha  0.8  
5     Barpali    Bargarh   Odisha  0.8  
5     Bhatli     Bargarh   Odisha  0.8  
5     Bheden     Bargarh   Odisha  0.8  
5     Bijepur    Bargarh   Odisha  0.8  
5     Sohella    Bargarh   Odisha  0.8  

Notes:
- 5 more block(s) tie with the last place at 0.7 ratio and are included.
- Ranking uses the published ensemble median.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2020-2040 — the assistant's interpretation, not a default; median — IRT's standard choice, not in your question.
- Method: Ranked by 2020-2040 under SSP2-4.5 (intermediate emissions), median of the climate models; lowest value first; ties = equal at 1 decimal place.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- 8 more block(s) tie with the last place at 0.7 ratio and are included.
- 7 more block(s) tie with the last place at 0.8 ratio and are included.

### Turn 6

**USER:**

A big tie won't work for my board. Can you rank all the blocks in the four districts together on whichever other drought measure separates them better, same period?

**ASSISTANT:**

I have to be honest: this measure doesn't separate them either.

**What I found (longest 3-month rainfall drought, 2020-2040, SSP2-4.5 intermediate emissions):**
- Kalahandi: top blocks at 1.7 months (Karlamunda, Narala), rest 1.6
- Balangir: top at 1.6 months, rest 1.5
- Nuapada: all five at 1.5 months
- Bargarh: Bheden 1.6, most 1.5, two at 1.4

The spread across all four districts is only about 1.4 to 1.7 months. IRT flags that the top blocks in each district are within 0.1-0.2 months of each other — smaller than the spread between the climate models themselves (typically ~2 months for a single block). So the order is genuinely uncertain, and I can't give you a defensible top-five.

**The bigger picture:** these four districts are climatically very similar on drought — that's why every measure I've tried (aridity, 3-month drought) clusters them together. IRT's block-level drought values simply don't have the resolution to rank them apart.

**What I can offer instead:**
1. **Compare specific blocks you already shortlist** — pull the full drought + heat + rain profile for, say, 5-6 candidate blocks side by side, so your board sees real differences.
2. **Rank on a different hazard** (e.g. outdoor heat stress or extreme rainfall) that may separate them more.
3. **Look at the model range** for a few blocks — the min/max spread shows how much the models disagree, which is useful context for your board.

Which direction would help?

**Based on**
- *Highest Longest 3-month rainfall drought among blocks of Kalahandi district, Odisha · Median across models*
  - Longest 3-month rainfall drought.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - The assistant read your question as 2020-2040 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- *Highest Longest 3-month rainfall drought among blocks of Balangir district, Odisha · Median across models*
  - Longest 3-month rainfall drought.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - The assistant read your question as 2020-2040 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- *Highest Longest 3-month rainfall drought among blocks of Nuapada district, Odisha · Median across models*
  - Longest 3-month rainfall drought.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - The assistant read your question as 2020-2040 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- *Highest Longest 3-month rainfall drought among blocks of Bargarh district, Odisha · Median across models*
  - Longest 3-month rainfall drought.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - The assistant read your question as 2020-2040 for the time period; this is its interpretation, not a default, so check it matches what you meant.

Highest Longest 3-month rainfall drought among blocks of Kalahandi district, Odisha · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block            district   state   value  Model minimum  Model maximum
-----------------------------------------------------------------------------
1     Karlamunda       Kalahandi  Odisha  1.7    0.5            2.3          
1     Narala           Kalahandi  Odisha  1.7    0.4            2.5          
3     Bhawanipatna     Kalahandi  Odisha  1.6    0.4            2.5          
3     Dharamagarh      Kalahandi  Odisha  1.6    0.3            2.4          
3     Golamunda        Kalahandi  Odisha  1.6    0.4            2.4          
3     Jayapatna        Kalahandi  Odisha  1.6    0.4            2.4          
3     Junagarh         Kalahandi  Odisha  1.6    0.3            2.4          
3     Kalampur         Kalahandi  Odisha  1.6    0.3            2.4          
3     Kesinga          Kalahandi  Odisha  1.6    0.4            2.4          
3     Kokasara         Kalahandi  Odisha  1.6    0.3            2.4          
3     Lanjigarh        Kalahandi  Odisha  1.6    0.3            2.4          
3     Madanpur Rampur  Kalahandi  Odisha  1.6    0.7            2.4          
3     Thuamul Ram Pur  Kalahandi  Odisha  1.6    0.4            2.5          

Highest Longest 3-month rainfall drought among blocks of Balangir district, Odisha · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block       district  state   value  Model minimum  Model maximum
-----------------------------------------------------------------------
1     Bangomunda  Balangir  Odisha  1.6    0.5            2.3          
1     Gudvella    Balangir  Odisha  1.6    0.7            2.3          
1     Khaprakhol  Balangir  Odisha  1.6    0.5            2.0          
1     Muribahal   Balangir  Odisha  1.6    0.5            2.3          
1     Titlagarh   Balangir  Odisha  1.6    0.5            2.4          
6     Agalpur     Balangir  Odisha  1.5    0.7            2.0          
6     Balangir    Balangir  Odisha  1.5    0.5            2.1          
6     Belpara     Balangir  Odisha  1.5    0.5            1.9          
6     Deogaon     Balangir  Odisha  1.5    0.5            2.1          
6     Loisinga    Balangir  Odisha  1.5    0.7            2.0          
6     Patnagarh   Balangir  Odisha  1.5    0.5            1.9          
6     Puintala    Balangir  Odisha  1.5    0.7            2.1          
6     Saintala    Balangir  Odisha  1.5    0.5            2.2          
6     Turekela    Balangir  Odisha  1.5    0.5            2.1          

Highest Longest 3-month rainfall drought among blocks of Nuapada district, Odisha · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block     district  state   value  Model minimum  Model maximum
---------------------------------------------------------------------
1     Boden     Nuapada   Odisha  1.5    0.5            2.1          
1     Khariar   Nuapada   Odisha  1.5    0.5            2.2          
1     Komna     Nuapada   Odisha  1.5    0.5            2.1          
1     Nuapada   Nuapada   Odisha  1.5    0.5            2.1          
1     Sinapali  Nuapada   Odisha  1.5    0.4            2.3          

Highest Longest 3-month rainfall drought among blocks of Bargarh district, Odisha · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block      district  state   value  Model minimum  Model maximum
----------------------------------------------------------------------
1     Bheden     Bargarh   Odisha  1.6    0.6            2.1          
2     Attabira   Bargarh   Odisha  1.5    0.6            2.0          
2     Bargarh    Bargarh   Odisha  1.5    0.4            2.1          
2     Barpali    Bargarh   Odisha  1.5    0.5            2.0          
2     Bhatli     Bargarh   Odisha  1.5    0.5            2.0          
2     Gaisilet   Bargarh   Odisha  1.5    0.5            2.0          
2     Jharbandh  Bargarh   Odisha  1.5    0.5            2.0          
2     Padampur   Bargarh   Odisha  1.5    0.5            2.0          
2     Paikmal    Bargarh   Odisha  1.5    0.5            2.1          
2     Sohella    Bargarh   Odisha  1.5    0.5            2.1          
11    Ambabhona  Bargarh   Odisha  1.4    0.5            2.0          
11    Bijepur    Bargarh   Odisha  1.4    0.4            2.1          

Notes:
- Median and range use the same 21 models in every ranked place.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2020-2040 — the assistant's interpretation, not a default; median — IRT's standard choice, not in your question.
- Method: Ranks the median of complete per-model period averages on common model coverage. Ties are equal at 1 decimal place.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Median and range use the same 20 models in every ranked place.

### Turn 7

**USER:**

Understood. Can you write me a short note for my board on this 3-month drought result: the blocks that come out on top, how sure we can be about them, and what else we should look at to pick five?

**ASSISTANT:**

Here's a draft note for your board:

---

**Drought screening for the five-block pilot (western Odisha)**

We asked IRT (the India Resilience Tool) to rank the blocks of Kalahandi, Balangir, Nuapada and Bargarh on the longest 3-month rainfall drought, for 2020-2040 under SSP2-4.5 (intermediate emissions).

**What came out on top**
- Kalahandi: Karlamunda and Narala (1.7 months), the rest of the district at 1.6
- Balangir: Bangomunda, Gudvella, Khaprakhol, Muribahal, Titlagarh (1.6 months)
- Nuapada: all five blocks (Boden, Khariar, Komna, Nuapada, Sinapali) at 1.5 months
- Bargarh: Bheden (1.6 months), most others at 1.5

**How sure we can be**
Not very. The spread across all four districts is only about 1.4 to 1.7 months, and IRT notes the top blocks in each district sit within 0.1-0.2 months of each other — smaller than the spread between the climate models themselves (typically around 2 months for a single block). In other words, the ranking order is uncertain, and these are modelled hazard values, not observed records. A higher value means more of that hazard; it is not a full risk score.

**What this means**
The four districts are climatically very similar on drought, so IRT's block-level drought values cannot cleanly separate them into a top five. We should not present a ranked list as if the order were precise.

**What to look at next to pick five**
1. Compare a shortlist of candidate blocks side by side on the full set of hazards (drought, heat, extreme rainfall) to see real differences.
2. Consider a different measure (e.g. outdoor heat stress or extreme rainfall) that may separate the blocks more.
3. Review the model range (min-max) for the finalists to understand how much the models disagree.
4. Bring in local knowledge — soil, water sources, crop mix, and existing infrastructure — which IRT does not cover.

---

Want me to pull the full hazard profile for a shortlist of candidate blocks so you can compare them directly?

### Final user message (not sent to the assistant)

Thanks, this note gives me something to take to the board, and we will weigh it with local knowledge to choose the five. [DONE]
