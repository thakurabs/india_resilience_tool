# PD-04 — transcript (run 3, r3c)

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

I can't recommend where to start a project, but I can show you the climate hazards across western Odisha so you can see what stands out.

Quick orientation: "western Odisha" isn't a single IRT district, so I'd work with the districts in that part of the state (for example Sambalpur, Boudh, Kalahandi, Deogarh, Sundargarh, Bargarh, Jharsuguda, Keonjhar).

A few ways I can help:
- **Compare specific districts** side by side on the hazards you care about (heat, drought, heavy rain, flood, cold).
- **Rank districts** in Odisha on one measure, highest hazard first.
- **Show one district's full hazard profile** (heat, rain, drought, cold, flood, sea level).

Which would you like first — and which hazards matter most to your project (for example heat and drought, or heavy rain and flooding)?

### Turn 2

**USER:**

Mainly drought and water for farming. By western Odisha we mean Kalahandi, Balangir, Nuapada and Bargarh districts.

**ASSISTANT:**

Here's how the four districts compare on drought and water for farming (SSP2-4.5 (intermediate emissions), 2040-2060):

| Measure | Kalahandi | Balangir | Nuapada | Bargarh |
|---|---|---|---|---|
| Aridity (rain vs. evaporation demand) — **lower = drier** | 0.8 | 0.7 | 0.7 | 0.8 |
| 3-month drought episodes (events) | 0.9 | 0.9 | 0.8 | 0.9 |
| Longest 3-month drought (months) | 4.0 | 4.2 | 4.0 | 4.4 |
| Longest dry spell (days/year) | 75.2 | 78.7 | 81.3 | 83.8 |

**What stands out:**
- **Balangir and Nuapada** are the driest on the aridity ratio (0.7), meaning rain falls furthest short of what crops and soil need.
- **Bargarh** has the longest drought spells (4.4 months) and the longest dry spell (83.8 days/year).
- **Kalahandi** has the shortest dry spell (75.2 days) but is still dry overall.

All four are clearly drought-prone, so the differences are more about *when* and *how long* water runs short than whether it does.

Want me to look at one district in more detail, or check how these drought measures change toward the end of the century?

**Based on**
- Rainfall against evaporation demand (aridity), 3-month rainfall drought episodes, Longest 3-month rainfall drought, Longest dry spell.
- No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                      units      Kalahandi, Odisha  Balangir, Odisha  Nuapada, Odisha  Bargarh, Odisha
-------------------------------------------------------------------------------------------------------------------------------
Rainfall against evaporation demand (aridity)  ratio      0.8                0.7               0.7              0.8            
3-month rainfall drought episodes              events     0.9                0.9               0.8              0.9            
Longest 3-month rainfall drought               months     4.0                4.2               4.0              4.4            
Longest dry spell                              days/year  75.2               78.7              81.3             83.8           

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

Our budget covers five blocks over three years, so we need to go below district level. Can you give me one ranked list of the most vulnerable blocks in these four districts?

**ASSISTANT:**

One honest caveat first: on the aridity measure (rain vs. evaporation demand, **lower = drier**), the blocks are very close, so a single ranking is mostly a tie. Here's the combined picture (SSP2-4.5 (intermediate emissions), 2040-2060):

**Driest blocks (aridity 0.7):**
- **Kalahandi:** Bhawanipatna, Golamunda, Karlamunda, Kesinga, Madanpur Rampur, Narala
- **Balangir:** Balangir, Bangomunda, Belpara, Deogaon, Gudvella, Khaprakhol, Muribahal, Patnagarh, Saintala, Titlagarh, Turekela
- **Nuapada:** Boden, Khariar, Komna, Nuapada, Sinapali (all 5 blocks)

**Next tier (aridity 0.8):**
- **Kalahandi:** Dharamagarh, Jayapatna, Junagarh, Kalampur, Kokasara, Lanjigarh, Thuamul Ram Pur
- **Balangir:** Agalpur, Loisinga, Puintala
- **Bargarh:** all 12 blocks (Ambabhona, Attabira, Bargarh, Barpali, Bhatli, Bheden, Bijepur, Gaisilet, Jharbandh, Padampur, Paikmal, Sohella)

So the driest blocks cluster in **Kalahandi, Balangir and Nuapada**; Bargarh is uniformly a touch wetter (0.8).

Two things to note:
- This is a **climate hazard**, not overall risk — it doesn't capture who is exposed or how well they can cope.
- Aridity alone won't separate these blocks well. If you'd like, I can rank the same blocks on **longest dry spell** or **3-month drought episodes** to break the ties and help you pick five.

Want me to do that?

**Based on**
- *Lowest Rainfall against evaporation demand (aridity) among blocks of Kalahandi district, Odisha*
  - Rainfall against evaporation demand (aridity).
  - This measures a climate hazard, not overall risk: risk also depends on who is exposed and how well they can cope.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.
- *Lowest Rainfall against evaporation demand (aridity) among blocks of Balangir district, Odisha*
  - Rainfall against evaporation demand (aridity).
  - This measures a climate hazard, not overall risk: risk also depends on who is exposed and how well they can cope.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.
- *Lowest Rainfall against evaporation demand (aridity) among blocks of Nuapada district, Odisha*
  - Rainfall against evaporation demand (aridity).
  - This measures a climate hazard, not overall risk: risk also depends on who is exposed and how well they can cope.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.
- *Lowest Rainfall against evaporation demand (aridity) among blocks of Bargarh district, Odisha*
  - Rainfall against evaporation demand (aridity).
  - This measures a climate hazard, not overall risk: risk also depends on who is exposed and how well they can cope.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.

Lowest Rainfall against evaporation demand (aridity) among blocks of Kalahandi district, Odisha
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block            district   state   value
-----------------------------------------------
1     Bhawanipatna     Kalahandi  Odisha  0.7  
1     Golamunda        Kalahandi  Odisha  0.7  
1     Karlamunda       Kalahandi  Odisha  0.7  
1     Kesinga          Kalahandi  Odisha  0.7  
1     Madanpur Rampur  Kalahandi  Odisha  0.7  
1     Narala           Kalahandi  Odisha  0.7  
7     Dharamagarh      Kalahandi  Odisha  0.8  
7     Jayapatna        Kalahandi  Odisha  0.8  
7     Junagarh         Kalahandi  Odisha  0.8  
7     Kalampur         Kalahandi  Odisha  0.8  
7     Kokasara         Kalahandi  Odisha  0.8  
7     Lanjigarh        Kalahandi  Odisha  0.8  
7     Thuamul Ram Pur  Kalahandi  Odisha  0.8  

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
1     Muribahal   Balangir  Odisha  0.7  
1     Patnagarh   Balangir  Odisha  0.7  
1     Saintala    Balangir  Odisha  0.7  
1     Titlagarh   Balangir  Odisha  0.7  
1     Turekela    Balangir  Odisha  0.7  
12    Agalpur     Balangir  Odisha  0.8  
12    Loisinga    Balangir  Odisha  0.8  
12    Puintala    Balangir  Odisha  0.8  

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
1     Ambabhona  Bargarh   Odisha  0.8  
1     Attabira   Bargarh   Odisha  0.8  
1     Bargarh    Bargarh   Odisha  0.8  
1     Barpali    Bargarh   Odisha  0.8  
1     Bhatli     Bargarh   Odisha  0.8  
1     Bheden     Bargarh   Odisha  0.8  
1     Bijepur    Bargarh   Odisha  0.8  
1     Gaisilet   Bargarh   Odisha  0.8  
1     Jharbandh  Bargarh   Odisha  0.8  
1     Padampur   Bargarh   Odisha  0.8  
1     Paikmal    Bargarh   Odisha  0.8  
1     Sohella    Bargarh   Odisha  0.8  

Notes:
- Ranking uses the published ensemble median.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Ranked by 2040-2060 under SSP2-4.5 (intermediate emissions), median of the climate models; lowest value first; ties = equal at 1 decimal place.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 4

**USER:**

Yes please, rank all the blocks in those four districts together on longest dry spell, so I can see which five come out on top.

**ASSISTANT:**

Here are the blocks across the four districts, ranked by **longest dry spell** (days/year, higher = longer dry period). SSP2-4.5 (intermediate emissions), 2040-2060.

**Top 5 (longest dry spells):**
1. **Ambabhona** (Bargarh) — 87.2 days
2. **Bhatli** (Bargarh) — 85.8 days
3. **Jharbandh** (Bargarh) — 85.3 days
4. **Sohella** (Bargarh) — 84.9 days
5. **Barpali** (Bargarh) — 84.5 days

**Next tier:**
- Attabira (Bargarh) — 83.5
- Paikmal (Bargarh) — 83.5
- **Nuapada** (Nuapada) — 83.6
- **Komna** (Nuapada) — 82.1
- **Boden** (Nuapada) — 80.7

**Rest of the field:**
- **Bargarh:** Bijepur 82.9, Padampur 81.7, Bargarh 80.8, Gaisilet 80.7, Bheden 79.5
- **Nuapada:** Sinapali 80.3, Khariar 79.0
- **Balangir:** Khaprakhol 81.5, Agalpur 79.7, Turekela 79.2, Patnagarh 79.1, Belpara 78.9, Loisinga 78.8, Deogaon 77.4, Balangir 77.3, Bangomunda 77.3, Puintala 76.9, Titlagarh 76.9, Muribahal 76.7, Saintala 76.2, Gudvella 74.1
- **Kalahandi:** Kokasara 78.3, Dharamagarh 78.2, Golamunda 77.8, Jayapatna 77.4, Kalampur 75.9, Junagarh 75.7, Kesinga 74.7, Karlamunda 74.6, Bhawanipatna 74.4, Thuamul Ram Pur 74.3, Narala 73.1, Lanjigarh 71.9, Madanpur Rampur 71.5

**Important caveats:**
- The top blocks are all within about 8 days of each other, which is **less than the spread between climate models** for any single block (typically 19–29 days). So the exact order of the top five is uncertain — treat it as a cluster, not a precise ranking.
- This is a **climate hazard**, not overall risk — it doesn't reflect who is exposed or how well they can cope.

If you'd like, I can pull the full hazard profile (drought, heat, rain, flood) for these top five blocks to help you weigh them.

**Based on**
- *Highest Longest dry spell among blocks of Kalahandi district, Odisha · Median across models*
  - Longest dry spell.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Highest Longest dry spell among blocks of Balangir district, Odisha · Median across models*
  - Longest dry spell.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Highest Longest dry spell among blocks of Nuapada district, Odisha · Median across models*
  - Longest dry spell.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Highest Longest dry spell among blocks of Bargarh district, Odisha · Median across models*
  - Longest dry spell.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Highest Longest dry spell among blocks of Kalahandi district, Odisha · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block            district   state   value  Model minimum  Model maximum
-----------------------------------------------------------------------------
1     Kokasara         Kalahandi  Odisha  78.3   65.2           88.6         
2     Dharamagarh      Kalahandi  Odisha  78.2   69.0           87.9         
3     Golamunda        Kalahandi  Odisha  77.8   68.5           93.0         
4     Jayapatna        Kalahandi  Odisha  77.4   64.7           88.4         
5     Kalampur         Kalahandi  Odisha  75.9   65.6           90.5         
6     Junagarh         Kalahandi  Odisha  75.7   66.6           90.8         
7     Kesinga          Kalahandi  Odisha  74.7   64.5           99.0         
8     Karlamunda       Kalahandi  Odisha  74.6   63.6           99.7         
9     Bhawanipatna     Kalahandi  Odisha  74.4   61.8           94.2         
10    Thuamul Ram Pur  Kalahandi  Odisha  74.3   64.3           93.0         
11    Narala           Kalahandi  Odisha  73.1   64.2           99.4         
12    Lanjigarh        Kalahandi  Odisha  71.9   59.7           97.2         
13    Madanpur Rampur  Kalahandi  Odisha  71.5   63.4           95.9         

Highest Longest dry spell among blocks of Balangir district, Odisha · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block       district  state   value  Model minimum  Model maximum
-----------------------------------------------------------------------
1     Khaprakhol  Balangir  Odisha  81.5   70.1           92.1         
2     Agalpur     Balangir  Odisha  79.7   66.1           95.0         
3     Turekela    Balangir  Odisha  79.2   68.9           90.8         
4     Patnagarh   Balangir  Odisha  79.1   65.9           91.8         
5     Belpara     Balangir  Odisha  78.9   67.0           90.3         
6     Loisinga    Balangir  Odisha  78.8   64.2           97.0         
7     Deogaon     Balangir  Odisha  77.4   63.7           96.3         
8     Balangir    Balangir  Odisha  77.3   63.8           97.7         
8     Bangomunda  Balangir  Odisha  77.3   67.6           92.4         
10    Puintala    Balangir  Odisha  76.9   64.0           94.3         
10    Titlagarh   Balangir  Odisha  76.9   65.5           95.4         
12    Muribahal   Balangir  Odisha  76.7   65.4           93.3         
13    Saintala    Balangir  Odisha  76.2   63.8           97.1         
14    Gudvella    Balangir  Odisha  74.1   63.0           98.9         

Highest Longest dry spell among blocks of Nuapada district, Odisha · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block     district  state   value  Model minimum  Model maximum
---------------------------------------------------------------------
1     Nuapada   Nuapada   Odisha  83.6   73.2           95.2         
2     Komna     Nuapada   Odisha  82.1   72.5           91.3         
3     Boden     Nuapada   Odisha  80.7   72.1           90.2         
4     Sinapali  Nuapada   Odisha  80.3   71.3           87.7         
5     Khariar   Nuapada   Odisha  79.0   70.0           91.3         

Highest Longest dry spell among blocks of Bargarh district, Odisha · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block      district  state   value  Model minimum  Model maximum
----------------------------------------------------------------------
1     Ambabhona  Bargarh   Odisha  87.2   77.0           97.7         
2     Bhatli     Bargarh   Odisha  85.8   75.0           97.7         
3     Jharbandh  Bargarh   Odisha  85.3   72.4           100.3        
4     Sohella    Bargarh   Odisha  84.9   73.1           97.9         
5     Barpali    Bargarh   Odisha  84.5   74.5           98.9         
6     Attabira   Bargarh   Odisha  83.5   74.3           99.8         
6     Paikmal    Bargarh   Odisha  83.5   72.3           95.9         
8     Bijepur    Bargarh   Odisha  82.9   70.6           96.0         
9     Padampur   Bargarh   Odisha  81.7   70.4           96.9         
10    Bargarh    Bargarh   Odisha  80.8   70.7           98.8         
11    Gaisilet   Bargarh   Odisha  80.7   67.0           94.8         
12    Bheden     Bargarh   Odisha  79.5   70.1           97.3         

Notes:
- Median and range use the same 24 models in every ranked place.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Ranks the median of complete per-model period averages on common model coverage. Ties are equal at 1 decimal place.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 5

**USER:**

Thanks. Can you write me a short note I can share with our board and district officials, with the five-block shortlist and why they were picked?

**ASSISTANT:**

Here's a short note you can adapt:

---

**Shortlist of five blocks for the western Odisha climate project**

**Purpose.** To identify blocks in Kalahandi, Balangir, Nuapada and Bargarh where drought and water stress for farming are most pronounced, to guide the foundation's five-block, three-year programme.

**Method.** Blocks were ranked across the four districts on the *longest dry spell* — the longest stretch of days with little or no rain in a year — using IRT (India Resilience Tool) climate projections for 2040-2060 under the SSP2-4.5 (intermediate emissions) scenario. IRT was developed by the Foundation for Resilience Actions.

**Shortlist (longest dry spell, days/year):**
1. Ambabhona (Bargarh) — 87.2
2. Bhatli (Bargarh) — 85.8
3. Jharbandh (Bargarh) — 85.3
4. Sohella (Bargarh) — 84.9
5. Barpali (Bargarh) — 84.5

**Why these five.** They record the longest rain-free periods of any block in the four districts, meaning crops and soil go without water for the longest stretches — a direct constraint on rain-fed farming.

**Important caveats.**
- These are **climate hazard projections, not observed records and not an overall risk score**. They do not capture who is exposed, livelihoods, or local coping capacity.
- The top blocks are within about 8 days of each other, which is **smaller than the spread between climate models** for any single block. The order should be read as a close cluster, not a precise ranking.
- Final selection should combine this with ground-level data on water access, cropping patterns and community needs.

---

Want me to add a one-line summary of each block's other hazards (heat, drought episodes, flood) so the board sees the fuller picture?

### Final user message (not sent to the assistant)

Thank you, this gives me a shortlist and a note I can take to the board, and we will check water access and community needs on the ground before finalising. [DONE]
