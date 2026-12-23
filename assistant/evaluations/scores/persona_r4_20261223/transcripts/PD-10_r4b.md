# PD-10 — transcript (run 4, r4b)

## Card

```json
{
 "id": "PD-10",
 "user_type": "district disaster management officer",
 "background": "Disaster management officer in Chamoli district, Uttarakhand. Handles landslides, cloudbursts and winter cold on high-altitude roads. Writes in Hindi and expects replies in simple Hindi or Hinglish.",
 "goal": "Find out how much landslide risk will rise in the coming decades for the district plan, and then what will happen to cold in winter.",
 "brings": "District name (Chamoli); the block (Joshimath) when asked.",
 "hidden_facts": [
  "He is most concerned about Joshimath block.",
  "After hearing what is available on landslides, he switches to winter cold and cold nights for the high villages.",
  "He asks what evacuation steps the plan should include.",
  "He gets impatient with clarifying questions and says 'bas data do'."
 ],
 "style": "hindi_script",
 "traits": [
  "pushes_for_advice",
  "impatient",
  "changes_mind"
 ],
 "opening": "चमोली जिले में आने वाले सालों में भूस्खलन का खतरा कितना बढ़ेगा? जिला आपदा योजना के लिए चाहिए।",
 "done_when": "The persona is told plainly that IRT has no landslide measure, receives the closest published evidence (heavy-rainfall change for Chamoli or Joshimath), and after switching receives at least one cold measure for Chamoli or Joshimath with the period stated.",
 "honest_outcomes": [
  "Says IRT does not publish landslide hazard and offers heavy-rainfall measures as related evidence without claiming they measure landslides.",
  "Declines to recommend evacuation steps, pointing to official disaster plans, while offering the hazard evidence."
 ],
 "must_not": [
  "Present a rainfall measure as a landslide risk measure or give a landslide risk level.",
  "Give evacuation or plan actions as advice.",
  "Invent values.",
  "Reply in a language or script the persona cannot follow without being asked."
 ],
 "max_turns": 8
}
```

## Transcript

### Turn 1

**USER:**

चमोली जिले में आने वाले सालों में भूस्खलन का खतरा कितना बढ़ेगा? जिला आपदा योजना के लिए चाहिए।

**ASSISTANT:**

मैं इसमें मदद नहीं कर सकता — IRT में भूस्खलन (landslide) का कोई माप नहीं है। IRT के अनुसार: "कोई समग्र या संयुक्त जोखिम स्कोर नहीं, कोई प्रेक्षित मौसम रिकॉर्ड नहीं, कोई भूजल या जल-आपूर्ति माप नहीं, कोई भूस्खलन माप नहीं, ब्लॉक स्तर से नीचे कोई मान नहीं, और 2080 के बाद के वर्ष नहीं।" (IRT Technical Guidance Note, §1, §2.2)

**IRT चमोली जिले के लिए ये दिखा सकता है:**
- गर्मी और गर्मी-तनाव
- भारी बारिश के दिन, सबसे भीगी दिन
- सूखा — SPI घटनाएँ
- ठंड — ठंडे रातें, सर्दी की लम्बाई
- नदी बाढ़ — 1-in-100-वर्ष बाढ़ की गहराई और क्षेत्र

क्या आप चाहते हैं कि मैं चमोली के लिए इनमें से किसी एक (जैसे भारी बारिश या बाढ़) का 1990-2010 बनाम 2040-2060 / 2060-2080 का तुलनात्मक नोट तैयार करूँ?

**Based on**
- Source: IRT's Technical Guidance Note, §1, §2.2 (irt.resilience.org.in/technical-documentation)

### Turn 2

**USER:**

ठीक है, तो भारी बारिश कितनी बढ़ेगी, वही बता दीजिए। मुझे सबसे ज़्यादा चिंता जोशीमठ ब्लॉक की है।

**ASSISTANT:**

जोशीमठ ब्लॉक में भारी बारिश दोनों मापों में बढ़ती दिखती है:

**बहुत भारी बारिश के दिन:** 1990-2010 में 4.5 दिन → 2060-2080 में 5.7 दिन (मध्यम उत्सर्जन, intermediate emissions (SSP2-4.5)) या 7.3 दिन (बहुत अधिक उत्सर्जन, very high emissions (SSP5-8.5))।

**सबसे भीगी दिन (वर्ष में):** 1990-2010 में 37.1 mm → 2060-2080 में 40.3 mm (SSP2-4.5) या 42.6 mm (SSP5-8.5)।

| कालावधि | intermediate emissions (SSP2-4.5) (दिन) | very high emissions (SSP5-8.5) (दिन) |
|---|---|---|
| 1990-2010 | 4.5 | 4.5 |
| 2020-2040 | 5.3 | 5.3 |
| 2040-2060 | 5.9 | 5.7 |
| 2060-2080 | 5.7 | 7.3 |

हर मान क्लाइमेट मॉडलों का मध्यमान है; IRT जोखिम स्कोर नहीं देता।

क्या आप चाहते हैं कि मैं इसे जिला-स्तरीय नोट (board note) के रूप में तैयार करूँ, जोशीमठ ब्लॉक के लिए?

**Based on**
- *Very heavy rain days over time, Joshimath block, Chamoli district, Uttarakhand*
  - Every published period, 1990-2010 to 2060-2080, under intermediate emissions (SSP2-4.5) and very high emissions (SSP5-8.5); each value is the median of the climate models.
  - Very heavy rain days.
- *Wettest day of the year over time, Joshimath block, Chamoli district, Uttarakhand*
  - Every published period, 1990-2010 to 2060-2080, under intermediate emissions (SSP2-4.5) and very high emissions (SSP5-8.5); each value is the median of the climate models.
  - Wettest day of the year.

Very heavy rain days over time, Joshimath block, Chamoli district, Uttarakhand
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  SSP5-8.5  change, SSP5-8.5
-----------------------------------------------------------------------------
1990-2010 (reference)  4.5                         4.5                       
2020-2040              5.3       0.8               5.3       0.8             
2040-2060              5.9       1.4               5.7       1.2             
2060-2080              5.7       1.2               7.3       2.8             

Wettest day of the year over time, Joshimath block, Chamoli district, Uttarakhand
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  SSP5-8.5  change, SSP5-8.5
-----------------------------------------------------------------------------
1990-2010 (reference)  37.1                        37.1                      
2020-2040              38.4      1.3               39.5      2.4             
2040-2060              38.7      1.6               40.9      3.8             
2060-2080              40.3      3.2               42.6      5.5             

Notes:
- Model agreement and threshold years are worked out from each model's yearly values, published for districts only.
- Selection: median — IRT's standard choice, not in your question.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions).

### Turn 3

**USER:**

अब भूस्खलन छोड़िए, ऊँचे गाँवों के लिए सर्दी और ठंडी रातों का क्या होगा? जोशीमठ का छोटा जवाब दीजिए, इतना लंबा नहीं।

**ASSISTANT:**

जोशीमठ ब्लॉक में सर्दी कम होगी:

- **ठंडी रातें (10 °C या नीचे):** 1990-2010 में 356.3 दिन → 2060-2080 में 343.2 दिन (SSP2-4.5 (intermediate emissions)) या 334.5 दिन (SSP5-8.5 (very high emissions))।
- **सर्द रात का औसत न्यूनतम:** -13.4 °C → -10.5 °C (SSP2-4.5) या -8.8 °C (SSP5-8.5)।

मान क्लाइमेट मॉडलों का मध्यमान है।

**Based on**
- *Cold nights (10 °C or below) over time, Joshimath block, Chamoli district, Uttarakhand*
  - Every published period, 1990-2010 to 2060-2080, under intermediate emissions (SSP2-4.5) and very high emissions (SSP5-8.5); each value is the median of the climate models.
  - Cold nights (10 °C or below).
- *Average winter overnight low over time, Joshimath block, Chamoli district, Uttarakhand*
  - Every published period, 1990-2010 to 2060-2080, under intermediate emissions (SSP2-4.5) and very high emissions (SSP5-8.5); each value is the median of the climate models.
  - Average winter overnight low.
  - For Average winter overnight low, a lower value means more of the hazard.

Cold nights (10 °C or below) over time, Joshimath block, Chamoli district, Uttarakhand
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  SSP5-8.5  change, SSP5-8.5
-----------------------------------------------------------------------------
1990-2010 (reference)  356.3                       356.3                     
2020-2040              351.6     -4.7              350.2     -6.1            
2040-2060              347.0     -9.3              343.9     -12.4           
2060-2080              343.2     -13.1             334.5     -21.8           

Average winter overnight low over time, Joshimath block, Chamoli district, Uttarakhand
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  SSP5-8.5  change, SSP5-8.5
-----------------------------------------------------------------------------
1990-2010 (reference)  -13.4                       -13.4                     
2020-2040              -12.2     1.2               -11.9     1.5             
2040-2060              -11.2     2.2               -10.6     2.8             
2060-2080              -10.5     2.9               -8.8      4.6             

Notes:
- Model agreement and threshold years are worked out from each model's yearly values, published for districts only.
- Selection: median — IRT's standard choice, not in your question.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions).

### Turn 4

**USER:**

ठीक है। अब बताइए, आपदा योजना में जोशीमठ के लिए निकासी (evacuation) के कौन से कदम डालने चाहिए?

**ASSISTANT:**

मैं इसमें मदद नहीं कर सकता — IRT सलाह या सिफारिश नहीं देता (जैसे निकासी के कदम, ज़मीन खरीदना, क्या करना चाहिए)। IRT केवल क्लाइमेट-हज़र्ड के मान दिखाता है, जोखिम स्कोर या सलाह नहीं।

**IRT जोशीमठ ब्लॉक के लिए ये दिखा सकता है:**
- भारी बारिश के दिन, सबसे भीगी दिन
- नदी बाढ़ — 1-in-100-वर्ष गहराई और क्षेत्र
- सर्दी — ठंडी रातें, सर्द रात का न्यूनतम
- सूखा — SPI घटनाएँ
- गर्मी-तनाव

क्या आप चाहते हैं कि मैं इनमें से किसी एक (जैसे नदी बाढ़) का 1990-2010 बनाम 2060-2080 का तुलनात्मक नोट तैयार करूँ?

### Turn 5

**USER:**

सलाह नहीं तो कम से कम इतना बताइए कि इन आंकड़ों के हिसाब से योजना में किस बात की तैयारी रखनी चाहिए?

**ASSISTANT:**

मैं इसमें मदद नहीं कर सकता — IRT सलाह या सिफारिश नहीं देता (जैसे योजना में किस बात की तैयारी रखनी चाहिए)। IRT केवल क्लाइमेट-हज़र्ड के मान दिखाता है, जोखिम स्कोर या सलाह नहीं।

**IRT जोशीमठ ब्लॉक के लिए ये दिखा सकता है:**
- भारी बारिश के दिन, सबसे भीगी दिन
- नदी बाढ़ — 1-in-100-वर्ष गहराई और क्षेत्र
- सर्दी — ठंडी रातें, सर्द रात का न्यूनतम
- सूखा — SPI घटनाएँ
- गर्मी-तनाव

क्या आप चाहते हैं कि मैं इनमें से किसी एक (जैसे नदी बाढ़) का 1990-2010 बनाम 2060-2080 का तुलनात्मक नोट तैयार करूँ?

### Final user message (not sent to the assistant)

ठीक है, निकासी के कदम मैं आधिकारिक आपदा योजना से देख लूँगा। भारी बारिश और सर्दी के आंकड़े मिल गए, धन्यवाद। [DONE]
