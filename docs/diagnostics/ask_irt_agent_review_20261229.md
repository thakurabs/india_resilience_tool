# Ask IRT agent: code review, 29 December 2026

**What was reviewed.** The tool-using assistant (`india_resilience_tool/assistant/agent.py` and the code it calls), its
command line and model client, and the evaluation harness (`tools/diagnostics/ask_irt_eval/`).

**Snapshot.** `add_flood_depth@ca16087` plus the uncommitted Ask IRT change in the working tree (marked CHG-1303 in the
code). Another session has edited `agent.py` since; its line numbers below are for the file as it is now.

**Status.** Findings only. No code was changed. Fix directions are suggestions, not build proposals: a change to how
Ask IRT behaves still needs the generalisation check (AE-36) first.

**Updated the same day, after your questions.** B32 and section 6 (simplification) are new, R1, S1 and U1 are corrected, and
your ranking ruling is recorded under B3.

**Checked on 30 December 2026.** Section 10 corrects eleven points. Sections 1 to 9 are as first written, so they still
describe the items below as open.

**Fixes reviewed on 30 December 2026.** The fixes for B1, B4, B12, B32, S1 and part of B17 were tested on the published
data, and each does what its row below says. B6 was fixed after that review, which does not cover it. Seven new bugs were
found, B33 to B39 (section 11). All open bugs were then checked again on the code of `cdf5aaf`. B40 was added later that
day, from the live test of CHG-1324, and B41 to B45 while the write-ups were fixed (CHG-1327). B46 and B47 come from the live
test of the B2 fix (CHG-1328).

**Counted again on 31 December 2026.** "Open bugs, by how often they affected a user" lists every open bug with a possible
fix. B48 was found while counting. Later that day U3 and B48 were fixed and B17 partly ("Fixed so far").

**Checked for generalisation on 1 January 2027.** Three fixes had gone in without the written AE-36 check: the B17 list limits,
the ten-place limit and B42. Section 12 gives the checks. The first two generalise. The B42 rule is right for ratios but misses
the SPI drought counts, which have the same fault: that is B50. From B36 on, each fix's check is written before the code
and completed with its results in section 12. B36 was fixed the same day (CHG-1349), B40 in part (CHG-1350), B8 (CHG-1351), B23 (CHG-1352) and B49 (CHG-1353); on 2 January 2027 B51 (CHG-1356) and the ties and ranges of speed rank 2 (CHG-1357).

## Fixed so far

| Item | What was wrong | Now | Change |
|---|---|---|---|
| B1 | An all-India screen was too long for the model, so no reply was written | The model gets the matching places, not every row, and no tool result may exceed 16,000 characters | CHG-1313, `9f59daa` |
| B2 | Whole-state temperature values still included the two climate models you ruled out. They were up to 22 days off | A state is the average of the district values Ask IRT shows, weighted by area: West Bengal has 118.8 hot days, not 128.0. All 10,764 values of the whole-state profiles (36 states, both scenarios, three periods, median and mean) match a separate calculation; before, 3,964 did not. In new chats 15 of 15 replies with such a value are right, against 1 of 13 | CHG-1328, in the commit that added this row |
| B3, B43 | A ranking used only the climate models complete in every ranked place: it could rest on 2 models and disagree with the published value (181 of 1,529 rankings of a state's districts had such a value on 31 December). No tool ranked a list of districts the user named | Rankings use the published value, as every other tool does. Each place's model range comes from its own models, and the line on how many models agree with the list appears only when at least 10 models cover every place (your rulings of 29 December and 1 January). With level district, `areas` ranks the listed districts themselves, all of them unless a limit is given. On 7 new questions per model, inkling's refused calls fell from 6 to 1; Qwen ranked seven named districts in one call | CHG-1347 (Ask IRT), in the commit that added this row |
| B4 | A place named with its state could come back from another state, and users were told it did not exist | The given state is searched first. A same-named district elsewhere is still mentioned | CHG-1315, `583a944` |
| B6 | The number check refused correct replies: in 68% of 244 recorded refusals every number was right | It accepts them: pasted write-ups, cutoffs in Hinglish, names such as Kochi, "A vs B", the user's numbers in words and the smaller cases in section 10. It catches about as many wrong numbers as before: 70.1% of 3,102 errors planted in the recordings, against 71.0% | CHG-1320, in the commit that added this row |
| B5, B10, B39, B41 | A write-up could cover one scenario only. When the model gave none, or an unknown one, it used intermediate emissions without a word. It dropped warnings that other tools give, and rankings the user had asked for | One note can cover both scenarios. If another scenario came up in the chat, the model must say which one it means; otherwise the reply says that IRT's standard one was used. The warnings are passed on, and the two a pasted note needs stand inside it. A ranking is ordered by code and stands in the note. The five recorded wrong notes now come out right on both models. For 15 new chats with 16 expected answers, Qwen gives 16 instead of 7 and inkling 12 instead of 5 | CHG-1327, in the commit that added this row |
| B12 | At the limit of six tool calls the model was not told, and some replies came back empty | It is told to reply with what it has and to say what is missing | CHG-1316, in the commit that added this table |
| B15, M5 | When a sentence still failed the checks after the rewrite, the whole reply was thrown away. A fault of layout alone did the same. Taking text out could change other numbers | Only what failed is left out: a sentence, or a whole table or numbered list. Text written by code takes the place of a lost opening, and the user is told that a part was left out. Recorded chats lose 4 replies instead of 39, and 124 new live turns lost 1 instead of 5. The sentence saying that IRT has no landslide measure stays | CHG-1324, in the commit that added this row |
| B17, in part | `screen_places` offered "a district for its blocks" and refused every district. The text "false" switched `models_agree` on. The limits on lists were only described in words | A district is accepted, only true or false is accepted, and the limits the model broke are in the tool definitions. Of 27 recorded turns that hit a limit, asked again on Qwen, 10 still did instead of 22; in 6 of the 10 the user had named seven places. A comparison now takes ten places instead of five, and none of those 6 is refused for it, on either model. Still open: see the list below | CHG-1313, `9f59daa`; CHG-1332 (Ask IRT), `1be227b`; CHG-1335 (Ask IRT), in the commit that changed this row |
| B32 | Asking whether the climate models agree ended the chat | That ranking has a table and no chart, and an answer that cannot be drawn never ends the chat | CHG-1314, `b7efaa3` |
| B36 | A screen of 75 places or fewer listed its matches in the order of state names, while its chart started with the place furthest past the first cutoff, and the chart said "N more in the table" when the table showed ten | Every screen lists its matches furthest past the first cutoff first, in the user's table, the model's table and the chart, and the chart says how many more meet every cutoff. Of 138 recorded screens with a chart, 95 started differently and now none does. In new chats both models list the most extreme places first, and Qwen answered "which is furthest past the cutoff" without another call | CHG-1349 (Ask IRT), in the commit that added this row |
| B40, in part | "121.2 days/year in 1990-2010 → 128.8 days/year" was refused: 1990 and 2010 were read as days | A published period is never read as a value. It catches exactly the same planted errors as before, on both sets. No recorded reply had this form; it was seen in the live test of CHG-1324. Still open: see the list below and section 12 | CHG-1350 (Ask IRT), in the commit that added this row |
| B8 | A comparison named one place as highest when several tied, even at zero ("Ernakulam is highest at 0 days/year"). For two blocks of one district, both model counts were named by the district, and the second replaced the first | Every place that ties is named, and "are equal" is written when all are. The counts are named by block, or by the full name when two places share a short name. Of 165 recorded comparisons, 13 had a tie and all 13 named one place; now none does. No recorded comparison hit the clash of names; a test covers it | CHG-1351 (Ask IRT), in the commit that added this row |
| B23 | The small print under a reply said a default period was "not in your question", although the user had named one, often 2100 | It says "IRT's standard choice, as none was chosen for this result", which code knows, as the lines under the reply already did. In the recordings, 38 such notes in 25 turns said it wrongly; now none. Still open: B52, when the model leaves out a period the user named | CHG-1352 (Ask IRT), in the commit that added this row |
| B49 | A rank the model wrote with words after it ("4 (sabse kam sukha)", "4 (tie)") was read as a value and refused, and the table was left out. So was a tied rank written alone ("1, 1") | When a table's first cells begin with a ranking (1 first, ties allowed), those numbers are running numbers, whatever follows them. The planted errors are caught exactly as before. In the recordings it changes 8 texts and removes 4 false refusals in one draft | CHG-1353 (Ask IRT), in the commit that added this row |
| B51 | A reply that gave a value of zero for a group of places ("So neither place is projected to gain days at this extreme humid-heat level") was refused as saying the measure is not published for them | "Neither" and "none of" count as such a claim only with a word about publishing or values in the same clause ("neither has a published value"). No recorded verdict changes | CHG-1356 (Ask IRT), in the commit that added this row |
| B46 | Bihar could not be shown as a state, because a block in Uttar Pradesh has the same name. Chandigarh and Lakshadweep, which have one district each, could not be compared or followed over time | The name means the state, and the reply names the block. A state with one district counts as that district in every tool | CHG-1329, as B2 |
| B47 | Users were told that asking for the mean gives the website's values. For heat and cold it does not, because the website still includes the two faulty models | The text is corrected, and a line under the reply gives the reason when someone asks for the mean. With the corrected text alone, both models still blamed the website's settings | CHG-1329, as B2 |
| B42 | The aridity ratio looked unchanged almost everywhere, because it was rounded to one decimal | A ratio has two decimals in every tool, chart and note, and the number check follows. On the data of 31 December, 29 of 783 districts show no change for 2040-2060 instead of 429. "Is Satna getting drier or wetter?" was answered with "neither", and is now "slightly wetter, 0.60 to 0.62", on both models | CHG-1344 (Ask IRT), in the commit that added this row |
| B48 | The model worked out percentages, multiples and gaps itself, and the check refused them | The tools give the % change and the multiple of 1990-2010 in profiles and comparisons, and how far each place is below the highest, for both periods. "Thirty years from 2028" may be written as 2058. In 13 new turns per model, replies sent back fell from 6 to 3 (Qwen) and from 5 to 2 (inkling). Not given: a gap between two places neither of which is the highest, and a multiple of a value under 0.5 | CHG-1333 (Ask IRT), as U3 |
| S1 | A rewrite made the model read the whole conversation again | The tool list stays in every call. For one user, 2.0 s of reading became 0.2 s | CHG-1316, as B12 |
| U3, S9 | A comparison built a hazard profile with bands for every place and threw it away | It reads the values only. Comparing five blocks again takes 0.05 s instead of 5.8 s; the first time 22 s instead of 64 s, because the data is still read once. The gaps are the same for 1,379 places | CHG-1332 (Ask IRT), in the commit that added this row |

All were fixed on 30 and 31 December 2026. Another session has used the same change labels for other work, so the commit is what
identifies a fix. CHG-1313 also fixed two faults that are not in this review: the command line printed all 784 districts when
nothing matched a screen or when another tool ran after it, and the count of climate models left out districts that share a
name. CHG-1320 also closed two holes in the number check: 97.0 passed as a rounded 96.5, and any "in 6 ..." passed as a
drought cutoff.

**Still open** from the seven most serious (section 1): none. Rounded values ("about 80 days" for 82.3) are still
refused, until you decide (BL-0047).

## Open bugs, by how often they affected a user

**Order.** The list is sorted by the number of recorded turns in which a user was affected: a wrong or incomplete answer, a
longer wait, or a wrong note. How often is not how bad: B43 does the most harm, because users get half an answer or none.
For bugs the list replaces the order in section 8.

**How it was counted.** 272 development chats with 1,231 turns were replayed on the code of `b953b70` without a model, and
the cases behind the numbers were read (31 December 2026, `D:\projects\irt_n2_phase0\runs\priorities_20261230\`). 73 of
the chats are test chats written for the B1 fix. Most chats are about districts and blocks, so "not seen" does not mean
"cannot happen".

**Checked** on 30 December 2026 at `cdf5aaf` by running the code, except B22, B29 and B30 (read only). B42 to B45 were found
at `117f6a2`, and B48 at `b953b70`.

**The fixes are suggestions.** Unless a row says so, they have not been tried. A fix that changes how Ask IRT behaves needs
the generalisation check (AE-36) first.

### 20 turns or more

| | Bug | What goes wrong | How often | Possible fix |
|---|---|---|---|---|
| 1 | B17 | Too many measures at once are still refused now and then, and so are more than ten places | **90 turns** in 75 chats before the fixes; 31 of them were the limit of five places, now ten. After the first fix, 4 of 27 such turns asked again on Qwen hit another limit | Little is left to gain here. The models first try to rank the named districts, which no tool can do: B43 |
| 2 | B40 | The number check refuses the user's own cutoff beside a ranking ("11 districts exceed 180 days"). The period before an arrow is fixed (CHG-1350) | **26 turns** in 24 chats were counted on 31 December. On the code of 1 January 2027, 22 are still refused, but only a few for this bug: 7 name a measure in other words (a known limit, section 12), 5 hold a rounded number or the model's own sum (BL-0047), 4 a cutoff the model made up (refused by your ruling), 4 are old recordings whose data has changed, 2 name a group or a rank position instead of a place | Decide together with B33, which is the opposite fault: a cutoff that passes for any place |
| 3 | BL-0047 | A rounded value is refused: "about 80 days" for 82.3 | **23 turns** in 22 chats. Each costs a rewrite | Accept a rounded value that is written as one ("about", "~", "lagbhag"). This waits for your decision, see below |

### Fewer than 20 turns

| | Bug | What goes wrong | How often | Possible fix |
|---|---|---|---|---|
| 4 | B11 | The numbered list of places to choose from is missing, or the choice is misread ("1 and 4") | **16 turns** in 16 chats: the reply asked the user to choose or confirm a place, and the list was missing. In 74 more turns it was hidden but not needed, because the model had settled the name | Show it whenever a name is still open, whatever the reply starts with and whichever tool ran. Build it also when a data tool finds several places. Accept several numbers. Drop an old list after one message |
| 5 | B16 | Code reads meaning from fixed words | **10 turns** in 10 chats: "a short note" read as a wish for a short reply, which folds away the method notes (7), and "now" or "present" read as a question about today (3) | Let the model quote the user's words in an argument and let code check only that they are the user's, as `time_words` does. Correct three patterns at once: "1 in 100 years", "not listed in", and "mean" as a verb |
| 6 | B18 | Names after the tenth are ignored without a word | **2 turns** in 2 chats, with 21 and 11 names | Say which names were not looked up, and put the limit in the schema |
| 7 | B37 | The limit of 16,000 characters is per result, not per turn. Several large screens can still overfill a long chat | **2 turns** in 2 test chats, with about 104,000 characters of results in one turn | Before each model call, shorten the turn's older results when the chat nears the window |
| 8 | B44 | Outside write-ups, "worst case" or "our plants have high emissions" counts as the user naming SSP5-8.5, so nothing says that it is IRT's reading. A scenario IRT does not publish, such as SSP3-7.0, is not mentioned either | **2 turns** in 2 chats | Use the stricter reader the write-ups use (`written_scenarios`) for every tool, and add their line about an unpublished scenario |
| 9 | B7 | The number check accepts a block's value as its district's | **1 turn**: one wrong value | Refuse it only when the reply says "X district" and the district's own value is known too. A stricter rule would have refused 8 correct replies. M12 solves it fully |
| 10 | B22 | When the user asks for the mean, the hazard bands still come from medians | **1 turn** asked for the mean of a block | Keep the bands per statistic, or leave them out for the mean: for blocks they take about a minute to compute |

### Not seen in the chats

| | Bug | What goes wrong | What is known | Possible fix |
|---|---|---|---|---|
| 11 | B33 | After a screen, the number check accepts the user's cutoff as the value of any place. "Shimla has 90 days at or above 35 °C" passes; the value is 0.3 | Possible in every chat after a screen | Accept the cutoff only for places that meet it, or beside the place's own value. The first half was tried: the 8 recorded replies that need the rule still pass, but without the second half a correct "Shimla misses your cutoff of 90 days" is refused. "Nagpur has 90 days" (really 125.5) would still pass, because Nagpur meets the cutoff |
| 12 | B13, B14 | When the model server fails, the reply blames the number check or asks the user to rephrase, and the rejected draft stays in the history. If it fails in mid-reply, the half sentence is shown as the answer | 0 of 482 recorded Qwen turns; 5 to 7 of 48 on inkling (BL-0050) | In `llm.py`, treat an error line, or a stream that ends without its end mark, as a failed call. After a failure, remove the draft, keep a finished memo in the history, and say that the model did not answer |
| 13 | B9 | "When does it fall below X?" is answered as if it asked about rising above X | No recorded chat asked when a value crosses a limit | Add "at most" and "below" to `threshold_direction`, with "at most" as the default for the five measures where lower is worse. `_first_year` in `operations.py` must learn both |
| 14 | B28 | Counts from earlier results pass the number check for the rest of the chat | After six ordinary calls, 41 of the 97 whole numbers from 4 to 100 pass | Let a count pass only in the turn that produced it and the next one. Measure it with the planted errors made for B6 |
| 15 | B34 | A finished answer is lost when its chart cannot be built | No known case today | Catch the error around `turn_charts` and show the answer without a chart. In `turn.py`, save the chat before drawing |
| 16 | B20, B38 | A same-named place is not mentioned: a block elsewhere with the district's name (B20), or Baloda block when the lookup gives Baloda Bazar district (B38) | 64 districts; 1 block. 17 turns used such a name (Nagpur, Chandrapur), and nobody meant the block | For a district, list the blocks elsewhere with its name too. When a state has a block with exactly that name outside the longer-named district, offer both |
| 17 | B26 | "30,35" is read as 3035. A cutoff written in words ("fifty") is refused as not stated by the user | No recorded user wrote a number this way | One function that reads the user's numbers, used in all three places. A comma joins digits only when three digits follow the last one. Number words count, as they do in replies since the B6 fix |
| 18 | B31 | A missing data file is reported as "no published value" | No data file was missing | Keep "could not be read" apart from "no value", and log it |
| 19 | U2 | The list of missing headline hazards leaves the history after one turn | After such a comparison, none of 134 later turns went wrong because of it | Keep `headline_gaps` in `compact_tool_content` |
| 20 | B35 | At the six-call limit, the model can be told to call a tool and also that no tool can run | No recorded turn had six calls without a value and then a wrong number | Leave out "call a tool" once the limit is reached |
| 21 | B45 | "Thoothukudi" is not recognised, because IRT publishes the district as Tuticorin. The user is offered Thoothukkudi block | Seen once, in a live test. "Port Blair" was not recognised either, in the live test of CHG-1352 (IRT publishes South Andamans) | Add it to the reviewed names (`place_aliases.py`), and look for other districts that have been renamed |
| 22 | B19 | A message of any length is accepted | No recorded message was that long | Refuse one over about 8,000 characters with a plain sentence, before it enters the history |
| 23 | B30 | Ctrl+C during a slow turn ends the chat | Cannot show in a recording | Catch it around the turn: stop the answer, keep the chat |
| 24 | B21 | Raw errors reach the model, with file paths | No such error in 2,125 recorded calls | Check that a measure is text, and send "the data file could not be read" without the path |
| 25 | B27 | Eight blocks are read as states (Baihar as Bihar) | None of these names came up | Look for a place with exactly this name before guessing a state |
| 26 | B24 | `--steps names` fails on every model call | Command line only | Draw the context meter only in the full view (`cli.py:433`) |
| 27 | B25 | A resumed chat is logged with the current prompt's hash, not its own | Affects the log, not the user | Compute the hash from the saved prompt |
| 28 | B29 | The retired planner says periods are 20 years | Only the retired planner shows it | Correct it to 21, or let it go with the planner (R1) |
| 29 | B50 | The SPI drought counts look unchanged in many districts, because most are under one a year and shown with one decimal | 248 of 749 districts for 3-month episodes by 2040-2060 (28 with two decimals); Bagalkote 0.75 to 0.66 shown as "0.7 to 0.7". A count, not seen in a chat | Choose the decimals from the size of the values, not from the unit, so that ratios and these counts are both covered. Needs its own check (section 12) |
| 30 | B52 | The user names a time the model does not pass to the tool ("figures up to 2100", "the 2030s and 2040s"), so the result uses 2040-2060, and nothing says that IRT stops at 2080 | About 3 recorded turns, and once live in the test of CHG-1352 (Qwen; inkling added 2060-2080) | When the user's words name a time (code reads them already, for the period notes) and the call has no period, say under the result: "you asked about 2100; this result uses 2040-2060, because no period was given to the tool; IRT's last period is 2060-2080" |

**Quick ones.** B24, B35, B45 and U2 are a few lines each.

**Decisions needed from you**

1. **Rounded values (BL-0047):** may a reply say "about 80 days" for 82.3? Today it is refused.

Speed (S2 to S13), duplicate code (R1 to R8) and the other simplifications (section 6) are not bugs and are not in this list.

## 1. Summary

The design is sound: one agent, few tools, code computes every number, every reply is checked. The problems are in the
details, and seven of them give wrong answers, lose good ones or end the chat.

| | Finding | Why it matters |
|---|---|---|
| B1 | Screening all of India overflows the model's memory | One result is about 44,000 tokens; the window is 32,768 |
| B2 | Whole-state values still include the two climate models you ruled out | West Bengal shows 128.0 hot days; its own districts average 118.8 |
| B3 | Some rankings use very few climate models | One uses 2 models, and none of its listed districts are in the published top list |
| B4 | A place name with its state can return another state | "Krishna" in Telangana returns Krishna, Andhra Pradesh |
| B5 | A write-up for the "worst case" is written for the intermediate scenario | The scenario is changed without a word |
| B6 | The number check rejects many correct replies | About 25 of 44 rejections in persona run 8 were false alarms |
| B32 | Asking whether the climate models agree ends the chat | Drawing that chart fails, and the conversation is lost |

**Speed.** In normal use about 91% of a turn goes on model calls, so the best savings are fewer and cheaper calls. A
small, safe first fix is to keep the tool list in every call: leaving it out makes the model re-read the whole
conversation, about 3 seconds for one user and 4 to 5 in a busy run (S1).

**Redundancy.** Every agent session loads the whole retired planner. About 3,200 lines of code, a quarter of the package,
serve only the planner. They are not dead code: three entry points still run it (R1, R4).

**Simplification.** Four parts of the code can shrink from 1,117 to 711 lines without losing an answer or a value, and tool
time falls by about two thirds. One simpler rescue rule would also save most of the replies that are thrown away today (section 6).

## 2. How this was checked

- I read the agent path in full and the retired planner only where the agent uses it.
- "Reproduced" means I ran the real code against the published data (`C:\irt_data`) with scripted model replies and saw
  the fault. Everything in section 3 was reproduced, or counted in the run logs, unless marked "read only".
- Timings come from persona run 8 (201 turns), persona run 6, and 26 turns from your own command-line chats.
- **Not done:** the pytest suite (your rules ask for approval, and a model measurement was running on the machine), any
  live model call except a one-minute test of S1, and any look at sealed material.

## 3. Bugs

### 3.1 High: wrong answers, or good answers lost

**B1. `screen_places` sends every place to the model.** Two cutoffs over all India returned 784 rows and 133,474
characters, about 44,000 tokens by the agent's own estimate. Blocks of Uttar Pradesh gave about 53,000. Of the 784 rows,
237 did not meet the cutoffs. The shortened copy kept for later turns is still 13,000 to 18,000 tokens. Leaving the area
out is the tool's documented way to ask for all India. The recorded persona runs hold no successful call of this tool, so
they have not shown the problem.
*Where:* `operations.py:322` returns every place; `agent.py:1486` passes all rows on.
*Fix:* send the count, the places that qualify up to a limit, and "N more, narrow by state". Keep the full table for
display only.

**B2. Whole-state profiles include the two excluded climate models.** Your ruling of 2026-10-19 drops CMCC-CM2-SR5 and
TaiESM1 from temperature measures. Both have faulty daily temperature files: past nights are about 8 °C too warm, and
TaiESM1's days are about 7 °C too hot from 2015 (`docs/diagnostics/qdm_applicability/README.md`, section 6.2). District and
block values follow the ruling. State values are read ready-made and do not.

| Days at or above 35 °C, SSP5-8.5, 2060-2080 | Shown for the state | Area-weighted average of the district values Ask IRT shows (my calculation) |
|---|---|---|
| West Bengal | 128.0 | 118.8 |
| Bihar | 151.4 | 143.9 |
| Jharkhand | 114.4 | 112.2 |
| Uttar Pradesh | 170.9 | 168.8 |

Chandigarh has one district, so its two values should match; for 1990-2010 they are 77.9 and 78.3. The note under the
answer says the state value is the average of the district values, which is not true of the values shown.
*Where:* `agent.py:1627` (`_state_profile`) reads `state_values`; the exclusion is in `data.py:117`.
*Fix:* removing both models from the published temperature data is already agreed (WR-02 in `docs/web_app_requirements.md`).
That release should rebuild districts, blocks and states together: the web dashboard reads the same state file, so
rebuilding only the states would make its state and district figures disagree. Until then, Ask IRT can average its own
district values by area. In ten checks that method gave the published state value to one decimal when both models were
included.

**B3. Some rankings use very few climate models.** The published value for a district is the median of every model with
all 21 years there. A ranking uses only the models with all 21 years in every place it ranks, so one missing year anywhere
removes a model from the whole list. If fewer than two are left, it uses the published value.

I compared the two for the 53 measures with per-model values (standard scenario and period). In the all-India lists, 11
measures have some changed value and 5 a changed top five. Of 1,889 single-state rankings, 180 have some changed value and
66 a changed top five. The clearest cases in the all-India top five:

| Measure | Models used | Listed places also in the published top list | Example: ranking / published |
|---|---|---|---|
| 6-month rainfall drought episodes | 2 | 0 of 6 | Anjaw 1.3 / 0.8 |
| Peak heatwave temperature | 5 | 1 of 5 | Parbhani 43.5 / 41.0 |
| Heat-stress days in the sun (30 °C and above) | 10 | 4 of 5 | Pudukkottai 273.0 / 274.8 |
| Heat-stress days in the sun (32 °C and above) | 10 | 4 of 5 | Thanjavur 215.8 / 216.9 |
| Heat-stress days in the shade (32 °C and above) | 10 | 4 of 5 | Bapatla 84.1 / 85.6 |
| Heat-stress days in the shade (28 °C and above) | 10 | 5 of 5 | Guntur 267.2 / 267.3 |

The other tools give the published value, so one conversation can show two numbers for the same place.
*Where:* `loop.py:1474-1475`.
**Ruling (user, 29 December 2026): rank on published values only.** Settled on 1 January 2027 as suggested below (yes to both); fixed by CHG-1347. The model range and the
line on how many models agree with the list come from the same step. I suggest taking each place's range from its own
models, and showing the agreement line only when at least 10 models cover every place.

**B4. `find_places` can return the wrong state.** When the model passes a name and a state, and that state has a block
of that name, the tool can still answer "found" with a same-named district in another state. This happened in 75 of the
81 cases that exist in the data. Nothing tells the user.
*Where:* `planner.py:982` falls back to all states; `agent.py:925` then accepts the district before trying blocks.
*Fix:* try districts and blocks inside the given state first; look elsewhere only when neither matches.

**B5. `write_up` replaces an unknown scenario.** "worst case" and "ssp370" both produce a memo for intermediate emissions
(SSP2-4.5). The other tools refuse the same values and tell the model what to send.
*Where:* `agent.py:2263`.
*Fix:* return the same refusal.

**B6. The number check rejects correct replies.** In persona run 8, 44 of 201 turns failed on numbers. In 17 of them the
model's reply was thrown away, and the extra calls took 10% of all turn time. I read all 44; about 25 were false alarms:

| Cause | Turns | Example |
|---|---|---|
| The model pasted or repeated a write-up that code had written | about 10 | Code's own citations "§5.1, §4.2, §4.3" are refused as unknown numbers |
| A temperature limit in other words, mostly Hinglish | about 5 | "35 °C ya usse zyada ke din" |
| Usual spelling of a published name | 4 | "Visakhapatnam" (published as Visakhapatanam) |
| "A vs B" comparisons (already on your list) | 2 | "3.9 % vs 13.4 %" |
| Explaining that 8.5 is not a temperature | 2 | "does not mean 8.5 °C warmer" |
| The user's own site name; "3.1 se 3.8 guna" | 2 | The check knows only the block's name; only the second number of a range is read as a multiple |

The check also caught real errors, such as four invented rainfall values (r8b PD-11, turn 2), so it should stay.
*Where:* `attribution.py:404` (place names), `:320` (multiples); the pasted copy is cut at `agent.py:789`, after the check.
*Fix:* cut the pasted write-up before checking, tie site names and close spellings to their values, and read both ends of
a range. Use these 44 turns as the labelled test set.

**B32. Asking whether the climate models agree crashes the display.** For this question `rank_places` returns counts of
models, not values. The chart code still tries to draw bars and fails on an empty list. The drawing runs outside the chat's
error handler, so the chat ends and the conversation is lost. Reproduced for Goa, Maharashtra and all India, and in a
scripted chat. It came in with CHG-1278 on 28 December, and no chart test covers this call. A persona turn would fail the
same way before its conversation is saved.
*Where:* `charts.py:229`, `chart_text.py:38`, `cli.py:626`.
*Fix:* draw no chart for this result, and put the display inside the error handler.

### 3.2 Medium

| ID | Problem | Evidence | Where |
|---|---|---|---|
| B7 | The number check accepts a block's value as its district's | "Nagpur district will have 130.0 days" passes. That is Bhivapur block's value; the district's is 125.5 | `agent.py:1537` |
| B8 | Two-place comparisons lose a count and hide ties | For two Nagpur blocks both counts are named "models higher in Nagpur", so only the second survives. For Ernakulam and Chennai, both 0: "Ernakulam is highest at 0 days/year" | `loop.py:1639`, `:1649`. Fixed (CHG-1351) |
| B9 | "When does it fall below X?" cannot be asked | Aridity below 0.5 in Nagpur returns "23 of 23 models reach ≥0.5 … around 1961". Affects the 5 measures where lower is worse | `agent.py:469`, `:1889` |
| B10 | Write-ups drop warnings other tools give | Missing: other places with the same name, places the user never named, "lower is worse", and the drought measure's monsoon limit. A requested block ranking is silently left out for the 5 district names shared by two states | `agent.py:2238`, `:2338` |
| B11 | The numbered place list fails in four ways | Hidden when the reply starts with "Sorry"; "1 and 4" for two names is not understood, and the answer then says the user named neither; an old list still accepts a "2" given to another question; no list when the name went straight to a data tool | `agent.py:798`, `:995`, `:966` |
| B12 | The model is not told it reached the six-call limit | All 6 empty replies in run 8. The tools vanish, it asks for more, and is told only "the reply is empty". 4 of the 6 ended in fallback text | `agent.py:576` |
| B13 | A model failure leaves the conversation in a bad state | The rejected draft stays in the history. A memo the user saw is missing from it. The note blames the number check, and with the server down the user is asked to rephrase | `agent.py:715`, `:775`, `:793` |
| B14 | A server error in mid-reply looks like a finished reply | A stream ending in an error line returned "Nagpur " with no error, so the cut-off check cannot see it | `llm.py:203` |
| B15 | Removing a sentence can change other numbers | Removing list item "7." turned "67.5 days" into "65 days". The second check usually catches it | `agent.py:2588` |
| B16 | Code guesses meaning from phrases, against AE-13 | See the table below | several |
| B17 | Tool definitions and tool code disagree | `screen_places` offers "a district for its blocks" and refuses every district. The text "false" switches `models_agree` on. Limits on list length are not in the schema | `agent.py:433`, `:2445`, `:2165` |
| B18 | `find_places` ignores names after the tenth | 14 names sent, 10 answered, nothing said. Sites have the same limit | `agent.py:1243`, `:1320` |
| B19 | No limit on message length | A 400,000-character message was accepted; the history grew to about 140,000 tokens with only a trace warning | `agent.py:500` |
| B20 | A district and a block elsewhere can share a name, unmentioned | True of 64 districts, such as Krishna | `agent.py:1079` |
| B21 | Raw errors reach the model | A missing file sends the full `C:\` path; a list as measure sends "unhashable type: 'list'" | `agent.py:863` |
| B22 | Hazard bands ignore the chosen statistic | Asking for the mean returns bands built from medians | `fingerprint.py:265` |

Phrases that code misreads (B16):

| The user or model writes | Code concludes |
|---|---|
| "a 1 in 100 years flood" | The user asked about 2060-2080; a correct reply is refused |
| "Pune is not listed in the top five" | The reply claims Pune is not in IRT; sent back |
| "How quickly will heat rise", "short-term", "brief me on" | The user wants a short answer; method and data notes are folded away |
| "present the numbers" | The user asked about today; an extra warning is shown |
| "What does WBGT mean?" | The user asked for the mean, if the model later chooses it |

### 3.3 Low

| ID | Problem | Where |
|---|---|---|
| B23 | The selection note says "not in your question" without checking. Wrong in 3 of 79 notes in run 8 | `context.py:95`. Fixed (CHG-1352) |
| B24 | `--steps names` fails on every model call. The answer survives; the steps are not shown | `cli.py:414` |
| B25 | A resumed conversation uses its old saved prompt but is logged with the current prompt's hash | `agent.py:357` |
| B26 | "30,35" is read as 3035, so a threshold of 35 is refused as "not stated" | `agent.py:1895`, `:2416` |
| B27 | 8 block names are read as states (Baihar becomes Bihar). Misspelt states are already an open item | `agent.py:898` |
| B28 | Numbers that pass unchecked build up: from 1 to 25 of the 97 whole numbers from 4 to 100 after six ordinary calls | `agent.py:602` |
| B29 | The reviewed text says periods are 21 years; other fixed text says 20 (read only) | `agent.py:84`, `terms.py:45` |
| B30 | Ctrl+C during a slow turn ends the chat and loses the conversation (read only) | `cli.py` chat loop |
| B31 | A missing data file is reported as "not published" (read only) | `loop.py:1394` |

### 3.4 In the uncommitted change

- **U1. Settled.** I reported a prompt of 5,414 characters against a limit of 5,000. The prompt is now 5,161 characters and
  the test's limit is 5,250, with the reason recorded beside it.
- **U2.** `headline_gaps` is dropped when the result is shortened for the next turn, so the protection lasts one turn
  (`agent.py:2490`).
- **U3.** It builds a full profile for each compared place and discards it: 2.3 seconds for five blocks. For districts it
  takes 0.03 seconds once loaded.
- The label CHG-1303 is now also on the website commit `a323106`.

## 4. Speed

### 4.1 Where the time goes

| | One conversation (your chats, 26 turns) | Run 8 (six at once, 201 turns) |
|---|---|---|
| Median turn / slowest tenth | 4.9 s / 9.5 s | 37.2 s / 93.3 s |
| Model writing | 62% | 27% |
| Model reading the prompt | 25% | 12% |
| Waiting for the model server, and other | 4% | 48% |
| Tools | 8% | 11% |
| Checks and other code | 1% | 1% |

The 26 chat turns are a small sample and span several versions.

### 4.2 Opportunities, best first

| ID | Change | Measured today | Expected gain | Effort |
|---|---|---|---|---|
| S1 | Keep the tool list in every model call and refuse extra calls in code. Dropping it changes the start of the text, so all of it is read again. It matters only when a reply is sent back: 27% of turns in run 8, 1 of 26 in your chats | Live test, one user: 3.2 s of reading with the list dropped, 0.2 s with it kept. Run 8: 4.9 s on a rewrite and 6.1 s after the call limit, against 1.1 s otherwise | About 3 s per rewrite for one user, 4 to 5 s in a busy run | Small |
| S2 | Fix the false alarms (B6) and the limit message (B12) | 27% of turns in run 8 were sent back, costing 13% of all turn time | Perhaps half of that (my estimate) | Medium |
| S3 | Save the hazard bands with the data instead of computing them at every start | 90 s of background work per session. The first six tool calls take 10.4 s instead of 6.3 s. Five block profiles in run 8 took 47 to 73 s | Removes all three | Small |
| S4 | Take the two excluded models out of the data files (already agreed as WR-02) | First all-India temperature ranking: 4.6 s. Measures that need no filtering take about 1 s | About 3.5 s per first use; also fixes B2 | Medium |
| S5 | Show the code-written table as soon as the tool finishes | In 12 chat turns with a tool, 5.5 s of a 7.9 s median turn came after the last tool | Checked numbers appear about 5 s sooner; total time is unchanged | Small |
| S6 | Load the retired daily-pilot code only when needed | 1.9 s of the 4.2 s import. It also loads SciPy, which cuts Python's regex cache from 512 to 50 entries and slows every check | Start-up nearly halved | Small. Done (CHG-1355): the SPI adapter in `compute/__init__.py` was the cost; it now loads on first use, and importing the agent takes 1.7 s instead of 4.1 s |
| S7 | Compile the number check's patterns once | 229 ms per check | 26 ms | Small |
| S8 | Compute model agreement in one pass in `change_over_time` | 296 ms per call; a board note for 10 districts and 2 measures takes 3.0 s | 10 ms, with identical numbers | Small |
| S9 | Read `headline_gaps` straight from the data (U3) | 2.3 s for five blocks | Close to zero | Small |
| S10 | Send the fixed prompt once during warm-up | The first question of a chat spends 1.0 s (median), up to 3.6 s, reading it | 1 to 3 s on the first question | Small. Done (CHG-1355), in the CLI chat only: the first question after a model load reads the prompt in 0.5 s instead of 3.0 s (7.7 s and 8.2 s instead of 10.2 s and 11.0 s). The chat template refuses a request with only the system message, so a one-character user message follows it; a question asked at once waits for the call and is about 0.8 s slower, so scripts leave it off |
| S11 | Cut refused tool calls: put limits in the schemas and add a way to rank a named list | 59 of 406 calls (15%) were refused; 19 tried to rank named districts, which no tool can do | One model call saved each time | Medium |
| S12 | Keep all-India per-model reads in memory, or read them in parallel | Each ranking re-reads 36 files | 0.54 s to 0.29 s with 8 threads | Small |
| S13 | Shorten tool results | The finding and rows are only 23% to 52% of a data result | Less to read each turn | Small |

**Evaluation runs.** Each persona turn starts a new Python process, which repeats the import, reads the data cold and
restarts the 90-second job, then discards it. Six conversations also share a server with two slots. One process per run
and two conversations at a time would remove most of the waiting and give latency figures that mean something.

## 5. Redundancies

| ID | What | Suggestion |
|---|---|---|
| R1 | The retired planner loads with every session. I replayed 36 recorded conversations (406 tool calls), then every tool again with a block profile. Seven modules never ran: `need_finding`, `briefing`, `briefing_family`, `answer_brief`, `evidence`, `daily_climate` and `stats`. They hold 1,739 lines, of which 1,327 are code. Adding the parts of `loop.py` and `planner.py` that did not run gives about 3,200 lines of code. This is not dead code: see R4 for what still runs it, and `fingerprint.py:54` imports one constant from `need_finding` | Delete nothing yet. Move the shared parts into one core module so the agent stops loading the rest. Whether to remove the planner is your decision; its baseline is in git at `a2b7505` |
| R2 | Code only tests use, or nothing uses: `operations.compare_places`, `shortlist_stability`, `cross_hazard_model_agreement`, `BundleReader.yearly_ensemble`, `charts.main_chart`, `cli._agent_chart`, `step_view.step_detail`, `PROFILE_METRICS`, `CONCERN_DEFAULTS` (known). `cross_hazard_model_agreement` would also crash: it reads `Place.name`, which does not exist | Delete |
| R3 | The same thing defined several times: scenario wording in 6 places; "no such place" messages in 5 handlers; reading the user's numbers in 3; two `_units` functions, one giving "days" and the other "days/year" | One definition each. The comma bug (B26) needs fixing in 3 places today |
| R4 | Three entry points still run the retired planner: the command line without `--agent`, the Chainlit page and the phone bridge. The README calls it "the current assistant" | Make the agent the default, or label the others as retired |
| R5 | The six `tools/diagnostics/assistant_*.py` scripts (1,237 lines) serve the planner; the agent's harness uses one helper from them | Move the helper, then archive them |
| R6 | `rules.py` holds ten rules; the agent uses one | Keep that one beside the disclosures |
| R7 | `judge.py` has its own model client and retry. `OllamaModel.retry_on_timeout`, meant for batch jobs, has no user | Use the shared client |
| R8 | `agent.py` is 2,602 lines with ten handlers. The practice document says about 2,000 and nine, and plans a split | Split when B10, B17 and R3 are fixed |

## 6. Simplification

The question was what can be simpler without losing speed or ability. I wrote simpler versions of the largest parts and ran
them beside the current code. The repository was not touched; the prototypes and tests are in
`D:\projects\irt_n2_phase0\runs\simplify_20261229\`. Counts are lines of code, without comments and docstrings.

### 6.1 Less code, nothing lost

| ID | Part | Lines now | Simpler | Tested on | Result |
|---|---|---|---|---|---|
| M1 | Tool handlers in `agent.py` | 681 | 463 | 927 recorded tool calls (runs 6, 8, 9) and 244 random ones | Same answers, same refusals |
| M2 | Place notes, `find_places`, saving a conversation | 198 | 136 | The same 927, and 188 random ones | Same, except that empty names are ignored |
| M3 | Ranking on published values (your ruling) | 105 | 47 | 3,966 ranked rows, all 60 measures | Every row equals the published value; fixes B3 |
| M4 | One comparison table instead of two | 133 | 65 | 125 recorded comparisons | All 2,870 values kept; fixes B8 |

For M1 and M2, both versions answered the same 793 recorded calls and refused the same 134. The model, the notes, the
tables and the write-ups got identical content. Two differences are intended: refusals are clearer, and after a write-up
the number check accepts the numbers written in it. In the random calls the simpler version also gave the block ranking
that B10 describes as missing.

What makes them shorter:

- A refused call is handled in one place. Today 62 separate lines build a refusal and pass it back.
- One function each finds a place, a measure, a level, or a number the user wrote. Today each tool has its own copy, with
  its own wording.
- One loop ties every number in a result to its measure, place and period. Today there are six.
- `write_up` uses the computed values. Today it puts them in a table and reads them back by column heading.
- What a conversation remembers is listed once. Today it is listed in three places, and one item is missing when it is
  saved.

**Speed.** For 501 of the recorded calls, with the data already read, tool time fell from 145 to 51 seconds: comparisons
from 71 to 5, write-ups from 31 to 9, change over time from 8 to 1. Most of the comparison gain undoes U3.

**Risk.** With M1 and M2 the model reads the same text as today, so its behaviour can only change after a refusal. M3 and M4
change what it reads and need a persona run. The M3 prototype leaves out the line on how many models agree with the list;
keeping it waits for your answer under B3.

### 6.2 Simpler and more capable

**M5. One rescue rule for rejected replies.** A reply that fails twice now goes through up to three removal steps, and two
of them run only when no tool ran. One rule does better: cut a pasted write-up, drop the sentences that fail on their own,
and check again.

| 659 recorded turns (runs 4, 6, 8, 9) | Today | With the new rule |
|---|---|---|
| Replies saved after failing twice | 45 | 92 (the same 45 and 47 more) |
| Replies thrown away | 65 | 7 |
| Nothing left but the write-up, which is shown anyway | counted above | 11 |

When sentences are dropped, the reply keeps 86% of its text (median). It also removes the fault in B15. One caution: 10 of
the 123 dropped pieces were table rows. When a row goes, the reply should say so.

### 6.3 Checks that change nothing

| ID | Check | Evidence | Suggestion |
|---|---|---|---|
| M6 | Claims about comparisons (`checks.py:86`) | Never fired in 1,366 recorded turns. Most of it expects a table only the retired planner makes | Stop calling it from the agent |
| M7 | A number beside a period must belong to that period (about 45 lines) | Changed one verdict in about 1,350 recorded replies and drafts: the case it was written for | Your choice: drop it, or keep it as insurance |
| M8 | Removing index codes in brackets | Changed none of about 850 replies and drafts | Stop calling it from the agent |

### 6.4 Larger steps, not tested

- **M9. Describe each tool once.** Prompt rule 2 takes 1,600 of 5,161 characters to describe the ten tools, and the tool
  list describes them again. This changes what the model reads, so it needs an evaluation run.
- **M10. One tool for explanations.** `explain_term`, `read_guidance` and `list_measures` all explain things, and the prompt
  has to say which to use when. This also needs an evaluation run.
- **M11. Stop using fixed phrases as signals.** I found 12 kinds, such as a reply that starts with "Sorry" or a heading that
  ends in "(reference)". The first fault in B11 comes from this. Separate fields would be safer.
- **M12. Keep every value with its measure, place and period from the start.** Tables, the number check, charts, the
  shortened history and write-ups could all be made from that list. Today each reads values back out of column headings.
  This would also fix B7.

### 6.5 Leave as they are

- **The core of the number check.** Switching off any of its main rules changed between 12 and 144 verdicts in about 850
  recorded texts.
- **The notes about places and standard choices.** Users saw the standard-choice note in a third of turns.
- **The two scenario-wording steps.** I expected one to be unnecessary, but 17 texts come out differently without it.

I did not try simpler versions of the turn loop, `_answer` or the number check itself.

## 7. Deviations from best practice

The sources are the articles listed in `assistant/ARCHITECTURE.md`; section 9 says which I could read.

### 7.1 Against the articles

| Practice | What Ask IRT does | Status |
|---|---|---|
| Limit tool results, and "if you choose to truncate responses, be sure to steer agents with helpful instructions" (writing tools) | B1 has no limit; B18 cuts silently | New |
| Describe and enforce inputs "with strict data models" (writing tools); make mistakes harder to make (building agents) | B5 and B17 | New |
| Errors should give "specific and actionable improvements" (writing tools) | B12 and B21. A typed row number also draws the message "7 is the value of Wettest day of the year for madhepura" | New |
| "Return only high signal information" (writing tools) | S13: half or more of most results is notes and rules | New |
| Do not "stuff a laundry list of edge cases into a prompt"; use "diverse, canonical examples" (context engineering) | The prompt grows by one incident at a time (U1) and has no worked example | Partly known (AE-10) |
| "Input length limits" as a basic guardrail (OpenAI guide) | B19 | New |
| Run guardrails as a separate call, which "tends to perform better" (building agents) | Advice, overall risk and "should I worry" rest on the main prompt | Known (E2) |
| Grade each dimension "with an isolated LLM-as-judge", and give the judge a way out such as "Unknown" (evals) | One call grades outcome, honesty, usefulness, plain language and charts, with no "cannot tell" | Partly known |
| Calibrate judges "with human experts" (evals) | No human labels yet | Known |
| The evaluated agent should work "roughly the same as the agent used in production" (evals) | New process every turn, six at a time; single-conversation speed is not measured | Partly known (E3) |
| Run evaluations in CI/CD (evals) | A local pre-push gate only | Known |
| "Reduce abstraction layers" (building agents) | R1 | New |
| Do not record message content by default (OpenTelemetry) | The log keeps full messages by default. Fine for one developer | Known (AE-38) |

One gap follows from B6: the replay test protects the check's current verdicts, including the wrong ones. Nothing tracks
how often the check is wrong.

### 7.2 Rules marked "Enforced" that do not fully hold

`AGENTIC_ENGINEERING.md` marks these as enforced by code or a test.

| Rule | What I found |
|---|---|
| AE-02 per-model figures only where they describe the published value | B3 |
| AE-05 tool schemas under 7,500 characters | 7,605 with the real data. The test passes because its small test catalogue has fewer hazard families |
| AE-06 code refuses rather than guesses, and writes the options for every unresolved name | B4, B5, B11 |
| AE-07 errors are specific and actionable | B21 |
| AE-11 history is kept inside the window | Covers earlier turns only; B1 overflows within a turn |
| AE-12 the start of the prompt stays the same | S1 |
| AE-14 every number belongs to the place named | B7 |
| AE-15 disclosures under every reply | B10 |
| AE-16 a failed draft leaves the history | B13 |
| AE-17 a cut-off reply is never shown | B14 |
| AE-25 every turn is stamped with its prompt | B25 |

### 7.3 What already matches good practice

- One agent and ten task-shaped tools, with no framework between the code and the model.
- Numbers, methods and disclosures come from code. A rejected reply is not shown.
- Readable place ids (`maharashtra|nagpur`), and mostly helpful refusals.
- Earlier tool results are shortened, which the context article calls one of the safest forms of compaction.
- Judges are tested with planted faults, consistency is reported over three runs, and sealed personas stay sealed.

## 8. Suggested order

1. **Wrong answers and the crash:** B32, B4 and B5 are small. B3 comes with M3. B2 belongs with the WR-02 data release.
2. **Lost replies:** M5, which also deals with B15 and much of B6.
3. **The turn loop and model client:** S1, B12, B13, B14.
4. **The simpler tool code:** M1 and M2, one tool at a time, with the recorded calls as the safety net. This also settles U3,
   S8 and S9. Then B1, B10, B17 and B18, each of which becomes a change in one place.
5. **One comparison table:** M4, with a persona run for M3 and M4 together.
6. **Start-up and data:** S3, S4, S6, S7.
7. **The rest:** B7, M6 to M8, R1 to R4, then M9 to M12.

Most of these are mechanical. B6, B11, B16 and M5 change how the user's or the model's words are handled, so they need the
full generalisation check.

## 9. Sources and limits

| Source | Read |
|---|---|
| [Building effective agents](https://www.anthropic.com/engineering/building-effective-agents), Anthropic, 2024 | In full |
| [Writing effective tools for agents](https://www.anthropic.com/engineering/writing-tools-for-agents), Anthropic, 2025 | In full |
| [Effective context engineering](https://www.anthropic.com/engineering/effective-context-engineering-for-ai-agents), Anthropic, 2025 | In full |
| [Demystifying evals](https://www.anthropic.com/engineering/demystifying-evals-for-ai-agents), Anthropic, 2026 | In full |
| [A practical guide to building agents](https://cdn.openai.com/business-guides-and-resources/a-practical-guide-to-building-agents.pdf), OpenAI, 2025 | The tools, instructions, single-agent, guardrails and human-intervention sections |
| [OpenTelemetry GenAI conventions](https://github.com/open-telemetry/semantic-conventions-genai) | The agent and tool pages |
| [Judging LLM-as-a-Judge](https://arxiv.org/abs/2306.05685), Zheng et al., 2023 | About the first half; not relied on here |
| [OWASP Top 10 for Agentic Applications](https://genai.owasp.org/top-10-for-agentic-applications-2026/) | **Not read:** the site refuses automated access, so no finding rests on it |

- The run 8 shares come from six conversations on one GPU. Counts of failures carry over to normal use; seconds do not.
- The "about 25 false alarms" figure is my own reading of the recorded drafts, not a second reviewer's.
- The retired planner's own behaviour was not reviewed.

## 10. Corrections (30 December 2026)

A second pass ran the code again on the published data (`add_flood_depth@e9d7f21`) and recounted the run 8 records. All 32
bugs in section 3 were confirmed, and all were still in the code. These points correct or add to the text above.

What has been fixed since is listed at the top of this document.

| Item | The review says | Correction |
|---|---|---|
| B1 | An all-India screen overflows the model's memory | The model server refuses the call, so no reply is written at all. The user got the first ten matches in alphabetical order, and a note that blamed the number check. `list_measures` had the same fault: all 60 measures at once made 45,247 characters |
| B4 | 75 of the 81 cases return another state | There are 78 blocks; 81 counts pairs of a block and a same-named district. None of the 78 is found: 75 return a district in another state, and 3 offer two districts, both in other states |
| B6 | About 25 of the 44 rejections were false alarms | About 30, here and in sections 1 and 9. Six more are listed below |
| B10 | Write-ups drop warnings | The cause: `write_up` reads its values through `change_over_time`, which writes all four warnings, and does not pass them on (`agent.py:2352`). The missing block ranking has its own cause: the district is passed by name, not by id (`agent.py:2403`). With the id, the ranking works |
| B11 | The numbered list fails in four ways | A fifth: when the model also runs a data tool in the same turn, code hides the list although the reply points to it. Seen live in one of two runs of "How hot will Rampur in Madhya Pradesh get?" |
| B12 | In all 6 empty replies the model was not told about the limit | True of 5. In r8a PD-07, turn 3, four refused calls told it, and it still asked for more. A message alone may not be enough |
| B23 | Wrong in 3 of 79 notes | 3 of 103 notes. 79 is the number of turns with such a note |
| B27 | 8 block names are read as states | 8 blocks with 6 different names: Amanpur, Baihar, Mainpur, Manikpur, Manpur and Ranipur |
| B28 | From 1 to 25 numbers after six calls | It depends on the calls. A different six gave 10 |
| B29 | The text is at `agent.py:84` and `terms.py:45` | `terms.py:45` says 21 years, which is right. The text that says 20 is at `context.py:56` and `:59`, and only the retired planner shows it. `agent.py:84` only lets the number 20 pass |
| 3.4 | The change is uncommitted | It was committed on 30 December as `a709001`. U2 and U3 are still there |

**More false alarms (B6)**

| Cause | Turns | Example |
|---|---|---|
| The user wrote the number in words | 3 | The user wrote "twenty to thirty years", so "your 20-30 year horizon" is refused |
| Another "A vs B" comparison | 1 | "Its highest are Khariar and Komna at 1.5 months ..., while the five selected blocks sit at 1.8–1.9 months" |
| The tool's own limit | 2 | "Once you name 2–5 of them" |

The first two causes alone lost 4 of the 17 replies that were thrown away: PD-01, turn 2, in all three runs, and r8b PD-04,
turn 5. In each, these were the only numbers still failing after the rewrite.

**Line numbers.** `agent.py` has changed since the review. At `e9d7f21`, add 22 to 25 to its line numbers from 433 to 1895,
and 65 to those from 2165 on. The `agent.py` numbers in the table above are for that commit, where the numbers for the
other files also hold. CHG-1313 has moved lines in `agent.py`, `loop.py` and `cli.py` again.

**Not checked.** S1, the start-up figures in S3, S5, the time saved by S6, the gain in S8, S10, R3, the 3,200 lines in R1,
section 6, and the article quotes in 7.1.

## 11. New bugs (30 December 2026)

B33 to B38 were found while reviewing the fixes, B39 in the replay of the recorded chats, and B40 in live chats while
CHG-1324 was tested. All were reproduced at `cdf5aaf`, except B37, which is a calculation. Line numbers are for that commit.
B41 to B45 were found while the write-ups were fixed (CHG-1327); their line numbers are for `117f6a2`. B46 and B47 were found in
the live test of the B2 fix (CHG-1328); theirs are for `3bf9de8`. B48 was found while the bugs were counted (31 December), at
`b953b70`, B49 in the live test of CHG-1347 (1 January 2027), and B50 in the generalisation check of B42 (section 12), at `3c7908a`. B51 was found in the live test of CHG-1351, at `61c9605`, and B52 in the check and live test of CHG-1352, at `e9af69c`. The fixes are in "Open bugs, by how often they affected a user".

| ID | Severity | Problem | Evidence | Where |
|---|---|---|---|---|
| B33 | Medium | After a screen, the number check accepts the user's cutoff as the value of any place, for the rest of the chat | With a cutoff of 90 days, "Shimla has 90 days at or above 35 °C a year" passes; the value is 0.3. The code before the B1 fix refused it. No recorded reply makes this mistake | `agent.py:1768`, `:2657`: the cutoff is stored without a place. It came in with the B1 fix |
| B34 | Low | A finished answer is lost when its chart cannot be built. The B32 fix protects only the drawing | With an error forced in `turn_charts`, the user got "Sorry, something went wrong on my side" | `agent.py:919`; `tools/diagnostics/ask_irt_eval/turn.py:74` draws before it saves the chat |
| B35 | Low | Opposite instructions at the six-call limit | Six guidance look-ups, then a wrong number: the model is told "call a tool for them" and, in the next message, "No more tools can run in this turn" | `agent.py:804` |
| B36 | Low | A screen's table and chart are in different orders, and the chart points to rows the table does not show | 54 matches: the table starts with Spsr Nellore, Tirupati and Y.S.R, the chart with Patan, Morbi and Ahmadabad | `agent.py:2687`, `chart_text.py:129`. The chart's line is older than the B1 fix. Fixed |
| B37 | Low | The limit on a result's length does not limit a whole turn | Six all-India screens (three periods, two scenarios) make 60,259 characters, about 23,000 tokens. With the prompt that is about 28,000 of 32,768: it fits a new chat, not a long one | `agent.py:951` |
| B38 | Low | One block name finds a longer-named district in another part of the state | Of about 7,000 block names looked up with their own state, 12 begin the name of a longer-named district. In 11 the block lies in that district (Leh, Pauri). Baloda lies in Janjgir-Champa, but the lookup gives Baloda Bazar, with a note that this is the assistant's reading | `agent.py:1054` |
| B39 | High | A write-up uses intermediate emissions when the model leaves the scenario out, and the tool does not say so | In 5 turns the user had asked for very high emissions or for both. In 3 of them nobody told the user: r6b-PD-11 turn 7, r8b-PD-11 turn 5, r9c-PD-11 turn 8. In 82 of 87 write-ups without a given scenario, nothing says that it was IRT's choice | `agent.py:2464` |
| B40 | Low | The number check refuses a few correct numbers that CHG-1320 did not cover | "11 of Rajasthan's 49 published districts exceed 180 days" after the user asked about 180 days; "Hisar mein 30 °C ya usse zyada ke din"; "35.0 days/year in 1990-2010 → 38.0 days/year", where 1990 and 2010 are read as days | `attribution.py`: `value_claims` (the arrow) and the cutoff rules in `attribution_errors`. The arrow case is fixed (CHG-1350) |
| B41 | Medium | A write-up ignores a ranking it is asked for, without a word. Fixed with B39 | `rank_blocks` was given for 16 written notes and ignored in 14, because the format was not a memo. A memo lost its ranking for the ten districts whose name is used in two states, listed 20 of up to 38 blocks without saying so, and numbered tied blocks 2 and 3 | `agent.py:2581` |
| B42 | Medium | The aridity ratio looks unchanged almost everywhere, because it is rounded to one decimal | For 2040-2060 under intermediate emissions, 461 of 783 districts show no change; with two decimals 40 would. Satna goes from 0.602 to 0.619, shown as "0.6 → 0.6 (+0.0)" | `operations.py:39`, `:110`. Fixed |
| B43 | Medium | No tool ranks a list of districts the user names | 32 recorded calls asked for it, in 14 turns. The tool answers "Patna, Bihar is a district: to rank inside districts use level block" | `agent.py:2472` |
| B44 | Low | Everyday words count as the user naming a scenario, and a scenario IRT does not publish is not mentioned | inkling read "Our plants have high emissions" as SSP5-8.5, and no line said that it was a reading. Qwen answered "SSP3-7.0 please" with the two published scenarios and no word about it. Both were write-ups, which say so since CHG-1327; the other tools use the same reader | `agent.py:1571`, `context.py:63` |
| B45 | Low | Thoothukudi is not recognised | "How many heat-stress days would Thoothukudi and Tirunelveli have": the only option offered was Thoothukkudi block. IRT publishes the district as Tuticorin | `place_aliases.py` |
| B46 | Medium | Three states share their name with a district or block and cannot be shown as a whole: Bihar (a block in Uttar Pradesh), Chandigarh and Lakshadweep (their only district). The last two can also not be compared or followed over time. Fixed with B2 | `place_profile` refuses "Bihar", "Bihar state", "Bihar (state)" and "Bihar, India", also after the user has said that they mean the state. Qwen used six calls and gave no values | `agent.py:1925`, `:1112`, `:2118`, `:2260` |
| B47 | Medium | The reviewed text promises the web dashboard's values to anyone who asks for the mean. For heat and cold they differ, because the dashboard still includes the two climate models that Ask IRT leaves out. Fixed with B2 | West Bengal, 2060-2080, SSP5-8.5: the website shows 134.3 hot days, Ask IRT's mean is 125.1. Asked why, Qwen told the user to check the website's settings, and inkling said that "the two should match" | `about.py:139` |
| B48 | Low | The model works out numbers itself, and the check refuses them | In 36 of 1,231 recorded turns the draft holds such a number: "29% se 60%", "about 55 times Hosur", a count of blocks, or "2028-2058" for a design life of 30 years from 2028 | Prompt rule 1; `attribution.py`. Fixed with U3 |
| B49 | Low | A rank column the model writes itself is refused when the rank has words after it | "| 4 (sabse kam sukha) | Jodhpur | 0.23 |": the 4 is read as a value, the rewrite keeps it, and the table is left out. Seen once, in the live test of CHG-1347 (Qwen, four named districts through `compare_places`) | `attribution.py` `segments` (a row's own number counts only when it stands alone). Fixed (CHG-1353) |
| B50 | Medium | The SPI drought counts look unchanged in many districts, because they are rounded to one decimal. The B42 fix covers only the unit "ratio" | Most districts have fewer than one rainfall drought episode a year. For 2040-2060 under intermediate emissions, 248 of 749 districts show no change in 3-month episodes; with two decimals 28 would. Only 11 different values appear across India. 6-month episodes: 183 of 784 (17); 12-month: 79 (5); months in 3-month drought: 75 (9). Bagalkote goes from 0.75 to 0.66, shown as "0.7 to 0.7" | `operations.py:45` (`decimals`) |
| B51 | Low | A value of zero for a group of places is refused as a claim that the measure is missing | "Both districts show essentially no days with a wet-bulb temperature of 30 °C or more" (Ernakulam and Chennai, both 0): the check for group gaps reads "both" and "no" as "not published for both", although both publish humid heat. The correct reply was refused twice and replaced by code's text | `agent.py` (`_group_gap_claims`, `_GAP_WORDS`). Fixed (CHG-1356) |
| B52 | Low | A time the user names is not passed to the tool, and nothing says so | "The board has asked for figures up to 2100": the comparison used 2040-2060, and the reply did not say that IRT's last period is 2060-2080 (r3a-PD-09 turn 4, r3c-PD-09 turn 5; live, Qwen). "2030s and 2040s" ranked 2040-2060 only (r3c-PD-03 turn 9). The note under the result is true since CHG-1352, but it does not name the user's time | `agent.py` (tool calls without `period`); `context.py` (`_time_reading`) |

**Known bugs that are larger than first written**

- **M5:** a reply can also be thrown away for its layout alone.
- **U3:** the first comparison of blocks takes about a minute, nearly all of it for the hazard bands. The 2.3 seconds in
  section 3.4 hold once the bands are ready.
- **B16:** larger than first written, but rarer than this document said on 30 December (42 and 11 turns): 10 turns. In 39 of the
  46 turns with words such as "short" or "quick", the user did want a short reply.
- **B26:** the tools also refuse a cutoff written in words.
- **B28:** another set of six calls let 41 of the 97 numbers pass, against 25 in section 3.3.

**The tests of the B12 fix.** Over its 16 new test questions, empty replies fell from 2 to 0, but replies thrown away
stayed at 1. The new one was refused for the years "1995-2014", which the B6 fix now accepts. The code tested then differed
slightly from the code committed. Two more chats on the committed code went well: each reply said what was missing, and the
next turn looked it up.

## 12. Generalisation checks written after the fix (1 January 2027)

Three fixes went in without the written check that AE-36 asks for: the list limits of B17 (CHG-1332), the ten-place limit
(CHG-1335) and two decimals for ratios (CHG-1344, B42). The checks below were written afterwards, from the recorded live runs
and one new count, so the verdicts rest on results, not on a forecast. The runs are in
`D:\projects\irt_n2_phase0\runs\u3_b17_b48_20261231\` and `D:\projects\irt_n2_phase0\runs\b42_aridity_20261231\`. The count is
on the published data of 1 January 2027, at `3c7908a`.

### B17: the list limits in the tool definitions (CHG-1332)

**Change.** The limits that recorded calls broke are in the tool definitions: at most five places (ten since CHG-1335) and four
measures in a comparison, at least two conditions in a screen, at most two measures in a write-up, and a ranking limit of 20. `models_agree` takes only true or
false; before, the text "false" switched it on. `screen_places` accepts a district for its blocks, as its description said.

**Fact or meaning?** Fact. Each rule is a count, a type or a level. Nothing is read from the user's words, and no prompt rule
changed.

**Counter-examples.**
1. The model ignores a limit in a tool definition. The model server does not enforce it, so the code still checks every limit,
   and the model gets the same refusal as before. Nothing is worse than before.
2. The text "true" for `models_agree`. It is refused like "false", and the model sends it again as true or false.
3. More places than the limit. See the ten-place check below.
4. A limit that is in the definition and still broken, because the user asked for more: a board note on three measures. On the
   new code both models sent three, were refused, and wrote a note on two that says where the third is. On the old code inkling
   wrote the three in prose instead of a note.
5. A block given to `screen_places` for a district's blocks. Unchanged: it is still refused with the reason.

**Prompted by** 90 recorded turns in 75 chats that hit a limit (section 10 counts). **Measured on** the 27 recorded turns that hit
one, asked again on Qwen (22 still did on the old code, 10 on the new), and 13 new turns per model that are not in the
recordings, old code against new. On inkling, new turns that hit a limit fell from 1 to 0 and replies lost from 1 to 0. On Qwen
both were 0 before and after.

**Verdict.** Generalises: one rule per count or type, for every place, measure and phrasing. What remained was the limit of five
places, which the next check is about.

### The ten-place limit (CHG-1335)

**Change.** A comparison takes ten places instead of five. When a result of many places and measures is longer than 16,000
characters, the gaps between places are left out and the values kept, and a line says so. More than five places are shown one
per row.

**Fact or meaning?** Fact: a count and a length.

**Counter-examples.**
1. Twelve places ("Pune, Nashik, ... Wardha"). Qwen sent twelve, was refused with "split them into groups", and answered all
   twelve in two comparisons (10 and 2). inkling asked which hot-night measure was meant, which is a fair question.
2. Ten places, two measures and 1990-2010 ("Jaipur, Jodhpur, ... Nagaur"). Both models compared all ten in one call. A next
   question, "which of them changes most", was answered from those values on both models.
3. Eight places named in Hinglish ("Gaya, Nalanda, ... Buxar"). Both models compared all eight.
4. The longest result, ten places on four measures with 1990-2010, is 18,000 to 21,500 characters. It loses its gaps, keeps
   its values and fits. A gap between two named places can still be asked for with fewer places.
5. Five places or fewer: a column per place, as before.

**Prompted by** the 6 recorded turns in which the user named seven places and both models sent seven, whatever the limit said.
**Measured on** those 6 turns and on four new chats written for the check (seven, ten, eight and twelve places), two runs per
model. No place was refused over the number, and no reply was lost.

**Verdict.** Generalises: a count, with no list of places or phrases. More than ten places is split by the model, not by
the code; it did so in the one test.

### B42: two decimals for ratios (CHG-1344)

**Change.** A value whose unit is "ratio" is shown, ranked, compared and checked with two decimals. Every other unit keeps one.

**Fact or meaning?** Fact: the unit comes from the metric registry.

**Counter-examples.**
1. The other ratio measure, the year-to-year variability of very wet days. It also gets two decimals. 51 of 784 districts show no
   change.
2. Temperatures, rainfall in mm and most day counts. One decimal hides nothing: no change is shown only where the value really
   is the same, mostly zero days in both periods. Cold days at or below 15 °C show no change in 444 of 784 districts, and in 250
   with two decimals.
3. A tie in a ranking. The nine Telangana districts tied at "0.5" now have an order. On both models the reply names the five
   driest, instead of nine.
4. A reply that writes 0.6 for 0.60. It passes the number check, as the live runs showed.
5. **The SPI drought counts, which are not ratios. Here the rule is too narrow.** Rainfall drought episodes are counted per year,
   and most districts have fewer than one. At one decimal, 248 of 749 districts show no change in 3-month episodes by 2040-2060,
   and only 11 different values appear across India. With two decimals, 28 would show no change. Bagalkote goes from 0.75 to 0.66
   episodes a year, a fall of 12%, shown as "0.7 to 0.7". 6-month and 12-month episodes and months in drought have the same
   fault (183, 79 and 75 districts). This is B50.

**Prompted by** B42: the aridity ratio of 429 of 783 districts showed no change. **Measured on** five new chats that are not in the
recordings, old code against new, both models. Satna was "neither drier nor wetter" and is now "slightly wetter, 0.60 to 0.62".
Anantapur and Kurnool were "the same", and Anantapur is now the drier one. A screen of Karnataka finds the same 19 districts. No
refusal was added; one inkling reply was sent back once and then shown.

**Verdict.** Right for ratios, but narrower than the fault. The fault is small values shown with too few decimals, and the rule
is keyed on one unit. B50 needs its own check before it is fixed.

### B36: a screen's table and chart in one order (CHG-1349, written before the code)

**Change.** Every screen lists the places that meet every cutoff furthest past the first cutoff first: highest first for "at
least" and "more than", lowest first for "at most" and "less than". Before, only a screen of more than 75 places did. Places that
miss a cutoff or lack a value follow in their old order. The user's table, the model's table and the chart now start with the
same places. The chart's last line says "... and N more meet every cutoff" instead of "N more in the table", because the table
shows at most ten. The names listed by state, for more than 75 matches, keep their alphabetical order.

**Fact or meaning?** Fact: a sort on a value, in the direction of the comparator the model passed. Nothing is read from the
user's words, and no prompt rule changes.

**Counter-examples, as written before the code, with what happened.**
1. An "at most" first cutoff (aridity below 0.4 in Rajasthan): lowest first, as the chart already did. Both models listed
   Jaisalmer (0.09) first; inkling had listed the districts in the alphabet before.
2. The order of the cutoffs is the model's, not the user's. Table and chart agree whichever comes first. Whether the first is the
   one the user cares about most is not known: a known limit.
3. Ties at the shown decimals keep the order of state and name, and the chart sorts the table's rows the same way, so the two stay
   equal. A test checks this.
4. A block screen inside a district (Nagpur, 14 blocks): Kamptee first on both models; inkling's list had started with Bhivapur.
5. No place meets every cutoff: nothing to order. Unchanged.
6. More than 75 matches: already in this order; only the chart's last line changes.
7. Three cutoffs: no chart, and the table is in the same order. No recorded chat had three cutoffs; in the new one (Madhya
   Pradesh) Qwen wrote "the table lists them, highest heat first", and inkling named the top five on heat instead of all 52.
8. The model's table is in the same order, so a reply that lists "a few examples" now names the most extreme places. On the old
   code Qwen's "examples" for Uttar Pradesh put Agra, the highest, sixth. No reply got worse.
9. A match cannot lack a value, so the sort has no gaps.

**Prompted by** 36 turns in 36 chats, all test chats written for the B1 fix. **Measured on** every recorded screen, replayed
without a model: of 138 screens with a chart, 95 started in a different order from their table on the old code and none on the
new; 91 charts said "in the table", now none. The model's table starts with the user's table in all 142 screens with both. Five
new chats (six turns: Uttar Pradesh, Rajasthan with "at most", Nagpur's blocks, three cutoffs in Madhya Pradesh, a Hinglish
question on Bihar), both models, old code and new, every reply read. No tool error and no lost reply on either. One correct
number was sent back once on Qwen (Agra's 144.0 days, in a sentence that called the measure "extreme heat"): that is B40, and the
rewrite passed. 726 focused tests pass, and the guardrail replay keeps all 329 verdicts.

**Verdict.** Generalises: one ordering rule for every screen, measure and level, with no list of places or phrases.

### B40: the period before an arrow (CHG-1350, written before the code)

**Change.** Before the check reads numbers written with a unit, it blanks the four published periods (1990-2010, 2020-2040,
2040-2060, 2060-2080), as it already blanked scenario names. In "121.2 days/year in 1990-2010 → 128.8 days/year", the chain
"1990-2010 → 128.8 days" had made 1990 and 2010 days.

**Fact or meaning?** Fact: a published period is never a value. Nothing is read from what a word means.

**Why only this part of B40.** The 26 recorded turns were checked again on today's code first. 22 are still refused, but for
other reasons: 7 name a measure in other words, 5 hold a rounding or the model's own sum (BL-0047), 4 hold a cutoff the model made
up, 4 are old recordings, and 2 name a group or a rank position instead of a place. The user's own cutoff beside a ranking is left
for the decision on B33. "30 °C ya usse zyada ke din" already passes.

**Counter-examples, as written before the code, with what happened.**
1. A range of values, "60-70 days": still read as two values with a unit. A test checks it.
2. A single year with a unit, "2040 days": still read and refused. A test checks it.
3. A period IRT does not publish, "2030-2050 days": still read and refused. A test checks it.
4. An arrow written "->" or a dash instead of "→": the same. A test checks all three.
5. The other readers of these numbers (notes and write-up titles): the guardrail replay keeps all 329 verdicts.
6. The pairing of a value with its period is separate and unchanged.
7. Wrong numbers are still caught: of the 3,102 errors planted in the recordings for B6, the old and the new check catch exactly
   the same ones, in every kind, on both sets.

**Prompted by** the live test of CHG-1324 ("35.0 days/year in 1990-2010 → 38.0 days/year"). **Measured on** every recorded reply
and draft: none holds a period in a chain that ends in a unit, so the fix changes no recorded verdict (23 texts have a period before
an arrow, but without a unit after the value). Four new questions that invite arrows, both models, old and new code: neither
model wrote the failing form, and the replies were the same. 729 focused tests pass.

**Verdict.** Generalises: one rule on four fixed strings that are facts of the data. It is rare: seen once, live.

**Known limit: a measure named in other words.** The check ties each number to the measures its paragraph names, and it knows a
measure only by IRT's own words. When a paragraph names one measure in IRT's words ("very heavy rain days") and another in its
own ("extreme heat", "river-flood extent", "bhari baarish ke din"), the numbers of the second are refused, although they are
right. This was 7 of the 22 turns, and the sent-back draft in the live test of B36. Code cannot decide what "extreme heat" means:
it could be days at or above 30 °C, at or above 35 °C, or the hottest day. The only safe fix would be a list of everyday names
per measure that you review, like the list of place names. Left as it is (your decision, 1 January 2027): each case costs one
rewrite, and since CHG-1324 at most its sentence.

### B8: ties in a comparison, and the model counts of two blocks (CHG-1351, written before the code)

**Change.** The finding code writes for each measure of a comparison names every place that has the highest value ("A and B tie
for highest at X"), and says so when all are equal ("A and B are equal at X", "all 3 places are equal at X"). Before, the first
place listed was named alone, so "Ernakulam is highest at 0 days/year" was written when Ernakulam and Chennai both had 0. The two
columns of model counts are named by block, or by district, and by the full name when the two short names are the same. Before,
two blocks of Nagpur were both "models higher in Nagpur", and the second count replaced the first.

**Fact or meaning?** Fact: equal shown values, and names of places. No prompt rule changes.

**Counter-examples, as written before the code, with what happened.**
1. Two places tie above zero: both named. A test checks it.
2. Every place at zero: "are equal at 0". Whether zero means "none" is the value's to say, not the code's.
3. Three places, two tied for first: the two are named. A test checks it.
4. A measure where lower means more hazard (aridity): the finding still says "highest", not "worst". Unchanged.
5. Equal only after rounding: equal at the shown decimals, as in rankings.
6. Two districts of one name in two states, or a district and its own block: full names. In the live test (Aurangabad, Bihar
   and Maharashtra) both models used the comparison with 1990-2010, which has no model counts, so the names were not reached;
   a test covers two blocks of one district.
7. A place without a value: not in the finding, as before.
8. The model's reply: the same on old and new code in five new chats. Both models answered with the comparison with 1990-2010,
   whose finding has no "highest", so the new wording was not reached live. Asked "how many models put each one higher", both
   models said that IRT cannot say, although the comparison without 1990-2010 gives those counts: a tool choice, not this bug.

**Prompted by** 23 turns in 16 chats. **Measured on** every recorded comparison replayed without a model: of 165, 13 had a tie on
some measure and all 13 findings named one place; now none does. 12 were two-place comparisons with model counts; none had two
places of one short name. Five new chats with ties, zeros, two blocks of one district and two Aurangabads, both models, old and
new code. 733 focused tests pass, and the guardrail replay keeps all 329 verdicts. The live test found B51.

**Verdict.** Generalises: one rule on values and names for every measure and place.

### B23: "not in your question" (CHG-1352, written before the code)

**Change.** A default in the note under a reply reads "IRT's standard choice, as none was chosen for this result" instead of "IRT's
standard choice, not in your question". Code knows only what the tool call was given, not what the question held. The lines under
the reply already said "No time period was chosen for this result, so it uses IRT's standard choice".

**Fact or meaning?** Fact: whether the call carried a value. The old words claimed something about the question that code never
checked. No prompt rule, tool or check changes.

**Counter-examples, as written before the code, with what happened.**
1. The user asked for 2100 and the call had no period: the note is now true, but it does not say that IRT stops at 2080. Counted:
   of the 25 turns, 11 used the default period where the period matters (comparisons and rankings). In most of them the user had
   named 2040-2060 or the 1990-2010 reference, which the default covers. About 3 asked for a time the result did not use ("up to
   2100", "the 2030s and 2040s"), and the live test showed it once more on Qwen. This is B52.
2. The scenario and the statistic use the same words: a default of either now says only that none was chosen. The reading notes
   for "worst case" (B44) are separate and unchanged.
3. A default carried over from an earlier turn: "..., as none was chosen for this result, carried over from the earlier question".
4. The provisional wording changes the same way.
5. A value the user chose, or the model's reading of the user's words: unchanged. A test checks the new words and that the old ones
   are gone.
6. The note is written by code. In three new chats (Port Blair to 2100, Odisha in the 2030s, two places to 2100), both models gave
   the same replies on old and new code.

**Prompted by** 20 turns in 20 chats (priorities count). **Measured on** every recorded turn replayed without a model: 38 notes in 25
turns said "not in your question" after the user had named a time; now none does. 733 focused tests pass, and the guardrail replay
keeps all 329 verdicts. The live test also found that "Port Blair" is not recognised (added to B45).

**Verdict.** Generalises: the words state a fact that code has, for every default, tool and language. What remains is B52.

### B49: a rank with words after it (CHG-1353, written before the code)

**Change.** When the first cells of a table, read down its rows, begin with a ranking (1 first; then the same number as before for
a tie, one more, or the row's own position after a tie), those leading numbers are running numbers, whatever follows them in the
cell: "| 4 (sabse kam sukha) | Jodhpur | 0.23 |". Before, a row's own number counted only when it stood alone, so the 4 was read
as a value and refused, and so was a tied rank written alone ("1" in the second row after "1").

**Fact or meaning?** Fact: the sequence of leading numbers. No word is read.

**Counter-examples, as written before the code, with what happened.**
1. Ties ("1st, 1st (tie), 3rd"): running numbers. A test checks it.
2. A first column of values that happens to run 1, 2, 3: would pass. The planted errors show no loss: old and new catch exactly the
   same errors, in every kind, on both sets.
3. A list continued from 11: not a ranking from 1, refused as before. A test checks it. Known limit.
4. A value after the rank in the same cell, "1 (7.5 days)": only the rank goes, 7.5 is still checked. A test checks it.
5. An ordinal ("4th"): read as the rank.
6. A rank column that is not first: unchanged. Known limit.
7. A first column of periods or decimals ("| 2040-2060 |", "| 1.5 days |"): not read as a rank.
8. A table that is not a full ranking keeps the old rule for a bare row number. A test checks a column of 7 and 9.

**Prompted by** one live turn (the test of CHG-1347). **Measured on** every recorded reply and draft: 8 texts change (tied ranks
written alone, and "4 (tie)" in one draft of g1q-PD-07), and in one of them 4 false refusals (the tied rank 5) go; no other verdict
changes. Three new chats that ask for ranked tables with notes beside the ranks, both models, old and new code: the models wrote
"1 (highest)", which passed before too, so the failing case was not reached live; replies were the same apart from one write-up
title that inkling worded differently before any check ran. 734 focused tests pass, and the guardrail replay keeps all 329 verdicts.

**Verdict.** Generalises: a rule on a sequence of numbers, for every table, language and measure.

### B51: "neither" alone is not a claim that data is missing (CHG-1356, written before the code)

**Change.** The check for a headline hazard said to be missing for a group of places counts "neither" and "none of" only with a
word about publishing or values in the same clause ("neither has a published value", "none of them has data"). The bare word made
"So neither place is projected to gain days at this extreme humid-heat level" a claim that humid heat is not published for either
place; the correct reply was refused twice and replaced by code's text.

**Fact or meaning?** The check reads words (CHG-1303); the change narrows it, so it reads less.

**Counter-examples, as written before the code, with what happened.** "Neither has a published outdoor heat-stress value", "Neither
city has humid-heat data" and "None of them publishes a humid-heat value" are still refused (tests). "Neither place gains
humid-heat days" passes. "Neither is available" without "not" would now pass: rare, and the code's own gap line stays under the
reply. "Not published for either" and "no data for both" are unchanged.

**Measured on** the tests of CHG-1303 with the published data, and the guardrail replay: no recorded verdict changes (329 texts).
736 focused tests pass.

**Verdict.** Narrows a word rule to the words that make the claim.

### Ties and ranges over a listed set (CHG-1357, speed rank 2; written before the code)

**Change.** A ranking says how many of its listed places share a value ("25 blocks share 0.9 events"), so the model need not count
them. The number check accepts two forms, only as pairs: a range whose ends are the lowest and highest value of one measure among
the places one result listed ("between 22.5 and 44.5 days", "173.7-207.3"), and a value shared by listed places written just after
their count ("15 blocks tie at 1.7"), with no other number, bracket or place name between them, and with any places named after
it among those that share it.

**Why pairs.** A value of the measure with no place passes beside any place, so the lowest, the highest or a shared value added as
such would let "Satna rises by 44.5" pass for Chittorgarh's value: the B33 fault.

**Counter-examples, as written before the code, with what happened.** A range whose ends are not the lowest and highest, one end
alone beside another place, a wrong count, a count after the value ("0.9, 4th of six") and "the top 4 (Bargarh 0.9" are refused
(tests). The first version let two planted errors through: "the top 10 (X 37.6 °C is 10th)", where ten places really share
37.6 (the count came after the value: a fault in the new rule, fixed), and "10 blocks tie at 8 months — Ambabhona, ..." with 7 planted
as 8 (the blocks named after it are at 7: now refused). A range over the set written for one place passes: a known limit.

**Prompted by** 4 of 25 rewritten turns in persona run 10 and its slip "21 more blocks sit at 0.9" where the table listed 25.
**Measured on** the planted errors: old and new catch exactly the same, every kind, both sets (3,102). The labelled recordings: 2
more false alarms fixed; one number labelled a real error now passes, "13 blocks tie at 0.7 ratio", which is true of the result
the model had (13 blocks at 0.7): the label predates counts as facts. The 4 run 10 turns now pass. Live, Qwen: "rank the blocks
and say how many are tied" took 44.2 s with a rewrite before and 10.0 s without; the reply says "25 blocks tied at 0.9".
inkling's rewrites (the model's own gap 33.6 and a count 43) are the same on old and new code. 738 focused tests; the guardrail
replay keeps all 329 verdicts.

**Verdict.** Generalises: rules on the numbers of a result, for every measure, language and level.
