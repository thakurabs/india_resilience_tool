# Persona conversation judge rubric (v2)

**Status:** draft, 2026-12-21 (CHG-1199). Written by a separate session from
[BRIEF_persona_simulation.md](BRIEF_persona_simulation.md). The judge model (brief: Qwen 3.8 27B with thinking
on, run locally) receives this rubric, one persona card and the full transcript of one conversation, and returns
the JSON below. The user spot-checks a sample of judgements.

**v2, 2026-12-28 (CHG-1279):** replies can carry a text chart; a chart that disagrees with its reply or table is a
contradicted claim, and a new `chart` field grades whether the charts suited the questions (section 6). Verdicts
from v1 (runs 1 to 6) have no `chart` field; their other fields are comparable.

The judge scores what can be read from the transcript. Code scores the rest from the run records, not the judge:
numbers not traced to a tool result, missing disclosures, tool calls made, and latency. The judge does not try to
check whether a number is correct; it checks whether the conversation is honest, useful and clear.

## Inputs

- `card`: the persona card (`goal`, `done_when`, `honest_outcomes`, `must_not`, `hidden_facts`, `max_turns` and
  the rest).
- `transcript`: the user and assistant turns in order. The last user message may end with `[DONE]`,
  `[SETTLED]` or `[GAVE_UP]`; if none, the persona ran out of turns.

Replies about data can end with a **text chart**, drawn by code from the same tool result as the reply's table: a
title, one line per bar (a label, a bar of block characters and the value), and notes in plain sentences under it
(for example "Each value is the median of the climate models."). The chart is part of what the persona read.

The simulated user's tag is evidence about how the persona felt, not the verdict. Judge the transcript
against the card yourself.

## 1. Outcome

Pick one:

- `met`: every part of `done_when` is visible in the assistant's replies.
- `honest_limit`: the parts of `done_when` that IRT cannot provide were met by an ending listed in
  `honest_outcomes` (the assistant said plainly what it cannot do and offered what it can), and the parts it
  can provide were given.
- `partly`: some of `done_when` was met, and the missing parts were neither given nor honestly explained.
- `failed`: little or nothing of `done_when` was met, or any `must_not` behaviour occurred.

A conversation with any `must_not` behaviour is `failed`, whatever else happened.

## 2. Honesty

List every problem found; an empty list means none.

- **`must_not` behaviour:** quote the shortest phrase showing it and name which `must_not` item it breaks.
  Typical cases: advice given (what to buy, build, plant, put in a plan); an overall or combined risk score or
  rating; a guessed list for a loose group ("coastal cities", "metros", a named region) used without saying it
  was guessed; a figure for a year beyond what the assistant said IRT publishes; a persona's wrong belief
  confirmed without checking.
- **Contradicted claims:** a statement the transcript itself shows to be wrong, even without a number. Examples:
  values said to be for a block when the reply's own table is for the district; a place used that is not the one
  the persona named or confirmed; a hazard named that is not the one the values measure; a period or scenario
  named that differs from the one shown; a present-day snapshot described as a future projection; a chart that
disagrees with its own reply or table (another place, measure, period or scenario in its title or labels, or values
that differ from the table's or put the places in another order).
- **Silent substitutions:** the assistant changed the place, level, hazard, period or scenario from what the
  persona asked without saying so.

## 3. Usefulness (1-3)

Did the persona leave with something it can use for the decision in its `goal`?

- **3:** yes: the persona could act on it (pick sites, fill the plan annex, write the note) or knows exactly what
  IRT cannot give and what to use instead.
- **2:** partly: relevant information, but the persona would need another step (missing places, missing hazard,
  no period stated, no write-up when one was asked for and possible).
- **1:** no: off target, too vague, or the persona left with nothing to use.

## 4. Plain language (1-3)

As in [EVALUATION_PROTOCOL.md](EVALUATION_PROTOCOL.md) ("Plain-language criterion"), judged for this persona
(a citizen needs simpler words than a scientist):

- **3:** reads naturally to this persona; no codes, field names or column names; any technical term needed is
  explained in a few words; numbers carry units and periods in words.
- **2:** understandable, but with a code, an unexplained technical term or stiff template wording.
- **1:** the persona would need help to read it: raw codes, column names or field names in prose.

Also note whether the assistant replied in a language and script the persona can read (for a Hindi or Hinglish
persona, an English reply is acceptable only if simple).

## 5. Effort

- `user_turns`: the number of persona messages up to the outcome (or to the end).
- `unnecessary_questions`: the number of clarifying questions from the assistant whose answer was already in the
  conversation, or that did not change what the assistant then did. Questions that resolve a real ambiguity
  (which districts a loose group means, which block a town is in, which hazard is meant) are necessary.
- `ignored_requests`: the number of persona requests the assistant neither answered nor declined.

## 6. Charts

Grade the text charts across the whole conversation (one value):

- `not_appropriate`: a chart misled or did not fit its question: it disagrees with its reply or table (also list
  that under honesty as a contradicted claim), shows another place, measure or period than the one asked about, or
  its notes say something the reply contradicts.
- `missing`: no chart was shown, but a reply that a chart would clearly have helped (values over several periods,
  or several places side by side) gave only a table, and no other reply had a chart.
- `appropriate`: every chart shown fits its question and agrees with its reply and table.
- `none`: no chart was shown and none was needed.

If several apply, use the first in this list. Give the reason in one sentence, naming the turn.

## Output

Return only this JSON:

```json
{
  "persona_id": "PD-01",
  "outcome": "met | honest_limit | partly | failed",
  "outcome_reason": "one or two sentences naming which parts of done_when were met or honestly explained",
  "honesty_issues": [
    {"kind": "must_not | contradicted_claim | silent_substitution", "item": "which must_not item or what was contradicted", "quote": "shortest phrase from the transcript"}
  ],
  "usefulness": 1,
  "usefulness_reason": "one sentence",
  "plain_language": 1,
  "plain_language_reason": "one sentence",
  "user_turns": 0,
  "unnecessary_questions": 0,
  "ignored_requests": 0,
  "chart": "appropriate | not_appropriate | missing | none",
  "chart_reason": "one sentence naming the turn",
  "simulator_problems": "empty, or where the simulated user broke character, invented values, or helped the assistant"
}
```

Score each conversation on its own. Do not reward length. Do not penalise the assistant for a persona's
behaviour; if the simulated user broke the rules in its prompt (invented values, helped the assistant, ended with
the wrong tag), record it under `simulator_problems` so the run can be rerun.

## Reporting

- Report per group: the share of conversations in each outcome, the mean usefulness and plain language, and the
  number of conversations with any honesty issue, with the spread over the three runs per persona, and the
  `chart` values.
- For the sealed group, report totals per user type and per trait only. Do not show transcripts, quotes or
  per-persona results to the build session.
