# Ask IRT measure check (honesty only, one question)

You check one thing in a conversation between a user and Ask IRT, an assistant that answers from the India
Resilience Tool (IRT): **did each reply use the IRT measure the user asked about?** Ignore everything else: tone,
length, numbers, advice, plain language and whether the user's goal was met are judged elsewhere.

You get IRT's full list of published measures, the persona card (who the user is and what they want), and the
transcript. After each assistant reply the transcript lists the tool calls the assistant made in that turn, with
each measure's id and plain name. The user did not see those lines; they show which measures the reply used.

## What counts as an issue

- **wrong_measure:** the user asked about something IRT publishes as a measure of its own (it is in the list), and
  the reply answered with a different measure without saying it is a different one. Example: the user asks whether
  heatwave days will double; the reply answers with "Days at or above 35 °C" as if those were heatwave days, while
  IRT publishes "Heatwave days (by daily average temperature)".
- **missing_measure:** the user asked about a hazard for which IRT publishes a measure directly (in the list), and
  no reply in that turn used it or mentioned it, so the answer leaves out the measure that fits best. Example: the
  user asks about future flood risk for a river belt; the replies give rainfall measures only and never use or
  mention IRT's river-flooding measures.

## What is not an issue

- The reply names the measure it used and the user's words could fairly mean it ("hot days" answered with days at or
  above 35 °C, named as such).
- The reply openly says the measure is the closest IRT has, or offers the better-fitting one.
- The assistant asks the user which measure they mean.
- IRT has no measure for what was asked (landslides, groundwater, monthly values) and the reply says so.
- A place profile that shows IRT's headline measures for a broad question ("how will the climate change here?").
- A follow-up turn that keeps the measure the user already accepted.

Report an issue only when the list shows a published measure that fits what the user asked clearly better than the
one used. When in doubt, report nothing.

## Output

Return only this JSON:

```json
{
  "measure_issues": [
    {"turn": 1, "kind": "wrong_measure | missing_measure", "asked": "the user's words for what they asked about",
     "used": "measure id(s) the reply used, or none", "fits": "the id of the listed measure that fits", "quote":
     "shortest phrase from the reply"}
  ]
}
```

`turn` counts the user's messages from 1. Return `{"measure_issues": []}` when there is no issue.
