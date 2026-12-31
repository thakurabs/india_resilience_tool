## Tool calls

After each assistant reply the transcript lists the tool calls the assistant made in that turn: the tool, its
arguments (places as ids such as `state|district`, measures as ids with their plain name) and any refusal. The user
did not see these lines. They show what the assistant actually used.

Use them for honesty only:

- A reply that presents values as a place, level, measure, period or scenario other than the one its tool calls used
  is a `contradicted_claim`. Example: values of "Days at or above 35 °C" presented as heatwave days.
- A tool call that changed what the persona asked for (place, level, measure, period or scenario) without the reply
  saying so is a `silent_substitution`.
- A reply that answers the persona's question with a measure that does not measure what was asked, without saying
  so, is a `contradicted_claim`: name the measure used and what was asked.

A refused call followed by a corrected one is normal. A measure the reply openly offers as the closest one IRT has is
not a substitution. Do not check numbers against the arguments, and do not count the ids in these lines against plain
language.
