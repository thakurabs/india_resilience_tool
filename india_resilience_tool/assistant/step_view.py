"""Readable names and details for Ask IRT trace steps, for the CLI's live view (CHG-1173).

Pure functions over the trace entries ``Assistant.ask`` passes to ``on_step``: no UI imports.
"""

from __future__ import annotations

import json
from typing import Any

STEP_NAMES = {
    "clarity": "Reading how clear the question is",
    "task": "Understanding the question",
    "metrics": "Choosing indicators",
    "escalate": "Retrying with more reasoning",
    "execute": "Computing from published data",
    "explain": "Writing the answer",
    "audit": "Checking numbers and notes",
    "unanswered": "Giving up",
    "history": "Shortening earlier results",  # N2 agent, CHG-1205
}


def step_title(step: dict[str, Any]) -> str:
    """A readable name for one trace entry, with its attempt number and time."""
    kind = step.get("step", "?")
    name = STEP_NAMES.get(kind, str(kind).replace("_", " ").capitalize())
    if kind == "escalate":
        return f"{name} ({step.get('think', 'medium')})"
    if kind == "execute" and step.get("task"):
        name = f"{name}: {step['task']}"
    attempt = step.get("attempt", 1)
    if isinstance(attempt, int) and attempt > 1:
        name = f"{name}, attempt {attempt}"
    elif isinstance(attempt, str) and attempt:  # the rewrite after a send-back ("rewrite"), CHG-1283
        name = f"{name}, {attempt}"
    if step.get("errors") or step.get("problems") or step.get("unverified") or step.get("error"):
        name = f"{name}, sent back"
    if isinstance(step.get("seconds"), (int, float)):
        name = f"{name} · {step['seconds']:.1f} s"
    return name


def step_detail(step: dict[str, Any]) -> str:
    """Markdown body for one trace entry: what was checked, and what the model proposed."""
    parts: list[str] = []
    for key, label in (("errors", "Sent back because"), ("problems", "Problems found"),
                       ("unverified", "Numbers not found in the result")):
        if step.get(key):
            items = step[key] if isinstance(step[key], list) else [step[key]]
            parts.append(f"**{label}:**\n" + "\n".join(f"- {item}" for item in items))
    if step.get("error"):
        parts.append(f"**Error:** {step['error']}")
    if step.get("step") == "execute" and "rows" in step:
        parts.append(f"{step['rows']} result rows.")
    if step.get("step") == "audit" and step.get("removed_notes"):
        parts.append("Notes removed: " + ", ".join(map(str, step["removed_notes"])))
    if step.get("raw") is not None:
        parts.append("Model output:\n```json\n" + json.dumps(step["raw"], indent=2, ensure_ascii=False) + "\n```")
    return "\n\n".join(parts) or "Done."


def step_lines(step: dict[str, Any], *, detail: bool = True) -> list[str]:
    """Plain-text lines for a terminal: the title, then (with ``detail``) everything the trace entry holds.

    Detail is every check result, the model's full output, the model server's timings and token counts,
    and any other field of the entry, so a developer sees precisely what happened at the step.
    """
    lines = [f"> {step_title(step)}"]
    if not detail:
        return lines
    shown = {"step", "attempt", "seconds", "think", "raw", "model_metrics", "model_output", "result"}
    for key, label in (("errors", "Sent back because"), ("problems", "Problems found"),
                       ("unverified", "Numbers not found in the result"), ("error", "Error")):
        if step.get(key):
            shown.add(key)
            items = step[key] if isinstance(step[key], list) else [step[key]]
            lines += [f"    {label}:"] + [f"      - {item}" for item in items]
    if step.get("think") is not None and step.get("step") != "escalate":
        lines.append(f"    reasoning: {step['think']}")
    if metrics := step.get("model_metrics"):
        lines.append("    model server: " + ", ".join(f"{k.replace('_', ' ')} {v:g}" if isinstance(v, (int, float))
                                                    else f"{k.replace('_', ' ')} {v}" for k, v in metrics.items()))
    calls = step.get("tool_calls")
    if isinstance(calls, list) and any(isinstance(c, dict) for c in calls):  # CHG-1285: each call in full
        shown.add("tool_calls")
        lines.append("    tool calls:")
        lines += [f"      - {c.get('name')} {json.dumps(c.get('arguments'), ensure_ascii=False, default=str)}"
                  for c in calls if isinstance(c, dict)]
    for key, value in step.items():
        if key not in shown and value not in (None, [], {}, ""):
            text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
            lines.append(f"    {key.replace('_', ' ')}: {text}")
    # CHG-1285 (user, 2026-12-29: every intermediate step in full, nothing cut or merged): the model's whole output
    # and the whole tool result the model received, line by line.
    if step.get("model_output"):
        lines.append("    model wrote:")
        lines += ["      " + line for line in str(step["model_output"]).splitlines()]
    if step.get("result") is not None:
        result = json.dumps(step["result"], indent=2, ensure_ascii=False, default=str)
        lines.append("    result sent to the model:")
        lines += ["      " + line for line in result.splitlines()]
    if step.get("raw") is not None:
        raw = step["raw"] if isinstance(step["raw"], str) else json.dumps(step["raw"], indent=2, ensure_ascii=False,
                                                                           default=str)
        lines.append("    model output:")
        lines += ["      " + line for line in raw.splitlines()]
    return lines
