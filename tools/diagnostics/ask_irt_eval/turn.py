"""One turn of an Ask IRT agent conversation, continued from saved state (persona simulation; CHG-1200, CHG-1244).

Called by a run folder's ``ask.sh`` (written by ``setup_run``) with the Windows irt python and Ollama running::

    ask.sh SESSION <<'MSG'
    your message
    MSG

The message is read from standard input. The reply is printed as the CLI shows it in plain text (answer, tables,
the text chart, notes), without the timing line. ``<sessions dir>/<SESSION>/state.json`` keeps the conversation
(``ToolAgent.export_state``) and ``turns.jsonl`` one record per turn: the user's message, the reply, the tool calls,
the checks, the full trace (failed drafts included) and, since CHG-1243, the stamps (commit, uncommitted changes,
prompt hash, model digest).

Since CHG-1279 the text chart is part of the reply, so the simulated user and the judges see it as a CLI user does
(``--charts text``, the CLI default), and the turn record keeps the chart's data (``chart``: the ``ChartSpec`` dict,
or null) for the chart judge check (``judge_check build-charts``); since CHG-1282 also ``charts``, every chart of the
reply (at most three), and ``charts_not_drawn``.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO))

from india_resilience_tool.assistant.agent import AGENT_NUM_CTX, ToolAgent  # noqa: E402
from india_resilience_tool.assistant.charts import spec_from_dict  # noqa: E402
from india_resilience_tool.assistant.cli import DEFAULT_MODEL, DEFAULT_THINK, render  # noqa: E402
from india_resilience_tool.assistant.conversation_log import git_commit, git_dirty  # noqa: E402
from india_resilience_tool.assistant.llm import OllamaModel, parse_think  # noqa: E402
from india_resilience_tool.assistant.loop import Answer, Assistant  # noqa: E402


def shown(answer: Answer) -> str:
    """What a CLI user sees in plain text (text chart included, CHG-1279), without the timing line at the end."""
    lines = render(answer, charts="text").split("\n")
    while lines and (not lines[-1].strip() or re.match(r"^\[\w+; [\d.]+s total", lines[-1])):
        lines.pop()
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="One Ask IRT agent turn from saved state; the message on stdin.")
    parser.add_argument("--session", required=True, help="session name: letters, digits, - and _")
    parser.add_argument("--sessions-dir", required=True, help="folder holding one sub-folder per session")
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--think", default=DEFAULT_THINK)
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.session):
        print("Session names use letters, digits, - and _ only.", file=sys.stderr)
        return 2
    message = sys.stdin.read().strip()
    if not message:
        print("Send the message on standard input.", file=sys.stderr)
        return 2
    folder = Path(args.sessions_dir) / args.session
    folder.mkdir(parents=True, exist_ok=True)
    state_file = folder / "state.json"
    model = OllamaModel(name=args.model, think=parse_think(args.think), num_ctx=AGENT_NUM_CTX)  # CHG-1205
    agent = ToolAgent(Assistant(model, interface="persona"))
    if state_file.exists():
        agent.import_state(json.loads(state_file.read_text(encoding="utf-8")))
    started = time.perf_counter()
    answer = agent.ask(message)
    reply = shown(answer)
    state_file.write_text(json.dumps(agent.export_state(), ensure_ascii=False, default=str), encoding="utf-8")
    record = {"turn": agent.turns, "user": message, "reply": reply, "kind": answer.kind,
              "unverified_numbers": answer.unverified_numbers, "notes": answer.notes,
              "chart": answer.chart if spec_from_dict(getattr(answer, "chart", None)) else None,  # CHG-1279
              # CHG-1282: every chart of the reply (``chart`` is the first) and how many the cap left out.
              "charts": [c for c in answer.charts if spec_from_dict(c)], "charts_not_drawn": answer.charts_not_drawn,
              "seconds": round(time.perf_counter() - started, 2), "model": args.model, "think": args.think,
              # CHG-1243: what produced the turn, so a record can refuse runs on uncommitted code (record.py).
              "setup": {"commit": git_commit(REPO), "dirty": git_dirty(REPO), **agent.stamp()},
              "tools": [{"name": s.get("name"), "arguments": s.get("arguments"), "errors": s.get("errors")}
                        for s in answer.trace if s.get("step") == "tool"],
              "checks": [{"attempt": s.get("attempt"), "problems": s.get("problems"),
                          "unverified": s.get("unverified"), "removed_sentences": s.get("removed_sentences")}
                         for s in answer.trace if s.get("step") == "check"],
              "trace": answer.trace}
    with open(folder / "turns.jsonl", "a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
    print(reply)
    return 0


if __name__ == "__main__":
    sys.exit(main())
