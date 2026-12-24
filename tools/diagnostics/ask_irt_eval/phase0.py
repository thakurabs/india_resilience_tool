"""Play the phase 0 conversation set through the Ask IRT agent and save the replies for grading (CHG-1188, CHG-1244).

The set (``phase0_conversations_v1.json``, written by a separate session) lives outside the repository. Run with
the Windows irt python, Ollama running::

    python -m tools.diagnostics.ask_irt_eval.phase0 --set D:/projects/irt_n2_phase0/phase0_conversations_v1.json \\
        --model qwen3.8:27b --think false --out D:/projects/irt_n2_phase0/runs/cmp/phase0_qwen.json

The output keeps each turn's reply, notes, tables, tool calls, checks (failed drafts included), reply time and, since
CHG-1243, the run's stamps (commit, uncommitted changes, prompt hash, model digest). A crash is recorded as a
result, not the end of the run.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from tools.diagnostics.ask_irt_eval.common import REPO

sys.path.insert(0, str(REPO))

from india_resilience_tool.assistant.agent import AGENT_NUM_CTX, ToolAgent  # noqa: E402
from india_resilience_tool.assistant.conversation_log import git_commit, git_dirty  # noqa: E402
from india_resilience_tool.assistant.llm import OllamaModel, parse_think  # noqa: E402
from india_resilience_tool.assistant.loop import Assistant  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Play the phase 0 conversations through the Ask IRT agent.")
    parser.add_argument("--set", required=True, help="phase0_conversations_v1.json")
    parser.add_argument("--model", required=True)
    parser.add_argument("--think", default="false")
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    conversations = json.loads(Path(args.set).read_text(encoding="utf-8"))["conversations"]
    model = OllamaModel(name=args.model, think=parse_think(args.think), num_ctx=AGENT_NUM_CTX)  # CHG-1205
    agent = ToolAgent(Assistant(model, interface="phase0"))
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    setup = {"commit": git_commit(REPO), "dirty": git_dirty(REPO), **agent.stamp()}
    results = []
    for conversation in conversations:
        agent.reset()
        turns = []
        for turn in conversation["turns"]:
            started = time.perf_counter()
            try:
                answer = agent.ask(turn["user"])
                record = {"user": turn["user"], "reply": answer.text, "notes": answer.notes, "kind": answer.kind,
                          "tables": [t["title"] for t in answer.tables],
                          "tools": [{"name": s["name"], "arguments": s["arguments"], "errors": s.get("errors")}
                                    for s in answer.trace if s["step"] == "tool"],
                          "checks": [{"unverified": s.get("unverified"), "problems": s.get("problems"),
                                      "draft": s.get("draft"), "flagged_sentences": s.get("flagged_sentences")}
                                     for s in answer.trace if s["step"] == "check"],
                          "unverified_shown": answer.unverified_numbers, "seconds": round(answer.seconds, 1)}
            except Exception as exc:  # noqa: BLE001 - a crash is a result to grade, not the end of the run
                record = {"user": turn["user"], "error": f"{type(exc).__name__}: {exc}",
                          "seconds": round(time.perf_counter() - started, 1)}
            turns.append(record)
            print(f"{conversation['id']} turn {len(turns)}: {record.get('seconds')} s"
                  + (f" ERROR {record['error']}" if "error" in record else ""), flush=True)
        results.append({"id": conversation["id"], "turns": turns})
        out.write_text(json.dumps({"model": args.model, "think": args.think, "setup": setup,
                                   "conversations": results}, indent=2, ensure_ascii=False), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
