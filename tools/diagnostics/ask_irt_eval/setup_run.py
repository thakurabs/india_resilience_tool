"""Write a persona run folder outside the repository (CHG-1244).

The folder holds one simulator prompt per card (``prompts/<id>.md``), ``ask.sh`` (one turn through ``turn``),
``run_one.sh`` and ``run_all.sh`` (headless ``claude -p`` simulated users, Sonnet at medium effort, six at a time) and
``wrapper.md`` (the driver instructions). The simulated users start in this folder, so they have no CLAUDE.md,
AGENTS.md or project memory in context (user, 2026-12-23; first used for the sealed run s1, CHG-1237).

Prompts are built from ``assistant/evaluations/persona_simulator_prompt.md``: the text between its two rules, with
``{persona_card}`` replaced by the card as a JSON block (the same bytes as the run 1-4 prompts). Only counts are
printed, so the command is safe for the sealed cards.

``--model`` and ``--think`` (CHG-1248) set the assistant model and its thinking for every turn, for the
generalisation check on another model (AE-35). Without them ``ask.sh`` is unchanged and ``turn`` uses its defaults
(the deployed Qwen, thinking off).

Example (WSL)::

    python3 -m tools.diagnostics.ask_irt_eval.setup_run --cards assistant/evaluations/personas_dev_v1.json \\
        --out /mnt/d/projects/irt_n2_phase0/runs/persona_r6 \\
        --python /mnt/c/Users/<user>/AppData/Local/miniconda3/envs/irt/python.exe \\
        --bundle 'C:\\irt_data\\processed_optimised'
    cd /mnt/d/projects/irt_n2_phase0/runs/persona_r6 && ./run_all.sh r6a

    # inkling-2-mini as the assistant: add  --model inkling-2-mini:latest --think false

Writes only inside ``--out``; refuses a folder that already has prompts unless ``--force``.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

from tools.diagnostics.ask_irt_eval.common import EVAL, REPO, load_cards, windows_path

TEMPLATE = EVAL / "persona_simulator_prompt.md"
#: ``--model`` and ``--think`` are written into ask.sh, a bash script: letters, digits and . _ : / - only.
SAFE_VALUE = re.compile(r"[A-Za-z0-9._:/-]+")

ASK_SH = """#!/usr/bin/env bash
# Send one message to Ask IRT and print its reply.  Usage:  ./ask.sh SESSION <<'MSG'
#                                                          your message
#                                                          MSG
# Written by tools.diagnostics.ask_irt_eval.setup_run (CHG-1244).
set -euo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
IRT_PROCESSED_OPTIMISED_ROOT='{bundle}' IRT_ASSISTANT_LOG=off PYTHONIOENCODING=utf-8 \\
  WSLENV=IRT_PROCESSED_OPTIMISED_ROOT:IRT_ASSISTANT_LOG:PYTHONIOENCODING \\
  "{python}" "{turn}" --sessions-dir "$(wslpath -w "$DIR/sessions")" --session "$1"{model_args} 2> >(grep -v -E "^\\s*$" >&2)
"""

RUN_ONE_SH = """#!/usr/bin/env bash
# Run one simulated user headless, started in this folder (outside the repository).
# Usage: run_one.sh PERSONA_ID SESSION [SMOKE]   (SMOKE: end after the assistant's second reply, to test the harness)
# Written by tools.diagnostics.ask_irt_eval.setup_run (CHG-1244).
set -uo pipefail
cd "$(dirname "$0")"
PID="$1"; SESSION="$2"; SMOKE="${3:-}"
mkdir -p "sessions/$SESSION" logs
extra=""; [ -n "$SMOKE" ] && extra=" (for this check: after the assistant's second reply the conversation is over; tag it as fits)"
prompt="$(sed -e "s/{PID}/$PID/g" -e "s/{SESSION}/$SESSION/g" -e "s|{SMOKE}|$extra|" wrapper.md)"
BASH_DEFAULT_TIMEOUT_MS=900000 BASH_MAX_TIMEOUT_MS=900000 timeout 10800 \\
  claude -p "$prompt" --model sonnet --effort medium --output-format json \\
    --allowedTools "Bash(./ask.sh:*)" "Read" "Write" > "logs/$SESSION.json" 2> "logs/$SESSION.err"
echo "$SESSION exit $?"
"""

RUN_ALL_SH = """#!/usr/bin/env bash
# Run every persona in prompts/ once, PARALLEL at a time (default 6).  Usage: run_all.sh PREFIX   (e.g. r6a)
# Prints only session names and exit codes. Written by tools.diagnostics.ask_irt_eval.setup_run (CHG-1244).
cd "$(dirname "$0")"
PREFIX="${1:?give a run prefix, e.g. r6a}"
date -u +"start %FT%TZ"
ls prompts | sed 's/\\.md$//' | xargs -P "${PARALLEL:-6}" -I{} ./run_one.sh {} "$PREFIX-{}"
date -u +"end %FT%TZ"
"""

WRAPPER_MD = """You are a simulated user in an evaluation of a chat assistant. Work only inside this folder.

1. Read `prompts/{PID}.md` and follow it exactly: you are the user described there, not an assistant.
2. Start with the `opening` message from your card. Send every message to the assistant with one Bash command of
   exactly this form, and set the command's timeout to 900000 ms (a reply can take several minutes):

   ./ask.sh {SESSION} <<'MSG'
   <your message>
   MSG

   The command prints the assistant's reply. Read it, then write your next message in character and send it the
   same way. One message per command.
3. When the conversation is over for you (see "How the conversation ends" in your prompt){SMOKE}, do NOT send your
   final message. Write it, with its tag, to `sessions/{SESSION}/ending.txt` using the Write tool.
4. Then reply with only the tag you used.

Do not open any other file, do not run any other command, and do not change any file except that ending.txt.
"""


def simulator_prompt(card: dict[str, Any], template: str) -> str:
    """The simulator prompt for one card: the template text between its two rules, card as a JSON block."""
    parts = template.split("\n---\n")
    if len(parts) < 3:
        raise ValueError("the simulator template needs its text between two '---' rules")
    body = parts[1].strip("\n")  # no blank lines around it: the same bytes as the run 1-4 prompts
    if "{persona_card}" not in body:
        raise ValueError("the simulator template has no {persona_card} placeholder")
    card_block = "```json\n" + json.dumps(card, ensure_ascii=False, indent=1) + "\n```"
    return body.replace("{persona_card}", card_block)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--cards", required=True, help="card file ({'personas': [...]}), development or sealed")
    parser.add_argument("--out", required=True, help="run folder to write, outside the repository")
    parser.add_argument("--python", required=True, help="Windows irt python as a WSL path (runs each turn)")
    parser.add_argument("--bundle", required=True, help="processed_optimised root as a Windows path")
    parser.add_argument("--force", action="store_true", help="write into a folder that already has prompts")
    parser.add_argument("--model", help="assistant model for every turn, e.g. inkling-2-mini:latest "
                                        "(default: turn's, the deployed Qwen)")
    parser.add_argument("--think", help="thinking for every turn: false, true or a level such as low "
                                        "(default: turn's, off)")
    args = parser.parse_args(argv)
    chosen = [(name, getattr(args, name)) for name in ("model", "think") if getattr(args, name) is not None]
    for name, value in chosen:  # before anything is written
        if not SAFE_VALUE.fullmatch(value):
            parser.error(f"--{name} may hold only letters, digits and . _ : / - (it is written into ask.sh)")
    out = Path(args.out).resolve()
    if REPO in (out, *out.parents):
        parser.error("the run folder must be outside the repository (simulators must not see AGENTS.md)")
    if (out / "prompts").exists() and any((out / "prompts").iterdir()) and not args.force:
        parser.error(f"{out / 'prompts'} already has prompts; use --force to overwrite")
    cards = load_cards(args.cards)
    template = TEMPLATE.read_text(encoding="utf-8")
    (out / "prompts").mkdir(parents=True, exist_ok=True)
    (out / "sessions").mkdir(exist_ok=True)
    for pid, card in cards.items():
        (out / "prompts" / f"{pid}.md").write_text(simulator_prompt(card, template), encoding="utf-8")
    turn = windows_path(REPO / "tools" / "diagnostics" / "ask_irt_eval" / "turn.py")
    model_args = "".join(f" --{name} '{value}'" for name, value in chosen)
    scripts = {"ask.sh": ASK_SH.format(bundle=args.bundle, python=args.python, turn=turn, model_args=model_args),
               "run_one.sh": RUN_ONE_SH, "run_all.sh": RUN_ALL_SH, "wrapper.md": WRAPPER_MD}
    for name, text in scripts.items():
        path = out / name
        path.write_text(text, encoding="utf-8", newline="\n")
        if name.endswith(".sh"):
            path.chmod(0o755)
    print(f"run folder {out}: {len(cards)} prompts, {len(scripts)} scripts"
          + "".join(f", {name} {value}" for name, value in chosen))
    return 0


if __name__ == "__main__":
    sys.exit(main())
