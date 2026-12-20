"""Ask IRT from a phone through ntfy (CHG-1178).

This machine listens on one private ntfy topic and answers there with the same assistant the CLI uses.
The connection is outbound only (an HTTPS stream to the ntfy server), so nothing on this machine is
reachable from outside and no public address is needed.

On the phone: install the ntfy app, subscribe to the topic printed at start-up, and type a question in
that topic. The bridge posts "Working..." and then the answer, split into numbered parts when longer than
ntfy's message limit. Replies to a clarifying question ("2", or words) and follow-ups keep the
conversation as in ``--chat``; ``new`` starts a fresh conversation and ``help`` lists the commands.

The topic name is the only protection on the public server (anyone who knows it can read and ask), so
it is long and random, kept in ``~/.irt_ask_ntfy_topic`` outside the repository, and should be treated
like a password. ``IRT_NTFY_TOKEN`` adds an access token for a server that requires one (a self-hosted
ntfy or an account). Questions and answers pass through the ntfy server. Every turn is logged with the
caller ``ntfy`` (CHG-1172).

Example (Windows irt environment, Ollama running)::

    python -m india_resilience_tool.assistant.ntfy_bridge --model qwen3.8:27b --think false
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import secrets
import sys
import time
from pathlib import Path
from typing import Any, Iterable, Optional

import requests

from india_resilience_tool.assistant.cli import DEFAULT_MODEL, DEFAULT_THINK, render
from india_resilience_tool.assistant.llm import OllamaModel, parse_think
from india_resilience_tool.assistant.loop import Answer, Assistant

_LOG = logging.getLogger(__name__)

DEFAULT_SERVER = "https://ntfy.sh"
TOPIC_FILE = Path.home() / ".irt_ask_ntfy_topic"
TOKEN_ENV = "IRT_NTFY_TOKEN"
#: Tag on every message the bridge posts, so it never answers itself.
BOT_TAG = "irt-answer"
#: ntfy.sh accepts message bodies up to 4,096 bytes; a margin is kept for the part label.
MAX_BYTES = 3800
HELP_TEXT = ("Ask IRT: type a climate question about an Indian district or block, for example "
             "\"Top 5 districts in Telangana for hot nights by mid-century\". Reply to a question with its "
             "number or in words. Commands: new (start a fresh conversation), help.")


def load_topic(path: Path = TOPIC_FILE, *, create: bool = True) -> str:
    """The private topic name, read from ``path``; a new random one is written there when missing."""
    try:
        topic = path.read_text(encoding="utf-8").strip()
        if topic:
            return topic
    except FileNotFoundError:
        pass
    if not create:
        raise FileNotFoundError(f"No topic file at {path}")
    topic = "irt-ask-" + secrets.token_urlsafe(18).replace("_", "x").replace("-", "y")
    path.write_text(topic + "\n", encoding="utf-8")
    return topic


def split_message(text: str, limit: int = MAX_BYTES) -> list[str]:
    """Split ``text`` into parts of at most ``limit`` UTF-8 bytes, at line breaks where possible."""
    parts: list[str] = []
    current = ""
    for line in text.splitlines(keepends=True):
        while len(line.encode("utf-8")) > limit:  # one very long line: cut it on a character boundary
            cut = line.encode("utf-8")[:limit].decode("utf-8", errors="ignore")
            if current:
                parts.append(current)
                current = ""
            parts.append(cut)
            line = line[len(cut):]
        if len((current + line).encode("utf-8")) > limit:
            parts.append(current)
            current = ""
        current += line
    if current.strip() or not parts:
        parts.append(current)
    return [part.rstrip("\n") for part in parts]


class Bridge:
    """Answers questions posted to one ntfy topic, keeping one conversation like ``--chat``."""

    def __init__(self, assistant: Any, topic: str, *, server: str = DEFAULT_SERVER,
                 http: Optional[Any] = None, token: Optional[str] = None) -> None:
        """
        Args:
            assistant: The ``Assistant`` (anything with ``ask(question, previous, pending)``).
            topic: The private topic name.
            server: The ntfy server.
            http: A ``requests.Session``-like object (tests pass a fake).
            token: Optional access token for servers that require one.
        """
        self.assistant = assistant
        self.topic = topic
        self.server = server.rstrip("/")
        self.http = http if http is not None else requests.Session()
        self.headers = {"Authorization": f"Bearer {token}"} if token else {}
        self.previous: Any = None
        self.pending: Any = None
        #: Never answer messages posted before the bridge started: a Unix time, then the last message id seen.
        self.since = str(int(time.time()))

    # ----- posting ---------------------------------------------------------------------------------
    def publish(self, text: str, *, title: str = "Ask IRT", tags: Iterable[str] = ()) -> None:
        """Post ``text`` to the topic, in numbered parts when it is longer than one message allows."""
        parts = split_message(text)
        for number, part in enumerate(parts, 1):
            headers = {**self.headers, "Title": title if len(parts) == 1 else f"{title} ({number}/{len(parts)})",
                       "Tags": ",".join([BOT_TAG, *tags])}
            response = self.http.post(f"{self.server}/{self.topic}", data=part.encode("utf-8"),
                                      headers=headers, timeout=30)
            response.raise_for_status()

    # ----- one incoming message -------------------------------------------------------------------
    def handle(self, text: str) -> Optional[Answer]:
        """Answer one message from the phone; commands reset or explain. Returns the answer, if any."""
        message = text.strip()
        if not message:
            return None
        command = message.lower()
        if command in {"new", "reset", "/new"}:
            self.previous = self.pending = None
            self.publish("New conversation started.", tags=("new",))
            return None
        if command in {"help", "/help", "?"}:
            self.publish(HELP_TEXT, tags=("information_source",))
            return None
        self.publish("Working...", tags=("hourglass",))
        try:
            answer = self.assistant.ask(message, self.previous, self.pending)
        except Exception as exc:  # the phone needs to hear about it; the log has the details
            _LOG.exception("Ask IRT failed on a message from ntfy")
            self.publish(f"Sorry, that failed: {exc}", tags=("warning",))
            return None
        self.pending = answer.pending if answer.kind == "clarify" else None
        self.previous = answer.remember_plan(self.previous)
        self.publish(render(answer), title="Ask IRT answer" if answer.kind != "clarify" else "Ask IRT question")
        return answer

    @staticmethod
    def is_question(event: dict[str, Any]) -> bool:
        """A message event the phone posted (not a keep-alive, and not one of the bridge's own replies)."""
        return event.get("event") == "message" and BOT_TAG not in (event.get("tags") or [])

    # ----- the listening loop ---------------------------------------------------------------------
    def events(self) -> Iterable[dict[str, Any]]:
        """Stream the topic's events, from ``self.since``; raises on a broken connection."""
        url = f"{self.server}/{self.topic}/json"
        with self.http.get(url, params={"since": self.since}, headers=self.headers, stream=True,
                           timeout=(15, 120)) as response:
            response.raise_for_status()
            # chunk_size=1: the default 512-byte reads held short messages back until more data came, so a
            # question sat unseen (measured 2026-12-19); ntfy streams are low volume.
            for line in response.iter_lines(chunk_size=1):
                if line:
                    yield json.loads(line)

    def run(self, *, max_backoff: float = 60.0) -> None:
        """Listen until stopped (Ctrl+C), reconnecting after network errors without missing messages."""
        backoff = 2.0
        while True:
            try:
                for event in self.events():
                    backoff = 2.0
                    if event.get("id") and event.get("event") == "message":
                        self.since = event["id"]  # resume after the last message seen
                    if self.is_question(event):
                        print(f"[{time.strftime('%H:%M:%S')}] question: {event.get('message', '')[:80]}", flush=True)
                        self.handle(event.get("message", ""))
            except (requests.RequestException, ValueError) as exc:
                print(f"[{time.strftime('%H:%M:%S')}] connection problem ({exc}); retrying in {backoff:.0f} s",
                      file=sys.stderr, flush=True)
                time.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)


def main(argv: Optional[list[str]] = None) -> int:
    """Start the bridge: print the topic and phone instructions, then listen."""
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Ask IRT from a phone through an ntfy topic (CHG-1178).")
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--think", default=DEFAULT_THINK, help="gpt-oss: low/medium/high; Qwen: true/false")
    parser.add_argument("--server", default=os.environ.get("IRT_NTFY_SERVER", DEFAULT_SERVER))
    parser.add_argument("--topic-file", type=Path, default=TOPIC_FILE,
                        help=f"Where the private topic name is kept (default {TOPIC_FILE}; created when missing)")
    parser.add_argument("--new-topic", action="store_true",
                        help="Make a new random topic (the old one stops working; resubscribe on the phone)")
    args = parser.parse_args(argv)
    if args.new_topic and args.topic_file.exists():
        args.topic_file.unlink()
    topic = load_topic(args.topic_file)
    model = OllamaModel(name=args.model, think=parse_think(args.think))
    assistant = Assistant(model, interface="ntfy")  # every turn logged (CHG-1172)
    bridge = Bridge(assistant, topic, server=args.server, token=os.environ.get(TOKEN_ENV))
    print(assistant.sources_report())
    print(f"Ask IRT is listening on {args.server}/{topic}\n"
          f"On the phone: ntfy app -> Subscribe to topic -> enter '{topic}'"
          + ("" if args.server == DEFAULT_SERVER else f" (server {args.server})")
          + ", then type a question in that topic.\nKeep this window, Ollama and the machine running. "
          "Treat the topic name like a password. Ctrl+C stops.", flush=True)
    try:
        bridge.publish(f"Ask IRT is online ({args.model}). {HELP_TEXT}", tags=("white_check_mark",))
        bridge.run()
    except KeyboardInterrupt:
        try:
            bridge.publish("Ask IRT is offline.", tags=("zzz",))
        except requests.RequestException:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
