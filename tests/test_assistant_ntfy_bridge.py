"""Ask IRT over ntfy (CHG-1178): no network; a fake server and a fake assistant."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

from india_resilience_tool.assistant.ntfy_bridge import BOT_TAG, MAX_BYTES, Bridge, load_topic, split_message


class FakeHttp:
    def __init__(self, events: list[dict] | None = None) -> None:
        self.posts: list[tuple[str, str, dict]] = []
        self.events = events or []
        self.gets: list[dict] = []

    def post(self, url, data, headers, timeout):
        self.posts.append((url, data.decode("utf-8"), headers))
        return SimpleNamespace(raise_for_status=lambda: None)

    def get(self, url, params, headers, stream, timeout):
        self.gets.append(params)
        lines = [json.dumps(e).encode() for e in self.events]

        class Response:
            def __enter__(self): return self
            def __exit__(self, *exc): return False
            def raise_for_status(self): pass
            def iter_lines(self, chunk_size=512):
                assert chunk_size == 1          # unbuffered, or short messages wait unseen
                return lines
        return Response()


class FakeAssistant:
    def __init__(self, answers: list) -> None:
        self.answers, self.calls = answers, []

    def ask(self, question, previous=None, pending=None):
        self.calls.append((question, previous, pending))
        return self.answers.pop(0)


def _answer(kind: str, text: str, pending=None, plan=None):
    from india_resilience_tool.assistant.loop import Answer
    return Answer(kind, text, pending=pending, plan=plan, seconds=1.0)


def test_a_clarifying_reply_keeps_the_conversation_and_new_resets_it() -> None:
    first = _answer("clarify", "Which aspect of heat?", pending="PENDING")
    second = _answer("analysis", "Khammam leads.")
    assistant, http = FakeAssistant([first, second]), FakeHttp()
    bridge = Bridge(assistant, "irt-ask-test", http=http)
    bridge.handle("Telangana heat risk")
    bridge.handle("2")
    assert assistant.calls[1][0] == "2" and assistant.calls[1][2] == "PENDING"   # the reply resumes the question
    assert bridge.pending is None
    bridge.handle("new")
    assert bridge.previous is None and bridge.pending is None
    bodies = [body for _, body, _ in http.posts]
    assert bodies.count("Working...") == 2 and "Khammam leads." in bodies[3] and bodies[-1] == "New conversation started."
    assert all(BOT_TAG in headers["Tags"] for _, _, headers in http.posts)   # every reply carries the bot tag


def test_the_bridge_ignores_its_own_replies_and_keep_alives() -> None:
    assert Bridge.is_question({"event": "message", "message": "hi", "tags": []})
    assert not Bridge.is_question({"event": "message", "message": "Working…", "tags": [BOT_TAG, "hourglass"]})
    assert not Bridge.is_question({"event": "keepalive"})


def test_long_answers_are_split_within_the_message_limit_at_line_breaks() -> None:
    text = "\n".join(f"line {n} " + "x" * 90 for n in range(120)) + "\n" + "é" * 5000
    parts = split_message(text)
    assert len(parts) > 1 and all(len(p.encode("utf-8")) <= MAX_BYTES for p in parts)
    assert "".join(parts).replace("\n", "") == text.replace("\n", "")       # nothing lost
    http = FakeHttp()
    Bridge(FakeAssistant([]), "t", http=http).publish(text)
    titles = [headers["Title"] for _, _, headers in http.posts]
    assert titles[0] == f"Ask IRT (1/{len(parts)})" and titles[-1] == f"Ask IRT ({len(parts)}/{len(parts)})"


def test_a_failure_is_reported_to_the_phone() -> None:
    class Broken:
        def ask(self, *a):
            raise RuntimeError("Ollama is not running")
    http = FakeHttp()
    assert Bridge(Broken(), "t", http=http).handle("Profile Nagpur") is None
    assert "Ollama is not running" in http.posts[-1][1]


def test_listening_starts_from_now_and_resumes_after_the_last_message() -> None:
    events = [{"event": "open", "id": "a"}, {"event": "message", "id": "m1", "message": "help", "tags": []},
              {"event": "message", "id": "m2", "message": "ok", "tags": [BOT_TAG]}]
    http = FakeHttp(events)
    bridge = Bridge(FakeAssistant([]), "t", http=http)
    for event in bridge.events():
        if event.get("event") == "message":
            bridge.since = event["id"]
        if bridge.is_question(event):
            bridge.handle(event["message"])
    assert http.gets[0]["since"].isdigit() and bridge.since == "m2"   # ntfy rejects since=now; a Unix time works
    assert http.posts[-1][1].startswith("Ask IRT: type a climate question")


def test_the_topic_is_random_kept_and_reused(tmp_path: Path) -> None:
    path = tmp_path / "topic"
    first = load_topic(path)
    assert first.startswith("irt-ask-") and len(first) >= 30 and load_topic(path) == first
    assert load_topic(tmp_path / "other") != first
