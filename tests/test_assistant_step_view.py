"""Live step display shared by the CLI and Chainlit (CHG-1173)."""

from __future__ import annotations

import pytest

from india_resilience_tool.assistant.cli import LiveView
from india_resilience_tool.assistant.step_view import step_lines, step_title

SENT_BACK = {
    "step": "metrics", "attempt": 2, "seconds": 1.4, "think": "low",
    "errors": ["relative_sea_level_change_mm has no historical 1990-2010 values"],
    "raw": {"kind": "choose", "metrics": ["relative_sea_level_change_mm"]},
    "model_metrics": {"server_total_seconds": 1.399999, "generated_tokens": 109},
    "check_seconds": 0.0005,
}


def test_full_detail_shows_reasons_model_output_timings_and_other_fields() -> None:
    text = "\n".join(step_lines(SENT_BACK))
    assert text.splitlines()[0] == "> Choosing indicators, attempt 2, sent back · 1.4 s"
    assert "Sent back because:" in text and "no historical 1990-2010 values" in text
    assert '"relative_sea_level_change_mm"' in text            # the model's exact output
    assert "server total seconds 1.4" in text and "generated tokens 109" in text
    assert "check seconds: 0.0005" in text and "reasoning: low" in text


def test_names_only_is_one_line_and_unknown_steps_get_a_readable_name() -> None:
    assert step_lines(SENT_BACK, detail=False) == ["> Choosing indicators, attempt 2, sent back · 1.4 s"]
    assert step_title({"step": "metrics_kept"}) == "Metrics kept"
    assert step_title({"step": "escalate", "think": "medium"}) == "Retrying with more reasoning (medium)"


def test_cli_hook_prints_to_stderr_not_stdout(capsys) -> None:
    LiveView(detail=True, stream=False).on_step({"step": "execute", "task": "rank", "seconds": 0.2, "rows": 5})
    captured = capsys.readouterr()
    assert captured.out == ""                                   # --json stdout stays parseable
    assert "✓ Computing from published data: rank · 0.2 s" in captured.err and "rows: 5" in captured.err


def test_streamed_pieces_are_labelled_by_call_and_kind_and_steps_start_on_a_new_line(capsys) -> None:
    view = LiveView(detail=True, stream=True)
    view.on_token(1, "thinking", "The user ")
    view.on_token(2, "content", '{"clarity": ')           # a parallel call is held, not interleaved
    view.on_token(1, "thinking", "asks about heat.")
    view.on_token(2, "content", '"clear"}')
    view.on_token(1, "content", '{"task": ')
    view.on_step(SENT_BACK)
    view.on_token(1, "content", '"rank"}')
    view.on_token(1, "done", "")                          # call 2 is still running: it streams on from here
    view.on_token(2, "content", " ")
    view.on_token(2, "done", "")
    err = capsys.readouterr().err
    assert "  [model call 1 reasoning] The user asks about heat.\n" in err
    assert '  [model call 1 output] {"task": \n↻ Choosing indicators' in err
    assert '  [model call 2 output] {"clarity": "clear"} \n' in err
    assert err.index("[model call 2 output]") > err.index('"rank"}')
    assert "model output:" not in err                      # already streamed, not repeated
    assert "Sent back because:" in err


def test_a_held_call_that_already_finished_is_printed_whole(capsys) -> None:
    view = LiveView(stream=True)
    view.on_token(1, "content", "a")
    view.on_token(2, "content", "b")
    view.on_token(2, "done", "")
    view.on_token(1, "done", "")
    view.on_token(3, "content", "c")
    view.on_token(3, "done", "")
    assert capsys.readouterr().err == ("  [model call 1 output] a\n  [model call 2 output] b\n"
                                       "  [model call 3 output] c\n")


def test_think_false_on_the_command_line_is_a_real_false() -> None:
    from india_resilience_tool.assistant.llm import parse_think

    assert parse_think("false") is False and parse_think("True") is True and parse_think("none") is None
    assert parse_think("low") == "low" and parse_think(False) is False


def test_ollama_model_passes_every_streamed_piece_to_the_hook(monkeypatch) -> None:
    import json as _json

    from india_resilience_tool.assistant import llm

    chunks = [{"message": {"thinking": "hmm"}, "done": False}, {"message": {"content": "{\"a\""}, "done": False},
              {"message": {"content": ": 1}"}, "done": False}, {"message": {}, "done": True, "eval_count": 3}]

    class Response:
        def __enter__(self): return self
        def __exit__(self, *exc): return False
        def raise_for_status(self): pass
        def iter_lines(self): return [_json.dumps(c).encode() for c in chunks]

    monkeypatch.setattr(llm.requests, "post", lambda *a, **k: Response())
    seen = []
    model = llm.OllamaModel(on_token=lambda call, kind, text: seen.append((call, kind, text)))
    reply = model.chat([{"role": "user", "content": "x"}])
    assert reply.text == '{"a": 1}'
    assert seen == [(1, "thinking", "hmm"), (1, "content", '{"a"'), (1, "content", ": 1}"), (1, "done", "")]
    model.on_token = lambda *a: (_ for _ in ()).throw(RuntimeError("broken hook"))
    assert model.chat([{"role": "user", "content": "x"}]).text == '{"a": 1}'   # a broken hook never breaks a call


def test_steps_merged_into_the_live_trace_are_reported() -> None:
    from india_resilience_tool.assistant.loop import _LiveTrace

    seen = []
    trace = _LiveTrace(seen.append)
    trace.append({"step": "task"})
    trace.extend([{"step": "clarity"}, {"step": "clarity", "attempt": 2}])
    assert [s["step"] for s in seen] == ["task", "clarity", "clarity"] and len(trace) == 3


def test_status_marks_and_context_meter(capsys) -> None:
    from india_resilience_tool.assistant.cli import context_use, step_status

    assert step_status(SENT_BACK) == "sent_back"
    assert step_status({"step": "unanswered", "errors": ["x"]}) == "failed"
    assert step_status({"step": "escalate"}) == "info" and step_status({"step": "execute"}) == "ok"
    step = {"step": "task", "seconds": 3.8, "model_metrics": {"prompt_eval_tokens": 3735, "generated_tokens": 184}}
    assert context_use(step, 16384) == (3735, 184, 16384)
    assert context_use({"step": "execute"}, 16384) is None
    view = LiveView(stream=True, num_ctx=16384)
    view.on_step(step)
    view.on_step({"step": "explain", "model_metrics": {"prompt_eval_tokens": 1635, "generated_tokens": 271}})
    err = capsys.readouterr().err
    assert "3,919 / 16,384 tokens (24%)" in err and "read 3,735, written 184" in err
    summary = view.context_summary().plain
    assert "fullest call 3,919 / 16,384 tokens (24%)" in summary and "2 model calls" in summary
    assert "5,370 tokens read, 455 written in all" in summary
    view.reset()
    assert view.context_summary() is None


def test_plain_render_is_unchanged_and_never_has_colour_codes() -> None:
    from india_resilience_tool.assistant.cli import render
    from india_resilience_tool.assistant.loop import Answer

    text = render(Answer("analysis", "**Akola** leads.", notes=["A note."], seconds=1.0, trace=[]))
    assert "\033[" not in text and text.startswith("**Akola** leads.") and "- A note." in text


def test_collapsed_stream_never_prints_the_reply_a_second_time() -> None:
    # CHG-1196: in a terminal the stream is one line, cleared when the call ends (the reply was printed twice).
    import io
    from rich.console import Console
    buffer = io.StringIO()
    console = Console(file=buffer, force_terminal=True, width=100, color_system="truecolor")
    view = LiveView(stream=True, console=console)
    assert view.collapse
    for piece in ("Great ", "question! ", "UNIQUEWORD here."):
        view.on_token(1, "content", piece)
    view.on_token(1, "done", "")
    view.on_step({"step": "agent", "attempt": 1, "seconds": 2.0})
    assert view._ticker is None
    final = buffer.getvalue().split("\x1b[2K")[-1]  # what remains after the transient line is cleared
    assert "UNIQUEWORD" not in final and "Agent" in buffer.getvalue()


def test_the_splash_is_never_drawn_in_plain_output(monkeypatch, capsys) -> None:
    # CHG-1195: piped output, --json and NO_COLOR stay plain (the phase 0 runner and the phone bridge read them).
    from india_resilience_tool.assistant import cli, splash
    played = []
    monkeypatch.setattr(splash, "play", lambda console, seconds=3.0: played.append(console))

    class Stub:
        def __init__(self, *a, **k):
            self.num_ctx, self.name = 16384, "stub"

    monkeypatch.setattr(cli, "OllamaModel", Stub)
    monkeypatch.setattr(cli, "Assistant", lambda *a, **k: type("A", (), {"sources_report": lambda self: "src"})())
    monkeypatch.setattr("builtins.input", lambda *a: "")
    assert cli.main(["--chat"]) == 0
    assert played == [] and "\033[" not in capsys.readouterr().out


@pytest.mark.parametrize("fails", ["charts", "everything"])
def test_a_display_error_never_ends_the_chat_or_loses_the_answer(monkeypatch, capsys, fails: str) -> None:
    # CHG-1314 (review B32): the answer was drawn outside the chat's error handler, so one failed chart ended the chat.
    from india_resilience_tool.assistant import cli
    from india_resilience_tool.assistant.loop import Answer
    draw, typed = cli.render, iter(["first?", "second?", ""])
    replies = iter(["Akola leads.", "Nagpur is next."])

    def broken(answer, show_trace=False, charts="off"):
        if fails == "everything" or charts != "off":
            raise ValueError("drawing failed")
        return draw(answer, show_trace, charts)

    class Stub:
        def __init__(self, *a, **k):
            self.num_ctx, self.name = 16384, "stub"

        def sources_report(self) -> str:
            return "src"

        def ask(self, *a, **k) -> Answer:
            return Answer("analysis", next(replies), trace=[], seconds=1.0)

    monkeypatch.setattr(cli, "OllamaModel", Stub)
    monkeypatch.setattr(cli, "Assistant", Stub)
    monkeypatch.setattr(cli, "render", broken)
    monkeypatch.setattr("builtins.input", lambda *a: next(typed))
    assert cli.main(["--chat", "--quiet", "--color", "never"]) == 0
    shown = capsys.readouterr()
    assert shown.out.count("Akola leads.") == 1 and shown.out.count("Nagpur is next.") == 1
    assert "ValueError: drawing failed" in shown.err


def test_the_splash_settles_into_the_backdrop_without_a_still_copy() -> None:
    # CHG-1198: in the "Ask IRT" terminal profile the backdrop shows the picture; the splash must not repeat it.
    import io
    from rich.console import Console
    from india_resilience_tool.assistant import splash
    for backdrop, printed in ((False, True), (True, False)):
        buffer = io.StringIO()
        console = Console(file=buffer, force_terminal=True, width=160, height=50, color_system="truecolor")
        splash.play(console, seconds=0, backdrop=backdrop)
        assert ("▀" in buffer.getvalue()) is printed


def test_the_rewrite_step_has_a_title() -> None:
    # CHG-1283 (CLI, 2026-12-29): the rewrite after a send-back is logged with attempt "rewrite"; comparing it with 1
    # raised a TypeError in the live view and the turn ended "Sorry, something went wrong".
    assert step_title({"step": "agent", "attempt": "rewrite", "seconds": 8.0}) == "Agent, rewrite · 8.0 s"
    assert step_lines({"step": "agent", "attempt": "rewrite"}, detail=False) == ["> Agent, rewrite"]


def test_tool_results_model_output_and_tool_calls_are_shown_in_full() -> None:
    # CHG-1285 (user, 2026-12-29): every intermediate step in full: the tool result the model received, each tool
    # call with its arguments, and everything the model wrote, line by line and never cut.
    long_label = "x" * 900
    tool = {"step": "tool", "name": "find_places", "arguments": {"names": ["Vizag"]},
            "result": {"results": [{"query": "Vizag", "status": "not_found", "note": long_label}]}}
    text = "\n".join(step_lines(tool))
    assert "result sent to the model:" in text and '"status": "not_found"' in text and long_label in text
    agent = {"step": "agent", "attempt": 1, "tool_calls": [{"name": "find_places", "arguments": {"names": ["Vizag"]}}],
             "model_output": "First line.\nSecond line."}
    lines = step_lines(agent)
    assert '      - find_places {"names": ["Vizag"]}' in lines
    assert lines[-3:] == ["    model wrote:", "      First line.", "      Second line."]


def test_a_collapsed_stream_still_shows_the_model_output_in_the_step() -> None:
    # CHG-1285: in a terminal the stream line is cleared when the call ends, so the step must show the output.
    from rich.console import Console
    view = LiveView(stream=True, console=Console(record=True, width=120), collapse=True)
    texts = [t.plain for t in view.step_texts({"step": "agent", "attempt": 1, "model_output": "The draft reply."})]
    assert any("The draft reply." in t for t in texts)
    view = LiveView(stream=True, console=Console(record=True, width=120), collapse=False)
    assert not any("The draft reply." in t.plain for t in view.step_texts({"step": "agent", "model_output": "The draft reply."}))
