"""Thin model adapter (ARCHITECTURE.md 15.6): one interface, swappable backends.

``OllamaModel`` calls a local Ollama server's ``/api/chat``. ``ScriptedModel`` replays fixed
replies for tests, so the whole loop can be tested without a model.
"""

from __future__ import annotations

import itertools
import json
import logging
import os
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional, Protocol

import requests


class ModelError(RuntimeError):
    """The model backend failed or returned unusable output."""


@dataclass
class ModelReply:
    """Text returned by a model call, with timing and token counts where available."""

    text: str
    seconds: float
    output_tokens: Optional[int] = None
    server_metrics: dict[str, int | float] = field(default_factory=dict)
    #: Tool calls the model asked for (N2 phase 0, CHG-1188), each ``{"name": str, "arguments": dict}``.
    tool_calls: list[dict[str, Any]] = field(default_factory=list)
    #: Why generation stopped, as the server reports it (Ollama ``done_reason``: ``stop`` or ``length``, the latter
    #: when ``num_predict`` cut the reply off; CHG-1241). None when unknown.
    stop_reason: Optional[str] = None

    def trace_metrics(self) -> dict[str, Any]:
        """Return wall time and any server-side measurements for the model call trace."""
        metrics = dict(self.server_metrics)
        if self.output_tokens is not None:
            metrics["generated_tokens"] = self.output_tokens
        return {"seconds": round(self.seconds, 2), **({"model_metrics": metrics} if metrics else {}),
                **({"stop_reason": self.stop_reason} if self.stop_reason else {})}


class ChatModel(Protocol):
    """Minimal interface the loop needs."""

    name: str

    def chat(self, messages: list[dict[str, str]], schema: Optional[dict[str, Any]] = None) -> ModelReply:
        """Return the assistant reply; when ``schema`` is given the reply must be JSON.

        Backends may also accept a keyword ``think`` that overrides the reasoning setting for one call
        (``OllamaModel``, ``ScriptedModel``); the planner passes it only for steps given their own setting.
        """


#: Local Ollama server (CHG-1085).
DEFAULT_OLLAMA_URL = "http://127.0.0.1:11434"


def parse_think(value: Any) -> Any:
    """``false``/``true``/``none`` typed on a command line become Python values (CHG-1173).

    Ollama reads the JSON string ``"false"`` as a reasoning level, so an on/off model such as Qwen kept
    thinking when the CLI passed ``--think false`` through as text. Other values (``low``) pass through.
    """
    if isinstance(value, str):
        return {"false": False, "true": True, "none": None}.get(value.strip().lower(), value)
    return value


@dataclass
class OllamaModel:
    """Local Ollama backend. ``think`` is passed through (gpt-oss: "low"/"medium"/"high")."""

    name: str = "gpt-oss:20b"
    #: 127.0.0.1, not "localhost": on Windows "localhost" tries IPv6 first and every request waited about 2 s
    #: before falling back to IPv4 (measured 2.0 s vs 0.02 s per request, CHG-1085).
    base_url: str = field(default_factory=lambda: os.getenv("IRT_ASSISTANT_OLLAMA_URL", DEFAULT_OLLAMA_URL))
    think: Any = "low"
    timeout_s: float = 300.0
    num_ctx: int = 16384
    #: Cap on generated tokens (reasoning plus answer) per call, so a runaway reply ends (CHG-1024).
    num_predict: int = 4096
    #: How long Ollama keeps the model loaded after each request (CHG-1066; Ollama's default is 5 min).
    keep_alive: str = "30m"
    #: CHG-1242: retries of a call that failed before any output arrived (server unreachable, connection reset).
    #: A call is never retried once output has started; a read timeout is retried only with ``retry_on_timeout``
    #: (batch jobs such as judging; an interactive turn would wait twice ``timeout_s``).
    retries: int = 1
    retry_on_timeout: bool = False
    retry_wait_s: float = 2.0
    #: Live hook (CHG-1173): called with (call number, "thinking" | "content" | "done", text) for every
    #: streamed piece of every call, on the calling thread; errors it raises are logged and ignored.
    on_token: Optional[Callable[[int, str, str], None]] = field(default=None, repr=False, compare=False)
    _calls: Any = field(default_factory=lambda: itertools.count(1), init=False, repr=False, compare=False)
    _digest: Any = field(default=None, init=False, repr=False, compare=False)

    def digest(self) -> Optional[str]:
        """The first 12 characters of the served model's digest, read once from ``/api/tags`` (CHG-1243).

        A tag such as ``qwen3.8:27b`` can point to other weights after a pull; the digest says which were used.
        None when the server cannot be asked or does not list the model.
        """
        if self._digest is None:
            try:
                response = requests.get(f"{self.base_url}/api/tags", timeout=10)
                response.raise_for_status()
                names = {self.name, self.name if ":" in self.name else f"{self.name}:latest"}
                found = next((m.get("digest") for m in response.json().get("models", [])
                              if m.get("name") in names or m.get("model") in names), None)
                self._digest = str(found)[:12] if found else ""
            except (requests.RequestException, ValueError, AttributeError):
                return None
        return self._digest or None

    def prime(self, messages: list[dict[str, Any]], tools: Optional[list[dict[str, Any]]] = None) -> float:
        """Send the fixed start of every request so the server caches it, writing one token; return the seconds.

        CHG-1355 (review S10): the first question after a model load spent 3.0 s reading the system prompt and the
        tool definitions, a cached call 0.2 s. Same model, thinking and context size as ``chat``, so the cache matches.

        Raises:
            ModelError: when the server cannot be reached or refuses the request.
        """
        started = time.perf_counter()
        body: dict[str, Any] = {"model": self.name, "messages": messages, "stream": False, "think": self.think,
                                "keep_alive": self.keep_alive,
                                "options": {"num_ctx": self.num_ctx, "temperature": 0, "num_predict": 1}}
        if tools:
            body["tools"] = tools
        try:
            response = requests.post(f"{self.base_url}/api/chat", json=body, timeout=self.timeout_s)
            response.raise_for_status()
        except requests.RequestException as exc:
            raise ModelError(f"Ollama prime failed: {exc}") from exc
        return time.perf_counter() - started

    def warm_up(self) -> float:
        """Load the model into memory without generating, and return the seconds taken (CHG-1066).

        Local backends only: a hosted API keeps its models loaded, so it needs no warm-up.

        Raises:
            ModelError: when the server cannot be reached or refuses the request.
        """
        started = time.perf_counter()
        try:
            # Same context size as chat(): a different num_ctx makes Ollama load the model again.
            response = requests.post(f"{self.base_url}/api/generate",
                                     json={"model": self.name, "keep_alive": self.keep_alive,
                                           "options": {"num_ctx": self.num_ctx}}, timeout=self.timeout_s)
            response.raise_for_status()
        except requests.RequestException as exc:
            raise ModelError(f"Ollama warm-up failed: {exc}") from exc
        return time.perf_counter() - started

    def chat(self, messages: list[dict[str, Any]], schema: Optional[dict[str, Any]] = None, *,
             think: Any = None, tools: Optional[list[dict[str, Any]]] = None) -> ModelReply:
        """Stream one chat call and time it (CHG-1023).

        ``tools`` (N2 phase 0, CHG-1188) offers Ollama function tools; the calls the model asks for are
        returned in ``ModelReply.tool_calls`` (``{"name", "arguments"}``), in order.

        ``think`` overrides the reasoning setting for this call only (CHG-1084 D4: the planner can read the
        question at a higher setting than the other steps without changing the shared ``self.think``).

        Streaming gives client-side timings that a single response cannot: the first token of
        any kind, the first answer token (time to first token), and how long the model spent
        reasoning before it started the answer. Ollama's final chunk adds its server timings.
        """
        body: dict[str, Any] = {"model": self.name, "messages": messages, "stream": True,
                                "think": self.think if think is None else think,
                                "keep_alive": self.keep_alive, "options": {"num_ctx": self.num_ctx, "temperature": 0, "num_predict": self.num_predict}}
        if schema is not None:
            body["format"] = schema
        if tools:
            body["tools"] = tools
        retryable: tuple[type[BaseException], ...] = ((requests.ConnectionError, requests.Timeout)
                                                     if self.retry_on_timeout else (requests.ConnectionError,))
        for attempt in range(self.retries + 1):
            tool_calls: list[dict[str, Any]] = []
            started = time.perf_counter()
            content: list[str] = []
            thinking_chars = 0
            first_token = first_thinking = first_content = None
            final: dict[str, Any] = {}
            call = next(self._calls)
            try:
                with requests.post(f"{self.base_url}/api/chat", json=body, timeout=self.timeout_s, stream=True) as response:
                    response.raise_for_status()
                    for line in response.iter_lines():
                        if not line:
                            continue
                        chunk = json.loads(line)
                        now = time.perf_counter() - started
                        message = chunk.get("message") or {}
                        thought, piece = message.get("thinking") or "", message.get("content") or ""
                        if (thought or piece) and first_token is None:
                            first_token = now
                        if thought:
                            thinking_chars += len(thought)
                            first_thinking = now if first_thinking is None else first_thinking
                        if piece:
                            content.append(piece)
                            first_content = now if first_content is None else first_content
                        for call_ in message.get("tool_calls") or []:
                            function = call_.get("function") or {}
                            arguments = function.get("arguments")
                            if isinstance(arguments, str):  # some models send the arguments as JSON text
                                try:
                                    arguments = json.loads(arguments)
                                except json.JSONDecodeError:
                                    arguments = {"_unparsed": arguments}
                            tool_calls.append({"name": str(function.get("name") or ""),
                                               "arguments": arguments if isinstance(arguments, dict) else {}})
                        if self.on_token is not None:
                            if thought:
                                self._emit(call, "thinking", thought)
                            if piece:
                                self._emit(call, "content", piece)
                        if chunk.get("done", True):
                            final = chunk
            except (requests.RequestException, ValueError) as exc:
                started_output = first_token is not None or bool(tool_calls) or bool(final)
                if started_output or attempt >= self.retries or not isinstance(exc, retryable):
                    raise ModelError(f"Ollama request failed: {exc}") from exc
                logging.getLogger(__name__).warning("Ollama request failed before any output (%s); retrying", exc)
                time.sleep(self.retry_wait_s)
                continue
            finally:
                if self.on_token is not None:
                    self._emit(call, "done", "")
            break
        metrics = stream_metrics(final, first_token=first_token, first_thinking=first_thinking,
                                 first_content=first_content, thinking_chars=thinking_chars)
        output_tokens = final.get("eval_count")
        if type(output_tokens) is not int or output_tokens < 0:
            output_tokens = None
        stop_reason = final.get("done_reason")
        return ModelReply(text="".join(content), seconds=time.perf_counter() - started, output_tokens=output_tokens,
                          server_metrics=metrics, tool_calls=tool_calls,
                          stop_reason=stop_reason if isinstance(stop_reason, str) else None)


    def _emit(self, call: int, kind: str, text: str) -> None:
        """Pass one streamed piece to ``on_token``; a failing hook never breaks the call."""
        try:
            self.on_token(call, kind, text)  # type: ignore[misc]
        except Exception as exc:
            logging.getLogger(__name__).warning("Ask IRT token hook failed: %s", exc)


_SERVER_DURATIONS = {
    "total_duration": "server_total_seconds",
    "load_duration": "load_seconds",
    "prompt_eval_duration": "prompt_eval_seconds",
    "eval_duration": "generation_seconds",
}


def stream_metrics(final: dict[str, Any], *, first_token: Optional[float], first_thinking: Optional[float],
                   first_content: Optional[float], thinking_chars: int) -> dict[str, int | float]:
    """Combine Ollama's server timings with client-side streaming timings for one call.

    ``first_content_seconds`` is the time to the first answer token. ``reasoning_seconds`` runs
    from the first reasoning token to the first answer token; reasoning tokens are counted by
    Ollama inside ``generated_tokens``, so only their character count is reported separately.
    """
    metrics: dict[str, int | float] = {
        label: round(final[key] / 1e9, 6) for key, label in _SERVER_DURATIONS.items()
        if isinstance(final.get(key), int) and final[key] >= 0
    }
    prompt_tokens = final.get("prompt_eval_count")
    if type(prompt_tokens) is int and prompt_tokens >= 0:
        metrics["prompt_eval_tokens"] = prompt_tokens
    if first_token is not None:
        metrics["first_token_seconds"] = round(first_token, 3)
    if first_content is not None:
        metrics["first_content_seconds"] = round(first_content, 3)
    if first_thinking is not None:
        metrics["reasoning_chars"] = thinking_chars
        if first_content is not None:
            metrics["reasoning_seconds"] = round(first_content - first_thinking, 3)
    return metrics


@dataclass
class ScriptedModel:
    """Test double: returns the queued replies in order (dicts are serialised to JSON).

    A queued ``ModelReply`` is returned as it is, so tests can script tool calls (CHG-1188).
    """

    replies: list[Any]
    name: str = "scripted"
    calls: list[list[dict[str, str]]] = field(default_factory=list)

    def chat(self, messages: list[dict[str, Any]], schema: Optional[dict[str, Any]] = None, *,
             think: Any = None, tools: Optional[list[dict[str, Any]]] = None) -> ModelReply:
        self.calls.append([dict(m) for m in messages])
        if not self.replies:
            raise ModelError("ScriptedModel has no replies left")
        reply = self.replies.pop(0)
        if isinstance(reply, ModelReply):
            return reply
        return ModelReply(text=reply if isinstance(reply, str) else json.dumps(reply), seconds=0.0)


def parse_json(text: str) -> dict[str, Any]:
    """Parse a JSON object from model text, tolerating surrounding prose or code fences."""
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end <= start:
        raise ModelError("Model reply contains no JSON object")
    try:
        value = json.loads(text[start:end + 1])
    except json.JSONDecodeError as exc:
        raise ModelError(f"Model reply is not valid JSON: {exc}") from exc
    if not isinstance(value, dict):
        raise ModelError("Model reply JSON is not an object")
    return value
