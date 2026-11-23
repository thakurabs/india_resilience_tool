"""Thin model adapter (ARCHITECTURE.md 15.6): one interface, swappable backends.

``OllamaModel`` calls a local Ollama server's ``/api/chat``. ``ScriptedModel`` replays fixed
replies for tests, so the whole loop can be tested without a model.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from typing import Any, Optional, Protocol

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

    def trace_metrics(self) -> dict[str, Any]:
        """Return wall time and any server-side measurements for the model call trace."""
        metrics = dict(self.server_metrics)
        if self.output_tokens is not None:
            metrics["generated_tokens"] = self.output_tokens
        return {"seconds": round(self.seconds, 2), **({"model_metrics": metrics} if metrics else {})}


class ChatModel(Protocol):
    """Minimal interface the loop needs."""

    name: str

    def chat(self, messages: list[dict[str, str]], schema: Optional[dict[str, Any]] = None) -> ModelReply:
        """Return the assistant reply; when ``schema`` is given the reply must be JSON."""


@dataclass
class OllamaModel:
    """Local Ollama backend. ``think`` is passed through (gpt-oss: "low"/"medium"/"high")."""

    name: str = "gpt-oss:20b"
    base_url: str = field(default_factory=lambda: os.getenv("IRT_ASSISTANT_OLLAMA_URL", "http://localhost:11434"))
    think: Any = "low"
    timeout_s: float = 300.0
    num_ctx: int = 16384

    def chat(self, messages: list[dict[str, str]], schema: Optional[dict[str, Any]] = None) -> ModelReply:
        body: dict[str, Any] = {"model": self.name, "messages": messages, "stream": False, "think": self.think,
                                "options": {"num_ctx": self.num_ctx, "temperature": 0}}
        if schema is not None:
            body["format"] = schema
        started = time.perf_counter()
        try:
            response = requests.post(f"{self.base_url}/api/chat", json=body, timeout=self.timeout_s)
            response.raise_for_status()
        except requests.RequestException as exc:
            raise ModelError(f"Ollama request failed: {exc}") from exc
        data = response.json()
        text = (data.get("message") or {}).get("content") or ""
        durations = {
            "total_duration": "server_total_seconds",
            "load_duration": "load_seconds",
            "prompt_eval_duration": "prompt_eval_seconds",
            "eval_duration": "generation_seconds",
        }
        metrics = {
            label: round(data[key] / 1e9, 6) for key, label in durations.items()
            if isinstance(data.get(key), int) and data[key] >= 0
        }
        prompt_tokens = data.get("prompt_eval_count")
        if type(prompt_tokens) is int and prompt_tokens >= 0:
            metrics["prompt_eval_tokens"] = prompt_tokens
        output_tokens = data.get("eval_count")
        if type(output_tokens) is not int or output_tokens < 0:
            output_tokens = None
        return ModelReply(text=text, seconds=time.perf_counter() - started, output_tokens=output_tokens,
                          server_metrics=metrics)


@dataclass
class ScriptedModel:
    """Test double: returns the queued replies in order (dicts are serialised to JSON)."""

    replies: list[Any]
    name: str = "scripted"
    calls: list[list[dict[str, str]]] = field(default_factory=list)

    def chat(self, messages: list[dict[str, str]], schema: Optional[dict[str, Any]] = None) -> ModelReply:
        self.calls.append(messages)
        if not self.replies:
            raise ModelError("ScriptedModel has no replies left")
        reply = self.replies.pop(0)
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
