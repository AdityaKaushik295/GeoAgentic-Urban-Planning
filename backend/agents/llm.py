"""
Minimal Gemini client over the public REST API (no extra dependency, just the standard library).

  * generate_json(system, prompt) asks for a JSON answer and returns (object, meta)
  * a shared rate limiter keeps us under the free-tier requests-per-minute quota
  * quota errors switch the client off for a while; the agents then use their rule-based fallback and say so

Nothing here is hidden from the dashboard: every call is logged as a step with model, latency and token counts.
"""
import json
import re
import threading
import time
import urllib.error
import urllib.request

from backend.config import GEMINI_API_KEY, GEMINI_MODEL, GEMINI_RPM

URL = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
DISABLE_AFTER_QUOTA_ERROR_S = 600


class LLMUnavailable(Exception):
    """The API could not be used (no key, quota, network, rejected request)."""


class LLMBadOutput(Exception):
    """The API answered, but not with usable JSON."""


class RateLimiter:
    """Spaces calls at least 60/rpm seconds apart; safe to share between threads."""

    def __init__(self, rpm: float, clock=time.monotonic, sleep=time.sleep):
        self.interval = 60.0 / rpm if rpm and rpm > 0 else 0.0
        self._next, self._lock, self._clock, self._sleep = 0.0, threading.Lock(), clock, sleep

    def wait(self) -> float:
        with self._lock:
            now = self._clock()
            start = max(now, self._next)
            self._next = start + self.interval
        delay = start - now
        if delay > 0:
            self._sleep(delay)
        return max(delay, 0.0)


def parse_json(text: str):
    """Parse the model's answer, tolerating ```json fences and stray text around one JSON object."""
    text = text.strip()
    text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.IGNORECASE)
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        start, end = text.find("{"), text.rfind("}")
        if start != -1 and end > start:
            try:
                return json.loads(text[start:end + 1])
            except json.JSONDecodeError:
                pass
    raise LLMBadOutput(f"the model did not return valid JSON: {text[:120]!r}")


def _default_transport(url, headers, body: bytes, timeout):
    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise LLMUnavailable(f"network error: {exc}")


class GeminiClient:
    def __init__(self, api_key: str, model: str = GEMINI_MODEL, rpm: float = GEMINI_RPM, timeout: float = 90,
                 transport=None, limiter: RateLimiter | None = None, sleep=time.sleep, clock=time.monotonic):
        if not api_key:
            raise LLMUnavailable("no GEMINI_API_KEY set")
        self.api_key, self.model, self.timeout = api_key, model, timeout
        self.transport = transport or _default_transport
        self.limiter = limiter or RateLimiter(rpm)
        self._sleep, self._clock = sleep, clock
        self.disabled_until = 0.0
        self.calls = 0

    @classmethod
    def from_env(cls):
        return cls(GEMINI_API_KEY)

    def generate_json(self, system: str, prompt: str) -> tuple[dict, dict]:
        if self._clock() < self.disabled_until:
            raise LLMUnavailable("Gemini switched off for a few minutes after a quota error")
        body = json.dumps({
            "systemInstruction": {"parts": [{"text": system}]},
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.2, "responseMimeType": "application/json"},
        }).encode("utf-8")
        headers = {"Content-Type": "application/json", "x-goog-api-key": self.api_key}
        url = URL.format(model=self.model)

        for attempt in (1, 2):
            self.limiter.wait()
            started = time.perf_counter()
            self.calls += 1
            status, text = self.transport(url, headers, body, self.timeout)
            latency_ms = (time.perf_counter() - started) * 1000
            if status == 200:
                return self._read(text, latency_ms)
            message = self._error_message(text)
            if status == 429:
                delay = self._retry_delay(text)
                if attempt == 1 and delay is not None and delay <= 30:
                    self._sleep(delay + 1)
                    continue
                self.disabled_until = self._clock() + DISABLE_AFTER_QUOTA_ERROR_S
                raise LLMUnavailable(f"quota exhausted (HTTP 429): {message}")
            if status >= 500 and attempt == 1:
                self._sleep(2)
                continue
            raise LLMUnavailable(f"HTTP {status}: {message}")
        raise LLMUnavailable("Gemini request failed")

    # ------------------------------------------------------------------ helpers
    def _read(self, text: str, latency_ms: float):
        data = json.loads(text)
        candidates = data.get("candidates") or []
        if not candidates:
            raise LLMBadOutput(f"no candidates returned (feedback: {data.get('promptFeedback')})")
        parts = (candidates[0].get("content") or {}).get("parts") or []
        answer = "".join(p["text"] for p in parts if "text" in p and not p.get("thought"))
        if not answer.strip():
            raise LLMBadOutput(f"empty answer (finishReason={candidates[0].get('finishReason')})")
        usage = data.get("usageMetadata") or {}
        meta = {"model": self.model, "latency_ms": round(latency_ms), "finish_reason": candidates[0].get("finishReason"),
                "prompt_tokens": usage.get("promptTokenCount"), "output_tokens": usage.get("candidatesTokenCount"),
                "total_tokens": usage.get("totalTokenCount")}
        return parse_json(answer), meta

    @staticmethod
    def _error_message(text: str) -> str:
        try:
            return str(json.loads(text).get("error", {}).get("message", text))[:300]
        except (json.JSONDecodeError, AttributeError):
            return text[:300]

    @staticmethod
    def _retry_delay(text: str):
        try:
            for d in json.loads(text).get("error", {}).get("details", []):
                if "retryDelay" in d:
                    return float(str(d["retryDelay"]).rstrip("s"))
        except (json.JSONDecodeError, ValueError, AttributeError):
            pass
        m = re.search(r"retry in ([\d.]+)s", text)
        return float(m.group(1)) if m else None


def make_client(mode: str):
    """Returns (client or None, description). mode: auto | llm | rules."""
    if mode == "rules":
        return None, "rules only (rules mode requested)"
    try:
        client = GeminiClient.from_env()
        return client, f"Gemini {client.model} (max {GEMINI_RPM:g} requests/min)"
    except LLMUnavailable as exc:
        if mode == "llm":
            raise
        return None, f"rules only ({exc})"