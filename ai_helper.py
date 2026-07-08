"""
ai_helper — thin synchronous wrappers over an OpenAI-compatible
Chat Completions endpoint (text + vision).

Configure via environment variables (see .env.example):
  AI_BASE_URL      default "https://api.openai.com/v1"
  AI_API_KEY       API key for the endpoint
  AI_MODEL         default "gpt-4o-mini"    (text)
  AI_VISION_MODEL  default "gpt-4o-mini"    (vision)

These functions are intentionally synchronous so they can be called
from async code via ``asyncio.to_thread(...)``. Only the Python
standard library is used, so there is no extra dependency.
"""
import os
import json
import urllib.request
import urllib.error

AI_BASE_URL = os.environ.get("AI_BASE_URL", "https://api.openai.com/v1")
AI_API_KEY = os.environ.get("AI_API_KEY", "")
AI_MODEL = os.environ.get("AI_MODEL", "gpt-4o-mini")
AI_VISION_MODEL = os.environ.get("AI_VISION_MODEL", "gpt-4o-mini")


def _chat(payload: dict, timeout: int = 120) -> str:
    """POST a chat.completions request and return the assistant message text."""
    url = f"{AI_BASE_URL.rstrip('/')}/chat/completions"
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={
            "Authorization": f"Bearer {AI_API_KEY}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    return body["choices"][0]["message"]["content"]


def call_ai(prompt: str, temperature: float = 0.3, max_tokens: int = 2048) -> str:
    """Run a text completion against the configured OpenAI-compatible endpoint."""
    payload = {
        "model": AI_MODEL,
        "messages": [{"role": "user", "content": prompt}],
        "temperature": temperature,
        "max_tokens": max_tokens,
    }
    return _chat(payload)


def call_ai_vision(prompt: str, image_b64: str) -> str:
    """Run a vision completion — ``image_b64`` is a base64-encoded JPEG/PNG."""
    payload = {
        "model": AI_VISION_MODEL,
        "messages": [
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": prompt},
                    {
                        "type": "image_url",
                        "image_url": {"url": f"data:image/jpeg;base64,{image_b64}"},
                    },
                ],
            }
        ],
        "max_tokens": 1024,
    }
    return _chat(payload)
