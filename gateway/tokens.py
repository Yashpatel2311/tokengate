"""Token counting helpers for the token budget.

Before the call we only ESTIMATE (about 4 characters per token for English text).
After the call we use the provider's real `usage` numbers when it sends them,
and fall back to the estimate when it does not (for example, a stream that broke).
"""

import json
from dataclasses import dataclass, field


def estimate_prompt_tokens(messages: list) -> int:
    chars = 0
    for m in messages:
        content = m.get("content") if isinstance(m, dict) else None
        if isinstance(content, str):
            chars += len(content)
        elif isinstance(content, list):  # e.g. [{"type": "text", "text": "..."}]
            chars += sum(len(p.get("text", "")) for p in content if isinstance(p, dict))
    # + a few tokens per message for role markers, + a few for the reply start
    return chars // 4 + 4 * len(messages) + 3


def usage_split(usage) -> tuple[int, int] | None:
    """(prompt_tokens, completion_tokens) from a provider's usage object, if it is complete."""
    if not isinstance(usage, dict):
        return None
    prompt, completion = usage.get("prompt_tokens"), usage.get("completion_tokens")
    if isinstance(prompt, int) and isinstance(completion, int):
        return prompt, completion
    return None


def usage_total(usage) -> int | None:
    split = usage_split(usage)
    return None if split is None else split[0] + split[1]


@dataclass
class StreamStats:
    """What we learn from the SSE events while relaying a stream."""
    client_wants_usage: bool
    usage: dict | None = None
    completion_chars: int = 0
    events_hidden: int = field(default=0)
    text: list = field(default_factory=list)  # the answer's pieces, kept for the cache
    finish_reason: str | None = None          # set only when the provider finished the answer

    def inspect(self, event: bytes) -> bytes | None:
        """Look at one SSE event. Return the bytes to forward, or None to hide it."""
        text = event.decode("utf-8", errors="replace")
        data_lines = [line[5:].lstrip() for line in text.splitlines() if line.startswith("data:")]
        if not data_lines:
            return event + b"\n\n"
        payload = "\n".join(data_lines)
        if payload == "[DONE]":
            return event + b"\n\n"
        try:
            obj = json.loads(payload)
        except ValueError:
            return event + b"\n\n"
        if not isinstance(obj, dict):
            return event + b"\n\n"

        for choice in obj.get("choices") or []:
            content = (choice.get("delta") or {}).get("content")
            if isinstance(content, str):
                self.completion_chars += len(content)
                self.text.append(content)
            if choice.get("finish_reason"):
                self.finish_reason = choice["finish_reason"]

        if obj.get("usage"):
            self.usage = obj["usage"]
            # We asked the provider for usage; if the client did not, hide that extra
            # chunk (its empty `choices` list crashes code that reads choices[0]).
            if not obj.get("choices") and not self.client_wants_usage:
                self.events_hidden += 1
                return None
        return event + b"\n\n"
