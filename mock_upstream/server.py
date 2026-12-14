"""Mock upstream: a fake OpenAI-compatible LLM server for testing TokenGate.

Run:  uvicorn mock_upstream.server:app --port 9000

The model name picks the behaviour:
  mock        normal answer (streaming or not)
  mock-slow   waits MOCK_SLOW_SECONDS before answering
  mock-429    "too many requests"
  mock-500    server error
  mock-drop   streams 5 chunks, then cuts the connection

max_tokens = how many chunks to stream (default 20).
MOCK_CHUNK_DELAY_MS = pause between chunks (default 50 ms).
"""

import asyncio
import json
import os
import time
import uuid

import anyio
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.requests import ClientDisconnect

CHUNK_DELAY = float(os.getenv("MOCK_CHUNK_DELAY_MS", "50")) / 1000
SLOW_SECONDS = float(os.getenv("MOCK_SLOW_SECONDS", "10"))
WORDS = ["Hello", " from", " the", " mock", " upstream", "."]

app = FastAPI(title="Mock upstream")


class ClosingStreamingResponse(StreamingResponse):
    """Always closes the generator, so we notice when the client leaves."""

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        except (ClientDisconnect, OSError):
            pass  # the client went away; the generator below logs it
        finally:
            aclose = getattr(self.body_iterator, "aclose", None)
            if aclose is not None:
                with anyio.CancelScope(shield=True):
                    await aclose()


def _chunk(cid, model, created, delta, finish_reason=None):
    return {
        "id": cid,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
    }


def _sse(obj) -> bytes:
    return f"data: {json.dumps(obj)}\n\n".encode()


@app.post("/v1/chat/completions")
async def chat(request: Request):
    body = await request.json()
    model = body.get("model", "mock")
    n = int(body.get("max_tokens") or 20)
    stream = body.get("stream") is True
    include_usage = bool((body.get("stream_options") or {}).get("include_usage"))
    prompt_tokens = sum(len(str(m.get("content", "")).split()) for m in body.get("messages", []))

    if model == "mock-429":
        return JSONResponse(
            status_code=429,
            content={"error": {"message": "Mock rate limit", "type": "rate_limit_error", "code": None}},
            headers={"retry-after": "1"},
        )
    if model == "mock-500":
        return JSONResponse(
            status_code=500,
            content={"error": {"message": "Mock server error", "type": "server_error", "code": None}},
        )
    if model == "mock-slow":
        await asyncio.sleep(SLOW_SECONDS)

    cid = f"chatcmpl-mock-{uuid.uuid4().hex[:12]}"
    created = int(time.time())

    if not stream:
        text = "".join(WORDS[i % len(WORDS)] for i in range(n))
        return {
            "id": cid,
            "object": "chat.completion",
            "created": created,
            "model": model,
            "choices": [
                {"index": 0, "message": {"role": "assistant", "content": text}, "finish_reason": "stop"}
            ],
            "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": n, "total_tokens": prompt_tokens + n},
        }

    return ClosingStreamingResponse(
        _stream(cid, model, created, n, include_usage, prompt_tokens),
        media_type="text/event-stream",
    )


async def _stream(cid, model, created, n, include_usage, prompt_tokens):
    sent = 0
    try:
        for i in range(n):
            if model == "mock-drop" and i == 5:
                print(f"[mock] {cid} dropping the connection on purpose after {sent} chunks", flush=True)
                raise RuntimeError("mock-drop: connection cut on purpose")
            delta = {"content": WORDS[i % len(WORDS)]}
            if i == 0:
                delta["role"] = "assistant"
            yield _sse(_chunk(cid, model, created, delta))
            sent += 1
            await asyncio.sleep(CHUNK_DELAY)
        yield _sse(_chunk(cid, model, created, {}, "stop"))
        if include_usage:
            yield _sse({
                "id": cid, "object": "chat.completion.chunk", "created": created, "model": model,
                "choices": [],
                "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": n, "total_tokens": prompt_tokens + n},
            })
        yield b"data: [DONE]\n\n"
        print(f"[mock] {cid} finished: {sent} chunks", flush=True)
    except (GeneratorExit, asyncio.CancelledError):
        print(f"[mock] {cid} client went away after {sent} chunks", flush=True)
        raise
