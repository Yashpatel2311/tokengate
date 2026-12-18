"""Mock upstream: a fake OpenAI-compatible LLM server for testing TokenGate.

Run:  uvicorn mock_upstream.server:app --port 9000

The model name picks the behaviour:
  mock             normal answer (streaming or not)
  mock-slow        waits MOCK_SLOW_SECONDS before answering at all
  mock-slow-first  answers at once, but the first chunk comes after MOCK_SLOW_SECONDS
  mock-flaky       fails with 503 the first MOCK_FLAKY_FAILURES times for a request id, then works
  mock-400         "bad request" (a failure that retrying cannot fix)
  mock-429         "too many requests"
  mock-500         server error
  mock-drop        streams 5 chunks, then cuts the connection

Outage switch (to watch a circuit breaker open and close):
  curl -X POST localhost:9000/admin/outage/on    every chat call now fails with 503
  curl -X POST localhost:9000/admin/outage/off   back to normal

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
FLAKY_FAILURES = int(os.getenv("MOCK_FLAKY_FAILURES", "2"))
WORDS = ["Hello", " from", " the", " mock", " upstream", "."]

CALLS: list[str] = []          # model of every call, so tests can count attempts
ATTEMPTS: dict[str, int] = {}  # request id -> calls so far (for mock-flaky)
OUTAGE = {"on": False}         # flipped by /admin/outage/on and /off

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


def _error(status: int, message: str, err_type: str, headers: dict | None = None) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={"error": {"message": message, "type": err_type, "code": None}},
        headers=headers,
    )


@app.post("/admin/outage/{state}")
async def set_outage(state: str):
    OUTAGE["on"] = state == "on"
    print(f"[mock] outage is now {'ON: every call fails with 503' if OUTAGE['on'] else 'OFF'}", flush=True)
    return {"outage": OUTAGE["on"]}


@app.post("/v1/chat/completions")
async def chat(request: Request):
    body = await request.json()
    model = body.get("model", "mock")
    request_id = request.headers.get("x-request-id", "none")
    CALLS.append(model)

    if OUTAGE["on"]:
        print(f"[mock] outage: failing request {request_id} with 503", flush=True)
        return _error(503, "Mock outage", "server_error")
    n = int(body.get("max_tokens") or 20)
    stream = body.get("stream") is True
    include_usage = bool((body.get("stream_options") or {}).get("include_usage"))
    prompt_tokens = sum(len(str(m.get("content", "")).split()) for m in body.get("messages", []))

    if model == "mock-flaky":
        ATTEMPTS[request_id] = ATTEMPTS.get(request_id, 0) + 1
        attempt = ATTEMPTS[request_id]
        if attempt <= FLAKY_FAILURES:
            print(f"[mock] mock-flaky attempt {attempt} for {request_id}: failing with 503", flush=True)
            return _error(503, f"Mock flaky failure (attempt {attempt})", "server_error")
        print(f"[mock] mock-flaky attempt {attempt} for {request_id}: succeeding", flush=True)
    if model == "mock-400":
        return _error(400, "Mock bad request", "invalid_request_error")
    if model == "mock-429":
        return _error(429, "Mock rate limit", "rate_limit_error", {"retry-after": "1"})
    if model == "mock-500":
        return _error(500, "Mock server error", "server_error")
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
        if model == "mock-slow-first":
            print(f"[mock] {cid} waiting {SLOW_SECONDS}s before the first chunk", flush=True)
            await asyncio.sleep(SLOW_SECONDS)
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
