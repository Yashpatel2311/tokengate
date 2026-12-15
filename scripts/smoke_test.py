"""Check that the real OpenAI SDK talks to TokenGate instead of OpenAI.

Run (with the gateway running on :8080):
  TOKENGATE_API_KEY=tg_... python scripts/smoke_test.py
"""

import os
import time

from openai import OpenAI

MODEL = os.getenv("MODEL", "llama3.2:1b")
API_KEY = os.environ.get("TOKENGATE_API_KEY")
if not API_KEY:
    raise SystemExit("Set TOKENGATE_API_KEY first (create one with scripts/create_key.py)")

client = OpenAI(base_url="http://localhost:8080/v1", api_key=API_KEY)

print("1) Non-streaming call")
resp = client.chat.completions.create(
    model=MODEL,
    messages=[{"role": "user", "content": "Say hello in 5 words."}],
)
print("   ->", resp.choices[0].message.content)

print("2) Streaming call")
start = time.perf_counter()
first_token_at = None
stream = client.chat.completions.create(
    model=MODEL,
    messages=[{"role": "user", "content": "Count from 1 to 10, one number per line."}],
    stream=True,
)
for chunk in stream:
    if not chunk.choices:
        continue
    text = chunk.choices[0].delta.content or ""
    if text and first_token_at is None:
        first_token_at = time.perf_counter()
    print(text, end="", flush=True)
print()
if first_token_at:
    print(f"   time to first token: {(first_token_at - start) * 1000:.0f} ms")
