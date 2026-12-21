"""Structured logs: one JSON object per line, easy to search and to parse later.

Other parts of the gateway can listen to every event (see add_listener). The metrics
module does this, so logs and metrics are built from the same events and can't disagree.
"""

import json
import logging
import sys
import time

_logger = logging.getLogger("tokengate")
_logger.setLevel(logging.INFO)
_logger.propagate = False  # don't also print through uvicorn's loggers
if not _logger.handlers:
    _handler = logging.StreamHandler(sys.stdout)
    _handler.setFormatter(logging.Formatter("%(message)s"))
    _logger.addHandler(_handler)

_listeners = []


def add_listener(fn) -> None:
    """fn(event, fields) is called for every log event."""
    if fn not in _listeners:
        _listeners.append(fn)


def log_event(event: str, **fields) -> None:
    record = {"ts": round(time.time(), 3), "event": event, **fields}
    _logger.info(json.dumps(record, default=str))
    for fn in _listeners:
        try:
            fn(event, fields)
        except Exception as e:  # a metrics bug must never break a request
            print(json.dumps({"event": "log_listener_failed", "error": repr(e)}), file=sys.stderr)
