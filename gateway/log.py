"""Structured logs: one JSON object per line, easy to search and to parse later."""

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


def log_event(event: str, **fields) -> None:
    record = {"ts": round(time.time(), 3), "event": event, **fields}
    _logger.info(json.dumps(record, default=str))
