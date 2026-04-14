#!/usr/bin/env python
# coding: utf-8

"""
Process-shared Upbit API rate limiter.

Goal:
- Keep total request rate under 10 requests/sec across multiple processes.
- Simple sliding-window limiter backed by a lock file in /tmp.
"""

import json
import os
import time
from pathlib import Path
from typing import List

import fcntl


# Upbit documented public/private REST limit is 10 req/s,
# but using full 10 can still intermittently trigger 429 under
# multi-process burst and network jitter. Keep safety headroom.
MAX_REQ_PER_SEC = int(os.getenv("UPBIT_MAX_REQ_PER_SEC", "8"))
WINDOW_SEC = 1.0
LOCK_PATH = Path("/tmp/upbit_global_rate_limiter.lock")


def _read_timestamps(f) -> List[float]:
    f.seek(0)
    raw = f.read()
    if not raw:
        return []
    try:
        data = json.loads(raw)
        if isinstance(data, list):
            out = []
            for value in data:
                try:
                    out.append(float(value))
                except Exception:
                    continue
            return out
    except Exception:
        return []
    return []


def _write_timestamps(f, timestamps: List[float]) -> None:
    f.seek(0)
    f.truncate()
    f.write(json.dumps(timestamps))
    f.flush()


def acquire_slot(max_req_per_sec: int = MAX_REQ_PER_SEC) -> None:
    """
    Block until one request slot is available.
    Sliding-window policy over last 1 second.
    """
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(LOCK_PATH, "a+", encoding="utf-8") as f:
        while True:
            now = time.time()
            fcntl.flock(f.fileno(), fcntl.LOCK_EX)
            try:
                timestamps = _read_timestamps(f)
                cutoff = now - WINDOW_SEC
                timestamps = [ts for ts in timestamps if ts > cutoff]

                if len(timestamps) < max_req_per_sec:
                    timestamps.append(now)
                    _write_timestamps(f, timestamps)
                    return

                oldest = min(timestamps)
                wait_sec = max((oldest + WINDOW_SEC) - now, 0.005)
            finally:
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)

            time.sleep(wait_sec)
