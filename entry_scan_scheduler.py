"""Single-flight native scans; callers never wait for network-bound discovery."""
from __future__ import annotations

import time


class BackgroundEntryScanner:
    def __init__(self, scanner, executor):
        self.scanner, self.executor, self.future = scanner, executor, None
        self.last_submitted_minute = None

    @property
    def ready(self):
        return self.future is not None and self.future.done()

    def take_ready(self):
        if not self.ready:
            return None
        future, self.future = self.future, None
        candidates, events, stats = future.result()
        return candidates, events, {**stats, "background": True,
                                    "elapsed_seconds": time.monotonic()-self.started}

    def submit(self, **kwargs):
        now = kwargs.get("now")
        minute = now.replace(second=0, microsecond=0) if now is not None else None
        if self.future is None and (minute is None or minute != self.last_submitted_minute):
            self.started = time.monotonic()
            self.future = self.executor.submit(self.scanner.scan, **kwargs)
            self.last_submitted_minute = minute
            return True
        return False

    def scan(self, **kwargs):
        result = self.take_ready()
        try:
            self.submit(**kwargs)
        except Exception as exc:
            if result is None:
                raise
            result[2]["next_submit_error"] = f"{type(exc).__name__}: {exc}"
        return result or ([], [], {"background_pending": True})
