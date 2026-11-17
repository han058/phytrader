"""Process-safe submission journal; no selection logic."""
from contextlib import nullcontext
from dataclasses import dataclass
import fcntl
import json
import os
from pathlib import Path
from threading import Lock

import pandas as pd


def kst(value=None):
    stamp = pd.Timestamp.now(tz="Asia/Seoul") if value is None else pd.Timestamp(value)
    return stamp.tz_convert("Asia/Seoul").tz_localize(None) if stamp.tzinfo else stamp


class AttemptLedger:
    def __init__(self, path):
        self.path = Path(path)
        self._lock = Lock()
        self.attempts = {}


    def _change_attempts(self, change):
        with self._lock:
            if self.path is not None:
                self.path.parent.mkdir(parents=True, exist_ok=True)
            handle = self.path.with_suffix(".lock").open("a") if self.path is not None else nullcontext()
            with handle as lock:
                if lock is not None:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                attempts = dict(self.attempts)
                if self.path is not None and self.path.exists():
                    attempts = json.loads(self.path.read_text())
                    if not isinstance(attempts, dict):
                        raise ValueError("invalid anchor attempt ledger")
                changed = change(attempts)
                if changed and self.path is not None:
                    temporary = self.path.with_suffix(".tmp")
                    with temporary.open("w") as out:
                        json.dump(attempts, out, sort_keys=True)
                        out.write("\n")
                        out.flush()
                        os.fsync(out.fileno())
                    temporary.replace(self.path)
                    directory = os.open(self.path.parent, os.O_RDONLY)
                    try:
                        os.fsync(directory)
                    finally:
                        os.close(directory)
                self.attempts = attempts
                return changed

    def begin_submission(self, campaign_id, event_time, now=None):
        """Persist before the API call; an ambiguous response remains consumed."""
        if not campaign_id or not event_time:
            raise ValueError("anchor submission requires campaign and event identity")
        at = kst(now)
        def change(attempts):
            if campaign_id in attempts:
                return False
            cutoff = (at-pd.Timedelta(days=14)).isoformat()
            for key, value in list(attempts.items()):
                stamp = value.get("at", "") if isinstance(value, dict) else value
                if stamp < cutoff:
                    del attempts[key]
            attempts[campaign_id] = dict(at=at.isoformat(), event_time=str(event_time),
                                         status="submission_started", order_uuid=None)
            return True
        return self._change_attempts(change)

    def acknowledge_submission(self, campaign_id, order):
        if not isinstance(order, dict) or not order.get("uuid"):
            return
        def change(attempts):
            record = attempts.get(campaign_id)
            if not isinstance(record, dict):
                return False
            record.update(status="order_acknowledged", order_uuid=order["uuid"])
            return True
        self._change_attempts(change)

    def order_permit(self, event):
        return OrderPermit(self, event.get("campaign_id"), event.get("event_time"))


@dataclass
class OrderPermit:
    scanner: AttemptLedger
    campaign_id: str
    event_time: object

    def __call__(self):
        return self.scanner.begin_submission(self.campaign_id, self.event_time)

    def acknowledge(self, order):
        self.scanner.acknowledge_submission(self.campaign_id, order)
