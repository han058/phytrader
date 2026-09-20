"""Persistent shadow notifications; Slack I/O never runs in a trading thread."""
from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid

from rnn_shadow_model import from_epoch


def install(db):
    db.execute("""CREATE TABLE IF NOT EXISTS shadow_notifications (
        id TEXT PRIMARY KEY, topic TEXT NOT NULL, position_id TEXT NOT NULL,
        observed_ts REAL NOT NULL, expires_ts REAL NOT NULL, next_attempt REAL NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
        payload TEXT NOT NULL)""")
    db.execute("CREATE INDEX IF NOT EXISTS shadow_notification_due "
               "ON shadow_notifications(status,next_attempt)")


def enqueue(db, key, topic, position_id, at, expires, message, add):
    db.execute("INSERT OR IGNORE INTO shadow_notifications "
               "(id,topic,position_id,observed_ts,expires_ts,next_attempt,payload) "
               "VALUES(?,?,?,?,?,?,?)", (key, topic, position_id, at, expires, at,
               json.dumps(dict(message=message, add=add, color="#439FE0"), ensure_ascii=True)))


def queue_prediction(db, key, payload, interval):
    if interval <= 0:
        return
    p, at = payload["position"], payload["bar_end"]
    ok = payload["status"] == "ok"
    topic = "prediction" if ok else "unavailable"
    previous = db.execute("SELECT MAX(observed_ts) FROM shadow_notifications "
                          "WHERE position_id=? AND topic=?", (p["position_id"], topic)).fetchone()[0]
    spacing = interval if ok else max(interval, 3600)
    if previous is not None and at-previous < spacing:
        return
    stamp = from_epoch(at).strftime("%m-%d %H:%M KST")
    if ok:
        forecast = payload["prediction"]
        points = forecast["point_pct"]
        low, high = forecast["residual_band80_pct"]["return60"]
        fee = p["fee_rate"]
        current = (p["current_price"]*(1-fee)/(p["entry_price"]*(1+fee))-1)*100
        detail = (f"기준 {stamp} | 현재 평가수익률 {current:+.2f}%\n"
                  f"이후 가격변화 예상: 15분 {points['return15']:+.2f}% / "
                  f"30분 {points['return30']:+.2f}% / 60분 {points['return60']:+.2f}%\n"
                  f"60분 경험적 80% 범위: {low:+.2f}% ~ {high:+.2f}%\n"
                  f"60분 최대 상승/하락 예상: {points['mfe60']:+.2f}% / {points['mae60']:+.2f}%\n"
                  f"모델 {payload['model_version']} | 완성 5분봉 기준, 체결 보장 아님\n"
                  "관찰 전용: 주문·손절·익절 변경 없음")
        title = f"[RNN 쉐도우 추정] {p['ticker']}"
    else:
        title = f"[RNN 쉐도우 추정 불가] {p['ticker']}"
        detail = (f"기준 {stamp} | 시그널 {p['entry_type']}\n"
                  f"사유: {payload.get('reason', 'unavailable')}\n"
                  "미지원·데이터 부족을 0% 예측으로 대체하지 않음 | 기존 매매 유지")
    enqueue(db, key+":prediction", topic, p["position_id"], at,
            at+spacing, title, detail)


def queue_outcome(db, key, outcomes):
    if "60" not in outcomes:
        return
    notice = db.execute("SELECT position_id,observed_ts,payload FROM shadow_notifications "
                        "WHERE id=? AND topic='prediction'", (key+":prediction",)).fetchone()
    if notice is None:
        return
    p = json.loads(db.execute("SELECT payload FROM observations WHERE id=?", (key,)).fetchone()[0])
    lines = []
    for minutes in (15, 30, 60):
        actual = outcomes.get(str(minutes), {})
        predicted = p["prediction"]["point_pct"][f"return{minutes}"]
        value = f"{actual['return_pct']:+.2f}%" if actual.get("status") == "observed" else "결측"
        lines.append(f"{minutes}분: 예상 {predicted:+.2f}% / 실제 {value}")
    at = notice[1]
    enqueue(db, key+":outcome", "outcome", notice[0], at+3605, at+86400,
            f"[RNN 쉐도우 결과] {p['position']['ticker']}",
            f"예측 기준 {from_epoch(at).strftime('%m-%d %H:%M KST')}\n"+
            "\n".join(lines)+"\n실제값은 완성봉 가격변화, 매매 실현손익 아님 | 주문 영향 없음")


class SlackWorker:
    def __init__(self, directory, stop_event, logger, interval, *, sender=None, clock=time.time):
        self.path = directory/"observations.sqlite3"
        self.stop_event, self.logger = stop_event, logger
        self.interval, self.sender, self.clock = interval, sender, clock
        self.worker = None

    def start(self):
        self.worker = threading.Thread(target=self._run, daemon=True, name="rnn-shadow-slack")
        self.worker.start()
        return self

    def deliver_one(self, db):
        now = self.clock()
        with db:
            db.execute("UPDATE shadow_notifications SET status='expired' "
                       "WHERE status='pending' AND expires_ts<=?", (now,))
        row = db.execute("SELECT id,payload,attempts FROM shadow_notifications "
                         "WHERE status='pending' AND next_attempt<=? "
                         "ORDER BY next_attempt LIMIT 1", (now,)).fetchone()
        if row is None:
            return False
        try:
            if self.sender is None:
                from slack_notifier import send_slack
                self.sender = send_slack
            sent = bool(self.sender(**json.loads(row[1]), max_retries=1))
        except Exception:
            sent = False
        retry = min(900, 30*2**min(row[2], 5))
        with db:
            db.execute("UPDATE shadow_notifications SET status=?,attempts=attempts+1,next_attempt=? "
                       "WHERE id=?", ("sent" if sent else "pending", now+retry, row[0]))
        self.logger.info("RNN shadow Slack: id=%s sent=%s attempt=%s", row[0], sent, row[2]+1)
        return True

    def _run(self):
        db = None
        startup_queued = False
        startup_id = "startup:"+uuid.uuid4().hex
        try:
            while not self.stop_event.is_set():
                try:
                    if db is None:
                        db = sqlite3.connect(self.path, timeout=2)
                    if not startup_queued:
                        now = self.clock()
                        with db:
                            enqueue(db, startup_id, "startup", "", now, now+900,
                                    "[RNN 쉐도우] 수집·슬랙 활성화",
                                    f"관찰 5분 / 종목별 예측 알림 {self.interval//60}분 / "
                                    "60분 후 실제 결과 비교\n"
                                    "대상: 예시 관측 그룹\n"
                                    "대상 보유 전에는 대기 | 미지원 사유는 시간당 최대 1회\n"
                                    "주문·손절·익절 변경 없음 | 저장된 관측·결과 이어서 수집")
                        startup_queued = True
                    self.deliver_one(db)
                    self.stop_event.wait(1)
                except Exception as exc:
                    self.logger.warning("RNN shadow Slack worker error: %s", type(exc).__name__)
                    self.stop_event.wait(30)
        finally:
            if db is not None:
                db.close()
