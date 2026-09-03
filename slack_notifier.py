#!/usr/bin/env python
# coding: utf-8
"""
Slack 알림 유틸리티
"""

import json
import logging
import os
import socket
import time
import uuid
from datetime import datetime
from pathlib import Path

import fcntl
import requests


DEFAULT_AUDIT_PATH = Path(__file__).resolve().parent / "slack_outbox.log"


def _audit_path() -> Path:
    configured = os.getenv("SLACK_AUDIT_PATH")
    if not configured:
        return DEFAULT_AUDIT_PATH
    path = Path(configured).expanduser()
    return path if path.is_absolute() else Path(__file__).resolve().parent / path


def _append_audit(record, logger):
    try:
        path = _audit_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        with path.open("a", encoding="utf-8") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            handle.write(line + "\n")
            handle.flush()
            os.fsync(handle.fileno())
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    except Exception as exc:
        logger.error("[Slack audit log write failed] %s", exc)


def send_slack(message, add="성공", color="#36a64f", max_retries=3):
    """
    Slack 채널에 메시지 전송

    Args:
        message: 메인 메시지
        add: 추가 메시지 (기본값: "성공")
        color: 색상 코드 (기본값: "#36a64f" - 초록색)
        max_retries: 최대 재시도 횟수 (기본값: 3)

    Returns:
        bool: 전송 성공 여부
    """
    logger = logging.getLogger("slack_notifier")
    delivery_id = str(uuid.uuid4())
    audit_base = {
        "kind": "slack_outbound",
        "delivery_id": delivery_id,
        "recorded_at": datetime.now().astimezone().isoformat(),
        "hostname": socket.gethostname(),
        "pid": os.getpid(),
        "message": str(message),
        "add": str(add),
        "color": str(color),
    }
    _append_audit({**audit_base, "event": "prepared"}, logger)
    webhook_url = os.environ.get("SLACK_WEBHOOK_URL")
    if not webhook_url:
        return False
    payload = {
        "text": message,
        "attachments": [
            {
                "text": add,
                "color": color,
            }
        ]
    }
    headers = {
        "Content-Type": "application/json"
    }

    for attempt in range(max_retries):
        try:
            response = requests.post(webhook_url, data=json.dumps(payload), headers=headers, timeout=10)
            response_record = {
                **audit_base,
                "recorded_at": datetime.now().astimezone().isoformat(),
                "event": "delivery_attempt",
                "attempt": attempt + 1,
                "ok": response.status_code == 200,
                "status_code": response.status_code,
                "response": str(response.text)[:1000],
            }
            _append_audit(response_record, logger)

            if response.status_code == 200:
                return True
            else:
                error_msg = f"Request to Slack returned an error {response.status_code}, the response is:\n{response.text}"
                if attempt < max_retries - 1:
                    logger.warning(f"[슬랙 알림 실패] {error_msg} (재시도 {attempt + 1}/{max_retries})")
                    time.sleep(1 * (attempt + 1))  # 지수 백오프
                else:
                    logger.error(f"[슬랙 알림 최종 실패] {error_msg}")
                    return False
        except Exception as e:
            _append_audit(
                {
                    **audit_base,
                    "recorded_at": datetime.now().astimezone().isoformat(),
                    "event": "delivery_attempt",
                    "attempt": attempt + 1,
                    "ok": False,
                    "exception_type": type(e).__name__,
                    "exception": type(e).__name__,
                },
                logger,
            )
            if attempt < max_retries - 1:
                logger.warning(f"[슬랙 알림 예외] {type(e).__name__} (재시도 {attempt + 1}/{max_retries})")
                time.sleep(1 * (attempt + 1))
            else:
                logger.error(f"[슬랙 알림 최종 예외] {type(e).__name__}")
                return False

    return False
