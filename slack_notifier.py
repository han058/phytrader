import os
#!/usr/bin/env python
# coding: utf-8
"""
Slack 알림 유틸리티
"""

import json
import time
import logging
import requests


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
            if attempt < max_retries - 1:
                logger.warning(f"[슬랙 알림 예외] {type(e).__name__} (재시도 {attempt + 1}/{max_retries})")
                time.sleep(1 * (attempt + 1))
            else:
                logger.error(f"[슬랙 알림 최종 예외] {type(e).__name__}")
                return False

    return False
