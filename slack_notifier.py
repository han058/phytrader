import os
#!/usr/bin/env python
# coding: utf-8
"""
Slack 알림 유틸리티
"""

import json
import time
import requests


def send_slack(message, add="성공", color="#36a64f"):
    """
    Slack 채널에 메시지 전송

    Args:
        message: 메인 메시지
        add: 추가 메시지 (기본값: "성공")
        color: 색상 코드 (기본값: "#36a64f" - 초록색)
    """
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
    response = requests.post(webhook_url, data=json.dumps(payload), headers=headers)

    if response.status_code != 200:
        time.sleep(1)
        print(f"Request to Slack returned an error {response.status_code}, the response is:\n{response.text}")
