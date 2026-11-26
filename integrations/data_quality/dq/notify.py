"""Minimal Telegram Bot API client (plain HTTPS) — used by the CLI and the Fabric notebook.

The interactive bot (bot.py) uses python-telegram-bot; this module only *pushes* a report,
so it has no dependency beyond ``requests``.
"""
from __future__ import annotations

import requests

API = "https://api.telegram.org/bot{token}/{method}"


def send_message(token: str, chat_id: str, text: str) -> None:
    r = requests.post(API.format(token=token, method="sendMessage"), timeout=30,
                      json={"chat_id": chat_id, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True})
    r.raise_for_status()


def send_document(token: str, chat_id: str, filename: str, content: bytes, caption: str = "") -> None:
    r = requests.post(API.format(token=token, method="sendDocument"), timeout=60,
                      data={"chat_id": chat_id, "caption": caption[:1000], "parse_mode": "HTML"},
                      files={"document": (filename, content, "text/html")})
    r.raise_for_status()


def send_report(token: str, chat_ids: list[str] | str, summary: str, html_report: str, filename: str) -> None:
    for chat_id in [chat_ids] if isinstance(chat_ids, str) else chat_ids:
        send_message(token, chat_id, summary)
        send_document(token, chat_id, filename, html_report.encode("utf-8"), "📄 Full data-quality report")
