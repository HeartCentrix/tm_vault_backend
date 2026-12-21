"""Delivery adapters. Never log recipients, response bodies or webhook URLs."""
import asyncio
import os
import re
import smtplib
import ssl
from email.message import EmailMessage
from urllib.parse import urlsplit

import httpx


class MailUnavailable(Exception):
    pass


def mailbox(value: str) -> str:
    if len(value) > 254 or not re.fullmatch(
        r"[A-Za-z0-9_+%'-]+(?:\.[A-Za-z0-9_+%'-]+)*@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+", value
    ):
        raise ValueError("Expected a single email address")
    return value


async def send_email(*, to: str, subject: str, body_text: str):
    env = os.environ
    if env.get("NOTIFICATION_EMAIL_ENABLED", "").lower() not in {"true", "1", "yes"}:
        raise MailUnavailable
    host = env.get("NOTIFICATION_EMAIL_SMTP_HOST", "smtp.office365.com")
    sender = env.get("NOTIFICATION_EMAIL_FROM", "noreply@tm-vault.io")
    password = env.get("NOTIFICATION_EMAIL_SMTP_PASSWORD")
    username = env.get("NOTIFICATION_EMAIL_SMTP_USERNAME")
    if not host or (username and not password):
        raise MailUnavailable
    mailbox(to)
    if host.lower() == "resend.com" or host.lower().endswith(".resend.com"):
        if not password:
            raise MailUnavailable
        async with httpx.AsyncClient(timeout=7) as client:
            response = await client.post(
                "https://api.resend.com/emails",
                headers={"Authorization": f"Bearer {password}"},
                json={"from": sender, "to": [to], "subject": subject, "text": body_text},
            )
            response.raise_for_status()
        return

    def smtp():
        msg = EmailMessage()
        msg["From"], msg["To"], msg["Subject"] = sender, to, subject
        msg.set_content(body_text)
        port = int(env.get("NOTIFICATION_EMAIL_SMTP_PORT", "587"))
        context = ssl.create_default_context()
        implicit = port in (465, 2465)
        server = (smtplib.SMTP_SSL(host, port, timeout=7, context=context) if implicit
                  else smtplib.SMTP(host, port, timeout=7))
        with server as connection:
            if not implicit:
                connection.starttls(context=context)
            if username:
                connection.login(username, password)
            if connection.send_message(msg):
                raise RuntimeError("Email rejected")

    await asyncio.to_thread(smtp)


async def post_webhook(url: str, address: str, text: str):
    # Connect to the validated IP once, retaining the hostname for TLS and HTTP.
    # Use the transport directly to avoid URL logging, redirects and proxy lookup.
    parsed = urlsplit(url)
    request = httpx.Request(
        "POST", httpx.URL(url).copy_with(host=address),
        headers={"Host": parsed.netloc}, json={"text": text},
        extensions={"sni_hostname": parsed.hostname,
                    "timeout": dict(connect=5, read=5, write=5, pool=5)},
    )
    async with httpx.AsyncHTTPTransport() as transport:
        response = await transport.handle_async_request(request)
        try:
            if not response.is_success:
                raise RuntimeError("Webhook rejected")
        finally:
            await response.aclose()
