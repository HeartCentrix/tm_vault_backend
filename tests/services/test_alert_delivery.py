from unittest.mock import MagicMock

import httpx
import pytest

from shared import notification_delivery as adapter


@pytest.mark.parametrize("status", [202, 302, 500])
async def test_connects_once_to_checked_address_without_redirects(status, monkeypatch):
    seen = []

    async def handle(self, request):
        seen.append(request)
        return httpx.Response(status, headers={"Location": "https://elsewhere.invalid"})

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", handle)
    delivery = adapter.post_webhook("https://hooks.example.invalid:444/token?key=test", "1.1.1.1", "check")
    if status == 202:
        await delivery
    else:
        with pytest.raises(RuntimeError, match="Webhook rejected"):
            await delivery
    request, = seen
    assert request.url.host == "1.1.1.1"
    assert request.url.raw_path == b"/token?key=test"
    assert request.headers["Host"] == "hooks.example.invalid:444"
    assert request.extensions["sni_hostname"] == "hooks.example.invalid"


async def test_smtp_is_opt_in_and_uses_tls(monkeypatch):
    smtp = MagicMock()
    monkeypatch.setattr(adapter.smtplib, "SMTP", smtp)
    monkeypatch.setenv("NOTIFICATION_EMAIL_ENABLED", "false")
    message = dict(to="user@example.invalid", subject="Test", body_text="hello")
    with pytest.raises(adapter.MailUnavailable):
        await adapter.send_email(**message)
    smtp.assert_not_called()
    for key, value in dict(ENABLED="true", SMTP_HOST="mail.invalid", SMTP_USERNAME="demo",
                           SMTP_PASSWORD="test", SMTP_PORT="587", FROM="qa@example.invalid").items():
        monkeypatch.setenv("NOTIFICATION_EMAIL_" + key, value)
    server = smtp.return_value.__enter__.return_value
    server.send_message.return_value = {}
    await adapter.send_email(**message)
    assert [call[0] for call in server.method_calls] == ["starttls", "login", "send_message"]
    assert server.send_message.call_args.args[0]["To"] == message["to"]


async def test_resend_rejection(monkeypatch):
    monkeypatch.setenv("NOTIFICATION_EMAIL_ENABLED", "true")
    monkeypatch.setenv("NOTIFICATION_EMAIL_SMTP_HOST", "smtp.resend.com")
    monkeypatch.setenv("NOTIFICATION_EMAIL_SMTP_PASSWORD", "test")
    monkeypatch.setenv("NOTIFICATION_EMAIL_FROM", "qa@example.invalid")

    async def post(client, url, **kwargs):
        assert url == "https://api.resend.com/emails"
        assert kwargs["json"]["to"] == ["user@example.invalid"]
        return httpx.Response(503, request=httpx.Request("POST", url))

    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    with pytest.raises(httpx.HTTPStatusError):
        await adapter.send_email(to="user@example.invalid", subject="Test", body_text="check")
