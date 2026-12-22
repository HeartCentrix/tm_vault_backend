"""Round-trip complete Graph mail bodies and referenced images through the MIME parser."""
import base64
from email import policy
from email.parser import BytesParser

import pytest

from shared.mime_builder import AttachmentRef, build_eml, build_eml_streaming, build_nested_message_attachment

HTML = '<html><body style="color:blue"><img src="cid:logo@tm"><p>' + "नमस्ते &amp; café 🌤 " * 200 + "</p></body></html>"
FILE = bytes(range(256)) * 301
MAIL = {
    "subject": "Unicode ✉",
    "from": {"emailAddress": {"address": "from@example.invalid"}},
    "toRecipients": [{"emailAddress": {"address": "team@example.invalid"}}],
    "internetMessageHeaders": [{"name": "In-Reply-To", "value": "<parent@example.invalid>"}],
    "body": {"contentType": "html", "content": HTML},
}


def parse(raw):
    msg = BytesParser(policy=policy.default).parsebytes(raw)
    assert not any(part.defects for part in msg.walk())
    return msg


def check_inline(msg):
    html = msg.get_body(preferencelist=("html",))
    assert html.get_content().rstrip("\r\n") == HTML
    image, = [part for part in msg.walk() if part.get_content_type() == "image/png"]
    assert image.get_content_disposition() == "inline"
    assert image["Content-ID"] == "<logo@tm>"
    assert image.get_payload(decode=True) == FILE
    assert msg["In-Reply-To"] == "<parent@example.invalid>"
    assert any(part.get_content_type() == "multipart/related" for part in msg.walk())


def test_inline_graph_image_stays_related_in_archive_and_nested_mail():
    image = AttachmentRef("logo.png", "image/png", data_bytes=FILE, content_id="logo@tm", inline=True)
    check_inline(parse(build_eml(MAIL, [image])))
    nested = build_nested_message_attachment({**MAIL, "attachments": [{
        "name": "logo.png", "contentType": "image/png", "isInline": True, "contentId": "<logo@tm>",
        "contentBytes": base64.b64encode(FILE).decode(),
    }]})
    check_inline(parse(nested.data_bytes))


@pytest.mark.parametrize("stream", [True, False])
async def test_streaming_eml_preserves_utf8_html_cid_and_bytes_in_bounded_lines(stream):
    async def chunks():
        for start in range(0, len(FILE), 1301):
            yield FILE[start:start + 1301]

    payload = {"data_stream": chunks()} if stream else {"data_bytes": FILE}
    refs = [AttachmentRef("résumé.pdf", "application/pdf", data_bytes=b"pdf"),
            AttachmentRef("logo.png", "image/png", content_id="logo@tm", inline=True, **payload)]
    raw = b"".join([block async for block in build_eml_streaming(MAIL, refs)])
    msg = parse(raw)
    for leaf in msg.walk():
        if leaf["Content-Transfer-Encoding"] == "base64":
            assert max(map(len, leaf.get_payload().splitlines())) <= 76
    check_inline(msg)
    pdf, = [part for part in msg.walk() if part.get_content_type() == "application/pdf"]
    assert pdf.get_filename() == "résumé.pdf" and pdf.get_payload(decode=True) == b"pdf"


async def test_long_plain_text_keeps_tabs_unicode_and_literal_markup():
    body = "field\t<plain text> 中文\r\n" * 300
    mail = {**MAIL, "body": {"contentType": "text", "content": body}}
    raw = b"".join([chunk async for chunk in build_eml_streaming(mail, [])])
    assert parse(raw).get_body().get_payload(decode=True) == body.encode()
    assert max(map(len, raw.splitlines())) <= 998


@pytest.mark.parametrize("stream", [True, False])
async def test_forwarded_message_decodes_as_mail_not_encoded_text(stream):
    nested = build_nested_message_attachment(MAIL)
    if stream:
        data = b"".join([chunk async for chunk in build_eml_streaming(MAIL, [nested])])
    else:
        data = build_eml(MAIL, [nested])
    outer = parse(data)
    forwarded, = [part for part in outer.walk() if part.get_content_type() == "message/rfc822"]
    inner = forwarded.get_payload(0)
    assert inner["Subject"] == MAIL["subject"]
    assert inner.get_body(preferencelist=("html",)).get_content().rstrip("\r\n") == HTML
