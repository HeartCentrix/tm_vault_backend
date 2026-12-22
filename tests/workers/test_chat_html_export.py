"""Read back the generated HTML and follow its links inside the ZIP."""
import io
import json
import posixpath
import zipfile
from html.parser import HTMLParser
from urllib.parse import unquote, urlsplit

import pytest

from tests.workers.test_chat_catalogue_zip import normalizer, packager


class Document(HTMLParser):
    def __init__(self, content):
        super().__init__()
        self.links = []
        self.images = []
        self.text = []
        self.feed(content.decode())
        self.close()

    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        if tag == "img":
            self.images.append(fields.get("src"))
        if tag in ("link", "a") and "href" in fields:
            self.links.append(fields["href"])

    def handle_data(self, data):
        self.text.append(data)


def row(mid, body="", at="2026-03-02T12:00:00Z", **raw):
    return {"external_id": mid, "id": mid, "extra_data": {"raw": {
        "id": mid, "createdDateTime": at, "from": {"user": {"displayName": "Alex & Sam"}},
        "body": {"content": body, "contentType": "html"}, **raw,
    }}}


class Source:
    async def open(self, key):
        if key == "absent":
            raise FileNotFoundError(key)

        async def stream():
            yield key.encode()

        return stream(), "application/octet-stream", len(key.encode())


async def archive(rows, *, layout="single_thread", files=None, images=None, hosted_paths=None):
    out = io.BytesIO()
    messages = normalizer.normalize_messages(
        rows, layout=layout, attachments_by_msg={}, hosted_by_msg=hosted_paths or {},
    )
    package = packager.ThreadPackager(layout, "R&D #1%", "chats/R&D #1%", "HTML", Source())
    summary = await package.write(messages, attachment_map=files or {}, hosted_map=images or {}, out=out)
    with zipfile.ZipFile(out) as z:
        assert len(z.namelist()) == len(set(n.casefold() for n in z.namelist()))
        assert all(".." not in n.split("/") for n in z.namelist())
        return {name: z.read(name) for name in z.namelist()}, summary


def resolve(path, link):
    parts = urlsplit(link)
    assert not (parts.scheme or parts.netloc or parts.fragment or parts.query)
    return posixpath.normpath(posixpath.join(posixpath.dirname(path), unquote(parts.path)))


async def test_activity_and_transcript_use_utc_with_undated_rows():
    files, _ = await archive([
        row("unknown", "Undated", None),
        row("two", "Later", "2026-03-02T06:00:00"),
        row("one", "Earlier", "2026-03-02T10:30:00+05:30"),
        row("event", at="2026-03-02T07:00:00Z", messageType="systemEventMessage",
            eventDetail={"@odata.type": "#microsoft.graph.chatRenamedEventMessageDetail",
                         "chatDisplayName": "Research", "initiator": {"user": {"displayName": "Jo"}}}),
    ])
    text = "".join(Document(files["R&D #1%.html"]).text)
    assert text.index("Earlier") < text.index("Later") < text.index("Undated")
    assert "5:00 AM UTC" in text and "7:00 AM UTC" in text
    assert "Jo renamed chat" in text and "Research" in text
    activity = json.loads(files["_meta/activity.json"])
    assert activity["stats"]["date_range"] == ["2026-03-02T05:00:00Z", "2026-03-02T07:00:00Z"]
    assert activity["events"][0]["kind"] == "chat_renamed"


async def test_replies_mentions_reactions_and_deleted_parent():
    reply = row("reply", "My reply", replyToId="removed",
                mentions=[{"mentionText": "Research", "mentioned": {"user": None}}])
    legacy = row("legacy", "Legacy reply")
    legacy["extra_data"].update(thread_info={"reply_to_id": "first"},
                                reactions=[{"reaction_type": "heart", "user": {"display_name": "Pat"}}])
    files, _ = await archive([
        row("removed", "hidden old body", deletedDateTime="2026-04-05T12:00:00Z"),
        row("first", "Fish &amp; Chips"), reply, legacy,
    ])
    html = files["R&D #1%.html"].decode()
    assert "hidden old body" not in html and "This message was deleted" in html
    assert html.count('class="chat-reply-badge"') == 2
    assert "@Research" in html and "❤️" in html and 'title="Pat"' in html
    assert html.count("Fish &amp; Chips") == 2 and "&amp;amp;" not in html


@pytest.mark.parametrize("layout", ["single_thread", "per_message"])
async def test_every_local_link_reads_the_right_file(layout):
    ids = ["a:b", "a/b", ".."]
    atts = {mid: [{"name": "Résumé #1%20&.txt", "blob_path": mid}] for mid in ids}
    files, _ = await archive([row(mid, f"Body {n}") for n, mid in enumerate(ids)], layout=layout, files=atts)
    pages = {p: Document(data) for p, data in files.items() if p.endswith(".html")}
    assert len(pages) == (1 if layout == "single_thread" else 4)
    linked = []
    for path, doc in pages.items():
        for link in doc.links:
            target = resolve(path, link)
            assert target in files
            if target.endswith(".txt"):
                linked.append(files[target].decode())
    assert linked == ids
    if layout == "per_message":
        assert [resolve("index.html", url) for url in pages["index.html"].links if url.endswith(".html")] == [
            path for path in pages if path != "index.html"
        ]


@pytest.mark.parametrize("layout", ["single_thread", "per_message"])
async def test_only_captured_images_load_and_missing_images_have_a_visible_note(layout):
    body = """<p>Picture</p><IMG SRC='https://graph.microsoft.com/hostedContents/one%2Btwo/$value'>
        <img src="https://graph.microsoft.com/hostedContents/gone/$value">
        <img src='https://example.org/remote.jpg' alt='Other'>"""
    hosted = [{"hc_id": "one+two", "blob_path": "photo", "ext": ".png"},
              {"hc_id": "gone", "blob_path": "absent", "ext": ".png"}]
    prefix = "./attachments" if layout == "per_message" else "./R&D #1%-attachments"
    paths = [{"hc_id": h["hc_id"], "local_path": prefix + "/inline/" +
              packager._hosted_archive_key("one", h, thread_path="chats/R&D #1%") + ".png"} for h in hosted]
    files, summary = await archive([row("one", body)], layout=layout,
                                    images={"one": hosted}, hosted_paths={"one": paths})
    page, = [p for p in files if p.endswith(".html") and p != "index.html"]
    doc = Document(files[page])
    assert len(doc.images) == 1
    assert files[resolve(page, doc.images[0])] == b"photo"
    assert "Inline image unavailable" in "".join(doc.text)
    assert "remote.jpg" not in files[page].decode()
    assert summary["unavailable_attachment_count"] == 1


async def test_channel_subject_bot_and_extractable_unicode_attachment():
    post = row("post", "Announcement", subject="R&D <plan>",
               **{"from": {"application": {"displayName": "Release bot"}}})
    files, _ = await archive([post], files={"post": [
        {"name": "a\x00" + "文" * 110 + ".txt", "blob_path": "uploaded"},
    ]})
    page = "R&D #1%.html"
    doc = Document(files[page])
    text = "".join(doc.text)
    assert "Release bot" in text and "R&D <plan>" in text
    assert all(len(part.encode()) <= 255 for path in files for part in path.split("/"))
    assert any(files[resolve(page, link)] == b"uploaded" for link in doc.links)
