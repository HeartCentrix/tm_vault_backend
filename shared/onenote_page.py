"""OneNote page resources shared by backup and restore."""

from html import escape, unescape
from html.parser import HTMLParser
import re
from urllib.parse import urlsplit

import httpx


def _graph_resource(url):
    target = urlsplit(url)
    return (target.scheme == "https" and target.netloc.lower() == "graph.microsoft.com"
            and "/onenote/resources/" in target.path.lower())


class PageResources(HTMLParser):
    """Find image and file tags without rewriting the surrounding page or text."""

    def __init__(self, content: bytes):
        super().__init__(convert_charrefs=False)
        self.document = content.decode("utf-8")
        self.offsets = [0] + [m.end() for m in re.finditer("\n", self.document)]
        self.tags = []
        self.types = {}
        self.feed(self.document)
        self.close()

    def handle_starttag(self, tag, attrs):
        if tag not in ("img", "object"):
            return
        fields = dict(attrs)
        attr = "src" if tag == "img" else "data"
        full = fields.get("data-fullres-src") if tag == "img" else None
        url = full or fields.get(attr)
        if not url or not _graph_resource(url):
            return
        mime = fields.get("data-fullres-src-type" if full else "data-src-type") or fields.get("type") or ""
        if not re.fullmatch(r"[\w.+-]+/[\w.+-]+", mime, re.ASCII):
            mime = "application/octet-stream"
        self.types[url] = mime
        line, col = self.getpos()
        start = self.offsets[line - 1] + col
        self.tags.append((start, start + len(self.get_starttag_text()), tag, attrs, attr, url))

    def presentation(self, names):
        chunks, cursor = [], 0
        for start, end, tag, attrs, attr, url in self.tags:
            chunks.append(self.document[cursor:start])
            kept = [(k, v) for k, v in attrs if k not in (attr, "data-fullres-src", "data-fullres-src-type")]
            kept.append((attr, "name:" + names[url]))
            attributes = "".join(f' {k}="{escape(v or "", quote=True)}"' for k, v in kept)
            close = "/>" if self.document[start:end].endswith("/>") else ">"
            chunks.append(f"<{tag}{attributes}{close}")
            cursor = end
        chunks.append(self.document[cursor:])
        return "".join(chunks).encode()


async def page_request(content, resources, load):
    """Return raw HTML or Graph's Presentation plus at most five binary parts."""
    page = PageResources(content)
    if not page.types:
        return content, "text/html"
    if len(page.types) > 5:
        raise ValueError("OneNote page exceeds the five binary part limit")
    by_url = {}
    for row in resources:
        url = (row.extra_data or {}).get("sourceUrl")
        if url:
            by_url[url] = row
            by_url.setdefault(unescape(url), row)
    names = {url: f"resource{n}" for n, url in enumerate(page.types)}
    presentation = page.presentation(names)
    files = [("Presentation", (None, presentation, "text/html"))]
    total = len(presentation)
    for url, mime in page.types.items():
        item = by_url.get(url)
        if item is None:
            raise ValueError("Missing saved OneNote page resource")
        if total + (getattr(item, "content_size", 0) or 0) > 4 * 1024 * 1024:
            raise ValueError("OneNote page exceeds the Graph request size limit")
        binary = await load(item)
        if binary is None:
            raise ValueError("Unreadable OneNote page resource")
        total += len(binary)
        if total > 4 * 1024 * 1024:
            raise ValueError("OneNote page exceeds the Graph request size limit")
        files.append((names[url], (None, binary, mime)))
    # Use httpx's encoder and preserve the exact body across retries.
    request = httpx.Request("POST", "https://graph.microsoft.com", files=files)
    body = request.read()
    if len(body) > 4 * 1024 * 1024:
        raise ValueError("OneNote page exceeds the Graph request size limit")
    return body, request.headers["content-type"]
