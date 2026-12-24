"""The pictures and files of a OneNote page."""

from html.parser import HTMLParser
import re
from urllib.parse import urlsplit


def _graph_resource(url):
    target = urlsplit(url)
    return (target.scheme == "https" and target.netloc.lower() == "graph.microsoft.com"
            and "/onenote/resources/" in target.path.lower())


class PageResources(HTMLParser):
    """``types``: {address: content type} of the image and file tags."""

    def __init__(self, content: bytes):
        super().__init__(convert_charrefs=False)
        self.types = {}
        self.feed(content.decode("utf-8"))
        self.close()

    def handle_starttag(self, tag, attrs):
        if tag not in ("img", "object"):
            return
        fields = dict(attrs)
        full = fields.get("data-fullres-src") if tag == "img" else None
        url = full or fields.get("src" if tag == "img" else "data")
        if not url or not _graph_resource(url):
            return
        mime = fields.get("data-fullres-src-type" if full else "data-src-type") or fields.get("type") or ""
        self.types[url] = mime if re.fullmatch(r"[\w.+-]+/[\w.+-]+", mime, re.ASCII) else "application/octet-stream"
