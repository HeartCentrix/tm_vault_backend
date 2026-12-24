"""Build Graph file metadata paths from links. Never issue the supplied URL."""
from __future__ import annotations

import base64
import json
import re
from urllib.parse import parse_qsl, quote, unquote, urlsplit
from uuid import UUID


def share_path(url: str) -> str:
    # Encode the web URL once. Escaped path bytes and the sharing query are significant.
    token = base64.urlsafe_b64encode(url.encode("utf-8")).decode("ascii").rstrip("=")
    return f"/shares/u!{token}/driveItem"


_EXTENSION = re.compile(r"\.[A-Za-z0-9]{1,8}$")


def hash_readings(url):
    """The links a file link with a raw "#" can mean, the likeliest first (at most three; any other link: itself).

    Teams hands out file names with the "#" as typed ("plan a#b.docx"), where a URL would begin an anchor
    ("plan.docx#page=2"), and nothing in the link tells the two apart: the whole text read as a name ("#" sent as
    %23), the same without a last anchor, and the text before the first "#". A reading that ends like a file goes
    first. The file is missing only when Microsoft says so for every reading."""
    if not isinstance(url, str) or "#" not in url:
        return [url]
    parts = url.strip(" ").split("#")
    if not re.match(r"[a-z]+://[^/?]+/", parts[0], re.I):
        return parts[:1]   # right behind the host: always an anchor
    readings = list(dict.fromkeys("%23".join(parts[:n]) for n in (len(parts), len(parts) - 1, 1)))
    files = {}
    for reading in readings:
        path, _, query = reading.partition("?")
        name = query if path.lower().endswith(".aspx") else path   # a viewer page names its file in the query
        if _EXTENSION.search(name):
            files[name] = reading   # the path already names the file: an anchor behind its query is dropped
    return [*files.values(), *(r for r in reversed(readings) if r not in files.values())]


_LINK_TYPE = r":[^/:]+:"   # the document type in /:x:/, /:fl:/ ...; whatever stands there


def _guid(value: str) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        canonical = str(UUID(value))
    except ValueError:
        return None
    return canonical if value.lower() in (canonical, "{" + canonical + "}") else None


def item_metadata_path(drive: str, key: str) -> str:
    # Graph accepts a SharePoint list item GUID but responds with the canonical
    # drive item ID. Expand its independent identity without losing downloadUrl.
    guid = _guid(key)
    if guid:
        return f"{drive}/items/{guid}?$expand=listItem($select=sharepointIds)"
    return f"{drive}/items/{quote(key, safe='')}"


def graph_file_path(url: str) -> str | None:
    """Reconstruct only recognized Graph file routes. No caller-supplied query or operation."""
    if not re.match(r"https://graph\.microsoft\.com(?::443)?/v1\.0/", url, re.I | re.ASCII):
        return None
    if re.search(r"[\x00-\x1f\x7f\\]", url):
        return None
    raw = urlsplit(url).path[len("/v1.0/"):]
    try:
        parts = [unquote(part, errors="strict") for part in raw.rstrip("/").split("/")]
    except UnicodeError:
        return None
    if any(part in ("", ".", "..") or re.search(r"[/\\\x00-\x1f\x7f]", part) for part in parts):
        return None
    if len(parts) < 2:
        return None
    kind, key, *tail = parts
    if kind == "shares" and tail in ([], ["driveItem"], ["driveItem", "content"]):
        if re.fullmatch(r"[us]![A-Za-z0-9_-]+", key):
            return f"/shares/{key}/driveItem"
        return None
    if kind == "drives":
        # With /root:/ paths, Graph batch can return the root folder (HTTP 200)
        # for b%21... even though the same path with b!... returns the file.
        drive = f"/drives/{quote(key, safe='!')}"
    elif kind in ("users", "groups", "sites") and tail[:1] == ["drive"]:
        drive = f"/{kind}/{quote(key, safe='')}/drive"
        tail = tail[1:]
    else:
        return None
    if len(tail) >= 2 and tail[0] == "items" and tail[2:] in ([], ["content"]):
        return item_metadata_path(drive, tail[1])
    if len(tail) >= 2 and tail[0] == "root:":
        path = tail[1:]
        if len(path) >= 2 and path[-1] == "content" and path[-2].endswith(":"):
            path = path[:-1]
        path[-1] = path[-1].removesuffix(":")
        if all(part not in ("", ".", "..") and ":" not in part for part in path):
            return drive + "/root:/" + "/".join(quote(part, safe="") for part in path)
    return None


def file_reference_path(url: str) -> str:
    link = url.strip(" ").partition("#")[0]
    return graph_file_path(link) or share_path(link)


def matches_file_reference(path: str, item: dict) -> bool:
    """Check any drive and item IDs supplied by the reference before using the bytes."""
    parts = path.partition("?")[0].split("/")
    if parts[1] == "shares":
        return True
    if parts[1] == "drives":
        parent = item.get("parentReference")
        if not isinstance(parent, dict) or parent.get("driveId") != unquote(parts[2]):
            return False
    offset = 3 if parts[1] == "drives" else 4
    if parts[offset] == "items":
        expected = unquote(parts[offset + 1])
        if item.get("id") == expected:
            return True
        guid = _guid(expected)
        linked = item.get("listItem")
        ids = linked.get("sharepointIds") if isinstance(linked, dict) else None
        return (guid is not None and isinstance(ids, dict)
                and _guid(ids.get("listItemUniqueId")) == guid
                and isinstance(item.get("file"), dict) and item.get("remoteItem") is None)
    name = item.get("name")
    return (isinstance(name, str) and name.casefold() == unquote(parts[-1]).casefold()
            and isinstance(item.get("file"), dict) and "folder" not in item and "root" not in item)


def embedded_share_url(path: str) -> str | None:
    """Recover a library path for a rejected URL-based share, never an HTTP target."""
    if not path.startswith("/shares/u!"):
        return None
    token = path.split("/")[2][2:]
    try:
        return base64.b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True).decode("utf-8")
    except ValueError:
        return None


def _viewer_target(prefix, query, keys, *, download_host=None):
    # parse_qsl decodes the selector once. A literal "%23" in a file name
    # must survive until the path is encoded for Graph.
    values = [(name.lower(), value) for name, value in parse_qsl(query, keep_blank_values=True, errors="strict")
              if name.lower() in keys]
    if len(values) != 1:
        raise ValueError("ambiguous file selector")
    selector, value = values[0]
    if selector in ("sourcedoc", "uniqueid") and (guid := _guid(value)):
        if len(prefix) == 2:
            return prefix, guid
        raise ValueError("document site missing")
    if selector == "uniqueid":
        raise ValueError("invalid document ID")
    if selector == "sourceurl" and value.lower().startswith("https://"):
        # A nested absolute URL has a separate level of path encoding. Never follow it.
        nested = urlsplit(value)
        if (nested.netloc.lower() not in (download_host, download_host + ":443")
                or nested.query or nested.fragment or re.search(r"[\x00-\x1f\x7f\\]", value)):
            raise ValueError("ambiguous download URL")
        parts = [unquote(part, errors="strict") for part in nested.path.split("/")[1:]]
    elif value.startswith("/"):
        parts = value.split("/")[1:]
    else:
        raise ValueError("unsupported viewer path")
    if (len(parts) < 4 or len(parts) <= len(prefix)
            or [part.lower() for part in parts[:len(prefix)]] != [part.lower() for part in prefix]):
        raise ValueError("file outside viewer scope")
    return parts, None


_VIEWER_KEYS = {"sourcedoc", "uniqueid", "id"}


def library_target(parsed) -> tuple[list[str], str | None]:
    """Resolve recognized SharePoint viewer references to a library path or a scoped GUID."""
    parts = [unquote(part, errors="strict") for part in parsed.path.split("/") if part]
    if len(parts) > 2 and re.fullmatch(_LINK_TYPE, parts[0]) and parts[1].lower() == "r":
        parts = parts[2:]
    path = [part.lower() for part in parts]
    guid = None
    if path[-2:] == ["forms", "allitems.aspx"]:
        parts, guid = _viewer_target(parts[:-2], parsed.query, {"id"})
    elif path[-3:] == ["_layouts", "15", "doc.aspx"]:
        parts, guid = _viewer_target(parts[:-3], parsed.query, {"sourcedoc"})
    elif path[-3:] == ["_layouts", "15", "download.aspx"]:
        parts, guid = _viewer_target(parts[:-3], parsed.query, {"sourceurl", "uniqueid"}, download_host=parsed.hostname)
    elif path == ["my"] or path[-3:] == ["_layouts", "15", "onedrive.aspx"]:
        parts, guid = _viewer_target(parts[:-3], parsed.query, {"id"})
    elif (path[-3:-1] == ["_layouts", "15"] and path[-1].endswith(".aspx")
          and any(key.lower() in _VIEWER_KEYS for key, _ in parse_qsl(parsed.query, keep_blank_values=True))):
        # Any other Office/Stream page (Doc2, WopiFrame, stream, xlviewer ...) names its file by a
        # selector; the page path itself is never a library file (TM 2026-12-21: no library matched).
        parts, guid = _viewer_target(parts[:-3], parsed.query, _VIEWER_KEYS)
    elif len(parts) < 4:
        return [], None
    if parts[0].lower() not in ("personal", "sites", "teams", "contentstorage"):   # the last: SharePoint Embedded
        return [], None
    if any(part in ("", ".", "..") or re.search(r"[/\\\x00-\x1f\x7f]", part) for part in parts):
        raise ValueError("invalid library path")
    return parts, guid


def is_sharing_link(parsed) -> bool:
    """An opaque SharePoint sharing link: a token, no file path (``/:x:/r/`` carries an ordinary library path)."""
    path = parsed.path.lower()
    return (parsed.hostname or "").endswith((".sharepoint.com", ".sharepoint.us")) and (
        path.endswith("/_layouts/15/guestaccess.aspx") or re.match(f"/{_LINK_TYPE}/(?!r/)", path) is not None)


def sharing_site(parsed) -> list[str] | None:
    """Path of the site an opaque sharing link names ([]: the root site), None when it cannot be read.

    Read by its shape, ``/:<type>:/<area>/<site path>/<token>``: SharePoint ignores the type (live 2026-12-22), so a
    new one must not hide the site. After ``/p/`` stands the owner's short name or their whole site name.
    Candidate site only. Never derive document identity from an opaque sharing token."""
    if not re.fullmatch(r"[a-z0-9-]+[.]sharepoint[.](?:com|us)", parsed.hostname or ""):
        return None
    parts = parsed.path.split("/")[1:]
    shares = [v for k, v in parse_qsl(parsed.query, keep_blank_values=True) if k.lower() == "share"]
    if [part.lower() for part in parts[-3:]] == ["_layouts", "15", "guestaccess.aspx"] and len(shares) == 1:
        site, token = parts[:-3], shares[0]
    elif len(parts) > 2 and re.fullmatch(_LINK_TYPE, parts[0]) and not shares:
        area = {"g": [], "s": ["sites"], "p": ["personal"], "t": ["teams"]}.get(parts[1].lower())
        if area is None:
            return None
        site, token = area + parts[2:-1], parts[-1]
    else:
        return None
    if (site and (len(site) < 2 or site[0].lower() not in {"personal", "sites", "teams", "contentstorage"})
            or not all(re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,190}", part) for part in site)
            or not re.fullmatch(r"[a-zA-Z0-9_-]{1,2048}", token)):
        return None
    return site


def container_of(path: str) -> str | None:
    """The site path of the embedded container (Loop) an address's path leads into, directly or as a sharing link, else None."""
    found = re.match(rf"(?:/{_LINK_TYPE}/[a-z])?(/contentstorage/[a-z0-9_][a-z0-9_.-]{{0,190}})(?:/|$)", unquote(path), re.I)
    return found[1] if found else None


_LOOP_APPS = {"loop.cloud.microsoft", "loop.microsoft.com"}
_SHAREPOINT = re.compile(r"[a-z0-9-]+[.]sharepoint[.](?:com|us)")


def _base64_text(value: str) -> str:
    value = value.replace("-", "+").replace("_", "/").replace(" ", "+")   # URL-safe, or a "+" read as a query's space
    if len(value) > 8192:
        raise ValueError("not a Loop address")
    return base64.b64decode(value + "=" * (-len(value) % 4), validate=True).decode("utf-8")


def loop_file(parsed) -> tuple[list[str], str] | None:
    """([area, site], drive item id) of the file a Loop link carries in its ``nav``, the base64 of s=<site path>&d=<drive>
    &f=<item>&c=... (live and documented 2026-12), else None. Text from a chat message: the address must be of SharePoint
    and name that very site itself, and the id is only ever asked for inside the site's own libraries."""
    if parsed.scheme != "https" or not _SHAREPOINT.fullmatch(parsed.netloc.lower()):
        return None
    try:
        nav, = [value for key, value in parse_qsl(parsed.query) if key == "nav"]
        fields = dict(parse_qsl(_base64_text(nav)))
        own = sharing_site(parsed) or [unquote(part, errors="strict") for part in parsed.path.split("/") if part]
    except ValueError:
        return None
    site, item = fields.get("s", ""), fields.get("f", "")
    if (len(own) != 2 or "/" + "/".join(own).lower() != site.lower() or not re.fullmatch(r"01[A-Z2-7]{32}", item)
            or not re.fullmatch(r"/(?:personal|sites|teams|contentstorage)/[a-z0-9_][a-z0-9_.-]{0,190}", site, re.I)):
        return None
    return own, item


def loop_app_target(url) -> str | None:
    """The SharePoint address inside the Loop app's own one, https://loop.cloud.microsoft/p/<base64 of {"u": address}>:
    what Graph gives as a .loop file's webUrl (live 2026-12-24). None: any other link, or one that names no file there."""
    try:
        parsed = urlsplit(url.strip(" ")) if isinstance(url, str) else None
        if parsed is None or parsed.scheme != "https" or parsed.netloc.lower() not in _LOOP_APPS or not parsed.path.startswith("/p/"):
            return None
        address = json.loads(_base64_text(unquote(parsed.path[3:])))["u"]
        if not isinstance(address, str) or not address.encode() or re.search(r"[\x00-\x20\x7f\\]", address) or not loop_file(urlsplit(address)):
            return None
    except (ValueError, TypeError, KeyError, RecursionError):   # whatever somebody typed behind /p/
        return None
    return address


def loop_card_link(payload) -> str | None:
    """The address of the file behind a Loop card, or None. The card's content is {"componentUrl": ...} (teams-messaging-overview),
    written by whoever sent it: only an address of SharePoint counts, or the Loop app's own around one."""
    if payload.get("contentType") != "application/vnd.microsoft.card.fluidEmbedCard":
        return None
    try:
        url = json.loads(payload.get("content"))["componentUrl"]
        if isinstance(url, str) and url.encode() and not re.search(r"[\x00-\x1f\x7f\\]", url):   # encode: a lone surrogate raises
            parsed = urlsplit(url)
            if (parsed.scheme == "https" and _SHAREPOINT.fullmatch(parsed.netloc.lower())) or loop_app_target(url):
                return url
    except (ValueError, TypeError, KeyError, RecursionError):
        pass
    return None


def sharing_guid(data: dict) -> str | None:
    if data.get("IsSharingLink") is True and type(data.get("ObjectType")) is int and data["ObjectType"] == 1:
        return _guid(data.get("ObjectUniqueId"))
    return None


def failed_library_link(path: str, status: int) -> str | None:
    """Only URL shares with an independently addressable library have a path fallback."""
    if status not in (400, 403, 404, 423):
        return None
    web = embedded_share_url(path)
    if not web:
        return None
    try:
        parsed = urlsplit(web)
        if (parsed.hostname or "").endswith((".sharepoint.com", ".sharepoint.us")) and library_target(parsed)[0]:
            return web
    except ValueError:
        pass
    return None
