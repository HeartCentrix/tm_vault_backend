"""Build Graph file metadata paths from links. Never issue the supplied URL."""
from __future__ import annotations

import base64
import re
from urllib.parse import quote, unquote, urlsplit


def share_path(url: str) -> str:
    # Encode the web URL once. Escaped path bytes and the sharing query are significant.
    token = base64.urlsafe_b64encode(url.encode("utf-8")).decode("ascii").rstrip("=")
    return f"/shares/u!{token}/driveItem"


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
        return f"{drive}/items/{quote(tail[1], safe='')}"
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
    parts = path.split("/")
    if parts[1] == "shares":
        return True
    if parts[1] == "drives":
        parent = item.get("parentReference")
        if not isinstance(parent, dict) or parent.get("driveId") != unquote(parts[2]):
            return False
    offset = 3 if parts[1] == "drives" else 4
    if parts[offset] == "items":
        return item.get("id") == unquote(parts[offset + 1])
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
