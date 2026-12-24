"""Which backend build runs, and does it have the fixes for chat cards, locked files, links and refused chats? The first page says it, and
the words below follow from it: "expected to settle with the next build" on the old build, what did settle and what is open on a new one.

Asked in this order: the code in the backup-worker pod (hashes of four files, read by the opt-in checks' own script), the image tags, what
the newest runs left in the database. Nothing of the code itself is kept."""

import json
import re

FILES = ("chat_capture.py", "chat_catalogue_entry.py", "chat_catalogue_identity.py", "archive_capture.py")
# First 12 digits of the git object of each file above. The backup worker is the same in the last two; they differ only in downloads.
KNOWN = {
    "731bba0e": ("ec4dd7d7d5e7", "a70bd2a87a89", "4b968ec0d91c", "f8ed9b6c8aaa"),
    "016ed26c": ("56ca23eee2da", "0c04041ccabe", "3fecc76f230e", "7079919778bd"),
    "4b24f41d": ("3853a9c3dd7c", "0c04041ccabe", "5de54a652e1d", "7079919778bd"),
    "de18e14b": ("3853a9c3dd7c", "0c04041ccabe", "5de54a652e1d", "7079919778bd"),
}
CHAT_FIXES = ("cards", "locked files", "links", "refused chats")
# fix, file, a name in the file that only a build with the fix has: works for a build that is none of the four too.
MARKS = (("cards", "chat_capture.py", "no_reference_url"), ("locked files", "chat_catalogue_identity.py", "onedrive_owner_left"),
         ("links", "chat_catalogue_identity.py", "sharepoint_page"), ("refused chats", "chat_catalogue_entry.py", "_refusal_detail"),
         ("archive folders Microsoft does not list are named", "archive_capture.py", "_NOTED_KIND"),
         ("archive over several mailboxes", "archive_capture.py", "open_from_main"))

SEEN = {}   # what the pod said: {"commits": [...], "fixes": {fix: bool}}


def note(raw):
    """Keep what an in-pod script said about the code it runs beside: hashes and yes/no only."""
    for line in (raw or b"").splitlines():
        if b'"kind": "code"' not in line:
            continue
        try:
            row = json.loads(line)
            blobs = tuple(str(row["blobs"].get(name)) for name in FILES)
            fixes = {name: row["marks"].get(name) is True for name, _, _ in MARKS}
        except (ValueError, KeyError, AttributeError, TypeError):
            return
        if "None" not in blobs:
            SEEN.update(commits=[c for c, known in KNOWN.items() if known == blobs], fixes=fixes)
        return


def tags(pods):
    """The known commits named in image tags of the TM Vault pods."""
    images = [c.get("image") or "" for p in ((pods or {}).get("pods") or {}).values() for c in (p.get("containers") or {}).values()]
    return sorted({commit for commit in KNOWN for image in images if re.search(r"(?<![0-9a-f])" + commit[:7], image.partition(":")[2])})


def found(pods, facts):
    """{commit, how, fixes, all_chat_fixes}. all_chat_fixes: True, False, or None when nothing tells."""
    named, recorded = tags(pods), ((facts or {}).get("build") or {}).get("chat_turns")
    if SEEN:
        commits = [c for c in SEEN["commits"] if c in named] or SEEN["commits"]
        fixes = SEEN["fixes"]
        return {"commit": " or ".join(commits) or "none of the known builds", "how": "the code in the backup-worker pod", "fixes": fixes,
                "all_chat_fixes": all(fixes[f] for f in CHAT_FIXES)}
    if len(named) == 1:
        return {"commit": named[0], "how": "the image tags", "fixes": None, "all_chat_fixes": named[0] != "731bba0e"}
    if recorded:
        return {"commit": "016ed26c or newer", "how": "what its chat runs keep in the database", "fixes": None, "all_chat_fixes": True}
    if recorded is False and any(r.get("chats") for r in ((facts.get("C_chat_cycles") or {}).get("cycles") or [])):
        return {"commit": "older than 016ed26c, most likely 731bba0e", "how": "what its chat runs keep in the database", "fixes": None, "all_chat_fixes": False}
    return {"commit": "unknown", "how": "no pod, image tag or finished chat run could tell", "fixes": None, "all_chat_fixes": None}


def lines(b):
    fixes, whole = b.get("fixes") or {}, b.get("all_chat_fixes")
    if whole is None:
        says = "Whether it has the fixes for cards, locked files, links and refused chats is not known. Read the chat list below as for a build without them."
    elif whole:
        says = "It HAS the fixes for cards, locked files, links and refused chats. Below: what has settled, and what is still open."
    else:
        missing = [f for f in CHAT_FIXES if not fixes.get(f)]
        says = "It does NOT have the fixes for %s. Below: what is open, and what the next build is expected to settle." % (
            "cards, locked files, links and refused chats" if len(missing) == len(CHAT_FIXES) else ", ".join(missing))
    spread = fixes.get("archive over several mailboxes")
    return ["Backend build found: %s (from %s)" % (b["commit"], b["how"]),
            says + ("" if spread is None else " The fix for archives over several mailboxes is %s." % ("in this build" if spread else "not in this build"))]
