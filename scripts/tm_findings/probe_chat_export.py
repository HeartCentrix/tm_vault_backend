"""Read-only probe: does Teams export (getAllMessages) return chats that /chats/{id}/messages refuses (403)?

Prints only chat ids, counts, sender identity types and HTTP statuses -- never message text.
Credentials come from env vars only (nothing written to disk):
  PROBE_TENANT_ID, PROBE_CLIENT_ID, PROBE_CLIENT_SECRET, PROBE_USER (UPN or object id)
Optional: PROBE_DAYS (default 30), PROBE_CHAT_IDS (comma list of chat ids to check directly too)
"""
import json, os, sys, urllib.parse, urllib.request, urllib.error
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

G = "https://graph.microsoft.com/v1.0"


def token():
    body = urllib.parse.urlencode({
        "client_id": os.environ["PROBE_CLIENT_ID"], "client_secret": os.environ["PROBE_CLIENT_SECRET"],
        "scope": "https://graph.microsoft.com/.default", "grant_type": "client_credentials"}).encode()
    url = f"https://login.microsoftonline.com/{os.environ['PROBE_TENANT_ID']}/oauth2/v2.0/token"
    with urllib.request.urlopen(urllib.request.Request(url, body)) as r:
        return json.load(r)["access_token"]


def get(url, tok):
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {tok}"})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        try:
            err = json.load(e).get("error", {})
        except Exception:
            err = {}
        return e.code, {"error": f"{err.get('code')}: {err.get('message', '')[:120]}"}


def main():
    tok = token()
    st, org = get(f"{G}/organization?$select=verifiedDomains", tok)
    doms = [d["name"] for o in org.get("value", []) for d in o.get("verifiedDomains", [])] if st == 200 else [f"HTTP {st}"]
    print(f"tenant domains: {doms}")
    user = os.getenv("PROBE_USER")
    if not user:  # resolve from UPN prefix, e.g. PROBE_USER_PREFIX=amit.mishra@qfion
        q = urllib.parse.quote(f"startswith(userPrincipalName,'{os.environ['PROBE_USER_PREFIX']}')")
        st, us = get(f"{G}/users?$select=userPrincipalName&$filter={q}", tok)
        ups = [u["userPrincipalName"] for u in us.get("value", [])] if st == 200 else []
        print(f"user lookup HTTP {st}: {ups or us.get('error')}")
        if len(ups) != 1:
            return 1
        user = ups[0]
    since = (datetime.now(timezone.utc) - timedelta(days=int(os.getenv("PROBE_DAYS", "30")))).strftime("%Y-%m-%dT%H:%M:%SZ")
    until = (datetime.now(timezone.utc) + timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    url = (f"{G}/users/{urllib.parse.quote(user)}/chats/getAllMessages?$top=50&"
           + urllib.parse.urlencode({"$filter": f"lastModifiedDateTime gt {since} and lastModifiedDateTime lt {until}"}))
    rows, senders = Counter(), defaultdict(Counter)
    while url:
        st, page = get(url, tok)
        if st != 200:
            print(f"getAllMessages HTTP {st} {page.get('error')}")
            return 1
        for m in page.get("value", []):
            cid = m.get("chatId") or "(no chatId: channel/other)"
            rows[cid] += 1
            frm = (m.get("from") or {}).get("user") or {}
            kind = frm.get("userIdentityType") or ("app/system" if not frm else "unknown")
            if frm.get("tenantId"):
                kind += ":home" if frm["tenantId"] == os.environ["PROBE_TENANT_ID"] else ":OTHER-TENANT"
            senders[cid][kind] += 1
        url = page.get("@odata.nextLink")

    st, listing = get(f"{G}/users/{urllib.parse.quote(user)}/chats?$top=50", tok)
    listed = {c["id"] for c in listing.get("value", [])} if st == 200 else set()
    extra = [c.strip() for c in os.getenv("PROBE_CHAT_IDS", "").split(",") if c.strip()]

    print(f"user chats listed (first page): {len(listed)}  export chats since {since}: {len(rows)}")
    print("chatId | export_rows | sender types | direct /messages status")
    for cid in sorted(set(rows) | set(extra)):
        if cid.startswith("("):
            d = "-"
        else:
            st, body = get(f"{G}/chats/{urllib.parse.quote(cid)}/messages?$top=1", tok)
            d = str(st) if st == 200 else f"{st} {body.get('error')}"
        print(f"{cid} | {rows.get(cid, 0)} | {dict(senders.get(cid, {}))} | {d}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
