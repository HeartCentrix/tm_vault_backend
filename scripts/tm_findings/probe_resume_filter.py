"""Read-only probe for CHAT_CAPTURE_RESUME: for each readable chat of PROBE_USER, list every message id
unfiltered ($orderby=createdDateTime desc), then for a few cut points X list `createdDateTime lt X` with the
same order, and check it equals exactly the unfiltered ids older than X, in the same order.
Prints counts and pass/fail only, never message content. Env: PROBE_TENANT_ID, PROBE_CLIENT_ID,
PROBE_CLIENT_SECRET, PROBE_USER_PREFIX."""
import os, sys, urllib.parse
sys.path.insert(0, os.path.dirname(__file__))
from probe_chat_export import token, get, G   # same folder

tok = token()
q = urllib.parse.quote(f"startswith(userPrincipalName,'{os.environ['PROBE_USER_PREFIX']}')")
st, us = get(f"{G}/users?$select=userPrincipalName&$filter={q}", tok)
user = us["value"][0]["userPrincipalName"]
st, chats = get(f"{G}/users/{urllib.parse.quote(user)}/chats?$top=50", tok)


def listing(cid, flt=None):
    params = {"$top": "50", "$orderby": "createdDateTime desc"}
    if flt:
        params["$filter"] = flt
    url = f"{G}/chats/{urllib.parse.quote(cid)}/messages?" + urllib.parse.urlencode(params)
    out = []
    while url:
        st, page = get(url, tok)
        if st != 200:
            return None, st, page.get("error")
        out += [(m["id"], m.get("createdDateTime")) for m in page.get("value", [])]
        url = page.get("@odata.nextLink")
    return out, 200, None


checked = passed = 0
for c in chats.get("value", []):
    full, st, err = listing(c["id"])
    if full is None or len(full) < 4:
        continue
    for frac in (0.25, 0.5, 0.9):
        cut = full[int(len(full) * frac)][1]
        got, st, err = listing(c["id"], f"createdDateTime lt {cut}")
        want = [m for m in full if m[1] < cut]
        checked += 1
        ok = got is not None and [m[0] for m in got] == [m[0] for m in want]
        passed += ok
        print(f"chat ..{c['id'][-10:]} n={len(full)} cut@{frac}: filtered={None if got is None else len(got)} "
              f"expected={len(want)} {'PASS' if ok else f'FAIL status={st} {err}'}")
print(f"checks {checked}, passed {passed}")
