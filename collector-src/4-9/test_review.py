"""Self-checks for the 4-9 parsers and redaction. Run: python3 -I test_review.py (from the source folder)."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import review, workers, incident

LEAKS = ("John", "Lucas", "jlucas", "contoso", "secretchat", "Budget", "Private", "hunter2", "10.1.2.3", "harbor.taylormorrison")


def check_scrub():
    cases = [
        'resource_progress type=USER_CHATS name="John Lucas" snapshot=9d1f0c2a-1111-2222-3333-444444444444 step=chat messages',
        "[GraphClient] contactFolders probe failed for John Lucas: HTTP 403",
        'HTTP Request: GET https://graph.microsoft.com/v1.0/users/jlucas@contoso.com/chats/19:secretchat_abc@thread.v2/messages "HTTP/1.1 403 Forbidden"',
        "OSError: [Errno 24] Too many open files: '/tmp/spool/Budget Q4.xlsx'",
        "upload to https://contoso.sharepoint.com/sites/Private/Shared%20Documents/x.docx failed from 10.1.2.3",
        'last_error="chat CHAT_ATTACHMENT: ChatGraphError status=None for John Lucas" token=eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzI1NiJ9abcdefgh',
        "pull from harbor.taylormorrison.com/library/x failed",
    ]
    for c in cases:
        out = review.scrub(c)
        assert not any(x in out for x in LEAKS), (c, out)
    assert "snapshot=u-" in review.scrub(cases[0])
    assert "graph.microsoft.com/v1.0/users/{id}/chats/{id}/messages" in review.scrub(cases[2])
    assert "OSError" in review.scrub(cases[3]) and "Too many open files" in review.scrub(cases[3])
    incident.MASK = False
    assert "12345678-aaaa-bbbb-cccc-1234567890ab" in review.scrub("request_id=12345678-aaaa-bbbb-cccc-1234567890ab")


def check_time():
    assert workers.zulu(b"2026-12-17T12:37:38.123456789-07:00 x") == "2026-12-17T19:37:38Z"
    assert workers.zulu(b"2026-12-17T19:37:38.123456789Z x") == "2026-12-17T19:37:38Z"
    assert workers.zulu(b"not a time") is None


def check_knobs():
    assert review.knob("CHAT_LINK_CHUNK_ROWS", "50000") == "50000"
    assert review.knob("DB_PASSWORD", "hunter2") == "set (value not shown)"
    assert review.knob("ONPREM_S3_ENDPOINT", "https://x") == "set (value not shown)"
    assert review.knob("ARCHIVE_BACKUP_ALLOWED_UPNS", "a@b.com") == "set (value not shown)"
    assert review.knob("CORS_ORIGINS", "https://x") is None


def check_parsers():
    logs = review.Logs(0)
    sid = "9d1f0c2a-1111-2222-3333-444444444444"
    lines = [
        "chat_turn_phases snapshot=%s chats=5225 captured=120 list_s=12.50 delta_s=30.10 link_s=600.20 capture_s=900.00 final_list_s=3.30 finish_s=1.10" % sid,
        "chat_db_busy snapshot=%s phase=chat_link_copy sqlstate=57014 elapsed_ms=5002" % sid,
        "chat_link_fallback snapshot=%s phase=copy sqlstate=57014 linked=500 left=4400" % sid,
        'resource_done type=USER_CHATS name="John Lucas" snapshot=%s status=PARTIAL items=1 bytes=2 duration_s=3 turns=4 throttle_waits=5 throttle_wait_s=6 errors=7 reason="x for John"' % sid,
        "Traceback (most recent call last):",
        '  File "main.py", line 1, in f',
        "OSError: [Errno 24] Too many open files",
    ]
    for n, text in enumerate(lines):
        logs.feed(("2026-12-17T19:%02d:00Z " % n + text + "\n").encode(), "2026-12-17T19:%02d:00Z" % n, "regular-1")
    out = json.loads(json.dumps(logs.out(), default=str))
    snap = review.anon(sid)
    assert out["chat_turn_phases_by_snapshot"][snap]["link_s"] == 600.2
    assert out["chat_db_busy"]["groups"][0]["sqlstate"] == "57014"
    assert out["results_from_logs"][snap]["status"] == "PARTIAL"
    assert out["exceptions"]["groups"][0]["exception"] == "OSError"
    assert out["families"]["open_files"]["count"] == 1
    assert "John" not in json.dumps(out)


for fn in (check_scrub, check_time, check_knobs, check_parsers):
    fn()
    print("ok", fn.__name__)
