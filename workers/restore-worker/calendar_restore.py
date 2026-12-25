"""Calendar payload preparation and recurrence-aware ICS and CSV export."""
from datetime import datetime, timezone
import re
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


def _html_escape(value: Any) -> str:
    """Minimal HTML escape for calendar provenance banners.
    We only ship four chars into rendered HTML (name, email, subject,
    timestamp) so avoid pulling in the stdlib html module for this."""
    if value is None:
        return ""
    return (
        str(value)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


# Event fields Graph rejects (server-set or identity-bound) plus two
# fields afi-style restores move from the event envelope into the body:
# `attendees` (so Graph doesn't send meeting invitations to every
# original attendee on restore) and `organizer` (which Graph overrides
# with the target mailbox user — keeping it in the payload triggers
# 403 "ErrorAccessDenied" when the original organizer is someone else).
_EVENT_STRIP_FIELDS = {
    # server-minted / server-managed
    "id", "createdDateTime", "lastModifiedDateTime", "changeKey",
    "iCalUId", "webLink", "onlineMeeting", "transactionId",
    "@odata.etag", "@odata.context",
    # identity-bound — owned by the target user after restore
    "organizer", "isOrganizer", "responseStatus",
    # series relationship — only valid on the original series
    "seriesMasterId", "occurrenceId", "cancelledOccurrences",
    # attendees go into the body banner (afi-parity: no invite storm)
    "attendees",
}


def _afi_transform_event_for_restore(
    raw_event: Dict[str, Any],
    restored_by: str = "TMvault",
) -> Dict[str, Any]:
    """Return a Graph-accepted event payload with a provenance banner
    prepended to ``body.content``.

    Microsoft Graph forces the target mailbox user to be the organizer
    of events created in their own calendar — there is no scope,
    delegate flag, or header that overrides this. Every M365 backup
    vendor (afi.ai, Druva, Spanning, Keepit) handles the round-trip the
    same way: strip the identity-bound fields, strip the attendee list
    (so Graph doesn't silently send meeting invitations to everyone on
    the original invite), and document the original context in the
    event body so the restored row is readable-back.

    This helper reproduces afi.ai's transformation step-for-step:

    * ``organizer`` / ``isOrganizer`` / ``responseStatus`` removed.
    * ``attendees`` removed and re-rendered as a plain-text list inside
      a styled HTML banner at the top of ``body.content``.
    * Server-set fields (``id``, ``iCalUId``, timestamps, etc.)
      removed so Graph re-mints them.
    * ``body.content`` is transformed in place — the result is always
      HTML (contentType="html") because the banner uses markup.
    """
    cleaned: Dict[str, Any] = {}
    for k, v in (raw_event or {}).items():
        if k in _EVENT_STRIP_FIELDS:
            continue
        cleaned[k] = v

    # Compose the banner from the fields we stripped.
    organizer = ((raw_event or {}).get("organizer") or {}).get("emailAddress") or {}
    organizer_name = organizer.get("name") or ""
    organizer_addr = organizer.get("address") or ""
    attendees = (raw_event or {}).get("attendees") or []
    restored_at = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")

    parts: List[str] = [
        '<div style="background:#fff3cd;border-left:4px solid #f0b429;'
        'padding:10px 12px;margin-bottom:10px;font-family:Segoe UI,Arial,'
        'sans-serif;font-size:13px;color:#5a4b00;">'
        f'<div style="font-weight:600;margin-bottom:4px;">'
        f'Restored from {_html_escape(restored_by)} backup'
        '</div>'
    ]
    if organizer_name or organizer_addr:
        parts.append(
            '<div>Originally organized by <strong>'
            f'{_html_escape(organizer_name) or _html_escape(organizer_addr)}'
            '</strong>'
            + (f' &lt;{_html_escape(organizer_addr)}&gt;' if organizer_addr else '')
            + '</div>'
        )
    if attendees:
        rendered_attendees = []
        for a in attendees:
            if not isinstance(a, dict):
                continue
            ea = (a.get("emailAddress") or {})
            name = ea.get("name") or ""
            addr = ea.get("address") or ""
            atype = (a.get("type") or "").lower()  # required | optional | resource
            status = ((a.get("status") or {}).get("response") or "").lower()
            label = f'{_html_escape(name)}' if name else f'{_html_escape(addr)}'
            if addr and name:
                label += f' &lt;{_html_escape(addr)}&gt;'
            meta_bits = []
            if atype and atype != "required":
                meta_bits.append(_html_escape(atype))
            if status and status not in ("none", "notresponded"):
                meta_bits.append(_html_escape(status))
            if meta_bits:
                label += f' <span style="color:#8a6d3b;">({", ".join(meta_bits)})</span>'
            rendered_attendees.append(f'<li>{label}</li>')
        if rendered_attendees:
            parts.append(
                '<div style="margin-top:6px;">Original attendees:</div>'
                '<ul style="margin:4px 0 0 18px;padding:0;">'
                + "".join(rendered_attendees)
                + '</ul>'
            )
    parts.append(
        f'<div style="margin-top:6px;color:#8a6d3b;">Restored {restored_at}. '
        'The target mailbox is now the organizer of this restored copy '
        '(Microsoft Graph constraint).</div>'
    )
    parts.append('</div>')
    banner = "".join(parts)

    original_body = cleaned.get("body") or {}
    if not isinstance(original_body, dict):
        original_body = {}
    original_content = original_body.get("content") or ""
    original_type = (original_body.get("contentType") or "html").lower()
    if original_type == "text":
        # Wrap plain text in <pre> so the banner + original text render
        # consistently in HTML-only Outlook clients.
        original_content_html = f'<pre style="white-space:pre-wrap;">{_html_escape(original_content)}</pre>'
    else:
        original_content_html = original_content
    cleaned["body"] = {
        "contentType": "html",
        "content": banner + original_content_html,
    }
    return cleaned


def _ics_escape(value: str) -> str:
    """Escape commas, semicolons, and newlines per RFC 5545 section 3.3.11."""
    if value is None:
        return ""
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace("\n", "\\n")
        .replace("\r", "")
        .replace(",", "\\,")
        .replace(";", "\\;")
    )


def _ics_datetime(raw: dict) -> str:
    """Graph event start/end payloads look like:
       {'dateTime': '2026-04-19T10:00:00.0000000', 'timeZone': 'UTC'}
    Convert to RFC 5545 form: 20260419T100000Z (if UTC) or the local
    form plus TZID param when timeZone is present."""
    from datetime import datetime
    dt_str = (raw or {}).get("dateTime") or ""
    tz = ((raw or {}).get("timeZone") or "").strip()
    if not dt_str:
        return ""
    # Graph sometimes includes 7-digit fractional seconds — trim to 6.
    if "." in dt_str:
        head, tail = dt_str.split(".", 1)
        tail = tail[:6]
        dt_str = f"{head}.{tail}"
    try:
        dt = datetime.fromisoformat(dt_str)
    except ValueError:
        return dt_str
    compact = dt.strftime("%Y%m%dT%H%M%S")
    if tz.lower() in ("utc", "coordinated universal time", "gmt"):
        return compact + "Z"
    return compact  # consumers interpret per the TZID param on DTSTART


def _series_children_restored_by_master(items, raw_of):
    """Ids of occurrence/exception CALENDAR_EVENT rows whose series master is restored with them.
    The master carries the recurrence and recreates the whole series, so posting its children as
    well would duplicate every meeting (the PST writer already skips children)."""
    masters = {it.external_id for it in items
               if it.item_type == "CALENDAR_EVENT" and (raw_of(it) or {}).get("type") == "seriesMaster"}
    return {it.id for it in items
            if it.item_type == "CALENDAR_EVENT" and (raw_of(it) or {}).get("seriesMasterId") in masters}


def _all_day_in_series_zone(series: dict, payload: dict) -> dict:
    """``payload`` of an all-day series, or of an all-day day of it, with its midnights in the time zone the series repeats
    in. Microsoft answers them as midnight UTC; sent back like that with another zone in the recurrence, every day of the
    series became two or three days long (real tenant, 2026-12-24)."""
    zone = ((series.get("recurrence") or {}).get("range") or {}).get("recurrenceTimeZone")
    if not zone or "://" in zone or not payload.get("isAllDay"):    # tzone://...: a zone only Outlook knows
        return payload
    return {**payload, **{k: {**payload[k], "timeZone": zone} for k in ("start", "end") if payload.get(k)}}


# A time zone somebody made himself. Microsoft hands it out like this and refuses it back (400, real tenant 2026-12-25).
_LOST_ZONE = "tzone://Microsoft/Custom"

# Windows' names (Microsoft 365 uses them) of the zones that changed their clock at any time since 2015, after Unicode's
# windowsZones list. Present names only: the image has no zone files for old ones (Europe/Kiev).
_CLOCK_CHANGING_ZONES = {
    "AUS Eastern Standard Time": "Australia/Sydney", "Alaskan Standard Time": "America/Anchorage", "Alberta Standard Time": "America/Edmonton",
    "Aleutian Standard Time": "America/Adak", "Altai Standard Time": "Asia/Barnaul", "Astrakhan Standard Time": "Europe/Astrakhan",
    "Atlantic Standard Time": "America/Halifax", "Azerbaijan Standard Time": "Asia/Baku", "Azores Standard Time": "Atlantic/Azores",
    "British Columbia Standard Time": "America/Vancouver", "Cen. Australia Standard Time": "Australia/Adelaide",
    "Central Brazilian Standard Time": "America/Cuiaba", "Central Europe Standard Time": "Europe/Budapest",
    "Central European Standard Time": "Europe/Warsaw", "Central Standard Time": "America/Chicago",
    "Central Standard Time (Mexico)": "America/Mexico_City", "Chatham Islands Standard Time": "Pacific/Chatham",
    "Cuba Standard Time": "America/Havana", "E. Europe Standard Time": "Europe/Chisinau", "E. South America Standard Time": "America/Sao_Paulo",
    "Easter Island Standard Time": "Pacific/Easter", "Eastern Standard Time": "America/New_York", "Eastern Standard Time (Mexico)": "America/Cancun",
    "Egypt Standard Time": "Africa/Cairo", "FLE Standard Time": "Europe/Kyiv", "Fiji Standard Time": "Pacific/Fiji",
    "GMT Standard Time": "Europe/London", "GTB Standard Time": "Europe/Bucharest", "Greenland Standard Time": "America/Nuuk",
    "Haiti Standard Time": "America/Port-au-Prince", "Iran Standard Time": "Asia/Tehran", "Israel Standard Time": "Asia/Jerusalem",
    "Jordan Standard Time": "Asia/Amman", "Lord Howe Standard Time": "Australia/Lord_Howe", "Magadan Standard Time": "Asia/Magadan",
    "Magallanes Standard Time": "America/Punta_Arenas", "Manitoba Standard Time": "America/Winnipeg", "Middle East Standard Time": "Asia/Beirut",
    "Montevideo Standard Time": "America/Montevideo", "Morocco Standard Time": "Africa/Casablanca", "Mountain Standard Time": "America/Denver",
    "Mountain Standard Time (Mexico)": "America/Mazatlan", "N. Central Asia Standard Time": "Asia/Novosibirsk",
    "Namibia Standard Time": "Africa/Windhoek", "New Zealand Standard Time": "Pacific/Auckland", "Newfoundland Standard Time": "America/St_Johns",
    "Norfolk Standard Time": "Pacific/Norfolk", "North Korea Standard Time": "Asia/Pyongyang", "Pacific SA Standard Time": "America/Santiago",
    "Pacific Standard Time": "America/Los_Angeles", "Pacific Standard Time (Mexico)": "America/Tijuana", "Paraguay Standard Time": "America/Asuncion",
    "Qyzylorda Standard Time": "Asia/Qyzylorda", "Romance Standard Time": "Europe/Paris", "Saint Pierre Standard Time": "America/Miquelon",
    "Sakhalin Standard Time": "Asia/Sakhalin", "Samoa Standard Time": "Pacific/Apia", "Sao Tome Standard Time": "Africa/Sao_Tome",
    "Saratov Standard Time": "Europe/Saratov", "South Sudan Standard Time": "Africa/Juba", "Sudan Standard Time": "Africa/Khartoum",
    "Syria Standard Time": "Asia/Damascus", "Tasmania Standard Time": "Australia/Hobart", "Tomsk Standard Time": "Asia/Tomsk",
    "Tonga Standard Time": "Pacific/Tongatapu", "Transbaikal Standard Time": "Asia/Chita", "Turkey Standard Time": "Europe/Istanbul",
    "Turks And Caicos Standard Time": "America/Grand_Turk", "US Eastern Standard Time": "America/Indiana/Indianapolis",
    "Ulaanbaatar Standard Time": "Asia/Ulaanbaatar", "Venezuela Standard Time": "America/Caracas", "Volgograd Standard Time": "Europe/Volgograd",
    "W. Europe Standard Time": "Europe/Berlin", "W. Mongolia Standard Time": "Asia/Hovd", "West Bank Standard Time": "Asia/Hebron",
    "Yukon Standard Time": "America/Whitehorse",
}


def _series_zone(event: dict) -> str:
    return ((event.get("recurrence") or {}).get("range") or {}).get("recurrenceTimeZone") or ""


def _zone_that_fits(series: dict, starts: List[dict], zones: List[str]) -> Optional[str]:
    """The first of ``zones`` (Windows names) that explains the days of a series whose own zone is lost: on its first day's
    date, every day at the same time of day, also right before and after a clock change. Without a clock change between
    its days nothing tells the zones apart: None."""
    starts = [series.get("start"), *starts]
    if not all(at and at.get("dateTime") and at.get("timeZone") == "UTC" for at in starts):     # Microsoft's answer to the backup
        return None
    days = [datetime.fromisoformat(at["dateTime"][:19]).replace(tzinfo=timezone.utc) for at in starts]
    for name in zones:
        try:
            zone = ZoneInfo(_CLOCK_CHANGING_ZONES.get(name, name))
        except (ZoneInfoNotFoundError, ValueError, OSError):     # not in the list, or no zone data on this machine
            continue
        local = [day.astimezone(zone) for day in sorted(days)]
        if (len({day.time() for day in local}) == 1 and str(days[0].astimezone(zone).date()) == series["recurrence"]["range"].get("startDate")
                and any(a.utcoffset() != b.utcoffset() and (b - a).days <= 14 for a, b in zip(local, local[1:]))):
            return name
    return None


def _occurrence_day(event: dict) -> Optional[str]:
    """The date a day of a series was first planned for, however it was moved: the end of its occurrenceId."""
    found = re.fullmatch(r"OID\..+\.(\d{4}-\d\d-\d\d)", event.get("occurrenceId") or "", re.S)
    return found[1] if found else None


# What a changed day can have of its own. Attendees are left out as for every restored event: they would be invited.
_CHANGED_DAY_FIELDS = ("subject", "body", "location", "locations", "isAllDay", "showAs", "importance", "sensitivity",
                       "categories", "isReminderOn", "reminderMinutesBeforeStart")


def _changed_day_payload(day: dict, series: dict) -> dict:
    """The PATCH that makes an occurrence of the restored series the changed ``day`` of the backup."""
    payload = _all_day_in_series_zone(series, _afi_transform_event_for_restore(day))
    changes = {k: payload[k] for k in _CHANGED_DAY_FIELDS if k in day and day[k] != series.get(k)}
    if "body" in day and any(day.get(k) != series.get(k) for k in ("attendees", "organizer")):
        changes["body"] = payload["body"]   # its text names who was invited to this day
    return {**changes, "start": payload["start"], "end": payload["end"]}


def _ics_recurrence_rule(event: dict, start_ics: str, start_tz: str) -> Optional[str]:
    """Convert a Graph series pattern and range to one iCalendar recurrence rule."""
    if not start_ics:
        return None
    recurrence = event.get("recurrence") or {}
    pattern = recurrence.get("pattern") or {}
    date_range = recurrence.get("range") or {}
    pattern_type = pattern.get("type")
    frequency = {
        "daily": "DAILY",
        "weekly": "WEEKLY",
        "absoluteMonthly": "MONTHLY",
        "relativeMonthly": "MONTHLY",
        "absoluteYearly": "YEARLY",
        "relativeYearly": "YEARLY",
    }.get(pattern_type)
    interval = pattern.get("interval", 1)
    if not frequency or not isinstance(interval, int) or interval < 1:
        return None

    parts = [f"FREQ={frequency}", f"INTERVAL={interval}"]
    weekdays = dict(zip(
        ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"),
        ("MO", "TU", "WE", "TH", "FR", "SA", "SU"),
    ))
    if pattern_type in ("weekly", "relativeMonthly", "relativeYearly"):
        days = [weekdays.get(day.lower()) for day in pattern.get("daysOfWeek") or []]
        if not days or not all(days):
            return None
        parts.append("BYDAY=" + ",".join(days))
    if pattern_type == "weekly":
        first = (pattern.get("firstDayOfWeek") or "sunday").lower()
        parts.append(f"WKST={weekdays.get(first, 'SU')}")
    elif pattern_type in ("relativeMonthly", "relativeYearly"):
        index = {"first": 1, "second": 2, "third": 3, "fourth": 4, "last": -1}
        position = index.get(pattern.get("index") or "first")
        if position is None:
            return None
        parts.append(f"BYSETPOS={position}")
    elif pattern_type in ("absoluteMonthly", "absoluteYearly"):
        day = pattern.get("dayOfMonth")
        if not isinstance(day, int) or not 1 <= day <= 31:
            return None
        parts.append(f"BYMONTHDAY={day}")
    if frequency == "YEARLY":
        month = pattern.get("month")
        if not isinstance(month, int) or not 1 <= month <= 12:
            return None
        parts.append(f"BYMONTH={month}")

    range_type = date_range.get("type")
    if range_type == "numbered":
        count = date_range.get("numberOfOccurrences")
        if not isinstance(count, int) or count < 1:
            return None
        parts.append(f"COUNT={count}")
    elif range_type == "endDate":
        from datetime import datetime, time, timezone
        from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

        try:
            last_day = datetime.combine(datetime.strptime(date_range["endDate"], "%Y-%m-%d"), time(23, 59, 59))
        except (KeyError, TypeError, ValueError):
            return None
        zone_name = date_range.get("recurrenceTimeZone") or start_tz
        if event.get("isAllDay"):
            parts.append(last_day.strftime("UNTIL=%Y%m%d"))
        elif not start_tz and not start_ics.endswith("Z"):
            parts.append(last_day.strftime("UNTIL=%Y%m%dT%H%M%S"))
        else:
            try:
                zone = timezone.utc if zone_name.lower() in {
                    "", "utc", "gmt", "coordinated universal time",
                } else ZoneInfo(zone_name)
            except (ZoneInfoNotFoundError, ValueError):
                # Graph can supply a Windows zone or a tzone:// URI. COUNT preserves the inclusive
                # wall-date boundary without guessing that zone's UTC offset.
                from dateutil.rrule import rrulestr

                try:
                    first_day = datetime.strptime(date_range["startDate"], "%Y-%m-%d")
                    local_until = last_day.strftime("UNTIL=%Y%m%dT%H%M%S")
                    count = rrulestr(";".join([*parts, local_until]), dtstart=first_day).count()
                except (KeyError, TypeError, ValueError):
                    return None
                if not count:
                    return None
                parts.append(f"COUNT={count}")
            else:
                until = last_day.replace(tzinfo=zone).astimezone(timezone.utc)
                parts.append(until.strftime("UNTIL=%Y%m%dT%H%M%SZ"))
    elif range_type != "noEnd":
        return None
    return "RRULE:" + ";".join(parts)


def _calendar_cancelled_dates(event: dict):
    """Read recurrence wall dates from the captured master's occurrence IDs."""
    from datetime import date

    ids = event.get("cancelledOccurrences")
    if not isinstance(ids, list):
        return None
    if not ids:
        return []
    master_id = event.get("id")
    if not isinstance(master_id, str) or not master_id:
        return None
    prefix = f"OID.{master_id}."
    dates = []
    for occurrence in ids:
        if not isinstance(occurrence, str) or not occurrence.startswith(prefix):
            return None
        suffix = occurrence[len(prefix):]
        try:
            day = date.fromisoformat(suffix)
        except ValueError:
            return None
        if day.isoformat() != suffix:
            return None
        dates.append(day)
    return dates


def _ics_cancelled_occurrences(event: dict, start_ics: str, start_tz: str):
    """Return EXDATE lines only when captured exclusions are complete and representable."""
    days = _calendar_cancelled_dates(event)
    if days is None:
        return None
    # The RRULE repeats DTSTART's wall time, and an OID date belongs to the
    # recurrence zone. A UTC-projected start of a series kept in another zone
    # would drift by an hour across DST, so only expand when the zones match.
    range_zone = (((event.get("recurrence") or {}).get("range") or {}).get("recurrenceTimeZone")
                  or event.get("originalStartTimeZone") or start_tz)
    utc_zones = {"utc", "gmt", "coordinated universal time"}
    if not isinstance(range_zone, str):
        return None
    start_zone, series_zone = start_tz.lower(), range_zone.strip().lower()
    if not start_zone or (start_zone != series_zone and not {start_zone, series_zone} <= utc_zones):
        return None
    if not re.fullmatch(r"\d{8}T\d{6}Z?", start_ics):
        return None

    dates = []
    for day in days:
        if event.get("isAllDay"):
            dates.append(day.strftime("EXDATE;VALUE=DATE:%Y%m%d"))
        else:
            param = "" if start_ics.endswith("Z") else f";TZID={_ics_escape(start_tz)}"
            dates.append(f"EXDATE{param}:{day:%Y%m%d}{start_ics[8:]}")
    return dates


def _ics_moved_exclusion(event: dict, master: dict):
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

    original = event.get("originalStart")
    if not isinstance(original, str):
        return None
    original = _ics_datetime({"dateTime": original, "timeZone": "UTC"})
    if not re.fullmatch(r"\d{8}T\d{6}Z", original):
        return None
    if not master.get("isAllDay"):
        return f"EXDATE:{original}"
    zone_name = (master["start"].get("timeZone") or "").strip()
    try:
        zone = timezone.utc if zone_name.lower() in {"utc", "gmt", "coordinated universal time"} else ZoneInfo(zone_name)
        day = datetime.strptime(original, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).astimezone(zone)
        return day.strftime("EXDATE;VALUE=DATE:%Y%m%d")
    except (ZoneInfoNotFoundError, ValueError):
        return None


def _ics_series_members(items, raw_of):
    """Ordinary occurrences covered by an exported series, and moved originals to exclude."""
    calendar_items = []
    for item in items:
        if item.item_type == "CALENDAR_EVENT":
            event = raw_of(item)
            if isinstance(event, dict):
                calendar_items.append((item, event))
    masters, incomplete = {}, set()
    for item, event in calendar_items:
        if event.get("type") != "seriesMaster":
            continue
        # An inherited master is still complete: canceling an occurrence changes the
        # master's changeKey, so the backup re-captures it at that point.
        start = event.get("start")
        if isinstance(start, dict):
            stamp = _ics_datetime(start)
            zone = (start.get("timeZone") or "").strip()
            if _ics_recurrence_rule(event, stamp, zone) and _ics_cancelled_occurrences(event, stamp, zone) is not None:
                masters[item.external_id] = (item.id, event)

    children, exclusions = [], {}
    for item, event in calendar_items:
        match = masters.get(event.get("seriesMasterId"))
        if match is None:
            continue
        master_id, master = match
        if event.get("type") == "occurrence":
            children.append((item.id, master_id))
        elif event.get("type") == "exception":
            exclusion = _ics_moved_exclusion(event, master)
            if exclusion:
                exclusions.setdefault(master_id, set()).add(exclusion)
            else:
                incomplete.add(master_id)
    for master_id in incomplete:
        exclusions[master_id] = None
    return {child_id for child_id, master_id in children if master_id not in incomplete}, exclusions


def _event_to_ics(event: dict, *, excluded_starts=()) -> str:
    """Serialize a Graph event dict to a minimal VCALENDAR/VEVENT block."""
    if not isinstance(event, dict):
        return ""
    uid = event.get("id") or event.get("iCalUId") or "tmvault-event"
    summary = event.get("subject") or "(no subject)"
    body_preview = ((event.get("body") or {}).get("content") or event.get("bodyPreview") or "")[:2000]
    location = (event.get("location") or {}).get("displayName") or ""
    organizer = (((event.get("organizer") or {}).get("emailAddress") or {}).get("address") or "")
    attendees = []
    for a in (event.get("attendees") or []):
        addr = ((a.get("emailAddress") or {}).get("address") or "").strip()
        if addr:
            attendees.append(addr)
    start_raw = event.get("start") or {}
    end_raw = event.get("end") or {}
    start_ics = _ics_datetime(start_raw)
    end_ics = _ics_datetime(end_raw)
    start_tz = (start_raw.get("timeZone") or "").strip()
    end_tz = (end_raw.get("timeZone") or "").strip()
    lines = [
        "BEGIN:VCALENDAR",
        "VERSION:2.0",
        "PRODID:-//TMvault//Calendar Export//EN",
        "CALSCALE:GREGORIAN",
        "BEGIN:VEVENT",
        f"UID:{_ics_escape(uid)}",
        f"SUMMARY:{_ics_escape(summary)}",
    ]
    if start_ics:
        if event.get("isAllDay"):
            lines.append(f"DTSTART;VALUE=DATE:{start_ics[:8]}")
        elif start_tz and not start_ics.endswith("Z"):
            lines.append(f"DTSTART;TZID={_ics_escape(start_tz)}:{start_ics}")
        else:
            lines.append(f"DTSTART:{start_ics}")
    if end_ics:
        if event.get("isAllDay"):
            lines.append(f"DTEND;VALUE=DATE:{end_ics[:8]}")
        elif end_tz and not end_ics.endswith("Z"):
            lines.append(f"DTEND;TZID={_ics_escape(end_tz)}:{end_ics}")
        else:
            lines.append(f"DTEND:{end_ics}")
    recurrence_rule = _ics_recurrence_rule(event, start_ics, start_tz)
    if recurrence_rule and excluded_starts is not None:
        cancellations = _ics_cancelled_occurrences(event, start_ics, start_tz)
        if cancellations is not None:
            lines.append(recurrence_rule)
            lines.extend(sorted(set(cancellations).union(excluded_starts)))
    if location:
        lines.append(f"LOCATION:{_ics_escape(location)}")
    if organizer:
        lines.append(f"ORGANIZER:mailto:{organizer}")
    for addr in attendees:
        lines.append(f"ATTENDEE:mailto:{addr}")
    if body_preview:
        lines.append(f"DESCRIPTION:{_ics_escape(body_preview)}")
    lines.append("END:VEVENT")
    lines.append("END:VCALENDAR")
    return "\r\n".join(lines) + "\r\n"


def _event_to_csv_row(event: dict) -> dict:
    """Flatten a Graph event into one CSV row."""
    if not isinstance(event, dict):
        return {}
    attendees = [
        ((a.get("emailAddress") or {}).get("address") or "")
        for a in (event.get("attendees") or [])
    ]
    return {
        "id": event.get("id") or "",
        "subject": event.get("subject") or "",
        "start": (event.get("start") or {}).get("dateTime") or "",
        "end": (event.get("end") or {}).get("dateTime") or "",
        "isAllDay": bool(event.get("isAllDay")),
        "location": (event.get("location") or {}).get("displayName") or "",
        "organizer": ((event.get("organizer") or {}).get("emailAddress") or {}).get("address") or "",
        "attendees": ";".join(a for a in attendees if a),
        "bodyPreview": (event.get("bodyPreview") or "")[:500],
        "webLink": event.get("webLink") or "",
    }
