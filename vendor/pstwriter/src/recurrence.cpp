// pstwriter/src/recurrence.cpp — see recurrence.hpp.

#include "recurrence.hpp"

#include "graph_convert.hpp"

#include <algorithm>
#include <climits>
#include <cstdlib>
#include <initializer_list>
#include <set>

using std::string;
using std::vector;

namespace pstwriter {
namespace recur {

namespace {

// ---------------------------------------------------------------- dates
int64_t daysFromCivil(int y, unsigned m, unsigned d) noexcept  // days since 1970-01-01
{
    y -= m <= 2;
    const int64_t  era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = static_cast<unsigned>(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + static_cast<int64_t>(doe) - 719468;
}

void civilFromDays(int64_t z, int& y, unsigned& m, unsigned& d) noexcept
{
    z += 719468;
    const int64_t  era = (z >= 0 ? z : z - 146096) / 146097;
    const unsigned doe = static_cast<unsigned>(z - era * 146097);
    const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const unsigned mp  = (5 * doy + 2) / 153;
    d = doy - (153 * mp + 2) / 5 + 1;
    m = mp < 10 ? mp + 3 : mp - 9;
    y = static_cast<int>(static_cast<int64_t>(yoe) + era * 400 + (m <= 2));
}

const int64_t k1601 = daysFromCivil(1601, 1, 1);

int64_t day1601(int y, unsigned m, unsigned d) noexcept { return daysFromCivil(y, m, d) - k1601; }
void ymd(int64_t day, int& y, unsigned& m, unsigned& d) noexcept { civilFromDays(day + k1601, y, m, d); }
int weekday(int64_t day) noexcept { return static_cast<int>((day % 7 + 8) % 7); }  // 1601-01-01 = Monday; 0 = Sunday

unsigned daysInMonth(int y, unsigned m) noexcept
{
    return static_cast<unsigned>(day1601(m == 12 ? y + 1 : y, m == 12 ? 1u : m + 1, 1) - day1601(y, m, 1));
}

// week 1..4, 5 = last
int64_t nthWeekday(int y, unsigned m, int dow, int week) noexcept
{
    const int64_t first = day1601(y, m, 1);
    int64_t d = first + (dow - weekday(first) + 7) % 7 + (week - 1) * 7;
    while (d >= first + daysInMonth(y, m)) d -= 7;
    return d;
}

int64_t parseDate(const string& s) noexcept  // YYYY-MM-DD -> day, -1 if absent
{
    if (s.size() < 10 || s.compare(0, 4, "0001") == 0) return -1;
    return day1601(std::stoi(s.substr(0, 4)), static_cast<unsigned>(std::stoi(s.substr(5, 2))),
                   static_cast<unsigned>(std::stoi(s.substr(8, 2))));
}

// ---------------------------------------------------------------- zones
constexpr TzTransition kNone{0, 0, 0, 0};
constexpr TzTransition kUsStd{11, 0, 1, 2}, kUsDst{3, 0, 2, 2};
constexpr TzTransition kEuStd{10, 0, 5, 3}, kEuDst{3, 0, 5, 2};
constexpr TzTransition kUkStd{10, 0, 5, 2}, kUkDst{3, 0, 5, 1};
constexpr TzTransition kEetStd{10, 0, 5, 4}, kEetDst{3, 0, 5, 3};
constexpr TzTransition kAuStd{4, 0, 1, 3}, kAuDst{10, 0, 1, 2};
constexpr TzTransition kNzStd{4, 0, 1, 3}, kNzDst{9, 0, 5, 2};
constexpr TzTransition kIlStd{10, 0, 5, 2}, kIlDst{3, 5, 4, 2};

// Current registry rules. ponytail: one rule per zone (no historical
// years); add dynamic-DST rules if pre-2007 US series must be exact.
const TimeZone kZones[] = {
    {"UTC", 0, 0, kNone, kNone},
    {"GMT Standard Time", 0, -60, kUkStd, kUkDst},
    {"Greenwich Standard Time", 0, 0, kNone, kNone},
    {"W. Europe Standard Time", -60, -60, kEuStd, kEuDst},
    {"Central Europe Standard Time", -60, -60, kEuStd, kEuDst},
    {"Central European Standard Time", -60, -60, kEuStd, kEuDst},
    {"Romance Standard Time", -60, -60, kEuStd, kEuDst},
    {"W. Central Africa Standard Time", -60, 0, kNone, kNone},
    {"E. Europe Standard Time", -120, -60, kEuStd, kEuDst},
    {"FLE Standard Time", -120, -60, kEetStd, kEetDst},
    {"GTB Standard Time", -120, -60, kEetStd, kEetDst},
    {"Israel Standard Time", -120, -60, kIlStd, kIlDst},
    {"South Africa Standard Time", -120, 0, kNone, kNone},
    {"Russian Standard Time", -180, 0, kNone, kNone},
    {"Turkey Standard Time", -180, 0, kNone, kNone},
    {"Arab Standard Time", -180, 0, kNone, kNone},
    {"E. Africa Standard Time", -180, 0, kNone, kNone},
    {"Arabian Standard Time", -240, 0, kNone, kNone},
    {"Pakistan Standard Time", -300, 0, kNone, kNone},
    {"India Standard Time", -330, 0, kNone, kNone},
    {"Sri Lanka Standard Time", -330, 0, kNone, kNone},
    {"Nepal Standard Time", -345, 0, kNone, kNone},
    {"Bangladesh Standard Time", -360, 0, kNone, kNone},
    {"SE Asia Standard Time", -420, 0, kNone, kNone},
    {"China Standard Time", -480, 0, kNone, kNone},
    {"Singapore Standard Time", -480, 0, kNone, kNone},
    {"Taipei Standard Time", -480, 0, kNone, kNone},
    {"W. Australia Standard Time", -480, 0, kNone, kNone},
    {"Tokyo Standard Time", -540, 0, kNone, kNone},
    {"Korea Standard Time", -540, 0, kNone, kNone},
    {"Cen. Australia Standard Time", -570, -60, kAuStd, kAuDst},
    {"AUS Central Standard Time", -570, 0, kNone, kNone},
    {"E. Australia Standard Time", -600, 0, kNone, kNone},
    {"AUS Eastern Standard Time", -600, -60, kAuStd, kAuDst},
    {"Tasmania Standard Time", -600, -60, kAuStd, kAuDst},
    {"New Zealand Standard Time", -720, -60, kNzStd, kNzDst},
    {"Atlantic Standard Time", 240, -60, kUsStd, kUsDst},
    {"Newfoundland Standard Time", 210, -60, kUsStd, kUsDst},
    {"Eastern Standard Time", 300, -60, kUsStd, kUsDst},
    {"US Eastern Standard Time", 300, -60, kUsStd, kUsDst},
    {"SA Pacific Standard Time", 300, 0, kNone, kNone},
    {"Central Standard Time", 360, -60, kUsStd, kUsDst},
    {"Canada Central Standard Time", 360, 0, kNone, kNone},
    {"Central America Standard Time", 360, 0, kNone, kNone},
    {"Central Standard Time (Mexico)", 360, 0, kNone, kNone},
    {"Mountain Standard Time", 420, -60, kUsStd, kUsDst},
    {"US Mountain Standard Time", 420, 0, kNone, kNone},
    {"Pacific Standard Time", 480, -60, kUsStd, kUsDst},
    {"Alaskan Standard Time", 540, -60, kUsStd, kUsDst},
    {"Hawaiian Standard Time", 600, 0, kNone, kNone},
    {"SA Eastern Standard Time", 180, 0, kNone, kNone},
    {"E. South America Standard Time", 180, 0, kNone, kNone},
    {"Argentina Standard Time", 180, 0, kNone, kNone},
};

const struct { const char* alias; const char* key; } kAliases[] = {
    {"Etc/UTC", "UTC"}, {"Etc/GMT", "UTC"}, {"tzone://Microsoft/Utc", "UTC"}, {"Coordinated Universal Time", "UTC"},
    {"Europe/London", "GMT Standard Time"}, {"Europe/Dublin", "GMT Standard Time"},
    {"Europe/Berlin", "W. Europe Standard Time"}, {"Europe/Amsterdam", "W. Europe Standard Time"},
    {"Europe/Rome", "W. Europe Standard Time"}, {"Europe/Vienna", "W. Europe Standard Time"},
    {"Europe/Zurich", "W. Europe Standard Time"}, {"Europe/Stockholm", "W. Europe Standard Time"},
    {"Europe/Paris", "Romance Standard Time"}, {"Europe/Madrid", "Romance Standard Time"},
    {"Europe/Brussels", "Romance Standard Time"}, {"Europe/Warsaw", "Central European Standard Time"},
    {"Europe/Prague", "Central Europe Standard Time"}, {"Europe/Budapest", "Central Europe Standard Time"},
    {"Europe/Helsinki", "FLE Standard Time"}, {"Europe/Kiev", "FLE Standard Time"}, {"Europe/Kyiv", "FLE Standard Time"},
    {"Europe/Athens", "GTB Standard Time"}, {"Europe/Bucharest", "GTB Standard Time"},
    {"Europe/Istanbul", "Turkey Standard Time"}, {"Europe/Moscow", "Russian Standard Time"},
    {"Asia/Jerusalem", "Israel Standard Time"}, {"Africa/Johannesburg", "South Africa Standard Time"},
    {"Africa/Lagos", "W. Central Africa Standard Time"}, {"Africa/Nairobi", "E. Africa Standard Time"},
    {"Asia/Riyadh", "Arab Standard Time"}, {"Asia/Dubai", "Arabian Standard Time"},
    {"Asia/Karachi", "Pakistan Standard Time"}, {"Asia/Kolkata", "India Standard Time"},
    {"Asia/Calcutta", "India Standard Time"}, {"Asia/Colombo", "Sri Lanka Standard Time"},
    {"Asia/Kathmandu", "Nepal Standard Time"}, {"Asia/Dhaka", "Bangladesh Standard Time"},
    {"Asia/Bangkok", "SE Asia Standard Time"}, {"Asia/Jakarta", "SE Asia Standard Time"},
    {"Asia/Shanghai", "China Standard Time"}, {"Asia/Hong_Kong", "China Standard Time"},
    {"Asia/Singapore", "Singapore Standard Time"}, {"Asia/Taipei", "Taipei Standard Time"},
    {"Australia/Perth", "W. Australia Standard Time"}, {"Asia/Tokyo", "Tokyo Standard Time"},
    {"Asia/Seoul", "Korea Standard Time"}, {"Australia/Adelaide", "Cen. Australia Standard Time"},
    {"Australia/Darwin", "AUS Central Standard Time"}, {"Australia/Brisbane", "E. Australia Standard Time"},
    {"Australia/Sydney", "AUS Eastern Standard Time"}, {"Australia/Melbourne", "AUS Eastern Standard Time"},
    {"Australia/Hobart", "Tasmania Standard Time"}, {"Pacific/Auckland", "New Zealand Standard Time"},
    {"America/Halifax", "Atlantic Standard Time"}, {"America/St_Johns", "Newfoundland Standard Time"},
    {"America/New_York", "Eastern Standard Time"}, {"America/Toronto", "Eastern Standard Time"},
    {"America/Detroit", "Eastern Standard Time"}, {"America/Indiana/Indianapolis", "US Eastern Standard Time"},
    {"America/Bogota", "SA Pacific Standard Time"}, {"America/Lima", "SA Pacific Standard Time"},
    {"America/Chicago", "Central Standard Time"}, {"America/Winnipeg", "Central Standard Time"},
    {"America/Regina", "Canada Central Standard Time"}, {"America/Guatemala", "Central America Standard Time"},
    {"America/Mexico_City", "Central Standard Time (Mexico)"}, {"America/Denver", "Mountain Standard Time"},
    {"America/Edmonton", "Mountain Standard Time"}, {"America/Phoenix", "US Mountain Standard Time"},
    {"America/Los_Angeles", "Pacific Standard Time"}, {"America/Vancouver", "Pacific Standard Time"},
    {"America/Anchorage", "Alaskan Standard Time"}, {"Pacific/Honolulu", "Hawaiian Standard Time"},
    {"America/Cayenne", "SA Eastern Standard Time"}, {"America/Sao_Paulo", "E. South America Standard Time"},
    {"America/Argentina/Buenos_Aires", "Argentina Standard Time"}, {"America/Buenos_Aires", "Argentina Standard Time"},
};

const TimeZone* lookup(const string& name) noexcept
{
    string key = name;
    for (const auto& a : kAliases) {
        if (name == a.alias) { key = a.key; break; }
    }
    for (const auto& z : kZones) {
        if (key == z.key) return &z;
    }
    return nullptr;
}

bool isDst(const TimeZone& tz, int64_t localMinutes) noexcept
{
    if (tz.daylight.month == 0) return false;
    int y; unsigned m, d;
    ymd(localMinutes / 1440, y, m, d);
    const int64_t on  = nthWeekday(y, tz.daylight.month, tz.daylight.dayOfWeek, tz.daylight.week) * 1440
                      + tz.daylight.hour * 60;
    const int64_t off = nthWeekday(y, tz.standard.month, tz.standard.dayOfWeek, tz.standard.week) * 1440
                      + tz.standard.hour * 60;
    return on < off ? (localMinutes >= on && localMinutes < off)
                    : !(localMinutes >= off && localMinutes < on);
}

// ---------------------------------------------------------------- bytes
void put16(vector<uint8_t>& b, uint32_t v) { b.push_back(uint8_t(v)); b.push_back(uint8_t(v >> 8)); }
void put32(vector<uint8_t>& b, uint32_t v) { put16(b, v & 0xFFFFu); put16(b, v >> 16); }

void putSystemTime(vector<uint8_t>& b, const TzTransition& t)
{
    put16(b, 0); put16(b, t.month); put16(b, t.dayOfWeek); put16(b, t.week);
    put16(b, t.hour); put16(b, 0); put16(b, 0); put16(b, 0);
}

vector<uint8_t> timeZoneStruct(const TimeZone& tz)  // [MS-OXOCAL] 2.2.1.39
{
    vector<uint8_t> b;
    put32(b, static_cast<uint32_t>(tz.bias));
    put32(b, 0);
    put32(b, static_cast<uint32_t>(tz.daylightBias));
    put16(b, 0); putSystemTime(b, tz.standard);
    put16(b, 0); putSystemTime(b, tz.daylight);
    return b;
}

vector<uint8_t> tzDefinition(const TimeZone& tz, uint16_t flags, int year)  // 2.2.1.41
{
    const auto key = graph::utf8ToUtf16le(tz.key);
    const uint16_t cch = static_cast<uint16_t>(key.size() / 2);
    vector<uint8_t> b{0x02, 0x01};
    put16(b, 6u + 2u * cch);
    put16(b, 0x0002);
    put16(b, cch);
    b.insert(b.end(), key.begin(), key.end());
    put16(b, 1);                     // cRules
    b.push_back(0x02); b.push_back(0x01);
    put16(b, 0x003E);
    put16(b, flags);
    put16(b, static_cast<uint32_t>(year));
    b.insert(b.end(), 14, 0);
    put32(b, static_cast<uint32_t>(tz.bias));
    put32(b, 0);
    put32(b, static_cast<uint32_t>(tz.daylightBias));
    putSystemTime(b, tz.standard);
    putSystemTime(b, tz.daylight);
    return b;
}

// ---------------------------------------------------------------- pattern
enum class Kind { Daily, Weekly, AbsMonthly, RelMonthly, AbsYearly, RelYearly };
enum class End { Date, Numbered, None };

struct Spec {
    Kind     kind {Kind::Daily};
    int      interval {1};
    uint32_t mask {0};
    int      firstDow {0};
    int      dayOfMonth {1};
    int      month {1};
    int      nth {1};
    End      end {End::None};
    int64_t  startDay {0};
    int64_t  endDay {0};
    int      count {0};
};

int dayIndex(const string& s) noexcept
{
    static const char* kNames[] = {"sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"};
    for (int i = 0; i < 7; ++i) if (s == kNames[i]) return i;
    return -1;
}

bool parseSpec(const graph::GraphEvent& e, Spec& s)
{
    const auto& p = e.pattern;
    if      (p.type == "daily")           s.kind = Kind::Daily;
    else if (p.type == "weekly")          s.kind = Kind::Weekly;
    else if (p.type == "absoluteMonthly") s.kind = Kind::AbsMonthly;
    else if (p.type == "relativeMonthly") s.kind = Kind::RelMonthly;
    else if (p.type == "absoluteYearly")  s.kind = Kind::AbsYearly;
    else if (p.type == "relativeYearly")  s.kind = Kind::RelYearly;
    else return false;
    s.interval = std::max(1, p.interval);
    for (const auto& d : p.daysOfWeek) {
        const int i = dayIndex(d);
        if (i >= 0) s.mask |= 1u << i;
    }
    s.firstDow = std::max(0, dayIndex(p.firstDayOfWeek));
    s.startDay = parseDate(e.range.startDate);
    if (s.startDay < 0) return false;
    int y; unsigned m, d;
    ymd(s.startDay, y, m, d);
    s.dayOfMonth = p.dayOfMonth > 0 ? p.dayOfMonth : static_cast<int>(d);
    s.month      = p.month > 0 ? p.month : static_cast<int>(m);
    static const char* kIdx[] = {"first", "second", "third", "fourth", "last"};
    for (int i = 0; i < 5; ++i) if (p.index == kIdx[i]) s.nth = i + 1;
    if ((s.kind == Kind::Weekly || s.kind == Kind::RelMonthly || s.kind == Kind::RelYearly) && s.mask == 0) {
        if (s.kind != Kind::Weekly) return false;
        s.mask = 1u << weekday(s.startDay);   // weekly with no days: the start's weekday
    }
    if (e.range.type == "numbered" && e.range.numberOfOccurrences > 0) {
        s.end = End::Numbered;
        s.count = e.range.numberOfOccurrences;
    } else if (e.range.type == "endDate" && parseDate(e.range.endDate) >= s.startDay) {
        s.end = End::Date;
        s.endDay = parseDate(e.range.endDate);
    }
    return true;
}

int64_t nthMatch(int y, unsigned m, uint32_t mask, int nth) noexcept
{
    const int64_t first = day1601(y, m, 1);
    const unsigned dim = daysInMonth(y, m);
    int64_t last = -1;
    int seen = 0;
    for (unsigned i = 0; i < dim; ++i) {
        if (!(mask & (1u << weekday(first + i)))) continue;
        last = first + i;
        if (++seen == nth && nth < 5) return last;
    }
    return nth == 5 ? last : -1;
}

// Occurrence days in order, up to the range end, `cap` dates, or past `untilDay`.
vector<int64_t> expand(const Spec& s, int64_t untilDay, size_t cap)
{
    vector<int64_t> out;
    auto emit = [&](int64_t d) {
        if (d < s.startDay) return true;
        if (s.end == End::Date && d > s.endDay) return false;
        if (d > untilDay) return false;
        out.push_back(d);
        return !(s.end == End::Numbered && static_cast<int>(out.size()) >= s.count) && out.size() < cap;
    };
    // Each loop step advances one period; a period with no match (e.g. 5th
    // weekday) still advances. 200k periods covers any real series.
    constexpr int kMaxSteps = 200000;
    if (s.kind == Kind::Daily) {
        for (int i = 0; i < kMaxSteps; ++i) if (!emit(s.startDay + int64_t(i) * s.interval)) break;
    } else if (s.kind == Kind::Weekly) {
        const int64_t ws = s.startDay - (weekday(s.startDay) - s.firstDow + 7) % 7;
        for (int i = 0; i < kMaxSteps; ++i) {
            const int64_t w = ws + int64_t(i) * 7 * s.interval;
            bool go = true;
            for (int off = 0; off < 7 && go; ++off) {
                if (s.mask & (1u << weekday(w + off))) go = emit(w + off);
            }
            if (!go) break;
        }
    } else {
        const bool yearly = s.kind == Kind::AbsYearly || s.kind == Kind::RelYearly;
        const bool rel    = s.kind == Kind::RelMonthly || s.kind == Kind::RelYearly;
        int y; unsigned m, d;
        ymd(s.startDay, y, m, d);
        int64_t mi = int64_t(y) * 12 + (yearly ? s.month : static_cast<int>(m)) - 1;
        const int step = yearly ? 12 * s.interval : s.interval;
        for (int i = 0; i < kMaxSteps; ++i, mi += step) {
            const int yy = static_cast<int>(mi / 12);
            const unsigned mm = static_cast<unsigned>(mi % 12) + 1;
            const int64_t day = rel ? nthMatch(yy, mm, s.mask, s.nth)
                                    : day1601(yy, mm, std::min<unsigned>(s.dayOfMonth, daysInMonth(yy, mm)));
            if (day >= 0 && !emit(day)) break;
            if (day >= 0 && s.end == End::Date && day > s.endDay) break;
        }
    }
    return out;
}

// Exception text as the 8-bit field of ExceptionInfo (non-Latin-1 -> '?').
string ansi(const vector<uint8_t>& u16)
{
    string s;
    for (size_t i = 0; i + 1 < u16.size(); i += 2) {
        const uint16_t c = static_cast<uint16_t>(u16[i] | (u16[i + 1] << 8));
        s.push_back(c < 0x100 ? static_cast<char>(c) : '?');
    }
    return s;
}

const string& locationOf(const graph::GraphEvent& e)
{
    return !e.location.displayName.empty() || e.locations.empty() ? e.location.displayName
                                                                    : e.locations.front().displayName;
}

} // namespace

const TimeZone& findTimeZone(const string& name) noexcept
{
    const TimeZone* z = lookup(name);
    return z ? *z : kZones[0];
}

bool isKnownTimeZone(const string& name) noexcept { return lookup(name) != nullptr; }

int64_t localToUtcMinutes(const TimeZone& tz, int64_t local) noexcept
{
    return local + tz.bias + (isDst(tz, local) ? tz.daylightBias : 0);
}

int64_t utcToLocalMinutes(const TimeZone& tz, int64_t utc) noexcept
{
    const int64_t dl = utc - tz.bias - tz.daylightBias;
    return isDst(tz, dl) ? dl : utc - tz.bias;
}

uint64_t dtzToUtcTicks(const graph::DateTimeTimeZone& dtz)
{
    if (dtz.dateTime.empty()) return 0;
    if (dtz.dateTime.size() > 19 && dtz.dateTime.find_first_of("Zz+-", 19) != string::npos)
        return graph::isoToFiletimeTicks(dtz.dateTime);
    const uint64_t localTicks = graph::isoToFiletimeTicks(dtz.dateTime + "Z");
    const int64_t  localMin   = ticksToMinutes(localTicks);
    const int64_t  shift = localToUtcMinutes(findTimeZone(dtz.timeZone), localMin) - localMin;
    return static_cast<uint64_t>(static_cast<int64_t>(localTicks) + shift * 600000000ll);
}

int64_t isoToUtcMinutes(const string& iso)
{
    return ticksToMinutes(graph::isoToFiletimeTicks(iso));
}

Series buildSeries(const graph::GraphEvent& m)
{
    Series out;
    Spec s;
    if (!m.hasRecurrence || !parseSpec(m, s)) return out;

    const string& tzName = isKnownTimeZone(m.range.recurrenceTimeZone) ? m.range.recurrenceTimeZone
                                                                       : m.start.timeZone;
    const TimeZone& tz = findTimeZone(tzName);

    const uint64_t startUtc = dtzToUtcTicks(m.start);
    const uint64_t endUtc   = dtzToUtcTicks(m.end);
    const int64_t  duration = endUtc > startUtc ? ticksToMinutes(endUtc - startUtc) : 0;
    const int64_t  startOffset = ((utcToLocalMinutes(tz, ticksToMinutes(startUtc)) % 1440) + 1440) % 1440;

    // Original (series-local) days of the instances the backup holds.
    std::set<int64_t> present;
    for (const auto& o : m.occurrenceStarts) {
        if (!o.dateTime.empty())
            present.insert(utcToLocalMinutes(tz, ticksToMinutes(dtzToUtcTicks(o))) / 1440);
    }
    for (const auto& x : m.exceptions) {
        if (!x.originalStart.empty())
            present.insert(utcToLocalMinutes(tz, isoToUtcMinutes(x.originalStart)) / 1440);
    }

    const int64_t until = s.end == End::None ? (present.empty() ? s.startDay : *present.rbegin())
                                             : INT64_MAX / 2;
    const vector<int64_t> days = expand(s, until, 500000);
    if (days.empty()) return out;
    const int64_t firstDay = days.front();

    // Pattern dates inside the held span that no instance claims: a moved
    // occurrence without originalStart takes the nearest, the rest were
    // cancelled. Only when the export holds the series' instances (at least
    // half of the span) — a hand-picked subset must not read as cancellations.
    // ponytail: occurrences outside the backup window are unknown, so
    // cancellations there are not recorded.
    vector<int64_t> missing;
    size_t inSpan = 0, held = 0;
    if (!present.empty()) {
        for (int64_t d : days) {
            if (d < *present.begin() || d > *present.rbegin()) continue;
            ++inSpan;
            if (present.count(d)) ++held; else missing.push_back(d);
        }
    }

    for (const auto& x : m.exceptions) {
        ExceptionPlan p;
        p.src = &x;
        p.startUtc = x.start.dateTime.empty() ? 0 : dtzToUtcTicks(x.start);
        int64_t origLocal;
        if (!x.originalStart.empty()) {
            origLocal = utcToLocalMinutes(tz, isoToUtcMinutes(x.originalStart));
        } else {
            const int64_t near = p.startUtc ? utcToLocalMinutes(tz, ticksToMinutes(p.startUtc)) / 1440 : firstDay;
            int64_t day = near;
            auto best = std::min_element(missing.begin(), missing.end(), [&](int64_t a, int64_t b) {
                return std::llabs(a - near) < std::llabs(b - near);
            });
            if (best != missing.end()) { day = *best; missing.erase(best); }
            origLocal = day * 1440 + startOffset;
        }
        p.originalStartUtc = minutesToTicks(localToUtcMinutes(tz, origLocal));
        if (!p.startUtc) p.startUtc = p.originalStartUtc;
        p.endUtc = x.end.dateTime.empty() ? p.startUtc + minutesToTicks(duration) : dtzToUtcTicks(x.end);
        p.startLocal = utcToLocalMinutes(tz, ticksToMinutes(p.startUtc));
        p.endLocal   = utcToLocalMinutes(tz, ticksToMinutes(p.endUtc));
        out.exceptions.push_back(p);
    }
    std::sort(out.exceptions.begin(), out.exceptions.end(),
              [](const ExceptionPlan& a, const ExceptionPlan& b) { return a.startLocal < b.startLocal; });
    if (held * 2 < inSpan) missing.clear();

    vector<uint32_t> deleted, modified;
    for (const auto& p : out.exceptions) {
        deleted.push_back(static_cast<uint32_t>(
            utcToLocalMinutes(tz, ticksToMinutes(p.originalStartUtc)) / 1440 * 1440));
        modified.push_back(static_cast<uint32_t>(p.startLocal / 1440 * 1440));
    }
    for (int64_t d : missing) deleted.push_back(static_cast<uint32_t>(d * 1440));
    std::sort(deleted.begin(), deleted.end());
    deleted.erase(std::unique(deleted.begin(), deleted.end()), deleted.end());
    std::sort(modified.begin(), modified.end());

    // ---- RecurrencePattern ([MS-OXOCAL] 2.2.1.44.1)
    uint16_t freq = 0x200A, ptype = 0;
    uint32_t period = 0, firstDt = 0;
    const uint32_t startMin = static_cast<uint32_t>(firstDay * 1440);
    auto monthFirstDt = [&](uint32_t months) {
        int y; unsigned mo, d;
        ymd(firstDay, y, mo, d);
        const int64_t idx = (int64_t(y - 1601) * 12 + mo - 1) % months;
        return static_cast<uint32_t>(day1601(1601 + int(idx / 12), unsigned(idx % 12) + 1, 1) * 1440);
    };
    switch (s.kind) {
    case Kind::Daily:
        period = static_cast<uint32_t>(s.interval) * 1440u;
        firstDt = startMin % period;
        out.props.recurrenceType = 1;
        break;
    case Kind::Weekly: {
        freq = 0x200B; ptype = 1; period = static_cast<uint32_t>(s.interval);
        const int64_t ws = firstDay - (weekday(firstDay) - s.firstDow + 7) % 7;
        firstDt = static_cast<uint32_t>((ws * 1440) % (int64_t(period) * 10080));
        out.props.recurrenceType = 2;
        break;
    }
    case Kind::AbsMonthly: case Kind::RelMonthly:
        freq = 0x200C; ptype = s.kind == Kind::AbsMonthly ? 2 : 3; period = static_cast<uint32_t>(s.interval);
        firstDt = monthFirstDt(period);
        out.props.recurrenceType = 3;
        break;
    case Kind::AbsYearly: case Kind::RelYearly:
        freq = 0x200D; ptype = s.kind == Kind::AbsYearly ? 2 : 3; period = 12u * static_cast<uint32_t>(s.interval);
        firstDt = monthFirstDt(period);
        out.props.recurrenceType = 4;
        break;
    }

    vector<uint8_t> b;
    put16(b, 0x3004); put16(b, 0x3004);
    put16(b, freq); put16(b, ptype); put16(b, 0);   // CalendarType: Gregorian
    put32(b, firstDt); put32(b, period); put32(b, 0);
    if (ptype == 1) put32(b, s.mask);
    else if (ptype == 2) put32(b, static_cast<uint32_t>(s.dayOfMonth));
    else if (ptype == 3) { put32(b, s.mask); put32(b, static_cast<uint32_t>(s.nth)); }
    uint32_t endType = 0x2023, count = 10, endDate = 0x5AE980DFu;
    if (s.end != End::None) {
        endType = s.end == End::Date ? 0x2021 : 0x2022;
        count   = static_cast<uint32_t>(days.size());
        endDate = static_cast<uint32_t>(days.back() * 1440);
    }
    put32(b, endType); put32(b, count); put32(b, static_cast<uint32_t>(s.firstDow));
    put32(b, static_cast<uint32_t>(deleted.size()));
    for (uint32_t d : deleted) put32(b, d);
    put32(b, static_cast<uint32_t>(modified.size()));
    for (uint32_t d : modified) put32(b, d);
    put32(b, startMin); put32(b, endDate);

    // ---- AppointmentRecurrencePattern (2.2.1.44.5)
    put32(b, 0x3006); put32(b, 0x3009);
    put32(b, static_cast<uint32_t>(startOffset));
    put32(b, static_cast<uint32_t>(startOffset + duration));
    put16(b, static_cast<uint32_t>(out.exceptions.size()));
    struct Text { vector<uint8_t> subject, location; uint16_t flags; };
    vector<Text> texts;
    for (const auto& p : out.exceptions) {          // ExceptionInfo (2.2.1.44.2)
        const auto& x = *p.src;
        Text t{{}, {}, 0};
        if (!x.subject.empty() && x.subject != m.subject) { t.flags |= 0x0001; t.subject = graph::utf8ToUtf16le(x.subject); }
        if (!locationOf(x).empty() && locationOf(x) != locationOf(m)) {
            t.flags |= 0x0010; t.location = graph::utf8ToUtf16le(locationOf(x));
        }
        if (!x.body.content.empty() && x.body.content != m.body.content) t.flags |= 0x0200;
        put32(b, static_cast<uint32_t>(p.startLocal));
        put32(b, static_cast<uint32_t>(p.endLocal));
        put32(b, static_cast<uint32_t>(utcToLocalMinutes(tz, ticksToMinutes(p.originalStartUtc))));
        put16(b, t.flags);
        for (const auto* f : {&t.subject, &t.location}) {
            if (f->empty()) continue;
            const string a = ansi(*f);
            put16(b, static_cast<uint32_t>(a.size() + 1)); put16(b, static_cast<uint32_t>(a.size()));
            b.insert(b.end(), a.begin(), a.end());
        }
        texts.push_back(std::move(t));
    }
    put32(b, 0);                                     // ReservedBlock1Size
    for (size_t i = 0; i < out.exceptions.size(); ++i) {   // ExtendedException (2.2.1.44.3)
        const auto& p = out.exceptions[i];
        const auto& t = texts[i];
        put32(b, 4); put32(b, 0);                    // ChangeHighlight
        put32(b, 0);                                 // ReservedBlockEE1Size
        if (t.flags & 0x0011) {
            put32(b, static_cast<uint32_t>(p.startLocal));
            put32(b, static_cast<uint32_t>(p.endLocal));
            put32(b, static_cast<uint32_t>(utcToLocalMinutes(tz, ticksToMinutes(p.originalStartUtc))));
            for (const auto* f : {&t.subject, &t.location}) {
                if (f->empty()) continue;
                put16(b, static_cast<uint32_t>(f->size() / 2));
                b.insert(b.end(), f->begin(), f->end());
            }
            put32(b, 0);                             // ReservedBlockEE2Size
        }
    }
    put32(b, 0);                                     // ReservedBlock2Size

    int y; unsigned mo, d;
    ymd(firstDay, y, mo, d);
    out.props.appointmentRecur = std::move(b);
    out.props.clipStart = minutesToTicks(localToUtcMinutes(tz, int64_t(startMin)));
    out.props.clipEnd   = s.end == End::None
        ? minutesToTicks(day1601(4500, 8, 31) * 1440 + 1439)
        : minutesToTicks(localToUtcMinutes(tz, days.back() * 1440));
    out.props.timeZoneStruct = timeZoneStruct(tz);
    out.props.timeZoneName   = tz.key;
    out.props.tzDefRecur     = tzDefinition(tz, 0x0003, y);
    out.props.tzDefDisplay   = tzDefinition(tz, 0x0002, y);
    out.ok = true;
    return out;
}

} // namespace recur
} // namespace pstwriter
