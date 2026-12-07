// pstwriter/src/recurrence.hpp — internal.
//
// Time zones and recurring series for calendar export ([MS-OXOCAL]):
//   * a table of common Windows time zones (+ IANA aliases) with their
//     current standard/daylight rules, local <-> UTC conversion;
//   * Graph patternedRecurrence -> occurrence dates;
//   * PidLidAppointmentRecur (AppointmentRecurrencePattern), PidLidTimeZoneStruct
//     and TZDEFINITION (PidLidAppointmentTimeZoneDefinition*) bytes.

#pragma once

#include "graph_event.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace pstwriter {
namespace recur {

// Rule of one Windows time zone. month == 0 in dst = no daylight saving.
struct TzTransition { uint16_t month, dayOfWeek, week, hour; };   // week 1..5 (5 = last)
struct TimeZone {
    const char*  key;          // Windows registry key name
    int32_t      bias;         // minutes, UTC = local + bias
    int32_t      daylightBias; // added to bias during daylight time
    TzTransition standard;     // daylight -> standard (local daylight time)
    TzTransition daylight;     // standard -> daylight (local standard time)
};

// Windows name or IANA alias; unknown names resolve to UTC.
const TimeZone& findTimeZone(const std::string& name) noexcept;
bool isKnownTimeZone(const std::string& name) noexcept;

// Minutes since 1601-01-01 00:00. "local" = wall clock in the zone.
int64_t localToUtcMinutes(const TimeZone& tz, int64_t localMinutes) noexcept;
int64_t utcToLocalMinutes(const TimeZone& tz, int64_t utcMinutes) noexcept;

// Graph dateTimeTimeZone -> UTC FILETIME ticks (unknown zone: taken as UTC).
uint64_t dtzToUtcTicks(const graph::DateTimeTimeZone& dtz);
// ISO 8601 (with Z/offset) -> minutes since 1601 UTC.
int64_t isoToUtcMinutes(const std::string& iso);

inline uint64_t minutesToTicks(int64_t m) noexcept { return static_cast<uint64_t>(m) * 600000000ull; }
inline int64_t  ticksToMinutes(uint64_t t) noexcept { return static_cast<int64_t>(t / 600000000ull); }

// Everything buildEventPc writes for a series master.
struct SeriesProps {
    std::vector<uint8_t> appointmentRecur;   // PidLidAppointmentRecur
    int32_t              recurrenceType {0}; // PidLidRecurrenceType 1..4
    uint64_t             clipStart {0};      // PidLidClipStart (UTC ticks)
    uint64_t             clipEnd   {0};      // PidLidClipEnd
    std::vector<uint8_t> timeZoneStruct;     // PidLidTimeZoneStruct
    std::string          timeZoneName;       // PidLidTimeZoneDescription
    std::vector<uint8_t> tzDefRecur;         // PidLidAppointmentTimeZoneDefinitionRecur
    std::vector<uint8_t> tzDefDisplay;       // ...StartDisplay / EndDisplay
};

// One modified occurrence, resolved against the series.
struct ExceptionPlan {
    const graph::GraphEvent* src {nullptr};
    uint64_t originalStartUtc {0};  // ticks — PidLidExceptionReplaceTime
    int64_t  startLocal {0};        // minutes, series zone
    int64_t  endLocal   {0};
    uint64_t startUtc {0};          // ticks
    uint64_t endUtc   {0};
};

struct Series {
    bool                       ok {false};
    SeriesProps                props;
    std::vector<ExceptionPlan> exceptions;  // sorted by new start
};

// Build the recurrence of a series master (e.hasRecurrence). ok=false when
// the pattern is not one Graph defines (writer then emits a single item).
Series buildSeries(const graph::GraphEvent& master);

} // namespace recur
} // namespace pstwriter
