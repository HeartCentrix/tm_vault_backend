// pstwriter/tools/pst_convert.cpp
//
// CLI: Graph JSON -> PST.
//
// Usage:
//   pst_convert <kind> <input.json> <output.pst>
//     kind ∈ {mail, contacts, calendar}
//
// Input JSON accepts:
//   * single object:   {"id": "...", "subject": "...", ...}
//   * bare array:      [ {...}, {...}, ... ]
//   * Graph envelope:  {"value":[ {...}, ... ], "@odata.context": "..."}
//
// All converters produce a single user folder under IPM Subtree:
//   * mail     -> "Inbox" (containerClass = "IPF.Note")
//   * contacts -> "Contacts" (containerClass = "IPF.Contact")
//   * calendar -> "Calendar" (containerClass = "IPF.Appointment")
//
// Provider UID is fixed (deterministic — same input -> same PST bytes).
// For multi-folder PSTs, drive the M7/M8/M9 writers programmatically
// from your own code (see README "API at a glance").

#include "contact.hpp"
#include "event.hpp"
#include "graph_contact.hpp"
#include "graph_event.hpp"
#include "graph_message.hpp"
#include "mail.hpp"
#include "types.hpp"
#include "writer.hpp"

#include <array>
#include <cstdio>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

using namespace pstwriter;
using std::string;
using std::vector;

namespace {

constexpr std::array<uint8_t, 16> kDefaultProviderUid = {{
    0x22, 0x9D, 0xB5, 0x0A, 0xDC, 0xD9, 0x94, 0x43,
    0x85, 0xDE, 0x90, 0xAE, 0xB0, 0x7D, 0x12, 0x70,
}};

string slurpFile(const string& path)
{
    std::ifstream f(path, std::ios::binary);
    if (!f) {
        throw std::runtime_error("cannot open input file: " + path);
    }
    std::ostringstream ss;
    ss << f.rdbuf();
    return ss.str();
}

void usage(const char* argv0)
{
    std::cerr <<
        "pst_convert — Graph JSON -> Outlook PST\n"
        "\n"
        "Usage:\n"
        "  " << argv0 << " <kind> <input.json> <output.pst>\n"
        "\n"
        "Kinds:\n"
        "  mail       Graph 'message' resource(s) -> IPM.Note PST\n"
        "  contacts   Graph 'contact' resource(s) -> IPM.Contact PST\n"
        "  calendar   Graph 'event'   resource(s) -> IPM.Appointment PST\n"
        "\n"
        "Input accepts a single Graph object, a bare JSON array, or a\n"
        "Graph list response of the form {\"value\":[...]}. \n"
        "\n"
        "After conversion, validate the output:\n"
        "  pst_info <output.pst>\n";
}

// Try to parse as list first; fall back to single-object mode.
template <class Single, class List>
vector<typename std::result_of<Single(const string&)>::type>
parseAny(const string& json, Single parseSingle, List parseList)
{
    using Item = typename std::result_of<Single(const string&)>::type;
    try {
        return parseList(json);
    } catch (const std::exception& e) {
        // Fall back: maybe it's a single object.
        try {
            return vector<Item>{ parseSingle(json) };
        } catch (const std::exception& e2) {
            throw std::runtime_error(
                string("JSON parse failed: list-form said \"") + e.what() +
                "\" and single-form said \"" + e2.what() + "\"");
        }
    }
}

// Normalise a folder path: trim leading/trailing slashes/backslashes,
// collapse repeats, and turn "\" into "/". Empty input → "Inbox" so
// messages with no recorded folder still land somewhere visible.
string normalizeFolderPath(const string& raw)
{
    string s = raw;
    for (auto& c : s) if (c == '\\') c = '/';
    // Trim leading and trailing slashes.
    size_t start = 0;
    while (start < s.size() && s[start] == '/') ++start;
    size_t end = s.size();
    while (end > start && s[end - 1] == '/') --end;
    s = s.substr(start, end - start);
    // Collapse repeated slashes.
    string out;
    out.reserve(s.size());
    bool prevSlash = false;
    for (char c : s) {
        if (c == '/') {
            if (prevSlash) continue;
            prevSlash = true;
        } else {
            prevSlash = false;
        }
        out.push_back(c);
    }
    if (out.empty()) out = "Inbox";
    return out;
}

// Split "A/B/C" → ["A", "B", "C"]. Caller has already normalised.
vector<string> splitFolderPath(const string& norm)
{
    vector<string> parts;
    string cur;
    for (char c : norm) {
        if (c == '/') {
            if (!cur.empty()) { parts.push_back(cur); cur.clear(); }
        } else {
            cur.push_back(c);
        }
    }
    if (!cur.empty()) parts.push_back(cur);
    return parts;
}

int runMail(const string& jsonPath, const string& pstPath)
{
    // Scope the JSON text so its memory (base64 attachments) is released
    // before the PST is built.
    auto messages = [&] {
        const auto jsonText = slurpFile(jsonPath);
        return parseAny(jsonText,
            graph::parseGraphMessage, graph::parseGraphMessageList);
    }();

    std::cout << "  parsed " << messages.size() << " mail message(s)\n";

    // Folder synthesis. The exporter stamps each message's source
    // folder onto m.folderPath ("/Inbox", "/Sent Items/Project X").
    // Group by full path and synthesize one M7Folder per unique node
    // so Outlook renders the source mailbox's tree instead of a flat
    // dump under "Inbox". Path components map 1:1 to M7Folders;
    // intermediate path levels (e.g. "Sent Items" when only "Sent
    // Items/Project X" appears) are inserted as empty container
    // folders so Outlook's tree control draws the right ancestry.
    //
    // Single-folder corpora (no folderPath set on any message, or
    // every message landing in "/Inbox") are equivalent to the old
    // "everything under Inbox" behaviour.
    std::vector<string> folderOrder;            // unique folder paths in insertion order
    std::unordered_map<string, size_t> pathToIdx;
    std::vector<vector<const graph::GraphMessage*>> bucketByIdx;

    auto ensureFolder = [&](const string& fullPath) -> size_t {
        auto it = pathToIdx.find(fullPath);
        if (it != pathToIdx.end()) return it->second;
        const size_t idx = folderOrder.size();
        folderOrder.push_back(fullPath);
        pathToIdx.emplace(fullPath, idx);
        bucketByIdx.emplace_back();
        return idx;
    };

    for (const auto& m : messages) {
        const string norm = normalizeFolderPath(m.folderPath);
        // Pre-create every ancestor so the path "/A/B" produces both
        // "A" and "A/B" folders. Without this, the wizard would see
        // a child whose parentPath references a folder that doesn't
        // exist in the M7PstConfig and the mail.cpp parent-resolver
        // would fall back to IPM Subtree, flattening the hierarchy.
        const auto parts = splitFolderPath(norm);
        string accumulated;
        for (size_t i = 0; i < parts.size(); ++i) {
            if (!accumulated.empty()) accumulated.push_back('/');
            accumulated += parts[i];
            ensureFolder(accumulated);
        }
        const size_t leafIdx = ensureFolder(norm);
        bucketByIdx[leafIdx].push_back(&m);
    }

    // Build M7Folder records in the same order. Leading folders are
    // ancestors so the writer's pathToFolderNid map is populated
    // before children reference it via parentPath. We're already
    // depth-first by virtue of the ancestor pre-creation loop above
    // (each ensureFolder call adds entries in parent-then-leaf order).
    std::vector<M7Folder> folders;
    folders.reserve(folderOrder.size());
    for (size_t i = 0; i < folderOrder.size(); ++i) {
        const string& full = folderOrder[i];
        const auto parts = splitFolderPath(full);
        M7Folder f;
        f.displayName = parts.empty() ? string("Inbox") : parts.back();
        f.path        = full;
        // parentPath = the path with the last component stripped.
        // Empty for top-level folders → falls back to parentNid (IPM
        // Subtree) in the writer.
        if (parts.size() > 1) {
            f.parentPath.clear();
            for (size_t j = 0; j + 1 < parts.size(); ++j) {
                if (!f.parentPath.empty()) f.parentPath.push_back('/');
                f.parentPath += parts[j];
            }
        }
        f.parentNid = Nid{0x00008022u};   // IPM Subtree, used when parentPath is empty
        f.containerClass = "IPF.Note";
        f.messages.reserve(bucketByIdx[i].size());
        for (auto* mp : bucketByIdx[i]) f.messages.push_back(mp);
        folders.push_back(std::move(f));
    }

    if (folders.empty()) {
        // Defensive: parseGraphMessageList returned zero entries.
        // Emit a placeholder Inbox so writeM7Pst still produces a
        // valid PST rather than aborting on the empty-folders branch.
        M7Folder placeholder;
        placeholder.displayName = "Inbox";
        placeholder.path        = "Inbox";
        placeholder.parentNid   = Nid{0x00008022u};
        folders.push_back(std::move(placeholder));
    }

    std::cout << "  synthesised " << folders.size() << " folder(s) from "
              << messages.size() << " message(s)\n";

    M7PstConfig cfg;
    cfg.path           = pstPath;
    cfg.providerUid    = kDefaultProviderUid;
    cfg.pstDisplayName = "PST Conversion (mail)";
    cfg.folders        = std::move(folders);

    const auto r = writeM7Pst(cfg);
    if (!r.ok) {
        std::cerr << "  writeM7Pst failed: " << r.message << "\n";
        return 1;
    }
    std::cout << "  wrote " << pstPath << "\n";
    return 0;
}

int runContacts(const string& jsonPath, const string& pstPath)
{
    const auto jsonText = slurpFile(jsonPath);
    auto contacts = parseAny(jsonText,
        graph::parseGraphContact, graph::parseGraphContactList);

    std::cout << "  parsed " << contacts.size() << " contact(s)\n";

    M8ContactFolder folder;
    folder.displayName = "Contacts";
    folder.parentNid   = Nid{0x00008022u};
    folder.contacts.reserve(contacts.size());
    for (const auto& c : contacts) folder.contacts.push_back(&c);

    M8PstConfig cfg;
    cfg.path           = pstPath;
    cfg.providerUid    = kDefaultProviderUid;
    cfg.pstDisplayName = "PST Conversion (contacts)";
    cfg.folders        = { folder };

    const auto r = writeM8Pst(cfg);
    if (!r.ok) {
        std::cerr << "  writeM8Pst failed: " << r.message << "\n";
        return 1;
    }
    std::cout << "  wrote " << pstPath << "\n";
    return 0;
}

int runCalendar(const string& jsonPath, const string& pstPath)
{
    const auto jsonText = slurpFile(jsonPath);
    auto events = parseAny(jsonText,
        graph::parseGraphEvent, graph::parseGraphEventList);

    std::cout << "  parsed " << events.size() << " event(s)\n";

    // Folder synthesis (mirror runMail). The exporter stamps each
    // event's source-calendar path onto e.folderPath
    // ("Calendar/Default", "Calendar/United States holidays", ...).
    // Group by full path and synthesise one M9CalendarFolder per node
    // so Outlook renders the source mailbox's multi-calendar layout
    // instead of a flat dump under one "Calendar" folder. Intermediate
    // path levels (e.g. "Calendar" when only "Calendar/Default"
    // appears) are inserted as empty container folders so the wizard's
    // parent-resolver can find them.
    std::vector<string> folderOrder;
    std::unordered_map<string, size_t> pathToIdx;
    std::vector<vector<const graph::GraphEvent*>> bucketByIdx;

    auto ensureFolder = [&](const string& fullPath) -> size_t {
        auto it = pathToIdx.find(fullPath);
        if (it != pathToIdx.end()) return it->second;
        const size_t idx = folderOrder.size();
        folderOrder.push_back(fullPath);
        pathToIdx.emplace(fullPath, idx);
        bucketByIdx.emplace_back();
        return idx;
    };

    for (const auto& e : events) {
        const string norm = normalizeFolderPath(e.folderPath);
        const auto parts = splitFolderPath(norm);
        string accumulated;
        for (size_t i = 0; i < parts.size(); ++i) {
            if (!accumulated.empty()) accumulated.push_back('/');
            accumulated += parts[i];
            ensureFolder(accumulated);
        }
        const size_t leafIdx = ensureFolder(norm);
        bucketByIdx[leafIdx].push_back(&e);
    }

    // normalizeFolderPath returns "Inbox" for empty input — which is
    // wrong for calendar. Override the legacy single-folder case by
    // renaming the synthetic top-level path to "Calendar" when no
    // event carries a real folderPath.
    if (folderOrder.size() == 1 && folderOrder[0] == "Inbox" &&
        !bucketByIdx[0].empty()) {
        folderOrder[0] = "Calendar";
        pathToIdx.clear();
        pathToIdx.emplace("Calendar", 0);
    }

    std::vector<M9CalendarFolder> folders;
    folders.reserve(folderOrder.size());
    for (size_t i = 0; i < folderOrder.size(); ++i) {
        const string& full = folderOrder[i];
        const auto parts = splitFolderPath(full);
        M9CalendarFolder f;
        f.displayName = parts.empty() ? string("Calendar") : parts.back();
        f.path        = full;
        if (parts.size() > 1) {
            f.parentPath.clear();
            for (size_t j = 0; j + 1 < parts.size(); ++j) {
                if (!f.parentPath.empty()) f.parentPath.push_back('/');
                f.parentPath += parts[j];
            }
        }
        f.parentNid      = Nid{0x00008022u};
        f.containerClass = "IPF.Appointment";
        f.events.reserve(bucketByIdx[i].size());
        for (auto* ep : bucketByIdx[i]) f.events.push_back(ep);
        folders.push_back(std::move(f));
    }

    if (folders.empty()) {
        // Defensive: zero events → emit a placeholder Calendar so the
        // writer still produces a valid PST instead of aborting.
        M9CalendarFolder placeholder;
        placeholder.displayName    = "Calendar";
        placeholder.path           = "Calendar";
        placeholder.parentNid      = Nid{0x00008022u};
        placeholder.containerClass = "IPF.Appointment";
        folders.push_back(std::move(placeholder));
    }

    std::cout << "  synthesised " << folders.size() << " folder(s) from "
              << events.size() << " event(s)\n";

    M9PstConfig cfg;
    cfg.path           = pstPath;
    cfg.providerUid    = kDefaultProviderUid;
    cfg.pstDisplayName = "PST Conversion (calendar)";
    cfg.folders        = std::move(folders);

    const auto r = writeM9Pst(cfg);
    if (!r.ok) {
        std::cerr << "  writeM9Pst failed: " << r.message << "\n";
        return 1;
    }
    std::cout << "  wrote " << pstPath << "\n";
    return 0;
}

} // namespace

int main(int argc, char** argv)
{
    if (argc != 4) {
        usage(argv[0]);
        return 2;
    }
    const string kind     = argv[1];
    const string jsonPath = argv[2];
    const string pstPath  = argv[3];

    std::cout << "pst_convert: kind=" << kind
              << " input=" << jsonPath
              << " output=" << pstPath << "\n";

    try {
        if (kind == "mail")     return runMail(jsonPath, pstPath);
        if (kind == "contacts") return runContacts(jsonPath, pstPath);
        if (kind == "calendar") return runCalendar(jsonPath, pstPath);

        std::cerr << "unknown kind: " << kind
                  << " (expected mail|contacts|calendar)\n";
        usage(argv[0]);
        return 2;
    } catch (const std::exception& e) {
        std::cerr << "ERROR: " << e.what() << "\n";
        return 1;
    }
}
