// pstwriter/src/data_tree.hpp
//
// Shared by the mail / calendar / contact writers: lay out node data of
// any size as an NDB data tree, and a subnode list of any length as an
// SLBLOCK / SIBLOCK tree ([MS-PST] §2.2.2.8.3.2-3). Callers own BID
// allocation and the storage of plain data blocks; the X/XX/SL/SI blocks
// planned here are encoded by the caller once file offsets are known.

#pragma once

#include "block.hpp"
#include "types.hpp"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <utility>
#include <vector>

namespace pstwriter {

constexpr size_t kXBlockMaxChildren = (kMaxBlockPayload - 8u) / kXBlockEntrySize; // 1021
constexpr size_t kSlBlockMaxEntries = (kMaxBlockPayload - 8u) / 24u;               // 340
constexpr size_t kSiBlockMaxEntries = (kMaxBlockPayload - 8u) / 16u;               // 510

// cLevel 1 = XBLOCK over data blocks, 2 = XXBLOCK over XBLOCKs.
struct XBlockPlan {
    Bid              bid;
    uint8_t          cLevel;
    uint32_t         lcbTotal;
    std::vector<Bid> children;
};

// An SLBLOCK (sl non-empty) or SIBLOCK (si non-empty).
struct SubnodeBlockPlan {
    Bid                  bid;
    std::vector<SlEntry> sl;
    std::vector<SiEntry> si;
};

// One data block when `body` fits (<= 8176 bytes), else 8176-byte data
// blocks under an XBLOCK, or an XXBLOCK of XBLOCKs (up to ~8.5 GB; the
// 32-bit lcbTotal caps one value at 4 GiB). addData(vector<uint8_t>)
// stores one data block and returns its (data) BID; allocInternal()
// returns a fresh internal BID. Returns the tree's root BID.
template <class AddData, class AllocInternal>
Bid scheduleDataTree(std::vector<uint8_t> body, AddData&& addData,
                     AllocInternal&& allocInternal, std::vector<XBlockPlan>& xBlocks)
{
    const size_t total = body.size();
    if (total <= kMaxBlockPayload) return addData(std::move(body));
    if (total > std::numeric_limits<uint32_t>::max()) {
        throw std::length_error("node data over 4 GiB");
    }
    std::vector<Bid>      bids;
    std::vector<uint32_t> sizes;
    for (size_t off = 0; off < total; off += kMaxBlockPayload) {
        const size_t cz = std::min(kMaxBlockPayload, total - off);
        bids.push_back(addData(std::vector<uint8_t>(
            body.begin() + static_cast<std::ptrdiff_t>(off),
            body.begin() + static_cast<std::ptrdiff_t>(off + cz))));
        sizes.push_back(static_cast<uint32_t>(cz));
    }
    std::vector<uint8_t>().swap(body);
    if (bids.size() <= kXBlockMaxChildren) {
        const Bid b = allocInternal();
        xBlocks.push_back({b, uint8_t{1}, static_cast<uint32_t>(total), std::move(bids)});
        return b;
    }
    std::vector<Bid> xs;
    for (size_t i = 0; i < bids.size(); i += kXBlockMaxChildren) {
        const size_t take = std::min(kXBlockMaxChildren, bids.size() - i);
        uint32_t lcb = 0;
        for (size_t j = 0; j < take; ++j) lcb += sizes[i + j];
        const Bid b = allocInternal();
        xBlocks.push_back({b, uint8_t{1}, lcb,
                           std::vector<Bid>(bids.begin() + static_cast<std::ptrdiff_t>(i),
                                            bids.begin() + static_cast<std::ptrdiff_t>(i + take))});
        xs.push_back(b);
    }
    const Bid root = allocInternal();
    xBlocks.push_back({root, uint8_t{2}, static_cast<uint32_t>(total), std::move(xs)});
    return root;
}

// Subnode tree for one node: an SLBLOCK, or (over 340 entries) SLBLOCKs
// under an SIBLOCK. Entries are sorted by NID here. Returns the root BID
// for the node's bidSub.
template <class AllocInternal>
Bid scheduleSubnodeTree(std::vector<SlEntry> entries, AllocInternal&& allocInternal,
                        std::vector<SubnodeBlockPlan>& out)
{
    std::sort(entries.begin(), entries.end(),
              [](const SlEntry& a, const SlEntry& b) { return a.nid.value < b.nid.value; });
    if (entries.size() <= kSlBlockMaxEntries) {
        const Bid b = allocInternal();
        out.push_back({b, std::move(entries), {}});
        return b;
    }
    std::vector<SiEntry> si;
    for (size_t i = 0; i < entries.size(); i += kSlBlockMaxEntries) {
        const size_t take = std::min(kSlBlockMaxEntries, entries.size() - i);
        const Bid b = allocInternal();
        si.emplace_back(entries[i].nid, b);
        out.push_back({b, std::vector<SlEntry>(entries.begin() + static_cast<std::ptrdiff_t>(i),
                                               entries.begin() + static_cast<std::ptrdiff_t>(i + take)), {}});
    }
    if (si.size() > kSiBlockMaxEntries) {
        throw std::length_error("node has more than 173,400 subnodes");
    }
    const Bid root = allocInternal();
    out.push_back({root, {}, std::move(si)});
    return root;
}

inline std::vector<uint8_t> encodeXBlockPlan(const XBlockPlan& x, Ib ib)
{
    return x.cLevel == 1u
        ? buildXBlock(x.children.data(), x.children.size(), x.lcbTotal, x.bid, ib)
        : buildXXBlock(x.children.data(), x.children.size(), x.lcbTotal, x.bid, ib);
}

inline uint16_t xBlockPlanCb(const XBlockPlan& x)
{
    return static_cast<uint16_t>(8u + x.children.size() * kXBlockEntrySize);
}

inline std::vector<uint8_t> encodeSubnodeBlockPlan(const SubnodeBlockPlan& p, Ib ib)
{
    return p.si.empty() ? buildSlBlock(p.sl.data(), p.sl.size(), p.bid, ib)
                        : buildSiBlock(p.si.data(), p.si.size(), p.bid, ib);
}

inline uint16_t subnodeBlockPlanCb(const SubnodeBlockPlan& p)
{
    return static_cast<uint16_t>(p.si.empty() ? 8u + p.sl.size() * 24u
                                              : 8u + p.si.size() * 16u);
}

} // namespace pstwriter
