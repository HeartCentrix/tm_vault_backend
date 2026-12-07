// pstwriter/writer.cpp
//
// M2: writeEmptyPst — 5-page empty PST skeleton.
// M3: writeBlocksPst / writeXBlockPst — multi-block PSTs.

#include "writer.hpp"

#include "block.hpp"
#include "nbt.hpp"
#include "ndb.hpp"
#include "page.hpp"
#include "types.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

using namespace std;

namespace pstwriter {

namespace {

// File offsets of the post-header pages in the M2 skeleton.
//
// Per [MS-PST] §2.6.1.1 + §3.2 sample, the FIRST AMap of a Unicode 2.0
// PST sits at file offset 0x4400 — NOT 0x400 — leaving a 0x4000-byte
// region after the HEADER for fixed-allocation content (zero-pad in
// our minimal writer; real Outlook puts a DList there). Bytes
// [0, kIbAMap) are not tracked by any AMap; they are permanent
// HEADER region. AMap[0]'s bitmap covers [kIbAMap, kIbAMap + 0x3E000).
//
// Cross-check from the §3.2 sample: ROOT.ibAMapLast = 0x9B4400, so
// `(0x9B4400 - 0x4400) / kAMapCoverage = exactly 40` — first AMap at
// 0x4400, 41 AMaps total, AMap[40] at 0x9B4400. M11-G corrected this
// from the long-standing wrong value of 0x400 (which made real
// Outlook reject the file with `Read(@4400) ... ptype=84 expected`).
constexpr uint64_t kIbDList = 0x4200;  // DLISTPAGE — required by scanpst
constexpr uint64_t kIbAMap  = 0x4400;
// PMap page at 0x4600 — [MS-PST] §2.6 mandates the page be physically
// present even though PMap is deprecated for use (DList replaced it).
// The bitmap is filled with 0xFF (PMap inverse semantics: bit=1 means
// FREE) to byte-match real Outlook PSTs (round-11 used a zero-bitmap,
// which Outlook quarantined because zero meant "all allocated"
// inconsistent with the AMap).
constexpr uint64_t kIbPMap  = 0x4600;
constexpr uint64_t kIbNbt   = 0x4800;
constexpr uint64_t kIbBbt   = 0x4A00;
constexpr uint64_t kIbEof   = 0x4C00;

// Pad up to the DList (everything between HEADER and 0x4200 is zero).
constexpr size_t kHeaderPadBytes   = kIbDList - kHeaderSize;  // 0x4200 - 0x234 = 16332
// (Legacy name kept for any callers still doing the pre-DList full pad.)

// Helper: write `n` bytes from `data` to `fp`. Returns true on full success.
bool writeAll(FILE* fp, const void* data, size_t n) noexcept
{
    return fwrite(data, 1, n, fp) == n;
}

WriteResult fail(const char* what) noexcept
{
    WriteResult r;
    r.ok      = false;
    r.message = what;
    return r;
}

uint64_t alignUp(uint64_t v, uint64_t a) noexcept
{
    return (v + (a - 1)) & ~(a - 1);
}

// Free bytes reported by AMap[0]'s bitmap. Coverage range is
// [kIbAMap, kIbAMap + kAMapCoverage); bytes within range that are
// below `fileEof` are marked allocated, the rest free. Bytes
// [0, kIbAMap) are HEADER region — NOT tracked by any AMap.
//
// For multi-AMap files (fileEof > kIbAMap + kAMapCoverage), this
// helper only describes AMap[0] — additional AMaps are emitted at
// (kIbAMap + N × kAMapCoverage) and each carries its own
// cbAMapFree contribution.
uint64_t cbAMapFreeFor(uint64_t fileEof) noexcept
{
    const uint64_t coverageEnd  = kIbAMap + kAMapCoverage;
    const uint64_t allocatedEnd = fileEof < coverageEnd ? fileEof : coverageEnd;
    const uint64_t allocatedBytes =
        allocatedEnd > kIbAMap ? (allocatedEnd - kIbAMap) : 0;
    const uint64_t allocatedBits =
        (allocatedBytes + kBytesPerAMapBit - 1) / kBytesPerAMapBit;
    const uint64_t totalBits = static_cast<uint64_t>(kAMapBitmapBytes) * 8ull;
    return (totalBits - allocatedBits) * kBytesPerAMapBit;
}

FILE* openWb(const string& path) noexcept
{
#if defined(_MSC_VER)
    FILE* fp = nullptr;
    if (fopen_s(&fp, path.c_str(), "wb") != 0) return nullptr;
    return fp;
#else
    return std::fopen(path.c_str(), "wb");
#endif
}

} // anonymous namespace

// ===========================================================================
// M2: empty PST
// ===========================================================================
WriteResult writeEmptyPst(const string& path) noexcept
{
    // AMap occupies internal bid index 1 in the M2 reservation table, but
    // its PAGETRAILER.bid is set from its ib by buildAMap (M11-E).
    const Bid bidNbt  = Bid::makeInternal(2ull); // 0x0B
    const Bid bidBbt  = Bid::makeInternal(3ull); // 0x0F
    const Bid bidNextP{Bid::makeInternal(4ull)}; // 0x13
    const Bid bidNextB{Bid::makeData(1ull)};     // 0x04

    WriterState state{};
    state.dwUnique          = 1u;
    state.bidNextP          = bidNextP;
    state.bidNextB          = bidNextB;
    state.root.ibFileEof    = Ib{kIbEof};
    state.root.ibAMapLast   = Ib{kIbAMap};
    state.root.fAMapValid   = kAMapValid2;
    state.root.cbPMapFree   = 0ull;
    state.root.cbAMapFree   = cbAMapFreeFor(kIbEof);
    state.root.brefNbt      = Bref{bidNbt, Ib{kIbNbt}};
    state.root.brefBbt      = Bref{bidBbt, Ib{kIbBbt}};
    populateFreshRgnid(state);

    const auto header = serializeHeader(state);
    const auto dlist  = buildDListPage(kIbDList, kIbAMap, kIbEof);
    const auto amap   = buildAMap(Ib{kIbAMap}, kIbEof);
    const auto pmap   = buildEmptyPMap(kIbPMap);
    const auto nbt    = buildEmptyNbtLeaf(bidNbt, Ib{kIbNbt});
    const auto bbt    = buildEmptyBbtLeaf(bidBbt, Ib{kIbBbt});

    FILE* fp = openWb(path);
    if (fp == nullptr) return fail("fopen failed");

    bool ok = true;
    ok = ok && writeAll(fp, header.data(), header.size());
    {
        // Header pad: 0x234..0x4200 (16332 bytes), then DLISTPAGE at 0x4200.
        const vector<uint8_t> pad(kHeaderPadBytes, uint8_t{0});
        ok = ok && writeAll(fp, pad.data(), pad.size());
    }
    ok = ok && writeAll(fp, dlist.data(), dlist.size());
    ok = ok && writeAll(fp, amap.data(),  amap.size());
    ok = ok && writeAll(fp, pmap.data(),  pmap.size());
    ok = ok && writeAll(fp, nbt.data(),   nbt.size());
    ok = ok && writeAll(fp, bbt.data(),   bbt.size());

    if (std::fclose(fp) != 0) return fail("fclose failed");
    if (!ok) return fail("fwrite truncated");
    return WriteResult{};
}

// ===========================================================================
// M3: multi-block PST  (writeBlocksPst / writeXBlockPst)
// ===========================================================================
namespace {

// Internal multi-block layout, post-AMap+PMap (M11-G + Round-A):
//   blocksStartIb = kIbAMap + 2 × kPageSize  (= 0x4800; AMap + PMap)
//   for each block i:
//       offsets[i] = current; current += sizeOnDisk(block i)
//   bbtLeavesIb = alignUp(current, kPageSize)
//   {1 or more BBT leaves of 20 entries}
//   bbtRootIb   = bbtLeavesIb + n_leaves * kPageSize  (or = lone leaf)
//   nbtLeafIb   = (after BBT)
//   ibFileEof   = nbtLeafIb + kPageSize
constexpr uint64_t kBlocksStart = kIbPMap + kPageSize;   // 0x4800 (after PMap)
struct Layout {
    uint64_t blocksStartIb = kBlocksStart;
    vector<uint64_t> blockOffsets;        // ib of block i
    vector<size_t>   blockOnDiskSizes;    // total bytes of block i (multiple of 64)
    uint64_t blocksEndIb = kBlocksStart;  // exclusive

    vector<uint64_t> bbtLeafIbs;          // page-aligned offsets of BBT leaves
    uint64_t         bbtRootIb = 0;       // == bbtLeafIbs[0] if single leaf, else intermediate page
    uint64_t         nbtLeafIb = 0;
    uint64_t         ibFileEof = 0;
};

WriteResult buildAndWriteBlocksPst(const string&                    path,
                                   const vector<vector<uint8_t>>&   payloads,
                                   const vector<Bid>&               blockBids,
                                   const vector<vector<uint8_t>>&   blockBuffers,
                                   /*lifetime: writer pre-built blocks already, encoded.*/
                                   /*the M3 helpers below populate these.*/
                                   /*nbt:*/ /*empty in M3*/ Bid bidNbtLeaf,
                                   Bid bidBbtRoot,
                                   const vector<Bid>& bidBbtLeaves)
{
    // 1. Compute layout: pack blocks at 64-byte alignment from kBlocksStart
    //    (0x4600 — the byte right after AMap[0] at kIbAMap=0x4400).
    Layout L;
    L.blocksStartIb = kBlocksStart;

    L.blockOffsets.reserve(blockBuffers.size());
    L.blockOnDiskSizes.reserve(blockBuffers.size());
    uint64_t cursor = L.blocksStartIb;
    for (const auto& blk : blockBuffers) {
        L.blockOffsets.push_back(cursor);
        L.blockOnDiskSizes.push_back(blk.size());
        cursor += blk.size();
        // 64-byte alignment is already guaranteed by buildDataBlock /
        // buildXBlock etc. (each returns a buffer whose size is a
        // multiple of 64), so no explicit padding here.
    }
    L.blocksEndIb = cursor;

    // 2. Page-align cursor to the next 0x200 boundary for BBT leaves.
    cursor = alignUp(cursor, kPageSize);

    // 3. Reserve BBT leaves and (optionally) a BBT intermediate root.
    L.bbtLeafIbs.reserve(bidBbtLeaves.size());
    for (size_t i = 0; i < bidBbtLeaves.size(); ++i) {
        L.bbtLeafIbs.push_back(cursor);
        cursor += kPageSize;
    }
    if (bidBbtLeaves.size() == 1) {
        L.bbtRootIb = L.bbtLeafIbs.front();
    } else {
        L.bbtRootIb = cursor;
        cursor += kPageSize;
    }

    // 4. NBT leaf (empty for M3) — comes right after BBT.
    L.nbtLeafIb = cursor;
    cursor += kPageSize;

    L.ibFileEof = cursor;

    // 5. Build BBTENTRY records sorted by BID ascending.
    vector<BbtEntry> bbtEntries;
    bbtEntries.reserve(blockBids.size());
    for (size_t i = 0; i < blockBids.size(); ++i) {
        BbtEntry e;
        e.bref = Bref{blockBids[i], Ib{L.blockOffsets[i]}};
        // cb in BBTENTRY equals the BLOCKTRAILER cb for the same block,
        // which is the pre-encryption payload size for data blocks and
        // the structured body size for internal blocks.  Reading it
        // back from the on-disk trailer keeps the two in sync without
        // duplicate bookkeeping.
        const auto t = readBlockTrailer(blockBuffers[i].data(),
                                        blockBuffers[i].size());
        e.cb   = t.cb;
        // M11-K P6: cRef=2 matches Aspose-produced PSTs and clears
        // scanpst's "BBT entry has different refcount in RBT (1 vs 2)"
        // error (which is now `!!` in Outlook 16 strict mode, was `??`).
        // The minimum legal cRef per [MS-PST] §2.2.2.7.7.3 is 1; Outlook
        // strict-validation expects 2 because Outlook's own block-tree
        // walker counts ROOT and NBT-entry references as separate refs.
        e.cRef = 2u;
        bbtEntries.push_back(e);
    }
    sort(bbtEntries.begin(), bbtEntries.end(),
         [](const BbtEntry& a, const BbtEntry& b) {
             return a.bref.bid.value < b.bref.bid.value;
         });

    // 6. Distribute entries across leaf pages (up to 20 per leaf).
    vector<vector<BbtEntry>> perLeaf;
    perLeaf.resize(bidBbtLeaves.size());
    for (size_t i = 0; i < bbtEntries.size(); ++i) {
        const size_t leafIdx = i / kBbtMaxEntriesPerLeaf;
        perLeaf[leafIdx].push_back(bbtEntries[i]);
    }

    // 7. Build the actual BBT pages.
    vector<array<uint8_t, kPageSize>> bbtLeafPages;
    bbtLeafPages.reserve(bidBbtLeaves.size());
    vector<BtEntry> intermediateEntries;
    intermediateEntries.reserve(bidBbtLeaves.size());

    for (size_t i = 0; i < bidBbtLeaves.size(); ++i) {
        bbtLeafPages.push_back(buildBbtLeaf(perLeaf[i].data(),
                                            perLeaf[i].size(),
                                            bidBbtLeaves[i],
                                            Ib{L.bbtLeafIbs[i]}));
        if (!perLeaf[i].empty()) {
            // btkey of an intermediate-page entry is the BID of the
            // first BBTENTRY in the child leaf.
            const uint64_t btkey = perLeaf[i].front().bref.bid.value;
            intermediateEntries.emplace_back(btkey,
                                             Bref{bidBbtLeaves[i],
                                                  Ib{L.bbtLeafIbs[i]}});
        }
    }

    // The BBT root: either the single leaf (count == 1) or an
    // intermediate page (cLevel = 1) that addresses the leaves.
    array<uint8_t, kPageSize> bbtRootPage{};
    Bid bidBbtRootForRoot = bidBbtRoot;
    if (bidBbtLeaves.size() == 1) {
        bbtRootPage = bbtLeafPages.front();
        bidBbtRootForRoot = bidBbtLeaves.front();
    } else {
        bbtRootPage = buildBbtIntermediate(intermediateEntries.data(),
                                           intermediateEntries.size(),
                                           /*cLevel=*/1u,
                                           bidBbtRoot,
                                           Ib{L.bbtRootIb});
    }

    // NBT root: empty leaf, M3 doesn't register nodes.
    const auto nbtPage = buildEmptyNbtLeaf(bidNbtLeaf, Ib{L.nbtLeafIb});

    // 8. AMap[0]: covers [kIbAMap, kIbAMap + kAMapCoverage). Bits for
    // bytes within [kIbAMap, ibFileEof) are set; rest free. The 16 KB
    // [0x400, 0x4400) HEADER region is NOT tracked by any AMap (M11-G).
    // PAGETRAILER.bid set from ib by buildAMap (M11-E).
    const auto amap   = buildAMap(Ib{kIbAMap}, L.ibFileEof);

    // PMap[0] at 0x4600 — [MS-PST] §2.6 mandated, body all-0xFF (Round-A).
    const auto pmap   = buildEmptyPMap(kIbPMap);

    // DLISTPAGE at 0x4200 — required by scanpst (M11-N). See the
    // buildDListPage commentary in page.cpp for why this matters.
    const auto dlist  = buildDListPage(kIbDList, kIbAMap, L.ibFileEof);

    // 9. HEADER.
    WriterState state{};
    state.dwUnique         = 1u;
    state.bidNextP         = Bid::makeInternal(0x10ull);     // arbitrary > all used page BIDs
    state.bidNextB         = Bid::makeData(blockBids.size() + 1ull);
    state.root.ibFileEof   = Ib{L.ibFileEof};
    state.root.ibAMapLast  = Ib{kIbAMap};
    state.root.cbAMapFree  = cbAMapFreeFor(L.ibFileEof);
    state.root.cbPMapFree  = 0ull;
    state.root.fAMapValid  = kAMapValid2;
    state.root.brefNbt     = Bref{bidNbtLeaf, Ib{L.nbtLeafIb}};
    state.root.brefBbt     = Bref{bidBbtRootForRoot, Ib{L.bbtRootIb}};
    populateFreshRgnid(state);

    const auto header = serializeHeader(state);

    // 10. Write file in order. Pad between sections as needed.
    FILE* fp = openWb(path);
    if (fp == nullptr) return fail("fopen failed");

    bool ok = true;
    uint64_t writtenIb = 0;

    auto padTo = [&](uint64_t targetIb) {
        if (targetIb > writtenIb) {
            const size_t n = static_cast<size_t>(targetIb - writtenIb);
            const vector<uint8_t> pad(n, uint8_t{0});
            ok = ok && writeAll(fp, pad.data(), pad.size());
            writtenIb = targetIb;
        }
    };
    auto emit = [&](const void* data, size_t n) {
        ok = ok && writeAll(fp, data, n);
        writtenIb += n;
    };

    emit(header.data(), header.size());          // 0x000..0x233
    padTo(kIbDList);                             // 0x234..0x41FF (zero-pad)
    emit(dlist.data(), dlist.size());            // 0x4200..0x43FF (DLISTPAGE)
    emit(amap.data(), amap.size());              // 0x4400..0x45FF (AMap[0])
    emit(pmap.data(), pmap.size());              // 0x4600..0x47FF (PMap[0])
    padTo(L.blocksStartIb);                      // 0x4800 onward (blocks)

    for (const auto& blk : blockBuffers) {
        emit(blk.data(), blk.size());
    }

    padTo(L.bbtLeafIbs.empty() ? L.bbtRootIb : L.bbtLeafIbs.front());
    for (size_t i = 0; i < bbtLeafPages.size(); ++i) {
        // If we used the single-leaf shortcut, the leaf IS the root and
        // we don't write it twice.
        if (bidBbtLeaves.size() == 1) {
            // root will be written via bbtRootPage below.
            break;
        }
        emit(bbtLeafPages[i].data(), bbtLeafPages[i].size());
    }
    padTo(L.bbtRootIb);
    emit(bbtRootPage.data(), bbtRootPage.size());

    padTo(L.nbtLeafIb);
    emit(nbtPage.data(), nbtPage.size());

    if (std::fclose(fp) != 0) return fail("fclose failed");
    if (!ok)                  return fail("fwrite truncated");

    // Suppress unused-parameter warnings for parameters retained for
    // future M5 expansion.
    (void)payloads;
    return WriteResult{};
}

} // anonymous namespace

WriteResult writeBlocksPst(const string&                  path,
                           const vector<vector<uint8_t>>& dataBlocks) noexcept
{
    if (dataBlocks.size() > kBbtMaxEntriesPerLeaf * kBtMaxEntriesPerPage) {
        return fail("M3 BBT supports at most 400 blocks (1 intermediate level)");
    }

    // Allocate sequential data BIDs and build encoded blocks at to-be-
    // determined offsets.  Block file offsets are filled in by
    // buildAndWriteBlocksPst — but we need the BLOCKTRAILER's `ib`
    // (used in wSig) at construction time. So: pack first, build
    // second.
    vector<Bid> blockBids;
    blockBids.reserve(dataBlocks.size());
    for (size_t i = 0; i < dataBlocks.size(); ++i) {
        blockBids.push_back(Bid::makeData(i + 1ull));
    }

    // First pass: provisional offsets at 64-byte alignment, starting
    // from kBlocksStart (= 0x4600 — right after AMap[0]).
    uint64_t cursor = kBlocksStart;
    vector<uint64_t> ibs;
    ibs.reserve(dataBlocks.size());
    for (const auto& p : dataBlocks) {
        ibs.push_back(cursor);
        cursor += roundBlockSize(p.size());
    }

    // Second pass: build encoded blocks.
    vector<vector<uint8_t>> built;
    built.reserve(dataBlocks.size());
    for (size_t i = 0; i < dataBlocks.size(); ++i) {
        built.push_back(buildDataBlock(dataBlocks[i].data(),
                                       dataBlocks[i].size(),
                                       blockBids[i],
                                       Ib{ibs[i]},
                                       CryptMethod::Permute));
    }

    // BBT plumbing: leaf count, IDs.
    const size_t nLeaves =
        (dataBlocks.size() == 0)
            ? 1u
            : (dataBlocks.size() + kBbtMaxEntriesPerLeaf - 1) / kBbtMaxEntriesPerLeaf;

    vector<Bid> bidBbtLeaves;
    bidBbtLeaves.reserve(nLeaves);
    Bid nextPageBid = Bid::makeInternal(2ull); // 0x0B onwards (AMap = 0x07)
    for (size_t i = 0; i < nLeaves; ++i) {
        bidBbtLeaves.push_back(nextPageBid);
        nextPageBid = Bid{nextPageBid.value + 4ull};
    }
    const Bid bidBbtRoot = (nLeaves == 1) ? bidBbtLeaves.front() : nextPageBid;
    if (nLeaves > 1) nextPageBid = Bid{nextPageBid.value + 4ull};
    const Bid bidNbtLeaf = nextPageBid;

    return buildAndWriteBlocksPst(path,
                                  dataBlocks,
                                  blockBids,
                                  built,
                                  bidNbtLeaf,
                                  bidBbtRoot,
                                  bidBbtLeaves);
}

// ---------------------------------------------------------------------------
// writeXBlockPst — split `payload` into `chunkSize`-byte data blocks and
// indirect them via one XBLOCK.
// ---------------------------------------------------------------------------
WriteResult writeXBlockPst(const string&  path,
                           const uint8_t* payload,
                           size_t         cbPayload,
                           size_t         chunkSize) noexcept
{
    if (chunkSize == 0)              return fail("chunkSize must be > 0");
    if (chunkSize > kMaxBlockPayload) return fail("chunkSize too large");
    if (cbPayload == 0)               return fail("XBLOCK requires a non-empty payload");

    const size_t nDataBlocks = (cbPayload + chunkSize - 1) / chunkSize;
    if (nDataBlocks > 1019) return fail("XBLOCK can address at most ~1019 children");

    // Allocate BIDs:  data blocks 1..N (data flag), XBLOCK = N+1 (internal).
    vector<Bid> dataBids;
    dataBids.reserve(nDataBlocks);
    for (size_t i = 0; i < nDataBlocks; ++i) {
        dataBids.push_back(Bid::makeData(i + 1ull));
    }
    const Bid xblockBid = Bid::makeInternal(nDataBlocks + 1ull);

    vector<Bid>  blockBids;       blockBids.reserve(nDataBlocks + 1);
    vector<Ib>   blockIbs;        blockIbs.reserve(nDataBlocks + 1);

    // Provisional offsets, starting from kBlocksStart (= 0x4600 —
    // right after AMap[0] at kIbAMap=0x4400, M11-G).
    uint64_t cursor = kBlocksStart;
    vector<uint64_t> ibs;
    ibs.reserve(nDataBlocks + 1);
    for (size_t i = 0; i < nDataBlocks; ++i) {
        ibs.push_back(cursor);
        const size_t cbThis = (i + 1 == nDataBlocks)
            ? (cbPayload - i * chunkSize)
            : chunkSize;
        cursor += roundBlockSize(cbThis);
    }
    const uint64_t xblockIb = cursor;
    ibs.push_back(xblockIb);

    // Build the data blocks.
    vector<vector<uint8_t>> built;
    built.reserve(nDataBlocks + 1);
    for (size_t i = 0; i < nDataBlocks; ++i) {
        const size_t cbThis = (i + 1 == nDataBlocks)
            ? (cbPayload - i * chunkSize)
            : chunkSize;
        built.push_back(buildDataBlock(payload + i * chunkSize,
                                       cbThis,
                                       dataBids[i],
                                       Ib{ibs[i]},
                                       CryptMethod::Permute));
        blockBids.push_back(dataBids[i]);
    }

    // Build the XBLOCK referencing all data blocks.
    built.push_back(buildXBlock(dataBids.data(),
                                dataBids.size(),
                                static_cast<uint32_t>(cbPayload),
                                xblockBid,
                                Ib{xblockIb}));
    blockBids.push_back(xblockBid);

    // BBT plumbing.
    const size_t totalBlocks = nDataBlocks + 1;
    const size_t nLeaves =
        (totalBlocks + kBbtMaxEntriesPerLeaf - 1) / kBbtMaxEntriesPerLeaf;

    vector<Bid> bidBbtLeaves;
    bidBbtLeaves.reserve(nLeaves);
    Bid nextPageBid = Bid::makeInternal(0x100ull); // far above block BIDs
    for (size_t i = 0; i < nLeaves; ++i) {
        bidBbtLeaves.push_back(nextPageBid);
        nextPageBid = Bid{nextPageBid.value + 4ull};
    }
    const Bid bidBbtRoot = (nLeaves == 1) ? bidBbtLeaves.front() : nextPageBid;
    if (nLeaves > 1) nextPageBid = Bid{nextPageBid.value + 4ull};
    const Bid bidNbtLeaf = nextPageBid;

    return buildAndWriteBlocksPst(path,
                                  /*payloads=*/{},
                                  blockBids,
                                  built,
                                  bidNbtLeaf,
                                  bidBbtRoot,
                                  bidBbtLeaves);
}

// ===========================================================================
// M5 Phase D: writeM5Pst -- end-to-end PST with NBT entries (no orphan
// blocks). See writer.hpp for the layout/contract.
//
// Scale (TM-10): NBT and BBT are full multi-level B-trees (leaves +
// as many intermediate levels as needed, [MS-PST] §2.2.2.7.7), so the
// block / node count is bounded only by BID/NID space and disk. The
// allocation-map pages every slot needs ([MS-PST] §2.2.2.7.2-6) are
// reserved as the file grows: an AMap every 253,952 bytes, a PMap after
// every 8th AMap, an FMap after AMap 128 + 496k and an FPMap after AMap
// 8192 + 31744k (offsets 0x4600 / 0x1F04800 / 0x7C004800 for the first
// of each, matching the Microsoft PST SDK).
// ===========================================================================
namespace {

bool slotHasPMap (uint64_t k) noexcept { return k % 8u == 0u; }
bool slotHasFMap (uint64_t k) noexcept { return k >= 128u && (k - 128u) % 496u == 0u; }
bool slotHasFPMap(uint64_t k) noexcept { return k >= 8192u && (k - 8192u) % (496u * 64u) == 0u; }

uint64_t slotIb(uint64_t k) noexcept { return kIbAMap + k * kAMapCoverage; }

// Pages reserved at the start of map slot k (the AMap plus any PMap /
// FMap / FPMap that follow it back to back).
uint64_t slotRunBytes(uint64_t k) noexcept
{
    return kPageSize * (1u + (slotHasPMap(k) ? 1u : 0u)
                           + (slotHasFMap(k) ? 1u : 0u)
                           + (slotHasFPMap(k) ? 1u : 0u));
}

} // anonymous namespace

WriteResult writeM5Pst(const string&            path,
                       vector<M5DataBlockSpec>& blocks,
                       const vector<M5Node>&    nodes) noexcept
{
  try {
    // ---- 1. Layout ----------------------------------------------------------
    // Blocks then B-tree pages are packed from 0x4800. Whenever a placement
    // would overlap the next map slot, the slot's map pages are reserved and
    // the cursor skips past them. Slot 0 (AMap 0x4400 + PMap 0x4600) is
    // always present.
    uint64_t nSlots = 1;
    uint64_t cursor = kBlocksStart;

    auto place = [&](uint64_t size, uint64_t align) -> uint64_t {
        cursor = alignUp(cursor, align);
        while (slotIb(nSlots) < cursor + size) {
            cursor = alignUp(slotIb(nSlots) + slotRunBytes(nSlots), align);
            ++nSlots;
        }
        const uint64_t placed = cursor;
        cursor += size;
        return placed;
    };

    vector<uint64_t> blockIbs;
    blockIbs.reserve(blocks.size());
    for (const auto& b : blocks) {
        // Blocks come pre-sized to a multiple of 64 (kBlockOnDiskAlign).
        blockIbs.push_back(place(b.encodedBlock.size(), 64));
    }

    // B-tree pages, in placement (= file) order.
    struct PlacedPage { uint64_t ib; array<uint8_t, kPageSize> bytes; };
    vector<PlacedPage> pages;
    Bid nextPageBid = Bid::makeInternal(2ull); // 0x0B (0x07 = AMap legacy slot)
    auto allocPage = [&](uint64_t& ib) -> Bid {
        ib = place(kPageSize, kPageSize);
        const Bid b = nextPageBid;
        nextPageBid = Bid{nextPageBid.value + 4ull};
        return b;
    };

    // Build a B-tree over `n` sorted entries: leaves of `leafCap` entries,
    // then intermediate levels of kBtIntermediateMaxEntries until one root.
    // makeLeaf(begin, count, bid, ib) builds one leaf page; keyAt(i) is the
    // sort key of entry i. Returns the root BREF.
    auto buildTree = [&](size_t n, size_t leafCap, auto&& makeLeaf,
                         auto&& keyAt, uint8_t pageType) -> Bref {
        vector<BtEntry> level;
        const size_t nLeaves = n == 0 ? 1u : (n + leafCap - 1u) / leafCap;
        level.reserve(nLeaves);
        for (size_t l = 0; l < nLeaves; ++l) {
            const size_t begin = l * leafCap;
            const size_t count = n == 0 ? 0u : std::min(leafCap, n - begin);
            uint64_t ib = 0;
            const Bid bid = allocPage(ib);
            pages.push_back({ib, makeLeaf(begin, count, bid, Ib{ib})});
            level.emplace_back(count ? keyAt(begin) : 0ull, Bref{bid, Ib{ib}});
        }
        uint8_t cLevel = 0;
        while (level.size() > 1) {
            ++cLevel;
            vector<BtEntry> up;
            up.reserve((level.size() + kBtIntermediateMaxEntries - 1u)
                       / kBtIntermediateMaxEntries);
            for (size_t b = 0; b < level.size(); b += kBtIntermediateMaxEntries) {
                const size_t count = std::min(kBtIntermediateMaxEntries, level.size() - b);
                uint64_t ib = 0;
                const Bid bid = allocPage(ib);
                pages.push_back({ib, buildBtIntermediate(&level[b], count, cLevel,
                                                         pageType, bid, Ib{ib})});
                up.emplace_back(level[b].btkey, Bref{bid, Ib{ib}});
            }
            level.swap(up);
        }
        return level.front().bref;
    };

    // ---- 2. BBT -------------------------------------------------------------
    vector<BbtEntry> bbtEntries;
    bbtEntries.reserve(blocks.size());
    for (size_t i = 0; i < blocks.size(); ++i) {
        // M11-K P6: cRef=2 matches Aspose; satisfies Outlook 16 strict
        // validation. See M3 BBT writeBlocksPst path for full rationale.
        bbtEntries.emplace_back(Bref{blocks[i].bid, Ib{blockIbs[i]}}, blocks[i].cb, uint16_t{2u});
    }
    std::sort(bbtEntries.begin(), bbtEntries.end(),
              [](const BbtEntry& a, const BbtEntry& b) {
                  return a.bref.bid.value < b.bref.bid.value;
              });
    const Bref bbtRoot = buildTree(
        bbtEntries.size(), kBbtMaxEntriesPerLeaf,
        [&](size_t b, size_t c, Bid bid, Ib ib) {
            return buildBbtLeaf(bbtEntries.data() + b, c, bid, ib);
        },
        [&](size_t i) { return bbtEntries[i].bref.bid.value; },
        ptype::kBBT);
    vector<BbtEntry>().swap(bbtEntries);

    // ---- 3. NBT -------------------------------------------------------------
    vector<NbtEntry> nbtEntries;
    nbtEntries.reserve(nodes.size());
    for (const auto& n : nodes) {
        nbtEntries.emplace_back(n.nid, n.bidData, n.bidSub, n.nidParent);
    }
    std::sort(nbtEntries.begin(), nbtEntries.end(),
              [](const NbtEntry& a, const NbtEntry& b) {
                  return a.nid.value < b.nid.value;
              });
    const Bref nbtRoot = buildTree(
        nbtEntries.size(), kNbtLeafMaxEntries,
        [&](size_t b, size_t c, Bid bid, Ib ib) {
            return buildNbtLeaf(nbtEntries.data() + b, c, bid, ib);
        },
        [&](size_t i) { return static_cast<uint64_t>(nbtEntries[i].nid.value); },
        ptype::kNBT);

    const uint64_t ibFileEof = cursor;

    // ---- 4. Map pages, DList, HEADER -----------------------------------------
    uint64_t cbAMapFreeTotal = 0;
    for (uint64_t k = 0; k < nSlots; ++k) {
        const uint64_t ibN          = slotIb(k);
        const uint64_t coverageEnd  = ibN + kAMapCoverage;
        const uint64_t allocatedEnd = ibFileEof < coverageEnd ? ibFileEof : coverageEnd;
        const uint64_t allocatedB   = allocatedEnd > ibN ? (allocatedEnd - ibN) : 0;
        cbAMapFreeTotal += (kAMapCoverage > allocatedB) ? (kAMapCoverage - allocatedB) : 0;
    }
    // The DList holds at most 119 entries ([MS-PST] §2.2.2.7.4.2); only the
    // tail AMaps have free space in a packed file, so list the last ones.
    vector<uint64_t> dlistAmapIbs;
    for (uint64_t k = nSlots > 119u ? nSlots - 119u : 0u; k < nSlots; ++k) {
        dlistAmapIbs.push_back(slotIb(k));
    }
    const auto dlist = buildDListPageMulti(kIbDList, dlistAmapIbs, ibFileEof);

    WriterState state{};
    state.dwUnique         = 1u;
    state.bidNextP         = nextPageBid;
    state.bidNextB         = Bid::makeData(blocks.size() + 1ull);
    state.root.ibFileEof   = Ib{ibFileEof};
    state.root.ibAMapLast  = Ib{slotIb(nSlots - 1u)};
    state.root.cbAMapFree  = cbAMapFreeTotal;
    state.root.cbPMapFree  = 0ull;
    state.root.fAMapValid  = kAMapValid2;
    state.root.brefNbt     = nbtRoot;
    state.root.brefBbt     = bbtRoot;
    populateFreshRgnid(state);

    // M11-N: bump rgnid[] counts up to the actual max NID idx allocated,
    // PRESERVING the per-type low marker from populateFreshRgnid (which
    // mimics real-Outlook backup.pst's pattern: low marker is NOT the
    // array index — it's a per-type-group constant). Forcing low=type
    // surfaced as scanpst "Folder invalid high-water-mark" earlier.
    {
        uint32_t maxIdxByType[32] = {};
        bool seen[32] = {};
        for (const auto& n : nodes) {
            const uint32_t t = static_cast<uint32_t>(n.nid.value) & 0x1Fu;
            const uint32_t idx = static_cast<uint32_t>(n.nid.value) >> 5;
            if (!seen[t] || idx > maxIdxByType[t]) {
                maxIdxByType[t] = idx;
                seen[t] = true;
            }
        }
        for (uint32_t t = 0; t < 32u; ++t) {
            if (!seen[t]) continue;
            const uint32_t lowMarker = state.rgnid[t] & 0x1Fu;
            const uint32_t nextIdx   = maxIdxByType[t] + 1u;
            const uint32_t newRgnid  = (nextIdx << 5) | lowMarker;
            if (newRgnid > state.rgnid[t]) {
                state.rgnid[t] = newRgnid;
            }
        }
    }

    const auto header = serializeHeader(state);

    // ---- 5. Write file ------------------------------------------------------
    FILE* fp = openWb(path);
    if (fp == nullptr) return fail("fopen failed");

    bool ok = true;
    uint64_t writtenIb = 0;
    const vector<uint8_t> zeros(kAMapCoverage, uint8_t{0});
    auto padTo = [&](uint64_t targetIb) {
        while (ok && targetIb > writtenIb) {
            const size_t n = static_cast<size_t>(
                std::min<uint64_t>(targetIb - writtenIb, zeros.size()));
            ok = writeAll(fp, zeros.data(), n);
            writtenIb += n;
        }
    };
    auto emit = [&](const void* data, size_t n) {
        ok = ok && writeAll(fp, data, n);
        writtenIb += n;
    };

    // Map pages of slot k: AMap, then PMap / FMap / FPMap as applicable.
    // PAGETRAILER.bid == page ib for all of them (M11-E). Fill bytes follow
    // the Microsoft PST SDK: PMap 0xFF, FMap 0x00, FPMap 0xFF.
    uint64_t nextSlot = 0;
    auto emitSlot = [&](uint64_t k) {
        uint64_t ib = slotIb(k);
        padTo(ib);
        const auto amap = buildAMap(Ib{ib}, ibFileEof);
        emit(amap.data(), amap.size());
        ib += kPageSize;
        if (slotHasPMap(k)) {
            const auto pg = buildMapPage(ptype::kPMap, ib, 0xFFu);
            emit(pg.data(), pg.size()); ib += kPageSize;
        }
        if (slotHasFMap(k)) {
            const auto pg = buildMapPage(ptype::kFMap, ib, 0x00u);
            emit(pg.data(), pg.size()); ib += kPageSize;
        }
        if (slotHasFPMap(k)) {
            const auto pg = buildMapPage(ptype::kFPMap, ib, 0xFFu);
            emit(pg.data(), pg.size());
        }
    };
    auto padToWithMaps = [&](uint64_t targetIb) {
        while (nextSlot < nSlots && slotIb(nextSlot) < targetIb) {
            emitSlot(nextSlot++);
        }
        padTo(targetIb);
    };

    emit(header.data(), header.size());
    padTo(kIbDList);
    emit(dlist.data(), dlist.size());
    padToWithMaps(kBlocksStart);                 // slot 0: AMap 0x4400 + PMap 0x4600

    for (size_t i = 0; i < blocks.size() && ok; ++i) {
        // Callers pre-encode blocks against a linear layout; map-page
        // insertion shifts some of them, so re-derive the trailer wSig
        // (offset 2 of the 16-byte trailer) from the final ib. Payload,
        // BID and CRC are ib-independent.
        auto& bytes = blocks[i].encodedBlock;
        if (bytes.size() >= kBlockTrailerSize) {
            const uint16_t sig = computeBlockSig(blocks[i].bid, Ib{blockIbs[i]});
            const size_t off = bytes.size() - kBlockTrailerSize + 2;
            bytes[off]     = static_cast<uint8_t>(sig & 0xFFu);
            bytes[off + 1] = static_cast<uint8_t>((sig >> 8) & 0xFFu);
        }
        padToWithMaps(blockIbs[i]);
        emit(bytes.data(), bytes.size());
        vector<uint8_t>().swap(bytes);           // release as we go
    }
    for (const auto& pg : pages) {
        padToWithMaps(pg.ib);
        emit(pg.bytes.data(), pg.bytes.size());
    }
    padToWithMaps(ibFileEof);

    if (std::fclose(fp) != 0) return fail("fclose failed");
    if (!ok)                  return fail("fwrite truncated");
    return WriteResult{};
  } catch (const std::exception& e) {
    return fail(e.what());
  } catch (...) {
    return fail("writeM5Pst: unknown exception");
  }
}

} // namespace pstwriter
