// itch.hpp: NASDAQ TotalView-ITCH 5.0, the part an order book needs. Decoding of the seven order messages, the
// table of live orders, and per-stock price levels with the best prices. Used by itch_prep (which cuts a window
// out of a day's file and checks the day up to it) and by tick_to_trade (the tick-to-trade pipeline).
//
// Message layout (big-endian; every message: type 1, stock locate 2, tracking number 2, timestamp 6 = ns since
// midnight). Sizes are checked against the file's length fields by itch_prep.
//   A add order (36): reference 8 @11, side 1 @19, shares 4 @20, stock 8 @24, price 4 @32      F (40): A + MPID 4
//   E executed (31): reference 8 @11, shares 4 @19, match 8 @23      C executed with price (36): E + printable 1, price 4
//   X cancel (23): reference 8 @11, shares 4 @19      D delete (19): reference 8 @11
//   U replace (35): original reference 8 @11, new reference 8 @19, shares 4 @27, price 4 @31
#pragma once
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <vector>

namespace itch {

inline uint16_t be16(const unsigned char *p) noexcept {
    uint16_t v;
    std::memcpy(&v, p, 2);
    return __builtin_bswap16(v);
}
inline uint32_t be32(const unsigned char *p) noexcept {
    uint32_t v;
    std::memcpy(&v, p, 4);
    return __builtin_bswap32(v);
}
inline uint64_t be64(const unsigned char *p) noexcept {
    uint64_t v;
    std::memcpy(&v, p, 8);
    return __builtin_bswap64(v);
}
inline uint64_t be48(const unsigned char *p) noexcept { return uint64_t(be16(p)) << 32 | be32(p + 2); }

// Length of each message type; 0 = not a type of ITCH 5.0.
inline unsigned size_of(unsigned char type) noexcept {
    switch (type) {
    case 'S': return 12; case 'R': return 39; case 'H': return 25; case 'Y': return 20; case 'L': return 26;
    case 'V': return 35; case 'W': return 12; case 'K': return 28; case 'J': return 35; case 'h': return 21;
    case 'A': return 36; case 'F': return 40; case 'E': return 31; case 'C': return 36; case 'X': return 23;
    case 'D': return 19; case 'U': return 35; case 'P': return 44; case 'Q': return 40; case 'B': return 19;
    case 'I': return 50; case 'N': return 20;
    default: return 0;
    }
}
inline bool is_order_message(unsigned char t) noexcept { return t == 'A' || t == 'F' || t == 'E' || t == 'C' || t == 'X' || t == 'D' || t == 'U'; }
inline uint64_t timestamp_of(const unsigned char *m) noexcept { return be48(m + 5); }

// A decoded order message: what the feed handler hands to the book. 32 bytes.
struct Event {
    uint64_t ref, ref2; // ref2: the new reference of a replace
    uint32_t shares, price, idx;
    uint16_t locate;
    uint8_t type, side; // type: 'A' add, 'E' executed, 'X' cancel, 'D' delete, 'U' replace. side: 0 buy, 1 sell
};
inline Event decode(const unsigned char *m, uint32_t idx) noexcept {
    Event e{};
    e.idx = idx, e.locate = be16(m + 1), e.ref = be64(m + 11);
    switch (m[0]) {
    case 'A': case 'F': e.type = 'A', e.side = m[19] == 'S', e.shares = be32(m + 20), e.price = be32(m + 32); break;
    case 'E': case 'C': e.type = 'E', e.shares = be32(m + 19); break;
    case 'X': e.type = 'X', e.shares = be32(m + 19); break;
    case 'D': e.type = 'D'; break;
    default: e.type = 'U', e.ref2 = be64(m + 19), e.shares = be32(m + 27), e.price = be32(m + 31); break;
    }
    return e;
}

// Live orders by reference number: open addressing, linear probing, deletion by shifting back.
struct OrderMap {
    struct Entry {
        uint64_t ref;
        uint32_t price, shares;
        uint16_t locate;
        uint8_t side, used;
    };
    std::vector<Entry> t;
    uint64_t mask;
    unsigned shift;
    size_t live = 0;
    explicit OrderMap(unsigned bits) : t(size_t(1) << bits), mask((uint64_t(1) << bits) - 1), shift(64 - bits) {}
    size_t home(uint64_t ref) const noexcept { return size_t((ref * 0x9e3779b97f4a7c15ull) >> shift); }
    Entry *find(uint64_t ref) noexcept {
        for (size_t i = home(ref);; i = (i + 1) & mask) {
            if (!t[i].used) return nullptr;
            if (t[i].ref == ref) return &t[i];
        }
    }
    Entry *insert(uint64_t ref) noexcept { // nullptr: already there
        if (live * 10 >= t.size() * 7) std::fprintf(stderr, "order table too full: raise --bits\n"), std::exit(1);
        for (size_t i = home(ref);; i = (i + 1) & mask) {
            if (!t[i].used) {
                t[i].used = 1, t[i].ref = ref, ++live;
                return &t[i];
            }
            if (t[i].ref == ref) return nullptr;
        }
    }
    void erase(Entry *e) noexcept {
        size_t i = size_t(e - t.data());
        for (;;) {
            size_t j = i;
            for (;;) {
                j = (j + 1) & mask;
                if (!t[j].used) {
                    t[i].used = 0, --live;
                    return;
                }
                const size_t k = home(t[j].ref); // may the entry at j move back to the hole at i?
                if (i <= j ? (k <= i || k > j) : (k <= i && k > j)) break;
            }
            t[i] = t[j], i = j;
        }
    }
};

// One stock's price levels, each side sorted so that the best price is last (cheap to add and remove there).
struct Level {
    uint32_t price;
    uint32_t orders;
    uint64_t qty;
};
struct Book {
    std::vector<Level> side[2]; // 0: bids, ascending; 1: asks, descending
    uint32_t best(int s) const noexcept { return side[s].empty() ? 0 : side[s].back().price; }
    static bool before(int s, uint32_t a, uint32_t b) noexcept { return s == 0 ? a < b : a > b; }
    void add(int s, uint32_t price, uint32_t shares) {
        std::vector<Level> &v = side[s];
        size_t i = v.size();
        while (i > 0 && before(s, price, v[i - 1].price)) --i; // from the best price: where the traffic is
        if (i > 0 && v[i - 1].price == price) v[i - 1].qty += shares, ++v[i - 1].orders;
        else v.insert(v.begin() + long(i), Level{price, 1, shares});
    }
    bool remove(int s, uint32_t price, uint32_t shares, bool whole_order) noexcept { // false: no such level
        std::vector<Level> &v = side[s];
        size_t i = v.size();
        while (i > 0 && before(s, price, v[i - 1].price)) --i;
        if (i == 0 || v[i - 1].price != price || v[i - 1].qty < shares) return false;
        v[i - 1].qty -= shares;
        if (whole_order && --v[i - 1].orders == 0) v.erase(v.begin() + long(i - 1));
        return true;
    }
};

// The book of every stock, fed with decoded events. apply() returns which best prices of the event's stock moved
// (bit 0: bid, bit 1: ask) and counts what does not add up (an unknown order, a wrong stock, more shares than left).
struct Market {
    OrderMap orders;
    std::vector<Book> books;
    uint64_t errors = 0;
    explicit Market(unsigned bits) : orders(bits), books(65536) {}
    void load(uint64_t ref, uint16_t locate, uint8_t side, uint32_t price, uint32_t shares) { // an order live before the window
        OrderMap::Entry *o = orders.insert(ref);
        if (!o) { ++errors; return; }
        o->price = price, o->shares = shares, o->locate = locate, o->side = side;
        books[locate].add(side, price, shares);
    }
    unsigned apply(const Event &e) {
        Book &b = books[e.locate];
        const uint32_t bid = b.best(0), ask = b.best(1);
        if (e.type == 'A') {
            OrderMap::Entry *o = orders.insert(e.ref);
            if (!o) { ++errors; return 0; }
            o->price = e.price, o->shares = e.shares, o->locate = e.locate, o->side = e.side;
            b.add(e.side, e.price, e.shares);
        } else {
            OrderMap::Entry *o = orders.find(e.ref);
            if (!o || o->locate != e.locate) { ++errors; return 0; }
            if (e.type == 'E' || e.type == 'X') {
                if (e.shares > o->shares) { ++errors; return 0; }
                const bool all = e.shares == o->shares;
                if (!b.remove(o->side, o->price, e.shares, all)) ++errors;
                if (all) orders.erase(o);
                else o->shares -= e.shares;
            } else {
                const uint8_t s = o->side;
                if (!b.remove(s, o->price, o->shares, true)) ++errors;
                orders.erase(o);
                if (e.type == 'U') {
                    OrderMap::Entry *n = orders.insert(e.ref2);
                    if (!n) { ++errors; return 0; }
                    n->price = e.price, n->shares = e.shares, n->locate = e.locate, n->side = s;
                    b.add(s, e.price, e.shares);
                }
            }
        }
        return unsigned(b.best(0) != bid) | unsigned(b.best(1) != ask) << 1;
    }
};

// The prepared file: a snapshot of the orders live at the start of the window, then the window's order messages as
// they are in the day's file (2-byte length, message).
constexpr uint64_t kMagic = 0x3168637469747474ull; // "tttitch1"
struct FileHead {
    uint64_t magic, n_snapshot, n_window, window_bytes, from_ns, first_ts, last_ts, day_messages;
};
struct SnapshotOrder {
    uint64_t ref;
    uint32_t price, shares;
    uint16_t locate;
    uint8_t side, pad;
};

} // namespace itch
