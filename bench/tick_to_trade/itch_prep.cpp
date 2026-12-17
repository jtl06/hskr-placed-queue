// itch_prep: cuts a window out of one day of NASDAQ TotalView-ITCH 5.0 for tick_to_trade, and checks the day up to it.
//   zcat 01302019.NASDAQ_ITCH50.gz | itch_prep --from HH:MM:SS --count N --out FILE [--bits 24]
// Reads the day from the start: checks every message's length against its type, keeps the table of live orders
// (so that the window starts from the real state of every book), and counts what does not add up. At the first
// message with a timestamp at or after --from it writes the live orders, then the next N order messages unchanged.
#include "itch.hpp"

int main(int argc, char **argv) {
    const char *from = "09:30:00", *out = nullptr;
    uint64_t count = 4000000;
    unsigned bits = 24;
    for (int i = 1; i + 1 < argc; i += 2) {
        if (!std::strcmp(argv[i], "--from")) from = argv[i + 1];
        else if (!std::strcmp(argv[i], "--count")) count = std::strtoull(argv[i + 1], nullptr, 10);
        else if (!std::strcmp(argv[i], "--out")) out = argv[i + 1];
        else if (!std::strcmp(argv[i], "--bits")) bits = unsigned(std::atoi(argv[i + 1]));
    }
    int hh, mm, ss;
    if (!out || std::sscanf(from, "%d:%d:%d", &hh, &mm, &ss) != 3) return std::fprintf(stderr, "itch_prep --from HH:MM:SS --count N --out FILE < day\n"), 2;
    const uint64_t from_ns = (uint64_t(hh) * 3600 + uint64_t(mm) * 60 + uint64_t(ss)) * 1000000000ull;

    itch::OrderMap orders(bits);
    std::vector<unsigned char> window;
    std::vector<itch::SnapshotOrder> snap;
    uint64_t n = 0, bad_len = 0, unknown = 0, errors = 0, in_window = 0, per_type[256] = {}, win_type[256] = {}, max_live = 0, first_ts = 0, last_ts = 0;
    bool started = false;
    unsigned char len2[2], m[64];
    while (std::fread(len2, 1, 2, stdin) == 2) {
        const unsigned len = itch::be16(len2);
        if (len == 0 || len > sizeof m || std::fread(m, 1, len, stdin) != len) {
            std::fprintf(stderr, "message %llu: length %u: stopping\n", static_cast<unsigned long long>(n), len);
            ++bad_len;
            break;
        }
        ++n, ++per_type[m[0]];
        const unsigned want = itch::size_of(m[0]);
        if (!want) { ++unknown; continue; }
        if (want != len) { ++bad_len; continue; }
        if (!started && itch::timestamp_of(m) >= from_ns) {
            started = true;
            for (const itch::OrderMap::Entry &e : orders.t)
                if (e.used) snap.push_back(itch::SnapshotOrder{e.ref, e.price, e.shares, e.locate, e.side, 0});
        }
        if (!itch::is_order_message(m[0])) continue;
        if (started) {
            if (in_window == 0) first_ts = itch::timestamp_of(m);
            last_ts = itch::timestamp_of(m);
            window.insert(window.end(), len2, len2 + 2), window.insert(window.end(), m, m + len);
            ++win_type[m[0]];
            if (++in_window == count) break;
            continue; // the window's messages are applied by tick_to_trade, not here
        }
        const itch::Event e = itch::decode(m, 0);
        if (e.type == 'A') {
            itch::OrderMap::Entry *o = orders.insert(e.ref);
            if (!o) { ++errors; continue; }
            o->price = e.price, o->shares = e.shares, o->locate = e.locate, o->side = e.side;
        } else {
            itch::OrderMap::Entry *o = orders.find(e.ref);
            if (!o || o->locate != e.locate) { ++errors; continue; }
            if (e.type == 'E' || e.type == 'X') {
                if (e.shares > o->shares) { ++errors; continue; }
                if (e.shares == o->shares) orders.erase(o);
                else o->shares -= e.shares;
            } else {
                const uint8_t s = o->side;
                orders.erase(o);
                if (e.type == 'U') {
                    itch::OrderMap::Entry *nw = orders.insert(e.ref2);
                    if (!nw) { ++errors; continue; }
                    nw->price = e.price, nw->shares = e.shares, nw->locate = e.locate, nw->side = s;
                }
            }
        }
        max_live = std::max<uint64_t>(max_live, orders.live);
    }
    std::fprintf(stderr, "day messages read: %llu; wrong length: %llu; unknown type: %llu; order messages that do not add up before the window: %llu\n",
                 static_cast<unsigned long long>(n), static_cast<unsigned long long>(bad_len), static_cast<unsigned long long>(unknown), static_cast<unsigned long long>(errors));
    std::fprintf(stderr, "live orders at %s: %zu (most before it: %llu); window: %llu order messages, %.3f s of the day (%.0f per second)\n", from, snap.size(),
                 static_cast<unsigned long long>(max_live), static_cast<unsigned long long>(in_window), double(last_ts - first_ts) / 1e9,
                 last_ts > first_ts ? double(in_window) * 1e9 / double(last_ts - first_ts) : 0.0);
    std::fprintf(stderr, "types before and in the window:");
    for (int t = 0; t < 256; ++t)
        if (per_type[t]) std::fprintf(stderr, " %c=%llu", t, static_cast<unsigned long long>(per_type[t]));
    std::fprintf(stderr, "\nwindow by type:");
    for (int t = 0; t < 256; ++t)
        if (win_type[t]) std::fprintf(stderr, " %c=%llu", t, static_cast<unsigned long long>(win_type[t]));
    std::fprintf(stderr, "\n");
    if (!started || in_window == 0) return std::fprintf(stderr, "no window\n"), 1;
    const itch::FileHead head{itch::kMagic, snap.size(), in_window, window.size(), from_ns, first_ts, last_ts, n};
    FILE *f = std::fopen(out, "wb");
    if (!f || std::fwrite(&head, sizeof head, 1, f) != 1 || std::fwrite(snap.data(), sizeof(itch::SnapshotOrder), snap.size(), f) != snap.size() ||
        std::fwrite(window.data(), 1, window.size(), f) != window.size())
        return std::fprintf(stderr, "cannot write %s\n", out), 1;
    std::fclose(f);
    return bad_len || unknown ? 3 : 0;
}
