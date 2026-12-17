// tick_to_trade: tick to trade on one day of real NASDAQ order messages, through two queue hops:
//
//   feed handler (CPU a) --events--> book and strategy (CPU b) --orders--> order gateway (CPU c)
//
// The feed handler replays a window of a day's TotalView-ITCH 5.0 file (cut by itch_prep): it decodes each order
// message from the exchange's bytes and sends it on, at the pace of the day's own timestamps (--real SPEED) or one
// every --gap ns. The book thread keeps the order book of every stock (starting from the orders live at the start
// of the window) and sends an order whenever a best bid or best ask price moves. The gateway encodes it and stamps
// it. All three threads spin. The queue under test is chosen with -DQ=n (queues.hpp); -DQ=8 is a plain
// ring for testing this program where the others do not build.
//
//   tick_to_trade --data FILE --replay                       one thread: the book alone, what the runs must reproduce
//   tick_to_trade --data FILE --cores a,b,c (--real SPEED | --gap NS) [--rounds R] [--n N] [--warm W] [--bits 24] [--trace PATH]
//
// Output: CSV  engine,queue,cores,mode,round,measure,n,p50,p90,p99,p999,mean  (ns), and a check line per round: the
// gateway must receive the same orders (count and checksum) as the one-thread replay, and the book must add up.
//   tick_to_trade     from the moment a message was due (its timestamp in the day, scaled) to the gateway's stamp
//                     on the order it caused: includes the time the message waited behind earlier ones
//   push_to_trade     from the feed handler's send to that stamp
//   tick_to_book      from due to the book thread having the event (every event)
//   hop_feed_book     from the feed handler's send to the book thread having it (every event)
//   book_work         the book thread's time on an event, sends included
//   book_to_gateway   from the book thread having the event to the gateway's stamp
//   feed_late         how long after it was due an event was sent (the feed handler was still busy or the queue full)
// -DTTT_MIX=bits places only one of the two queues (bit 0 the events queue, bit 1 the orders queue).
// -DTTT_STAMP=1: the book thread takes no time stamps (its lfence on every event stops the fetches of the slots
// behind it from overlapping, which costs most when events wait in the queue); only tick_to_trade, push_to_trade and
// feed_late are printed. -DTTT_STAMP=2: also a plain rdtsc at the gateway.
#ifndef TTT_STAMP
#define TTT_STAMP 0
#endif
#if defined(TTT_MIX) // bit 0 = the events queue is placed, bit 1 = the orders queue (the other: not placed)
#include <hskr/placed_queue.hpp>
namespace tq {
constexpr const char *kQueue = TTT_MIX == 1 ? "mix-events-placed" : TTT_MIX == 2 ? "mix-orders-placed" : TTT_MIX == 3 ? "mix-both" : "mix-none";
template <class T> struct Queue {
    static hskr::placed_queue_options opts() {
        hskr::placed_queue_options o;
        o.place = (TTT_MIX >> (sizeof(T) == 24 ? 1 : 0)) & 1; // Order is 24 bytes, itch::Event 32
        return o;
    }
    hskr::placed_queue<T> q;
    Queue(int producer, int consumer) : q(producer, consumer, 256, opts()) {}
    void push_copy(const T &v) noexcept { q.push(v); }
    const T *front() noexcept { return q.front(); }
    void pop() noexcept { q.pop(); }
    const char *status() const { return q.status(); }
};
} // namespace tq
#elif !defined(Q) || Q != 8
#include "queues.hpp"
#else
#include <atomic>
#include <cstddef>
namespace tq {
constexpr const char *kQueue = "test-ring";
template <class T> struct Queue {
    static constexpr size_t N = 256;
    struct alignas(64) Slot {
        T v;
    };
    Slot s[N];
    alignas(128) std::atomic<size_t> w{0};
    alignas(128) std::atomic<size_t> r{0};
    Queue(int, int) {}
    void push_copy(const T &v) noexcept {
        const size_t i = w.load(std::memory_order_relaxed);
        while (i - r.load(std::memory_order_acquire) >= N) {
        }
        s[i % N].v = v;
        w.store(i + 1, std::memory_order_release);
    }
    const T *front() noexcept {
        const size_t i = r.load(std::memory_order_relaxed);
        return i == w.load(std::memory_order_acquire) ? nullptr : &s[i % N].v;
    }
    void pop() noexcept { r.store(r.load(std::memory_order_relaxed) + 1, std::memory_order_release); }
    const char *status() const { return "test"; }
};
} // namespace tq
#endif
#include "itch.hpp"

#include <atomic>
#include <chrono>
#include <cinttypes>
#include <memory>
#include <string>
#include <thread>

#include <pthread.h>
#if defined(__linux__)
#include <sched.h>
#endif

namespace {

#if defined(__x86_64__)
inline uint64_t tsc() noexcept {
    uint32_t lo, hi;
    __asm__ volatile("rdtsc" : "=a"(lo), "=d"(hi));
    return uint64_t(hi) << 32 | lo;
}
inline uint64_t tsc_rx() noexcept { // waits for the load that found the message
    __asm__ volatile("lfence");
    return tsc();
}
#else // for testing only
inline uint64_t tsc() noexcept { return uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count()); }
inline uint64_t tsc_rx() noexcept { return tsc(); }
#endif
bool pin(int cpu) {
#if defined(__linux__)
    cpu_set_t s;
    CPU_ZERO(&s);
    CPU_SET(cpu, &s);
    return pthread_setaffinity_np(pthread_self(), sizeof s, &s) == 0;
#else
    (void)cpu;
    return true;
#endif
}
double ticks_per_ns() {
    const auto c0 = std::chrono::steady_clock::now();
    const uint64_t t0 = tsc();
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    const uint64_t t1 = tsc();
    return double(t1 - t0) / double(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - c0).count());
}
const char *arg(int argc, char **argv, const char *name, const char *dflt) {
    for (int i = 1; i + 1 < argc; ++i)
        if (!std::strcmp(argv[i], name)) return argv[i + 1];
    return dflt;
}
bool flag(int argc, char **argv, const char *name) {
    for (int i = 1; i < argc; ++i)
        if (!std::strcmp(argv[i], name)) return true;
    return false;
}

// What the strategy sends: 24 bytes.
struct Order {
    uint64_t seq;
    uint32_t idx, price;
    uint32_t qty;
    uint16_t locate;
    uint8_t side, pad;
};
inline uint64_t mix(uint64_t h, uint64_t v) noexcept { return (h ^ v) * 1099511628211ull; }
inline uint64_t sum_of(const Order &o) noexcept { return o.seq + 3 * uint64_t(o.idx) + 7 * uint64_t(o.price) + 11 * uint64_t(o.locate) + 13 * uint64_t(o.side); }

// The book and the strategy: an order for 100 shares at the new best price whenever a best price moves.
struct Strategy {
    itch::Market market;
    tq::Queue<Order> *out;
    uint64_t seq = 0;
    Strategy(unsigned bits, tq::Queue<Order> *o) : market(bits), out(o) {}
    void on_event(const itch::Event &e) {
        const unsigned moved = market.apply(e);
        if (moved & 1) out->push_copy(Order{seq++, e.idx, market.books[e.locate].best(0), 100, e.locate, 0, 0});
        if (moved & 2) out->push_copy(Order{seq++, e.idx, market.books[e.locate].best(1), 100, e.locate, 1, 0});
    }
};
struct alignas(128) StrategyBox {
    Strategy s;
    StrategyBox(unsigned bits, tq::Queue<Order> *o) : s(bits, o) {}
};
struct alignas(128) Shared {
    std::atomic<int> ready{0};
    std::atomic<bool> stop{false};
};
struct alignas(128) GatewayOut {
    uint64_t count = 0, sum = 1469598103934665603ull;
};

struct Stat {
    std::vector<double> v;
    void add(double x) { v.push_back(x); }
    void print(const char *cores, const char *mode, int round, const char *measure) {
        if (v.empty()) return;
        std::sort(v.begin(), v.end());
        double s = 0;
        for (double x : v) s += x;
        auto q = [&](double p) { return v[std::min(v.size() - 1, size_t(p * double(v.size())))]; };
        std::printf("itch,%s,%s,%s,%d,%s,%zu,%.0f,%.0f,%.0f,%.0f,%.1f\n", tq::kQueue, cores, mode, round, measure, v.size(), q(0.5), q(0.9), q(0.99), q(0.999), s / double(v.size()));
    }
};

struct Data {
    itch::FileHead head{};
    std::vector<itch::SnapshotOrder> snap;
    std::vector<unsigned char> raw;
    std::vector<uint32_t> off; // start of message i in raw (after its length field)
    std::vector<uint64_t> ts;  // its timestamp
    bool load(const char *path, size_t limit) {
        FILE *f = std::fopen(path, "rb");
        if (!f || std::fread(&head, sizeof head, 1, f) != 1 || head.magic != itch::kMagic) return false;
        snap.resize(head.n_snapshot), raw.resize(head.window_bytes);
        if (std::fread(snap.data(), sizeof(itch::SnapshotOrder), snap.size(), f) != snap.size() || std::fread(raw.data(), 1, raw.size(), f) != raw.size()) return false;
        std::fclose(f);
        for (size_t p = 0; p + 2 <= raw.size() && off.size() < limit;) {
            const unsigned len = itch::be16(&raw[p]);
            off.push_back(uint32_t(p + 2)), ts.push_back(itch::timestamp_of(&raw[p + 2]));
            p += 2 + len;
        }
        return off.size() == std::min<size_t>(limit, head.n_window);
    }
    void fill(itch::Market &m) const {
        for (const itch::SnapshotOrder &o : snap) m.load(o.ref, o.locate, o.side, o.price, o.shares);
    }
};

} // namespace

int main(int argc, char **argv) {
    const char *path = arg(argc, argv, "--data", nullptr);
    if (!path) return std::fprintf(stderr, "tick_to_trade --data FILE (--replay | --cores a,b,c (--real SPEED | --gap NS) [--rounds R]) [--n N] [--warm W] [--bits B]\n"), 2;
    const size_t limit = size_t(std::atoll(arg(argc, argv, "--n", "1000000000")));
    const unsigned bits = unsigned(std::atoi(arg(argc, argv, "--bits", "24")));
    Data d;
    if (!d.load(path, limit)) return std::fprintf(stderr, "cannot read %s\n", path), 2;
    const size_t n = d.off.size(), warm = std::min(n / 2, size_t(std::atoll(arg(argc, argv, "--warm", "100000"))));
    const double tpn = ticks_per_ns();

    // One thread: the book alone. The count and checksum of the orders it sends are what a run must reproduce.
    uint64_t want_orders = 0, want_sum = 1469598103934665603ull, replay_errors = 0;
    std::vector<uint32_t> orders_until(n); // orders caused by events 0..i
    {
        auto oq = std::make_unique<tq::Queue<Order>>(0, 0);
        auto box = std::make_unique<StrategyBox>(bits, oq.get());
        d.fill(box->s.market);
        const uint64_t before = box->s.market.errors;
        std::vector<uint32_t> dt(n);
        for (size_t i = 0; i < n; ++i) {
            const itch::Event e = itch::decode(&d.raw[d.off[i]], uint32_t(i));
            const uint64_t t0 = tsc();
            box->s.on_event(e);
            dt[i] = uint32_t(tsc() - t0);
            while (const Order *o = oq->front()) {
                ++want_orders, want_sum = mix(want_sum, sum_of(*o));
                oq->pop();
            }
            orders_until[i] = uint32_t(want_orders);
        }
        replay_errors = box->s.market.errors;
        if (flag(argc, argv, "--replay")) {
            Stat s;
            for (size_t i = warm; i < n; ++i) s.add(double(dt[i]) / tpn);
            std::printf("engine,queue,cores,mode,round,measure,n,p50,p90,p99,p999,mean\n");
            s.print("-", "replay", 0, "book_alone");
            std::fprintf(stderr, "# replay: %zu events over %.3f s of the day, %zu orders live at the start (%" PRIu64 " did not load), %" PRIu64 " orders sent (%.1f%% of events), %" PRIu64
                                 " events that do not add up, %zu orders live at the end\n",
                         n, double(d.ts[n - 1] - d.ts[0]) / 1e9, d.snap.size(), before, want_orders, 100.0 * double(want_orders) / double(n), replay_errors - before, box->s.market.orders.live);
            return replay_errors ? 1 : 0;
        }
    }

    const char *cores = arg(argc, argv, "--cores", nullptr);
    int a, b, c;
    if (!cores || std::sscanf(cores, "%d,%d,%d", &a, &b, &c) != 3) return std::fprintf(stderr, "--cores a,b,c\n"), 2;
    const double speed = std::atof(arg(argc, argv, "--real", "0")), gap_ns = std::atof(arg(argc, argv, "--gap", "2000"));
    const int rounds = std::atoi(arg(argc, argv, "--rounds", "3"));
    // --trace PATH: every round's raw stamps to PATH-<mode>-r<round>.bin, for trace_notick_ttt.py: five 64-bit words
    // (events, warm-up events, orders, first measured order, ticks per second), then t_due, t_push, t_book, t_done
    // per event, then t_gw per order and the event index of each order (32-bit).
    const char *trace = arg(argc, argv, "--trace", nullptr);
    char mode[32], cores_name[32];
    if (speed > 0) std::snprintf(mode, sizeof mode, "real%g", speed);
    else std::snprintf(mode, sizeof mode, "gap%.0f", gap_ns);
    std::snprintf(cores_name, sizeof cores_name, "%d-%d-%d", a, b, c);

    std::vector<uint64_t> due(n); // when event i is due, in ticks from the start of the run
    for (size_t i = 0; i < n; ++i) due[i] = speed > 0 ? uint64_t(double(d.ts[i] - d.ts[0]) / speed * tpn) : uint64_t(double(i) * gap_ns * tpn);
    std::vector<uint64_t> t_due(n), t_push(n), t_book(n), t_done(n), t_gw(want_orders + 64);
    std::vector<uint32_t> gw_idx(want_orders + 64);
    std::printf("engine,queue,cores,mode,round,measure,n,p50,p90,p99,p999,mean\n");
    int bad = 0;
    for (int round = 0; round < rounds; ++round) {
        std::fill(t_due.begin(), t_due.end(), 0), std::fill(t_push.begin(), t_push.end(), 0), std::fill(t_book.begin(), t_book.end(), 0); // also faults them in
        std::fill(t_done.begin(), t_done.end(), 0), std::fill(t_gw.begin(), t_gw.end(), 0), std::fill(gw_idx.begin(), gw_idx.end(), 0);
        // New queues every round (a placed queue is calibrated again), built before any thread spins on these CPUs.
        auto events = std::make_unique<tq::Queue<itch::Event>>(a, b);
        auto orders = std::make_unique<tq::Queue<Order>>(b, c);
        if (round == 0) std::fprintf(stderr, "# itch %s %s %s: events [%s] orders [%s]\n", tq::kQueue, cores_name, mode, events->status(), orders->status());
        auto box = std::make_unique<StrategyBox>(bits, orders.get());
        d.fill(box->s.market);
        const uint64_t errors_before = box->s.market.errors;
        auto shared_box = std::make_unique<Shared>();
        auto gw_box = std::make_unique<GatewayOut>();
        Shared *const sh = shared_box.get();
        GatewayOut *const gw = gw_box.get();
        Strategy *const strat = &box->s;
        tq::Queue<itch::Event> *const eq = events.get();
        tq::Queue<Order> *const oq = orders.get();
        uint64_t *const tb = t_book.data(), *const td = t_done.data(), *const tg = t_gw.data();
        uint32_t *const gi = gw_idx.data();
        const size_t n_events = n;
        std::thread book_thread([eq, sh, strat, b, tb, td, n_events] {
            if (!pin(b)) std::fprintf(stderr, "cannot pin the book thread\n");
            sh->ready.fetch_add(1);
            for (size_t k = 0; k < n_events;)
                if (const itch::Event *e = eq->front()) {
#if TTT_STAMP == 0
                    tb[k] = tsc_rx();
                    strat->on_event(*e);
                    td[k++] = tsc();
#elif TTT_STAMP == 3 // one plain rdtsc when the event is done, no lfence
                    (void)tb;
                    strat->on_event(*e);
                    td[k++] = tsc();
#else
                    (void)tb, (void)td;
                    strat->on_event(*e);
                    ++k;
#endif
                    eq->pop();
                }
        });
        std::thread gateway_thread([oq, sh, gw, c, tg, gi] {
            if (!pin(c)) std::fprintf(stderr, "cannot pin the gateway thread\n");
            alignas(64) unsigned char wire[64][64]; // the encoded orders, as a send buffer would hold them
            uint64_t count = 0, sum = 1469598103934665603ull;
            sh->ready.fetch_add(1);
            for (;;) {
                if (const Order *o = oq->front()) {
                    unsigned char *w = wire[count & 63];
                    const uint64_t s = __builtin_bswap64(o->seq);
                    const uint32_t p = __builtin_bswap32(o->price), q = __builtin_bswap32(o->qty);
                    const uint16_t l = __builtin_bswap16(o->locate);
                    w[0] = 'O', w[1] = o->side ? 'S' : 'B';
                    std::memcpy(w + 2, &s, 8), std::memcpy(w + 10, &q, 4), std::memcpy(w + 14, &l, 2), std::memcpy(w + 16, &p, 4);
                    sum = mix(sum, sum_of(*o));
#if TTT_STAMP == 2
                    tg[count] = tsc(), gi[count] = o->idx;
#else
                    tg[count] = tsc_rx(), gi[count] = o->idx;
#endif
                    ++count;
                    oq->pop();
                } else if (sh->stop.load(std::memory_order_relaxed)) {
                    if (!oq->front()) break;
                }
            }
            gw->count = count, gw->sum = sum;
        });
        if (!pin(a)) std::fprintf(stderr, "cannot pin the feed thread\n");
        while (sh->ready.load() < 2) {
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        const unsigned char *const raw = d.raw.data();
        const uint32_t *const off = d.off.data();
        const uint64_t *const due_at = due.data();
        uint64_t *const tdue = t_due.data(), *const tp = t_push.data();
        const uint64_t start = tsc() + uint64_t(1000 * tpn);
        for (size_t i = 0; i < n; ++i) {
            const uint64_t at = start + due_at[i];
            while (tsc() < at) {
            }
            const itch::Event e = itch::decode(raw + off[i], uint32_t(i));
            tdue[i] = at, tp[i] = tsc();
            eq->push_copy(e);
        }
        const uint64_t end = tsc();
        book_thread.join();
        sh->stop.store(true);
        gateway_thread.join();

        const uint64_t errors = box->s.market.errors - errors_before;
        const bool ok = gw->count == want_orders && gw->sum == want_sum && errors == 0;
        if (!ok) ++bad;
        std::fprintf(stderr, "# check round %d: %s (orders %" PRIu64 "/%" PRIu64 ", sums %s, events that do not add up %" PRIu64 "); %.2f s, %.0f events per second\n", round, ok ? "ok" : "FAILED",
                     gw->count, want_orders, gw->sum == want_sum ? "same" : "DIFFERENT", errors, double(end - start) / tpn / 1e9, double(n) * 1e9 / (double(end - start) / tpn));
        Stat t2t, p2t, t2b, hop, work, b2g, late;
        for (size_t i = warm; i < n; ++i) {
            t2b.add(double(t_book[i] - t_due[i]) / tpn), hop.add(double(t_book[i] - t_push[i]) / tpn), work.add(double(t_done[i] - t_book[i]) / tpn);
            late.add(double(t_push[i] - t_due[i]) / tpn);
        }
        for (size_t k = warm ? orders_until[warm - 1] : 0; k < gw->count && k < want_orders; ++k) {
            const uint32_t i = gw_idx[k];
            t2t.add(double(t_gw[k] - t_due[i]) / tpn), p2t.add(double(t_gw[k] - t_push[i]) / tpn), b2g.add(double(t_gw[k] - t_book[i]) / tpn);
        }
        t2t.print(cores_name, mode, round, "tick_to_trade"), p2t.print(cores_name, mode, round, "push_to_trade");
#if TTT_STAMP == 0
        t2b.print(cores_name, mode, round, "tick_to_book");
        hop.print(cores_name, mode, round, "hop_feed_book"), work.print(cores_name, mode, round, "book_work"), b2g.print(cores_name, mode, round, "book_to_gateway");
#endif
        late.print(cores_name, mode, round, "feed_late");
        std::printf("itch,%s,%s,%s,%d,events_per_second,%zu,,,,,%.0f\n", tq::kQueue, cores_name, mode, round, n, double(n) * 1e9 / (double(end - start) / tpn));
        if (trace) {
            const std::string tpath = std::string(trace) + "-" + mode + "-r" + std::to_string(round) + ".bin";
            if (FILE *tf = std::fopen(tpath.c_str(), "wb")) {
                const uint64_t cnt = std::min<uint64_t>(gw->count, want_orders);
                const uint64_t hd[5] = {n, warm, cnt, warm ? orders_until[warm - 1] : 0, uint64_t(tpn * 1e9)};
                std::fwrite(hd, sizeof hd, 1, tf), std::fwrite(t_due.data(), 8, n, tf), std::fwrite(t_push.data(), 8, n, tf);
                std::fwrite(t_book.data(), 8, n, tf), std::fwrite(t_done.data(), 8, n, tf), std::fwrite(t_gw.data(), 8, cnt, tf), std::fwrite(gw_idx.data(), 4, cnt, tf);
                std::fclose(tf);
            }
        }
        std::fflush(stdout);
    }
    return bad ? 1 : 0;
}
