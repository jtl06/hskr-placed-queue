// bench_placed_queue: hskr::placed_queue between pinned CPUs, placed and not placed, and optionally
// rigtorp::SPSCQueue and MengRao's SPSCQueueOPT (CMake: RIGTORP_INCLUDE, MENGRAO_INCLUDE). The tables in the README
// are this program's output (bench/readme_tables.sh, bench/summarize.py).
//
//   bench_placed_queue --pairs A:B[,C:D...] [--bytes 56] [--rounds 3] [--measures rt,ow,idle,sat,burst]
//                      [--queues placed,not-placed,spscqueueopt,rigtorp] [--cache-dir DIR] [--stamp-all] [--quick]
//                      [--flags hint,read,write,adaptive|none] [--driver producer] [--placed-name NAME]
//                      [--slots N] [--idle-gap NS]
//
// A:B = the CPU of the sender (client) and of the receiver (server). Message sizes: 32, 56, 64, 120, 128, 248.
// Queues have 256 slots (rigtorp 255); --slots N gives the placed and the not-placed queue N instead (a power of
// two; one 2 MiB page places up to 8192 one-line slots), and leaves the other two at 256. The rows do not record
// N: keep the output of each capacity in a file of its own. Output: CSV on stdout,
//   pair,round,queue,bytes,measure,v1,v2,v3      (ns)
//   rt             round trip: request and response back to back through two queues; wall time per trip
//   ow             one way, a message every microsecond: p50, p99, p99.9 from send to receive
//   idle           round trip with the client idle 2 us between requests: p50, p99 per trip
//   idle_warm      (only when asked for) the same with the replying side keeping its reply slot warm: while it
//                  polls for a request it calls prepare_push() on the queue it will answer on (placed_queue only,
//                  placed and not placed). For a client that does not poll for the reply until it has sent.
//   sat_pP_cC      saturated one way, P nops after each send and C after each receive; wall time per message
//   burst          16 messages back to back every 20 us: first (median), last (median), last (p99), from the
//                  start of the burst
//   burst_batch    the same through push_batch in chunks of 8 (placed_queue, placed and not placed, one-line
//                  messages)
//   owseq_K        (only when asked for) `ow` six times in a row on one queue, K = 0..5: does its level change?
//   burstcurve_K   (only when asked for) a burst of 16 with one timestamp, on message K: its latency (v1) and when
//                  the sender had handed over the whole burst (v2). --pair-slots: see placed_queue_options.
// --idle-gap NS (default 2000) sets how long the client of `idle` and `idle_warm` is idle between requests; the
// number of requests is then what fits in about three seconds (at least 2,500, at most 200,000).
// --burst-size B (default 16) and --burst-work N (nops the receiver runs after each message) vary the burst rows.
// --flags sets the placed queue's options (default: the library's; in a build with
// -DHSKR_PLACED_QUEUE_WRITE_AHEAD=8 also `ahead` and `always`), --driver producer lets the producer's CPU
// drive its calibration, and --placed-name labels its rows, to compare such variants.
//
// How it measures, and why:
// - Every measure gets queues of its own. With --cache-dir (a directory on a hugetlbfs mount) the placed queue is
//   calibrated once per pair and round and the later queues of that round are built on the same blocks.
// - A thread's loop reads nothing from another thread's stack: a shared stack line adds line transfers per message.
// - Every receiver reads the whole message and uses it: a queue whose receive path does not touch the slot
//   otherwise moves no payload at all.
// - The receiver is pinned and polling before a paced sender starts, and the first 4096 messages are not recorded:
//   otherwise the start-up backlog is recorded as latency.
// - The nops a thread runs per message (the sat rows, --burst-work) are one shared loop, not a copy inlined into
//   each queue type's code: in a build of this file with more code in it, the copy in one queue type's receiver ran
//   at half the speed of another's, which showed as a difference between queues.
// - A receive timestamp has an lfence before it, so it cannot be read ahead of the message it times. By default
//   a burst's receiver takes one only for the first and the last message. --stamp-all takes one, and stores it, for
//   every message: no two slot fetches then overlap, which costs a queue with scattered slots the most.
// Run it on an otherwise idle machine with the clocks fixed, the uncore clock included (the program says on stderr
// whether it is): on a Sapphire Rapids machine whose uncore frequency scales, the paced rows rise by a third within
// half a second of the calibration, for every queue.
#include <hskr/placed_queue.hpp>

#ifdef HSKR_BENCH_RIGTORP
#include <rigtorp/SPSCQueue.h>
#endif
#ifdef HSKR_BENCH_MENGRAO
#include <SPSCQueueOPT.h>
#endif

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {

using hskr::placed_queue_detail::ticks_now;

void pin(int cpu) {
#if defined(__linux__)
    if (!hskr::placed_queue_detail::pin(cpu)) std::fprintf(stderr, "cannot pin to CPU %d\n", cpu), std::exit(1);
#else
    (void)cpu;
#endif
}
inline uint64_t stamp() noexcept { // a reading that waits for the instructions before it
#if defined(__x86_64__)
    __asm__ volatile("lfence");
#endif
    return ticks_now();
}
// The work a thread does per message: n nops. One copy of the loop for every queue type, out of line. Inlined
// into each receiver, the same compiled loop can run at half speed in one queue type's receiver and at full speed
// in another's (seen on Ice Lake with GCC 15 in a build of this file with two measures added: 360 ns between two
// queues' rows that are level). No call when n is 0.
__attribute__((noinline, aligned(64))) void work_loop(unsigned n) noexcept {
    for (unsigned i = 0; i < n; ++i) __asm__ volatile("nop");
}
inline void work(unsigned n) noexcept {
    if (n) work_loop(n);
}
double ticks_per_ns() {
    const auto t0 = std::chrono::steady_clock::now();
    const uint64_t c0 = ticks_now();
    while (std::chrono::steady_clock::now() - t0 < std::chrono::milliseconds(100)) {
    }
    const uint64_t c1 = ticks_now();
    return double(c1 - c0) / double(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - t0).count());
}

template <size_t W> struct Msg {
    uint64_t w[W];
};
template <class M> inline void pack(M &m, uint64_t v) noexcept {
    for (size_t k = 0; k < sizeof(M) / 8; ++k) m.w[k] = v + k;
}
template <class M> inline uint64_t unpack(const M &m) noexcept { // reads every word; the value when intact
    uint64_t v = m.w[0];
    for (size_t k = 1; k < sizeof(M) / 8; ++k) v ^= m.w[k] ^ (m.w[0] + k);
    return v;
}

// A queue as the loops use it: send a value, wait for one. Copied into each thread.
template <class Qx> auto warm_slot(Qx *q, int) -> decltype(q->prepare_push(), void()) { q->prepare_push(); }
template <class Qx> void warm_slot(Qx *, long) {} // a queue without the call
template <class Q, class M> struct Chan { // push / front / pop: placed_queue, rigtorp::SPSCQueue
    Q *q;
    void send(uint64_t v) {
        M m;
        pack(m, v);
        q->push(m);
    }
    void send_burst(const uint64_t *v, size_t n) {
        for (size_t i = 0; i < n; ++i) send(v[i]);
    }
    uint64_t wait() {
        M *p;
        while (!(p = q->front())) {
        }
        const uint64_t v = unpack(*p);
        q->pop();
        return v;
    }
    // Wait for a message; while there is none, keep asking for ownership of the slot the answer will be written
    // to (the next write slot of `reply`'s queue).
    template <class O> uint64_t wait_warming(O &reply) {
        M *p;
        while (!(p = q->front())) warm_slot(reply.q, 0);
        const uint64_t v = unpack(*p);
        q->pop();
        return v;
    }
};
template <class Q, class M> struct BatchChan : Chan<Q, M> { // a burst through push_batch
    void send_burst(const uint64_t *v, size_t n) {
        M m[64];
        for (size_t i = 0; i < n; ++i) pack(m[i], v[i]);
        this->q->push_batch(m, n, 8);
    }
};
#ifdef HSKR_BENCH_MENGRAO
template <class Q, class M> struct OptChan { // tryPush(writer) / front / pop: SPSCQueueOPT
    Q *q;
    void send(uint64_t v) {
        while (!q->tryPush([v](M *p) { pack(*p, v); })) {
        }
    }
    void send_burst(const uint64_t *v, size_t n) {
        for (size_t i = 0; i < n; ++i) send(v[i]);
    }
    uint64_t wait() {
        M *p;
        while (!(p = q->front())) {
        }
        const uint64_t v = unpack(*p);
        q->pop();
        return v;
    }
    template <class O> uint64_t wait_warming(O &) { return wait(); } // no such call
};
#endif

struct alignas(128) Ready {
    std::atomic<bool> up{false};
    void set() noexcept { up.store(true, std::memory_order_release); }
    void wait() const noexcept {
        while (!up.load(std::memory_order_acquire)) {
        }
    }
};
constexpr uint64_t kWarm = 4096; // unrecorded messages first

double pct(std::vector<double> &v, double p) {
    std::sort(v.begin(), v.end());
    return v[std::min(v.size() - 1, size_t(double(v.size()) * p))];
}

template <class C> double round_trip_ns(C there, C back, int a, int b, uint64_t n, double tpn) {
    std::thread echo([there, back, n, b] {
        pin(b);
        C rx = there, tx = back; // this thread's own copies, in locals
        const uint64_t nn = n;
        for (uint64_t i = 0; i < nn; ++i) tx.send(rx.wait());
    });
    pin(a);
    uint64_t v = 0;
    const uint64_t t0 = ticks_now();
    for (uint64_t i = 0; i < n; ++i) {
        there.send(v + 1);
        v = back.wait();
    }
    const uint64_t t1 = ticks_now();
    echo.join();
    if (v != n) std::fprintf(stderr, "ERROR: round trip: last value %llu, expected %llu\n", static_cast<unsigned long long>(v), static_cast<unsigned long long>(n));
    return double(t1 - t0) / tpn / double(n);
}

// A request every gap_ns; each trip timed by the client. p50, p99. warm: the replying side keeps its reply slot
// warm while it waits for a request.
template <class C> void idle_client_ns(C there, C back, int a, int b, uint64_t n, double gap_ns, double tpn, double out[2], bool warm = false) {
    std::thread echo([there, back, n, b, warm] {
        pin(b);
        C rx = there, tx = back;
        const uint64_t nn = n + kWarm;
        if (warm)
            for (uint64_t i = 0; i < nn; ++i) tx.send(rx.wait_warming(tx));
        else
            for (uint64_t i = 0; i < nn; ++i) tx.send(rx.wait());
    });
    pin(a);
    std::vector<double> d(n);
    const uint64_t gap = uint64_t(gap_ns * tpn);
    uint64_t next = ticks_now(), v = 0;
    for (uint64_t i = 0; i < n + kWarm; ++i) {
        next += gap;
        while (ticks_now() < next) {
        }
        const uint64_t t0 = stamp();
        there.send(v + 1);
        v = back.wait();
        const uint64_t t1 = stamp();
        if (i >= kWarm) d[i - kWarm] = double(t1 - t0);
    }
    echo.join();
    out[0] = pct(d, 0.5) / tpn, out[1] = pct(d, 0.99) / tpn;
}

// One message every gap_ns carrying its send time. p50, p99, p99.9.
template <class C> void one_way_ns(C ch, int a, int b, uint64_t n, double gap_ns, double tpn, double out[3]) {
    std::vector<double> lat(n);
    double *const res = lat.data();
    Ready ready;
    Ready *const rp = &ready;
    std::thread cons([ch, n, b, res, rp] {
        pin(b);
        C rx = ch;
        const uint64_t nn = n;
        double *const out = res;
        rp->set();
        for (uint64_t i = 0; i < kWarm; ++i) (void)rx.wait();
        for (uint64_t i = 0; i < nn; ++i) {
            const uint64_t v = rx.wait();
            out[i] = double(stamp() - v);
        }
    });
    pin(a);
    ready.wait();
    const uint64_t gap = uint64_t(gap_ns * tpn);
    uint64_t next = ticks_now();
    for (uint64_t i = 0; i < n + kWarm; ++i) {
        next += gap;
        while (ticks_now() < next) {
        }
        ch.send(ticks_now());
    }
    cons.join();
    out[0] = pct(lat, 0.5) / tpn, out[1] = pct(lat, 0.99) / tpn, out[2] = pct(lat, 0.999) / tpn;
}

// As fast as the sender can, pw nops after each send and cw after each receive. Wall time per message.
template <class C> double saturated_ns(C ch, int a, int b, uint64_t n, unsigned pw, unsigned cw, double tpn) {
    uint64_t sum = 0;
    uint64_t *const sum_out = &sum;
    Ready ready;
    Ready *const rp = &ready;
    std::thread cons([ch, n, b, cw, sum_out, rp] {
        pin(b);
        C rx = ch;
        const uint64_t nn = n;
        const unsigned cwork = cw;
        rp->set();
        for (uint64_t i = 0; i < kWarm; ++i) (void)rx.wait();
        uint64_t acc = 0; // local: the result crosses to the other thread once, at the end
        for (uint64_t i = 0; i < nn; ++i) {
            acc += rx.wait();
            work(cwork);
        }
        *sum_out = acc;
    });
    pin(a);
    ready.wait();
    uint64_t t0 = 0;
    for (uint64_t i = 0; i < n + kWarm; ++i) {
        if (i == kWarm) t0 = ticks_now();
        ch.send(i + 1);
        work(pw);
    }
    cons.join();
    const uint64_t t1 = ticks_now();
    if (sum != n * kWarm + n * (n + 1) / 2) std::fprintf(stderr, "ERROR: the saturated stream lost or changed a message\n");
    return double(t1 - t0) / tpn / double(n);
}

// B messages back to back every 20 us, all carrying the time the burst started. First (median), last (median, p99).
template <class C> void burst_ns(C ch, int a, int b, size_t B, uint64_t bursts, bool stamp_all, unsigned cwork, double tpn, double out[3]) {
    constexpr uint64_t warm = 256; // unrecorded bursts first
    std::vector<double> f(bursts), l(bursts), every(stamp_all ? bursts * B : 1);
    double *const fp = f.data(), *const lp = l.data(), *const ep = every.data();
    Ready ready;
    Ready *const rp = &ready;
    std::thread cons([ch, b, B, bursts, stamp_all, cwork, fp, lp, ep, rp] {
        pin(b);
        C rx = ch;
        const unsigned cw = cwork;
        const size_t nb = B;
        const uint64_t nbursts = bursts;
        const bool all = stamp_all;
        double *const first = fp, *const last = lp, *const every_out = ep;
        rp->set();
        for (uint64_t i = 0; i < warm * nb; ++i) (void)rx.wait();
        for (uint64_t i = 0; i < nbursts; ++i)
            for (size_t j = 0; j < nb; ++j) {
                const uint64_t t0 = rx.wait();
                if (all) {
                    const double d = double(stamp() - t0);
                    every_out[i * nb + j] = d;
                    if (j == 0) first[i] = d;
                    if (j == nb - 1) last[i] = d;
                } else if (j == 0) {
                    first[i] = double(stamp() - t0);
                } else if (j == nb - 1) {
                    last[i] = double(stamp() - t0);
                }
                work(cw); // what the receiver does with a message
            }
    });
    pin(a);
    ready.wait();
    const uint64_t gap = uint64_t(20000 * tpn);
    uint64_t next = ticks_now(), vals[64];
    for (uint64_t i = 0; i < bursts + warm; ++i) {
        next += gap;
        while (ticks_now() < next) {
        }
        const uint64_t t0 = ticks_now();
        for (size_t j = 0; j < B; ++j) vals[j] = t0;
        ch.send_burst(vals, B);
    }
    cons.join();
    out[0] = pct(f, 0.5) / tpn, out[1] = pct(l, 0.5) / tpn, out[2] = pct(l, 0.99) / tpn;
}

// As burst_ns, but the receiver takes one timestamp per burst, for message `pos`; and the sender notes when it has
// handed over the whole burst. Medians: {latency of message pos, sender done}, from the start of the burst.
template <class C> void burst_pos_ns(C ch, int a, int b, size_t B, uint64_t bursts, size_t pos, double tpn, double out[2]) {
    constexpr uint64_t warm = 256;
    std::vector<double> l(bursts), sd(bursts);
    double *const lp = l.data();
    Ready ready;
    Ready *const rp = &ready;
    std::thread cons([ch, b, B, bursts, pos, lp, rp] {
        pin(b);
        C rx = ch;
        const size_t nb = B, at = pos;
        const uint64_t nbursts = bursts;
        double *const res = lp;
        rp->set();
        for (uint64_t i = 0; i < warm * nb; ++i) (void)rx.wait();
        for (uint64_t i = 0; i < nbursts; ++i)
            for (size_t j = 0; j < nb; ++j) {
                const uint64_t t0 = rx.wait();
                if (j == at) res[i] = double(stamp() - t0);
            }
    });
    pin(a);
    ready.wait();
    const uint64_t gap = uint64_t(20000 * tpn);
    uint64_t next = ticks_now(), vals[64];
    for (uint64_t i = 0; i < bursts + warm; ++i) {
        next += gap;
        while (ticks_now() < next) {
        }
        const uint64_t t0 = ticks_now();
        for (size_t j = 0; j < B; ++j) vals[j] = t0;
        ch.send_burst(vals, B);
        const uint64_t t1 = stamp();
        if (i >= warm) sd[i - warm] = double(t1 - t0);
    }
    cons.join();
    out[0] = pct(l, 0.5) / tpn, out[1] = pct(sd, 0.5) / tpn;
}

struct Env {
    int a = 0, b = 1;
    unsigned round = 0;
    size_t bytes = 56;
    std::string cache_dir, measures = "rt,ow,idle,sat,burst", queues = "placed,not-placed,spscqueueopt,rigtorp";
    std::string placed_name = "placed"; // --placed-name
    unsigned flags = hskr::placed_queue_options::defaults; // --flags
    bool producer_drives = false; // --driver producer
    bool pair_slots = false;      // --pair-slots
    size_t slots = 256;           // --slots: capacity of the placed and the not-placed queue
    size_t burst = 16;            // --burst-size
    unsigned burst_work = 0;      // --burst-work: nops the receiver runs after each message of a burst
    double idle_gap = 2000;       // --idle-gap: ns the client of `idle` / `idle_warm` is idle between requests
    bool stamp_all = false, calibrated[2] = {false, false};
    uint64_t scale = 1; // --quick: 10
    double tpn = 1;
    bool wants(const std::string &list, const char *item) const { return ("," + list + ",").find("," + std::string(item) + ",") != std::string::npos; }
};

// The queue kinds: make(e, which) builds a queue (which: 0 = a to b, 1 = b to a).
template <class M> struct Placed {
    static constexpr const char *name = "placed";
    static constexpr bool can_warm = true; // has prepare_push(): the idle_warm row
    using Q = hskr::placed_queue<M>;
    using C = Chan<Q, M>;
    using B = BatchChan<Q, M>;
    static constexpr bool batch = Q::one_line;
    static std::unique_ptr<Q> make(Env &e, int which) {
        hskr::placed_queue_options o;
        o.flags = e.flags;
        o.calibrate_from_producer = e.producer_drives;
        o.pair_slots = e.pair_slots;
        std::string file;
        if (!e.cache_dir.empty()) { // one calibration per pair and round; later queues of the round reuse its blocks
            file = e.cache_dir + "/hskr-bench-" + std::to_string(e.a) + "-" + std::to_string(e.b) + "-" + std::to_string(e.bytes) + "-" + std::to_string(which);
            o.cache_file = file.c_str();
            o.recalibrate = !e.calibrated[which];
        }
        auto q = which == 0 ? std::make_unique<Q>(e.a, e.b, e.slots, o) : std::make_unique<Q>(e.b, e.a, e.slots, o);
        if (!e.calibrated[which] && e.round == 0 && which == 0) std::fprintf(stderr, "# %d:%d %zu bytes: %s\n", e.a, e.b, e.bytes, q->status());
        if (!q->placed()) std::fprintf(stderr, "ERROR: %d:%d: the queue is not placed (%s)\n", e.a, e.b, q->status());
        e.calibrated[which] = true;
        return q;
    }
};
template <class M> struct NotPlaced {
    static constexpr const char *name = "not-placed";
    static constexpr bool can_warm = true; // has prepare_push(): the idle_warm row
    using Q = hskr::placed_queue<M>;
    using C = Chan<Q, M>;
    using B = BatchChan<Q, M>;
    static constexpr bool batch = Q::one_line; // push_batch is the same call, placed or not
    static std::unique_ptr<Q> make(Env &e, int) { return std::make_unique<Q>(e.slots); }
};
#ifdef HSKR_BENCH_RIGTORP
template <class M> struct Rigtorp {
    static constexpr const char *name = "rigtorp";
    static constexpr bool can_warm = false; // has prepare_push(): the idle_warm row
    using Q = rigtorp::SPSCQueue<M>;
    using C = Chan<Q, M>;
    using B = C;
    static constexpr bool batch = false;
    static std::unique_ptr<Q> make(Env &, int) { return std::make_unique<Q>(255); }
};
#endif
#ifdef HSKR_BENCH_MENGRAO
template <class M> struct SpscOpt {
    static constexpr const char *name = "spscqueueopt";
    static constexpr bool can_warm = false; // has prepare_push(): the idle_warm row
    using Q = SPSCQueueOPT<M, 256>;
    using C = OptChan<Q, M>;
    using B = C;
    static constexpr bool batch = false;
    static std::unique_ptr<Q> make(Env &, int) { return std::make_unique<Q>(); }
};
#endif

void row(const Env &e, const char *queue, const std::string &measure, double v1, double v2 = -1, double v3 = -1) {
    std::printf("%d:%d,%u,%s,%zu,%s,%.2f", e.a, e.b, e.round, queue, e.bytes, measure.c_str(), v1);
    if (v2 >= 0) std::printf(",%.2f", v2);
    else std::printf(",");
    if (v3 >= 0) std::printf(",%.2f", v3);
    else std::printf(",");
    std::printf("\n");
    std::fflush(stdout);
}

// Requests of the idle-client rows: 200,000 at the default gap of 2 us; for a longer gap, about three seconds' worth.
inline uint64_t idle_n(const Env &e) { return uint64_t(std::min(200000.0, std::max(2500.0, 3e9 / e.idle_gap))); }
template <class K> void run_kind(Env &e) {
    if (!e.wants(e.queues, K::name)) return;
    using C = typename K::C;
    const uint64_t s = e.scale;
    const std::string label = std::string(K::name) == "placed" ? e.placed_name : std::string(K::name);
    const char *const name = label.c_str();
    if (e.wants(e.measures, "rt")) {
        auto t = K::make(e, 0), k = K::make(e, 1);
        row(e, name, "rt", round_trip_ns(C{t.get()}, C{k.get()}, e.a, e.b, 1000000 / s, e.tpn));
    }
    if (e.wants(e.measures, "ow")) {
        auto t = K::make(e, 0);
        double o[3];
        one_way_ns(C{t.get()}, e.a, e.b, 300000 / s, 1000, e.tpn, o);
        row(e, name, "ow", o[0], o[1], o[2]);
    }
    if (e.wants(e.measures, "owseq")) {
        auto t = K::make(e, 0);
        for (int k = 0; k < 6; ++k) {
            double o[3];
            one_way_ns(C{t.get()}, e.a, e.b, 100000 / s, 1000, e.tpn, o);
            row(e, name, "owseq_" + std::to_string(k), o[0], o[1], o[2]);
        }
    }
    if (e.wants(e.measures, "idle")) {
        auto t = K::make(e, 0), k = K::make(e, 1);
        double o[2];
        idle_client_ns(C{t.get()}, C{k.get()}, e.a, e.b, idle_n(e) / s, e.idle_gap, e.tpn, o);
        row(e, name, "idle", o[0], o[1]);
    }
    if (e.wants(e.measures, "idle_warm") && K::can_warm) {
        auto t = K::make(e, 0), k = K::make(e, 1);
        double o[2];
        idle_client_ns(C{t.get()}, C{k.get()}, e.a, e.b, idle_n(e) / s, e.idle_gap, e.tpn, o, true);
        row(e, name, "idle_warm", o[0], o[1]);
    }
    if (e.wants(e.measures, "sat")) {
        static const unsigned states[5][2] = {{0, 32}, {0, 8}, {0, 0}, {4, 0}, {16, 0}};
        for (const auto &st : states) {
            auto t = K::make(e, 0);
            row(e, name, "sat_p" + std::to_string(st[0]) + "_c" + std::to_string(st[1]), saturated_ns(C{t.get()}, e.a, e.b, 3000000 / s, st[0], st[1], e.tpn));
        }
    }
    if (e.wants(e.measures, "burstcurve")) { // the latency of each position of a burst of 16, one position per run
        auto t = K::make(e, 0);
        for (size_t pos = 0; pos < e.burst; pos += pos < 16 ? 1 : pos < 32 ? 4 : 8) {
            double o[2];
            burst_pos_ns(C{t.get()}, e.a, e.b, e.burst, 4000 / s, pos, e.tpn, o);
            row(e, name, "burstcurve_" + std::to_string(pos), o[0], o[1]);
        }
        {
            double o[2];
            burst_pos_ns(C{t.get()}, e.a, e.b, e.burst, 4000 / s, e.burst - 1, e.tpn, o);
            row(e, name, "burstcurve_last", o[0], o[1]);
        }
    }
    if (e.wants(e.measures, "burst")) {
        {
            auto t = K::make(e, 0);
            double o[3];
            burst_ns(C{t.get()}, e.a, e.b, e.burst, 10000 / s, e.stamp_all, e.burst_work, e.tpn, o);
            row(e, name, e.stamp_all ? "burst_stamp_all" : "burst", o[0], o[1], o[2]);
        }
        if constexpr (K::batch) {
            using B = typename K::B;
            auto t = K::make(e, 0);
            double o[3];
            burst_ns(B{{t.get()}}, e.a, e.b, e.burst, 10000 / s, e.stamp_all, e.burst_work, e.tpn, o);
            row(e, name, e.stamp_all ? "burst_batch_stamp_all" : "burst_batch", o[0], o[1], o[2]);
        }
    }
}

template <size_t W> void run_size(Env &e) {
    using M = Msg<W>;
    e.calibrated[0] = e.calibrated[1] = false; // a new round: calibrate again
    run_kind<Placed<M>>(e);
    run_kind<NotPlaced<M>>(e);
#ifdef HSKR_BENCH_MENGRAO
    run_kind<SpscOpt<M>>(e);
#endif
#ifdef HSKR_BENCH_RIGTORP
    run_kind<Rigtorp<M>>(e);
#endif
}

[[noreturn]] void usage() {
    std::fprintf(stderr, "usage: bench_placed_queue --pairs A:B[,C:D...] [--bytes 32|56|64|120|128|248] [--rounds N] [--measures rt,ow,idle,sat,burst]\n"
                         "                          [--queues placed,not-placed,spscqueueopt,rigtorp] [--cache-dir DIR] [--stamp-all] [--quick]\n"
                         "                          [--flags hint,read,write,adaptive|none] [--driver producer] [--placed-name NAME]\n"
                         "                          [--slots N] [--idle-gap NS]\n");
    std::exit(2);
}

} // namespace

int main(int argc, char **argv) {
    Env e;
    std::string pairs;
    unsigned rounds = 3;
    for (int i = 1; i < argc; ++i) {
        const std::string k = argv[i];
        auto val = [&]() -> std::string {
            if (i + 1 >= argc) usage();
            return argv[++i];
        };
        if (k == "--pairs") pairs = val();
        else if (k == "--bytes") e.bytes = size_t(std::stoul(val()));
        else if (k == "--rounds") rounds = unsigned(std::stoul(val()));
        else if (k == "--measures") e.measures = val();
        else if (k == "--queues") e.queues = val();
        else if (k == "--cache-dir") e.cache_dir = val();
        else if (k == "--stamp-all") e.stamp_all = true;
        else if (k == "--placed-name") e.placed_name = val();
        else if (k == "--driver") e.producer_drives = val() == "producer";
        else if (k == "--pair-slots") e.pair_slots = true;
        else if (k == "--slots") e.slots = size_t(std::stoul(val()));
        else if (k == "--burst-size") e.burst = std::min<size_t>(64, std::max<size_t>(1, std::stoul(val())));
        else if (k == "--burst-work") e.burst_work = unsigned(std::stoul(val()));
        else if (k == "--idle-gap") e.idle_gap = std::max(100.0, std::stod(val()));
        else if (k == "--flags") {
            const std::string f = "," + val() + ",";
            using O = hskr::placed_queue_options;
            e.flags = (f.find(",hint,") != std::string::npos ? unsigned(O::hint) : 0u) | (f.find(",read,") != std::string::npos ? unsigned(O::demote_read) : 0u) |
                      (f.find(",write,") != std::string::npos ? unsigned(O::demote_write) : 0u) | (f.find(",adaptive,") != std::string::npos ? unsigned(O::demote_adaptive) : 0u);
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
            if (f.find(",ahead,") != std::string::npos) e.flags |= unsigned(O::write_ahead); // only in a build with the option
            if (f.find(",always,") != std::string::npos) e.flags |= unsigned(O::write_ahead_always);
#endif
        }
        else if (k == "--quick") e.scale = 10;
        else usage();
    }
    if (pairs.empty()) usage();
    { // The uncore clock, where Linux shows it: if it may scale, the paced rows depend on what it happens to be.
        const std::string dir = "/sys/devices/system/cpu/intel_uncore_frequency/package_00_die_00/";
        long lo = 0, hi = 0;
        if (FILE *f = std::fopen((dir + "min_freq_khz").c_str(), "r")) {
            if (std::fscanf(f, "%ld", &lo) != 1) lo = 0;
            std::fclose(f);
        }
        if (FILE *f = std::fopen((dir + "max_freq_khz").c_str(), "r")) {
            if (std::fscanf(f, "%ld", &hi) != 1) hi = 0;
            std::fclose(f);
        }
        if (lo && hi) std::fprintf(stderr, "# uncore frequency: min %ld max %ld kHz%s\n", lo, hi, lo < hi ? " (NOT pinned: the paced rows will follow it)" : " (pinned)");
    }
    e.tpn = ticks_per_ns();
    std::printf("pair,round,queue,bytes,measure,v1,v2,v3\n");
    for (size_t p = 0; p <= pairs.size();) {
        const size_t c = std::min(pairs.find(',', p), pairs.size());
        const std::string pr = pairs.substr(p, c - p);
        p = c + 1;
        const size_t colon = pr.find(':');
        if (colon == std::string::npos) usage();
        e.a = std::atoi(pr.substr(0, colon).c_str()), e.b = std::atoi(pr.substr(colon + 1).c_str());
        for (e.round = 0; e.round < rounds; ++e.round) {
            switch (e.bytes) {
            case 32: run_size<4>(e); break;
            case 56: run_size<7>(e); break;
            case 64: run_size<8>(e); break;
            case 120: run_size<15>(e); break;
            case 128: run_size<16>(e); break;
            case 248: run_size<31>(e); break;
            default: usage();
            }
        }
    }
    return 0;
}
