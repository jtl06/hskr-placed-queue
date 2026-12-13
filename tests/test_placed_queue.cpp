// test_placed_queue: correctness of hskr::placed_queue.
//
//   test_placed_queue            two unpinned threads, queues that are not placed (runs anywhere)
//   test_placed_queue A B        producer on CPU A, consumer on CPU B; also placed queues (Linux, free 2 MiB hugepages)
//   HSKR_PQ_CACHE_FILE=<file on a hugetlbfs mount> test_placed_queue A B      also the kept page
//   HSKR_PQ_REQUIRE_PLACED=1 test_placed_queue A B      fail, instead of skipping, when the queue cannot be placed
//
// 1. Single thread: full / empty / wrap-around for capacities 1 to 64, capacity rounding, empty() and
//    size_approx(), a refused try leaves its arguments alone, every object destroyed exactly once (also the ones
//    still queued when the queue is destroyed). A capacity with no size in bytes throws std::bad_alloc.
// 2. Two threads with random stalls on both sides (so the queue is often full and often empty), every message
//    once, in order, intact: a 56-byte struct (one line per slot), a type without a default constructor,
//    std::unique_ptr (move-only), std::string (longer than its inline buffer) and a 248-byte struct (four lines per
//    slot); push, emplace and push_batch. Again with the flags a queue only gets when asked; in a build with
//    HSKR_PLACED_QUEUE_WRITE_AHEAD (CMake builds that as test_placed_queue_write_ahead), also write_ahead and
//    write_ahead_always, and through 256 slots (they reach 8 slots ahead).
//    CMake also builds the whole test with -DHSKR_PLACED_QUEUE_FETCH_BEHIND=0 (test_placed_queue_no_fetch_behind):
//    the consumer's fetch of the slot after the next one compiled out.
// 3. The calls a framework's queue adapter needs: try_push_batch (a range push that may be partial), pop_batch,
//    consume, and drain from a thread that is neither the producer nor the consumer. With placed queues: three
//    queues built at the same time with no lock of the caller's calibrate one after the other.
// Exit status 0 when every check passes.
#include <hskr/placed_queue.hpp>

#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <thread>

namespace {

int g_fail = 0;
void check(bool ok, const char *what) {
    if (!ok) std::printf("FAIL: %s\n", what), ++g_fail;
}
const char *verdict(int before) { return g_fail == before ? "ok" : "FAILED"; }

void pin(int cpu) {
#if defined(__linux__)
    if (cpu >= 0 && !hskr::placed_queue_detail::pin(cpu)) std::printf("warning: cannot pin to CPU %d\n", cpu);
#else
    (void)cpu;
#endif
}
void stall() {
    for (int s = 0; s < 200; ++s) hskr::placed_queue_detail::cpu_relax();
}

struct Msg56 {
    uint64_t w[7];
};
struct Big {
    uint64_t w[31]; // 248 bytes: four lines per slot
};
struct Pair { // trivially copyable, no default constructor
    uint32_t a, b;
    Pair(uint32_t x, uint32_t y) noexcept : a(x), b(y) {}
};
// A move-only type that counts its live objects.
struct Counted {
    static inline long live = 0;
    uint64_t v;
    explicit Counted(uint64_t x) noexcept : v(x) { ++live; }
    Counted(Counted &&o) noexcept : v(o.v) { ++live, o.v = ~uint64_t(0); }
    Counted &operator=(Counted &&o) noexcept {
        v = o.v, o.v = ~uint64_t(0);
        return *this;
    }
    Counted(const Counted &) = delete;
    ~Counted() { --live; }
};

static_assert(alignof(hskr::placed_queue<Msg56>) == 128 && sizeof(hskr::placed_queue<Msg56>) % 128 == 0, "the queue object has its 128-byte blocks to itself");
static_assert(!std::is_move_constructible<hskr::placed_queue<Msg56>>::value, "both threads hold its address");
static_assert(hskr::placed_queue<Msg56>::one_line && hskr::placed_queue<Msg56>::slot_bytes == 64, "56 bytes: one line");
static_assert(hskr::placed_queue<uint64_t>::one_line && hskr::placed_queue<Pair>::one_line, "small trivially copyable types: one line");
static_assert(!hskr::placed_queue<Big>::one_line && hskr::placed_queue<Big>::slot_bytes == 256, "248 bytes: four lines");
static_assert(!hskr::placed_queue<std::string>::one_line && !hskr::placed_queue<Counted>::one_line, "non-trivial types: constructed in the slot");

std::string text_of_n(int i) { return "string number " + std::to_string(i) + ", longer than the inline buffer of a string"; }

void single_thread() {
    const int f0 = g_fail;
    for (size_t n : {size_t(1), size_t(2), size_t(8), size_t(64)}) {
        hskr::placed_queue<uint64_t> q(n);
        check(q.capacity() == n && !q.placed(), "capacity");
        check(q.front() == nullptr && q.empty() && q.size_approx() == 0, "empty at start");
        uint64_t in = 0, out = 0, x = 0;
        for (int lap = 0; lap < 5; ++lap) {
            for (size_t i = 0; i < n; ++i) check(q.try_push(in++), "push into free space");
            check(!q.try_push(999) && !q.try_emplace(999u), "push into a full queue is refused");
            check(q.size_approx() == n && !q.empty(), "full");
            for (size_t i = 0; i < n / 2 + 1; ++i) check(q.try_pop(x) && x == out++, "pop in order");
            for (size_t i = 0; i < n / 2 + 1; ++i) check(q.try_emplace(in++), "emplace after pop");
            check(!q.try_push(999), "full again");
            while (q.try_pop(x)) check(x == out++, "drain in order");
            check(out == in && q.front() == nullptr && q.empty() && q.size_approx() == 0, "drained everything");
        }
    }
    check(hskr::placed_queue<uint64_t>(3).capacity() == 4 && hskr::placed_queue<uint64_t>(0).capacity() == 1, "capacity is rounded up to a power of two");
    {
        hskr::placed_queue<Msg56> q(2); // the experimental calls: ask for the slot early, fill the message in place
        q.prepare_push();
        q.push_with([](Msg56 *m) { m->w[0] = 7, m->w[6] = 9; });
        q.prepare_push();
        q.emplace(Msg56{{1, 2, 3, 4, 5, 6, 7}});
        check(q.size_approx() == 2 && !q.try_push(Msg56{}), "two in-place messages fill two slots");
        Msg56 *m = q.front();
        check(m && m->w[0] == 7 && m->w[6] == 9, "push_with fills the slot");
        q.pop();
        m = q.front();
        check(m && m->w[0] == 1 && m->w[6] == 7, "emplace constructs in the slot");
        q.pop();
        check(q.empty(), "both consumed");
        hskr::placed_queue<Big> b(2);
        b.prepare_push(); // every line of a four-line slot
        b.push(Big{});
        check(b.front() != nullptr, "prepare_push before a multi-line push");
    }
    {
        hskr::placed_queue<Pair> q(4);
        q.emplace(1u, 2u);
        q.push(Pair(3, 4));
        Pair *p = q.front();
        check(p && p->a == 1 && p->b == 2, "emplace a type without a default constructor");
        q.pop();
        Pair got(0, 0);
        check(q.try_pop(got) && got.a == 3 && got.b == 4 && q.empty(), "push it");
    }
    {
        hskr::placed_queue<Msg56> q(64);
        Msg56 buf[40];
        uint64_t in = 0, out = 0;
        for (int lap = 0; lap < 20; ++lap) {
            const size_t c = 1 + size_t(lap * 7) % 40;
            for (size_t j = 0; j < c; ++j) buf[j].w[0] = in++, buf[j].w[6] = ~buf[j].w[0];
            q.push_batch(buf, c, 1 + size_t(lap) % 9);
            check(q.size_approx() == c, "a batch is queued whole");
            while (Msg56 *p = q.front()) {
                check(p->w[0] == out && p->w[6] == ~out, "batch in order");
                ++out, q.pop();
            }
        }
        check(out == in, "every batched message arrived");
    }
    {
        // A range push that may be partial: into a nearly full queue, across the wrap, chunks larger than the room.
        hskr::placed_queue<Msg56> q(8);
        Msg56 buf[16], got[16];
        uint64_t in = 0, out = 0;
        size_t queued = 0;
        for (int lap = 0; lap < 200; ++lap) {
            const size_t want = size_t(lap * 5) % 17, chunk = size_t(lap * 3) % 12, room = 8 - queued;
            for (size_t j = 0; j < want; ++j) buf[j].w[0] = in + j, buf[j].w[6] = ~(in + j);
            const size_t did = q.try_push_batch(buf, want, chunk);
            check(did == (want < room ? want : room), "try_push_batch pushes exactly what fits");
            in += did, queued += did;
            check(q.size_approx() == queued, "and nothing else");
            const size_t take = size_t(lap * 7) % 6;
            const size_t n = lap % 2 ? q.pop_batch(got, take) : q.consume([&, k = size_t(0)](Msg56 &m) mutable { got[k++] = m; }, take);
            check(n == (take < queued ? take : queued), "pop_batch / consume take what is there, up to max");
            for (size_t i = 0; i < n; ++i) check(got[i].w[0] == out + i && got[i].w[6] == ~(out + i), "in order, intact");
            out += n, queued -= n;
        }
        check(in > 400, "the partial pushes made progress");
        while (queued < 8) queued += q.try_push_batch(buf, 3, 2);
        check(q.try_push_batch(buf, 5, 4) == 0 && q.try_push_batch(buf, 0, 4) == 0, "nothing goes into a full queue");
        check(q.consume([](Msg56 &) {}) == 8 && q.empty(), "consume without a max takes everything");
    }
    {
        hskr::placed_queue<std::string> q(4); // the same calls for a type that is constructed in its slot
        std::string in[6], out[6];
        for (int i = 0; i < 6; ++i) in[i] = text_of_n(i);
        check(q.try_push_batch(in, 6) == 4, "try_push_batch of strings stops when the queue is full");
        check(q.pop_batch(out, 3) == 3 && out[0] == in[0] && out[2] == in[2], "pop_batch moves them out");
        check(q.try_push_batch(in + 4, 2) == 2, "the rest after room was made");
        size_t seen = 0;
        check(q.consume([&](std::string &t) { check(t == in[3 + seen], "consume in order"), ++seen; }, 2) == 2, "consume up to max");
        check(q.drain([&](std::string &t) { check(t == in[3 + seen], "drain in order"), ++seen; }) == 1 && q.empty(), "drain takes the rest");
    }
    {
        hskr::placed_queue<Counted *> q(8); // a queue of owning pointers: drain() frees what was never consumed
        for (uint64_t i = 0; i < 5; ++i) q.push(new Counted(i));
        check(Counted::live == 5, "five objects queued by pointer");
        check(q.drain([](Counted *c) { delete c; }) == 5 && Counted::live == 0, "drain hands each one back");
    }
    for (size_t n : {size_t(1), size_t(2), size_t(8), size_t(64)}) {
        {
            hskr::placed_queue<Counted> q(n);
            uint64_t in = 0, out = 0;
            for (int lap = 0; lap < 5; ++lap) {
                for (size_t i = 0; i < n; ++i) check(q.try_emplace(in++), "emplace into free space");
                Counted extra(999);
                check(!q.try_push(std::move(extra)) && extra.v == 999, "a refused push leaves its argument alone");
                for (size_t i = 0; i < n / 2 + 1; ++i) {
                    Counted *p = q.front();
                    check(p && p->v == out++, "front in order");
                    q.pop();
                }
                for (size_t i = 0; i < n / 2 + 1; ++i) q.push(Counted(in++));
                Counted got(0);
                while (q.try_pop(got)) check(got.v == out++, "drain in order");
                check(out == in && q.front() == nullptr, "drained everything");
            }
            check(Counted::live == 0, "every popped object was destroyed");
            for (size_t i = 0; i < n; ++i) q.emplace(i); // left in the queue
            check(Counted::live == long(n), "queued objects are alive");
        }
        check(Counted::live == 0, "the destructor destroys what is still queued");
    }
    std::printf("single thread: %s\n", verdict(f0));
}

// n messages a -> b through q with random stalls on both sides; make(i) builds message i, ok(msg, i) checks it.
template <class T, class Make, class Ok> bool stream(hskr::placed_queue<T> &queue, int a, int b, uint64_t n, Make make, Ok ok) {
    uint64_t bad_out = 0;
    hskr::placed_queue<T> *const q = &queue;
    std::thread cons([&bad_out, q, n, ok, b] { // by value: a thread's loop must not read the other thread's stack frame
        pin(b);
        uint64_t rng = 88172645463325252ull, bad = 0;
        for (uint64_t i = 0; i < n; ++i) {
            T *p;
            while (!(p = q->front())) {
            }
            if (!ok(*p, i)) ++bad;
            if (i & 1) {
                T taken(std::move(*p)); // moved-from objects must still be destroyed correctly by pop()
                (void)taken;
            }
            q->pop();
            rng ^= rng << 13, rng ^= rng >> 7, rng ^= rng << 17;
            if (rng % 1024 == 0) stall(); // let the queue fill
        }
        if (q->front()) ++bad; // nothing after the last message
        bad_out = bad;
    });
    pin(a);
    uint64_t rng = 0x9e3779b97f4a7c15ull;
    for (uint64_t i = 0; i < n; ++i) {
        if (i % 5 == 0) q->prepare_push();
        if (i % 3 == 0) q->emplace(make(i));
        else q->push(make(i));
        rng ^= rng << 13, rng ^= rng >> 7, rng ^= rng << 17;
        if (rng % 1024 == 0) stall(); // let the queue drain
    }
    cons.join();
    return bad_out == 0;
}

// As stream(), for a type with w[]: the producer hands the messages over with push_batch in runs of random length
// and chunk size.
template <class T> bool stream_batch(hskr::placed_queue<T> &queue, int a, int b, uint64_t n) {
    uint64_t bad_out = 0;
    hskr::placed_queue<T> *const q = &queue;
    constexpr size_t words = sizeof(T) / 8;
    std::thread cons([&bad_out, q, n, b] {
        pin(b);
        uint64_t rng = 88172645463325252ull, bad = 0;
        for (uint64_t i = 0; i < n; ++i) {
            T *p;
            while (!(p = q->front())) {
            }
            for (size_t k = 0; k < words; ++k)
                if (p->w[k] != i * 64 + k) ++bad;
            q->pop();
            rng ^= rng << 13, rng ^= rng >> 7, rng ^= rng << 17;
            if (rng % 1024 == 0) stall();
        }
        if (q->front()) ++bad;
        bad_out = bad;
    });
    pin(a);
    uint64_t rng = 0x9e3779b97f4a7c15ull, i = 0;
    static T buf[48];
    while (i < n) {
        rng ^= rng << 13, rng ^= rng >> 7, rng ^= rng << 17;
        size_t c = 1 + rng % 48;
        if (c > n - i) c = size_t(n - i);
        for (size_t j = 0; j < c; ++j)
            for (size_t k = 0; k < words; ++k) buf[j].w[k] = (i + j) * 64 + k;
        q->push_batch(buf, c, 1 + (rng >> 8) % 20);
        i += c;
        if ((rng >> 20) % 256 == 0) stall();
    }
    cons.join();
    return bad_out == 0;
}

template <class T> T words_of(uint64_t i) {
    T m;
    for (size_t k = 0; k < sizeof(T) / 8; ++k) m.w[k] = i * 64 + k;
    return m;
}
template <class T> bool words_ok(const T &m, uint64_t i) {
    for (size_t k = 0; k < sizeof(T) / 8; ++k)
        if (m.w[k] != i * 64 + k) return false;
    return true;
}
std::string text_of(uint64_t i) { return "message number " + std::to_string(i) + " is longer than the inline buffer of a string"; }

// Every stream test through queues built by make_queue(capacity) for each type.
template <class Factory> void streams(const char *name, int a, int b, uint64_t n, Factory make_queue) {
    const int f0 = g_fail;
    {
        auto q = make_queue(static_cast<Msg56 *>(nullptr), 8);
        std::printf("%s: %s\n", name, q.status());
        check(stream(q, a, b, n, words_of<Msg56>, words_ok<Msg56>), "56-byte messages");
        check(stream_batch(q, a, b, n), "56-byte messages in batches, 8 slots");
    }
    {
        auto q = make_queue(static_cast<Msg56 *>(nullptr), 64);
        check(stream_batch(q, a, b, n), "56-byte messages in batches, 64 slots");
    }
    {
        auto q = make_queue(static_cast<Pair *>(nullptr), 8);
        check(stream(q, a, b, n, [](uint64_t i) { return Pair(uint32_t(i), uint32_t(~i)); }, [](const Pair &p, uint64_t i) { return p.a == uint32_t(i) && p.b == uint32_t(~i); }),
              "a type without a default constructor");
    }
    {
        auto q = make_queue(static_cast<Big *>(nullptr), 8);
        check(stream(q, a, b, n, words_of<Big>, words_ok<Big>), "248-byte messages");
        check(stream_batch(q, a, b, n / 2), "248-byte messages in batches");
    }
    {
        auto q = make_queue(static_cast<std::unique_ptr<uint64_t> *>(nullptr), 8);
        check(stream(q, a, b, n / 4, [](uint64_t i) { return std::make_unique<uint64_t>(i); }, [](const std::unique_ptr<uint64_t> &p, uint64_t i) { return p && *p == i; }),
              "unique_ptr messages");
    }
    {
        auto q = make_queue(static_cast<std::string *>(nullptr), 8);
        check(stream(q, a, b, n / 4, text_of, [](const std::string &s, uint64_t i) { return s == text_of(i); }), "string messages");
    }
    std::printf("%s, streams: %s\n", name, verdict(f0));
}

#if HSKR_PLACED_QUEUE_WRITE_AHEAD
// write_ahead prefetches a slot 8 positions ahead, so the 8-slot queues above never reach it: the same streams
// through 256 slots, where it does (one-line and several-line slots, trivial and non-trivial types).
template <class Factory> void streams_256(const char *name, int a, int b, uint64_t n, Factory make_queue) {
    const int f0 = g_fail;
    {
        auto q = make_queue(static_cast<Msg56 *>(nullptr), 256);
        check(stream(q, a, b, n, words_of<Msg56>, words_ok<Msg56>), "56-byte messages, 256 slots");
        check(stream_batch(q, a, b, n), "56-byte messages in batches, 256 slots");
    }
    {
        auto q = make_queue(static_cast<Big *>(nullptr), 256);
        check(stream(q, a, b, n, words_of<Big>, words_ok<Big>), "248-byte messages, 256 slots");
    }
    {
        auto q = make_queue(static_cast<std::string *>(nullptr), 256);
        check(stream(q, a, b, n / 4, text_of, [](const std::string &s, uint64_t i) { return s == text_of(i); }), "string messages, 256 slots");
    }
    std::printf("%s, 256 slots: %s\n", name, verdict(f0));
}
#endif

struct Unplaced {
    template <class T> hskr::placed_queue<T> operator()(T *, size_t n) const { return hskr::placed_queue<T>(n); }
};
// Not placed, with the flags a queue only gets when asked (the backlog hint, the demotes): the same code paths as on
// a placed queue, so they are tested wherever the test runs.
struct UnplacedFlags {
    unsigned flags;
    template <class T> hskr::placed_queue<T> operator()(T *, size_t n) const {
        hskr::placed_queue_options o;
        o.place = false, o.flags = flags;
        return hskr::placed_queue<T>(-1, -1, n, o);
    }
};
struct Placed {
    int a, b;
    const char *cache_file;
    unsigned flags = hskr::placed_queue_options::defaults;
    template <class T> hskr::placed_queue<T> operator()(T *, size_t n) const {
        hskr::placed_queue_options o;
        o.cache_file = cache_file, o.flags = flags;
        o.calibration_passes = 2; // a test: correctness, not the best lines
        return hskr::placed_queue<T>(a, b, n, o);
    }
};

void kept_page(int a, int b, const char *file) {
    const int f0 = g_fail;
    hskr::placed_queue_options o;
    o.cache_file = file, o.calibration_passes = 2, o.recalibrate = true;
    std::string first, second;
    {
        hskr::placed_queue<Msg56> q(a, b, 64, o);
        first = q.status();
        if (!q.placed() || first.find("recorded") == std::string::npos) {
            std::printf("kept page: skipped (%s)\n", q.status());
            return;
        }
        check(stream(q, a, b, 200000, words_of<Msg56>, words_ok<Msg56>), "the queue on a freshly calibrated kept page");
        hskr::placed_queue<Msg56> busy(a, b, 64, o); // the same file while the first queue lives
        check(busy.placed() && std::string(busy.status()).find("in use") != std::string::npos, "a busy cache file is not shared");
        check(stream(busy, a, b, 200000, words_of<Msg56>, words_ok<Msg56>), "the queue that fell back to a fresh page");
    }
    o.recalibrate = false;
    {
        hskr::placed_queue<Msg56> q(a, b, 64, o);
        second = q.status();
        check(q.placed() && second.find("not calibrated again") != std::string::npos, "the second run uses the page's record");
        check(stream(q, a, b, 200000, words_of<Msg56>, words_ok<Msg56>), "the queue on the kept page");
    }
    {
        hskr::placed_queue<Big> q(a, b, 64, o); // another message size: the record does not apply
        check(q.placed() && std::string(q.status()).find("recorded") != std::string::npos, "a record for another queue is not used");
        check(stream(q, a, b, 200000, words_of<Big>, words_ok<Big>), "the recalibrated kept page");
    }
    std::printf("kept page: %s\n  first: %s\n  again: %s\n", verdict(f0), first.c_str(), second.c_str());
}

// What a framework needs when every thread builds its queues at start-up and one thread tears them down.
void placed_extras(int a, int b) {
    const int f0 = g_fail;
    using Q = hskr::placed_queue<Msg56>;
    using clock = std::chrono::steady_clock;
    hskr::placed_queue_options o;
    o.calibration_passes = 2;
    const auto t0 = clock::now();
    { Q one(a, b, 64, o); }
    const double single = std::chrono::duration<double>(clock::now() - t0).count();
    // Three at once, on the same two CPUs, with no lock here.
    std::unique_ptr<Q> q[3];
    const auto t1 = clock::now();
    {
        std::thread th[3];
        for (int i = 0; i < 3; ++i) th[i] = std::thread([&q, &o, i, a, b] { q[i] = i == 1 ? std::make_unique<Q>(b, a, 64, o) : std::make_unique<Q>(a, b, 64, o); });
        for (std::thread &t : th) t.join();
    }
    const double three = std::chrono::duration<double>(clock::now() - t1).count();
    check(q[0]->placed() && q[1]->placed() && q[2]->placed(), "three queues built at the same time are all placed");
    check(three > 2.0 * single, "and calibrated one after the other");
    check(stream(*q[0], a, b, 200000, words_of<Msg56>, words_ok<Msg56>), "the first of them");
    check(stream(*q[1], b, a, 200000, words_of<Msg56>, words_ok<Msg56>), "the second, in the other direction");
    check(stream(*q[2], a, b, 200000, words_of<Msg56>, words_ok<Msg56>), "the third");
    // Shutdown: the producer has stopped with messages queued, the consumer never ran, a third CPU drains.
    {
        Q *const left = q[0].get();
        std::thread prod([left, a] {
            pin(a);
            for (uint64_t i = 0; i < 5; ++i) left->push(words_of<Msg56>(i));
        });
        prod.join();
    }
    pin(a); // not the consumer's CPU: with HSKR_PLACED_QUEUE_CHECK_CPU, front() would stop the program here
    uint64_t next = 0;
    check(q[0]->drain([&](Msg56 &m) { check(words_ok(m, next), "drained in order"), ++next; }) == 5, "drain from another thread at shutdown");
    std::printf("built together, drained at shutdown: %s (one construction %.2f s, three at once %.2f s)\n", verdict(f0), single, three);
    // The measurement-only ways of picking slots from the calibrated page all give a working queue.
    const int f1 = g_fail;
    for (int pick = 1; pick <= 5; ++pick)
        for (int variant = 0; variant < 2; ++variant) {
            hskr::placed_queue_options p;
            p.calibration_passes = 2, p.calibration_pick = pick;
            p.pick_pages = variant ? 4 : 16, p.pick_tolerance = variant ? 0.0 : 0.10, p.pick_round_robin = variant != 0;
            Q picked(a, b, 64, p);
            check(picked.placed(), "a queue with picked slots is placed");
            check(stream(picked, a, b, 100000, words_of<Msg56>, words_ok<Msg56>), "and delivers every message");
        }
    std::printf("slots picked for measurement (modes 1-5): %s\n", verdict(f1));
}

// A capacity that has no size in bytes is refused at once (it used to hang the constructor or overrun the heap).
void impossible_capacity() {
    const int f0 = g_fail;
    const size_t top = std::numeric_limits<size_t>::max();
    for (size_t capacity : {top, top / 2 + 2, size_t(1) << (sizeof(size_t) * 8 - 3)}) {
        bool one = false, big = false;
        try {
            hskr::placed_queue<Msg56> q(capacity);
        } catch (const std::bad_alloc &) {
            one = true;
        }
        try {
            hskr::placed_queue<Big> q(0, 1, capacity);
        } catch (const std::bad_alloc &) {
            big = true;
        }
        check(one && big, "a capacity with no size in bytes throws std::bad_alloc");
    }
    std::printf("impossible capacity: %s\n", verdict(f0));
}

} // namespace

int main(int argc, char **argv) {
    const bool pinned = argc >= 3;
    const int a = pinned ? std::atoi(argv[1]) : -1, b = pinned ? std::atoi(argv[2]) : -1;
    const uint64_t n = pinned ? 2000000 : 400000;
    single_thread();
    impossible_capacity();
    streams("not placed", a, b, n, Unplaced{});
    using O = hskr::placed_queue_options;
    streams("not placed, hint and adaptive demotes", a, b, n / 2, UnplacedFlags{O::hint | O::demote_read | O::demote_write | O::demote_adaptive});
    streams("not placed, demotes on every message", a, b, n / 2, UnplacedFlags{O::hint | O::demote_read | O::demote_write});
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
    streams("not placed, write ahead", a, b, n / 2, UnplacedFlags{O::hint | O::write_ahead});
    streams_256("not placed, write ahead", a, b, n / 2, UnplacedFlags{O::hint | O::write_ahead});
    streams("not placed, write ahead always", a, b, n / 2, UnplacedFlags{O::hint | O::write_ahead_always});
    streams_256("not placed, write ahead always", a, b, n / 2, UnplacedFlags{O::hint | O::write_ahead_always});
    streams_256("not placed, write ahead and adaptive demotes", a, b, n / 2, UnplacedFlags{O::write_ahead | O::demote_read | O::demote_write | O::demote_adaptive});
#endif
    if (pinned) {
        hskr::placed_queue<Msg56> probe(a, b, 8);
        if (!probe.placed()) {
            std::printf("placed: skipped (%s)\n", probe.status());
            if (std::getenv("HSKR_PQ_REQUIRE_PLACED")) check(false, "HSKR_PQ_REQUIRE_PLACED is set and the queue cannot be placed");
        }
        else {
            streams("placed", a, b, n, Placed{a, b, nullptr});
            streams("placed, hint and adaptive demotes", a, b, n / 2, Placed{a, b, nullptr, O::hint | O::demote_read | O::demote_write | O::demote_adaptive});
            streams("placed, demotes on every message", a, b, n / 2, Placed{a, b, nullptr, O::hint | O::demote_read | O::demote_write});
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
            streams("placed, write ahead", a, b, n / 2, Placed{a, b, nullptr, O::hint | O::write_ahead});
            streams_256("placed, write ahead", a, b, n / 2, Placed{a, b, nullptr, O::hint | O::write_ahead});
            streams("placed, write ahead always", a, b, n / 2, Placed{a, b, nullptr, O::hint | O::write_ahead_always});
            streams_256("placed, write ahead always", a, b, n / 2, Placed{a, b, nullptr, O::hint | O::write_ahead_always});
#endif
            placed_extras(a, b);
            if (const char *file = std::getenv("HSKR_PQ_CACHE_FILE")) kept_page(a, b, file);
        }
    }
    std::printf("%s\n", g_fail ? "FAILED" : "all ok");
    return g_fail ? 1 : 0;
}
