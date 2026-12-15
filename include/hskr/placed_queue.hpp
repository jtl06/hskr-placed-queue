// hskr::placed_queue<T>: a single-producer single-consumer queue that moves one cache line per message, with the
// slot lines chosen for the two CPUs that use it.
//
// Two things make it different from the usual SPSC ring (rigtorp::SPSCQueue, folly::ProducerConsumerQueue, ...).
//
// 1. One line per message. A ring publishes a message by writing the slot and then a shared write index, so two
//    cache lines change hands per message and the consumer polls the index line. Here the "published" mark is a
//    sequence number stored in the message's own slot, and the consumer polls the slot. There is no shared write
//    index. The consumer publishes its read position on a line of its own, which the producer reads about once
//    per lap. A message of up to 56 bytes and its sequence number are one 64-byte line; a larger message takes
//    consecutive lines. The idea is not new: FastForward (Giacomoni et al., PPoPP 2008) uses the slot itself as
//    the mark, MengRao's SPSCQueueOPT keeps a flag beside the data, per-slot sequence numbers are Vyukov's.
//
// 2. Placement. On a mesh or ring CPU a line handed between two cores travels through the L3 slice the line is
//    homed on, so some lines are faster than others for a given pair of cores. Slots are reached through a table
//    of pointers, so they can be any lines: the constructor maps one 2 MiB hugepage, times every block of it
//    between the two CPUs (a compare-and-swap ping-pong, a few seconds) and uses the fastest. The table lives in
//    the same page.
//
//   hskr::placed_queue<Order> q(prod_cpu, cons_cpu, 256);    // while both CPUs are idle, at their working clocks
//   q.push(order);                                           // producer thread, pinned to prod_cpu
//   if (Order *p = q.front()) { use(*p); q.pop(); }          // consumer thread, pinned to cons_cpu
//
// The constructor always gives a working queue. Without Linux, without a free explicit hugepage
// (vm.nr_hugepages) or with a capacity that does not fit one page, the slots are contiguous lines on the heap and
// placed() is false; status() says why.
//
// Rules: exactly one producer thread and one consumer thread. Both spin; nothing blocks. Keep each thread on the
// CPU the queue was built for: on another CPU it stays correct and loses the placement. Capacity is rounded up to
// a power of two. T must be nothrow destructible with alignment at most 64. The queue object cannot be moved.
// A slot is at least one cache line whatever the size of T: a queue of pointers moves one line per pointer, where
// a ring packs eight. That is the price of the latency; under a deep backlog of small messages a ring is denser.
//
// Queues built at the same time in one process calibrate one after the other (the constructor waits its turn), so
// N placed queues take N calibrations. Queues built in different processes are not kept apart, and neither is a
// calibration from threads that are already working on the two CPUs: both give worse lines.
//
// Linux, x86-64 for the placement; the queue itself is portable C++17. Apache-2.0.
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <new>
#include <type_traits>
#include <utility>

#if defined(__linux__)
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <fcntl.h>
#include <mutex>
#include <numeric>
#include <pthread.h>
#include <random>
#include <sched.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/vfs.h>
#include <thread>
#include <unistd.h>
#include <vector>
#endif

// The producer's adaptive demote takes a window of pushes for a continuous stream when it averages fewer counter
// ticks per push than this (240: 100 ns at a 2.4 GHz counter). The value has to sit above a saturated stream (10
// to 40 ns per message), where a demote costs the producer, and below a request/response ping-pong (200 ns and
// up), where it pays.
#ifndef HSKR_PLACED_QUEUE_FAST_TICKS
#define HSKR_PLACED_QUEUE_FAST_TICKS 240
#endif
// For measurement: the constants of the backlog hint and of the adaptive demote (see line_core).
#ifndef HSKR_PLACED_QUEUE_STREAK
#define HSKR_PLACED_QUEUE_STREAK 8
#endif
#ifndef HSKR_PLACED_QUEUE_LOOK_GAP
#define HSKR_PLACED_QUEUE_LOOK_GAP 128
#endif
// For measurement: 0 compiles out the fetch of the slot after the next one by a consumer that is behind (a part of
// the hint, see line_core::pop); the header is then token for token what it was before that fetch existed.
#ifndef HSKR_PLACED_QUEUE_FETCH_BEHIND
#define HSKR_PLACED_QUEUE_FETCH_BEHIND 1
#endif
#ifndef HSKR_PLACED_QUEUE_PUBLISH_EVERY
#define HSKR_PLACED_QUEUE_PUBLISH_EVERY 8
#endif
#ifndef HSKR_PLACED_QUEUE_WINDOW
#define HSKR_PLACED_QUEUE_WINDOW 16
#endif
#ifndef HSKR_PLACED_QUEUE_FAST_WINDOWS
#define HSKR_PLACED_QUEUE_FAST_WINDOWS 8
#endif
// Experimental: when the consumer finds the producer ahead, look at once (not only every LOOK_GAP messages) and
// prefetch every published slot up to this many ahead, each once (0: the older rule, one ahead and 15 ahead).
#ifndef HSKR_PLACED_QUEUE_WAVE
#define HSKR_PLACED_QUEUE_WAVE 0
#endif
// Experimental, with WAVE: after a message that was waited for, prefetch the line with the producer's position, so
// that it is at hand if a burst follows.
#ifndef HSKR_PLACED_QUEUE_WPUB_PF
#define HSKR_PLACED_QUEUE_WPUB_PF 0
#endif
// Experimental, with WAVE: at most this many prefetches per pop (0: no limit), and their locality (3 = into L1).
#ifndef HSKR_PLACED_QUEUE_WAVE_STEP
#define HSKR_PLACED_QUEUE_WAVE_STEP 0
#endif
#ifndef HSKR_PLACED_QUEUE_WAVE_LOCALITY
#define HSKR_PLACED_QUEUE_WAVE_LOCALITY 3
#endif
// Experimental, with WAVE: 1 = look again shortly before what is known runs out when the producer is far ahead.
#ifndef HSKR_PLACED_QUEUE_WAVE_RELOOK
#define HSKR_PLACED_QUEUE_WAVE_RELOOK 0
#endif
// Experimental: after each push the producer asks for ownership of the slot this many positions ahead (0: off),
// if the consumer is known to be done with it. Scattered slots get no help from the hardware prefetcher on the
// producer's side either.
#ifndef HSKR_PLACED_QUEUE_PFW
#define HSKR_PLACED_QUEUE_PFW 0
#endif
// placed_queue_options::write_ahead exists only when this is not 0: how many positions ahead it asks for ownership
// (measured with 8). 0, the default, compiles it out: after preprocessing, the header is then token for token what
// it was before the option existed. Every translation unit of a program has to use the same value.
#ifndef HSKR_PLACED_QUEUE_WRITE_AHEAD
#define HSKR_PLACED_QUEUE_WRITE_AHEAD 0
#endif

namespace hskr {

struct placed_queue_options {
    enum : unsigned {
        // One-line messages on placed slots: the producer publishes its position on a line of its own, and a
        // consumer that has not had to wait for a while reads it (rarely) and prefetches slots that are already
        // published. Scattered lines defeat the hardware prefetchers under a backlog; this replaces them. A
        // consumer that is behind also fetches the slot after the next one at each pop, without that look, which
        // is what covers a short burst.
        hint = 1,
        // cldemote the slot toward the shared cache: by the consumer after reading it, by the producer after
        // publishing it. A no-op on CPUs without the instruction (before Sapphire Rapids).
        demote_read = 2,
        demote_write = 4,
        // With either demote: the consumer only for a message it had to wait for, the producer not while it is
        // pushing in a continuous stream (it looks at the time-stamp counter once per 16 pushes).
        demote_adaptive = 8,
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
        // Only in a build with -DHSKR_PLACED_QUEUE_WRITE_AHEAD=8 (the distance), and off unless asked for. While
        // the producer is pushing in a continuous stream (the same test as demote_adaptive: under 240 counter
        // ticks per push over 8 windows of 16 pushes, with one look at the counter per window), it asks after
        // each push for ownership of the slot that many positions ahead, if the consumer is known to be done with
        // it. Scattered slots get no help from the hardware prefetchers on the producer's side. Measured on
        // placed queues on Ice Lake only. The test assumes a counter near 2.4 GHz; where the counter is much
        // slower (Apple's arm64: 24 MHz) every push counts as part of a stream. The test is made once per 16
        // pushes, so after a stream stops, up to 16 pushes of whatever follows still write ahead. Setting
        // `flags` replaces the defaults: a placed queue of one-line messages that should keep its hint gets
        // `hint | write_ahead`.
        write_ahead = 16,
        // The same request after every push, without the stream test: for a queue that is known to carry a stream.
        // The test above is a fixed number of counter ticks per push, and a stream whose pushes take longer never
        // passes it: on Granite Rapids (counter 2.7 GHz, so 89 ns; a push through ZeroMQ takes 124) write_ahead
        // changed nothing, and builds that asked after every push took the same stream from 60% slower than not
        // placed to 14 to 20%. It costs traffic that is not a stream: on Ice Lake an idle client's reply 4 ns at
        // the median and 8 at p99. With both flags set this one decides.
        write_ahead_always = 32,
#endif
        // Placed, one line per message: hint. Placed, larger messages: none. Not placed: none. The demote flags
        // are off unless asked for: on Sapphire Rapids they were a trade, not a gain (round trip 3 to 4% faster,
        // a stream through ZeroMQ halved), and a queue with them is not the same code as one without. write_ahead
        // is not among the defaults either.
        defaults = ~0u,
    };
    unsigned flags = defaults;
    // false: do not map a hugepage or calibrate; contiguous slots on the heap.
    bool place = true;
    // A file on a hugetlbfs mount with 2 MiB pages, one per queue, that keeps this queue's page between runs
    // (until the file is deleted or the machine reboots). The page remembers which of its blocks were chosen, so
    // a later run with the same CPUs, capacity and message size starts without calibrating. The file is locked
    // while a queue uses it.
    const char *cache_file = nullptr;
    // With cache_file: time the page again even if it has a usable record.
    bool recalibrate = false;
    // Passes over all candidate lines when calibrating; the median per line is used.
    unsigned calibration_passes = 5;
    // For measurement only: let the producer's CPU drive the calibration instead of the consumer's (see layout()).
    bool calibrate_from_producer = false;
    // For measurement only (one-line slots): consecutive slots in pairs, the two lines of one 128-byte block, so
    // that the adjacent-line prefetcher brings the second with the first.
    bool pair_slots = false;
    // For measurement only: which blocks of the calibrated page become the slots. 0: the fastest (the queue's
    // purpose); 1: the first ones of the page, in address order; 2: random ones; 3: random ones from `pick_pages`
    // 4 KiB regions only; 4: the fastest, in address order; 5: fast ones from as few 4 KiB regions as possible, a
    // block being fast enough when its time is within `pick_tolerance` (0.05 = 5%) of the slowest block that mode 0
    // would use. `pick_round_robin`: modes 3 and 5 take the regions in turn, one slot from each, instead of region
    // by region. The page is still calibrated. With a mode other than 0 a kept page's record is neither used nor
    // written.
    int calibration_pick = 0;
    unsigned pick_pages = 16;
    double pick_tolerance = 0.05;
    bool pick_round_robin = false;
};

namespace placed_queue_detail {

inline uint64_t ticks_now() noexcept {
#if defined(__x86_64__)
    uint32_t lo, hi;
    __asm__ volatile("rdtsc" : "=a"(lo), "=d"(hi));
    return uint64_t(hi) << 32 | lo;
#elif defined(__aarch64__)
    uint64_t v;
    __asm__ volatile("mrs %0, cntvct_el0" : "=r"(v));
    return v;
#else
    return 0;
#endif
}

inline void cpu_relax() noexcept {
#if defined(__x86_64__)
    __asm__ volatile("pause");
#elif defined(__aarch64__)
    __asm__ volatile("yield");
#endif
}

inline void prefetch_own(void *p) noexcept { // prefetchw: gcc emits a read prefetch for __builtin_prefetch(p, 1) without -mprfchw
#if defined(__x86_64__)
    __asm__ volatile("prefetchw (%0)" : : "r"(p));
#else
    __builtin_prefetch(p, 1, 3);
#endif
}

inline void demote_line(void *p) noexcept {
#if defined(__x86_64__)
    __asm__ volatile(".byte 0x0f, 0x1c, 0x00" : : "a"(p)); // cldemote (%rax); executes as a no-op where unsupported
#else
    (void)p;
#endif
}

#if HSKR_PLACED_QUEUE_WRITE_AHEAD
enum : unsigned { kHint = 1, kDemoteRead = 2, kDemoteWrite = 4, kDemoteAdaptive = 8, kWriteAhead = 16, kWriteAheadAlways = 32 };
#else
enum : unsigned { kHint = 1, kDemoteRead = 2, kDemoteWrite = 4, kDemoteAdaptive = 8 };
#endif
constexpr uint64_t kWindow = HSKR_PLACED_QUEUE_WINDOW, kFastTicksPerPush = HSKR_PLACED_QUEUE_FAST_TICKS;
constexpr uint32_t kFastWindows = HSKR_PLACED_QUEUE_FAST_WINDOWS;
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
constexpr uint64_t kWriteAheadBy = HSKR_PLACED_QUEUE_WRITE_AHEAD;
#endif

// ---- One line per message: trivially copyable T of at most 56 bytes ----
template <class T> class line_core {
    // The slot's first word. Low 56 bits: position + 1 of the message held (0 = never written). Top 8 bits: set
    // only by push_batch on the first message of a chunk, the number of messages of the chunk that follow it.
    static constexpr uint64_t kSeqMask = (uint64_t(1) << 56) - 1;
    struct alignas(64) Slot {
        std::atomic<uint64_t> word;
        alignas(8) unsigned char value[56];
    };
    static_assert(sizeof(Slot) == 64, "one line per slot");
    // The backlog hint: after kStreak pops in a row that did not wait, look at the producer's position at most
    // once per kLookGap messages; the producer publishes it every kPublishEvery pushes. Looking costs the
    // producer a line transfer, so it has to be rare.
    static constexpr uint32_t kStreak = HSKR_PLACED_QUEUE_STREAK, kLookGap = HSKR_PLACED_QUEUE_LOOK_GAP, kPublishEvery = HSKR_PLACED_QUEUE_PUBLISH_EVERY;
    static constexpr uint64_t kAhead = 8; // how far ahead of the consumer an announced chunk is prefetched
    static constexpr uint64_t kWave = HSKR_PLACED_QUEUE_WAVE;

  public:
    static constexpr size_t slot_bytes = 64;

    // table[i] is the address of slot line i: 64-byte aligned, used by nothing else. n is a power of two. The
    // queue keeps reading `table` (never writes it after construction).
    line_core(void **table, size_t n, unsigned opts) noexcept
        : line_(reinterpret_cast<Slot **>(table)), mask_(n - 1), hint_(opts & kHint), demote_r_(opts & kDemoteRead), demote_w_(opts & kDemoteWrite),
          adaptive_(opts & kDemoteAdaptive), track_((opts & kHint) || ((opts & kDemoteAdaptive) && (opts & kDemoteRead)))
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
          ,
          ahead_(opts & kWriteAhead), always_(opts & kWriteAheadAlways)
#endif
    {
        for (size_t i = 0; i < n; ++i) (new (table[i]) Slot)->word.store(0, std::memory_order_relaxed);
    }
    line_core(const line_core &) = delete;
    line_core &operator=(const line_core &) = delete;

    size_t capacity() const noexcept { return mask_ + 1; }

    // Producer.
    bool try_push(const T &v) noexcept {
        if (!room()) return false;
        Slot *s = line_[wpos_ & mask_];
        put(s, v);
        s->word.store(++wpos_, std::memory_order_release);
        if (demote_w_ && !stream_) demote_line(s);
        after_push();
        return true;
    }
    void push(const T &v) noexcept {
        while (!try_push(v)) {
        }
    }
    // Experimental. prepare(): ask for ownership of the slot the next push will write, ahead of the push (while
    // the message is still being worked out). try_write(f): f(T *) fills the message in its slot, no copy.
    void prepare() noexcept { prefetch_own(line_[wpos_ & mask_]); }
    template <class F> bool try_write(F &&f) {
        if (!room()) return false;
        Slot *s = line_[wpos_ & mask_];
        f(::new (static_cast<void *>(s->value)) T);
        s->word.store(++wpos_, std::memory_order_release);
        if (demote_w_ && !stream_) demote_line(s);
        after_push();
        return true;
    }
    // The message is constructed in its slot. (Through a temporary and push(), a message whose fields were
    // only just computed is read back before those stores have settled: 21 ns per message in a pipeline whose
    // first stage fills it from a packet.)
    template <class... A> bool try_emplace(A &&...a) noexcept(std::is_nothrow_constructible<T, A &&...>::value) {
        if (!room()) return false; // before the arguments are used
        Slot *s = line_[wpos_ & mask_];
        ::new (static_cast<void *>(s->value)) T(std::forward<A>(a)...);
        s->word.store(++wpos_, std::memory_order_release);
        if (demote_w_ && !stream_) demote_line(s);
        after_push();
        return true;
    }
    template <class... A> void emplace(A &&...a) noexcept(std::is_nothrow_constructible<T, A &&...>::value) {
        while (!try_emplace(std::forward<A>(a)...)) { // a failed try has not used the arguments
        }
    }
    // n messages that are ready together, published in chunks: the later messages of a chunk are written first and
    // its first message last, carrying the count of those that follow, so when the consumer sees the first, the
    // rest are already there and it prefetches them. Nothing of a chunk is visible until all of it is written.
    void push_batch(const T *v, size_t n, size_t chunk) noexcept {
        chunk = chunk < 1 ? 1 : chunk > 256 ? 256 : chunk;
        if (chunk > mask_ + 1) chunk = mask_ + 1;
        while (n) {
            const size_t c = n < chunk ? n : chunk;
            while (wpos_ + c - rcache_ > mask_ + 1) rcache_ = rpub_.load(std::memory_order_acquire);
            for (size_t i = 1; i < c; ++i) {
                Slot *s = line_[(wpos_ + i) & mask_];
                put(s, v[i]);
                s->word.store(wpos_ + i + 1, std::memory_order_release);
                if (demote_w_ && !stream_) demote_line(s);
            }
            Slot *s = line_[wpos_ & mask_];
            put(s, v[0]);
            s->word.store((wpos_ + 1) | uint64_t(c - 1) << 56, std::memory_order_release);
            if (demote_w_ && !stream_) demote_line(s);
            wpos_ += c, v += c, n -= c;
            after_push();
        }
    }
    // As push_batch, but it never waits: the first messages of v that there is room for, and how many that was.
    size_t try_push_batch(const T *v, size_t n, size_t chunk) noexcept {
        chunk = chunk < 1 ? 1 : chunk > 256 ? 256 : chunk;
        if (wpos_ + n - rcache_ > mask_ + 1) rcache_ = rpub_.load(std::memory_order_acquire); // one look at the consumer
        const size_t room = size_t(mask_ + 1 - (wpos_ - rcache_));
        if (n > room) n = room;
        const size_t pushed = n;
        while (n) {
            const size_t c = n < chunk ? n : chunk;
            for (size_t i = 1; i < c; ++i) {
                Slot *s = line_[(wpos_ + i) & mask_];
                put(s, v[i]);
                s->word.store(wpos_ + i + 1, std::memory_order_release);
                if (demote_w_ && !stream_) demote_line(s);
            }
            Slot *s = line_[wpos_ & mask_];
            put(s, v[0]);
            s->word.store((wpos_ + 1) | uint64_t(c - 1) << 56, std::memory_order_release);
            if (demote_w_ && !stream_) demote_line(s);
            wpos_ += c, v += c, n -= c;
            after_push();
        }
        return pushed;
    }
    // Messages queued, as the producer sees it. Reads the consumer's line (a line transfer): not for the hot path.
    size_t size_approx() const noexcept { return size_t(wpos_ - rpub_.load(std::memory_order_acquire)); }

    // Consumer.
    T *front() noexcept {
        Slot *s = line_[rpos_ & mask_];
        const uint64_t w = s->word.load(std::memory_order_acquire);
        if ((w & kSeqMask) != rpos_ + 1) {
            if (track_ && streak_) streak_ = 0; // only when it changes: a store on every failed poll slows the polling loop
            return nullptr;
        }
        if (const uint64_t more = w >> 56) // the first message of an announced chunk: the others are published
            if (ann_at_ != rpos_) {
                ann_at_ = rpos_, ann_ = uint32_t(more);
                for (uint64_t j = 1; j <= more && j <= kAhead; ++j) __builtin_prefetch(line_[(rpos_ + j) & mask_], 0, 3);
            }
        return std::launder(reinterpret_cast<T *>(s->value));
    }
    void pop() noexcept {
        if (ann_ && rpos_ != ann_at_ && --ann_ >= kAhead) __builtin_prefetch(line_[(rpos_ + kAhead) & mask_], 0, 3);
        if (demote_r_ && (!adaptive_ || streak_ == 0)) demote_line(line_[rpos_ & mask_]); // adaptive: only a message it waited for
        ++rpos_;
        if (track_ && !hint_ && streak_ < kStreak) ++streak_;
#if HSKR_PLACED_QUEUE_FETCH_BEHIND
        // Behind the producer (this message was there with no empty poll since the pop before): fetch the slot
        // after the next one now, published or not. It has the time of one message's work to arrive. This needs
        // no look at the producer's position, so it works from the second message of a short burst on, where
        // the look below starts after kStreak messages and covers a long backlog. One-line slots only.
        if (hint_ && streak_) __builtin_prefetch(line_[(rpos_ + 1) & mask_], 0, 3);
#endif
#if HSKR_PLACED_QUEUE_WAVE == 0
        if (hint_ && (streak_ >= kStreak || ++streak_ >= kStreak)) {
            // The producer has been ahead for a while. Ask how far (one read of its line, rarely), and fetch early
            // only slots that are already published: the one after the next, and the one 16 ahead.
            if (rpos_ >= wlook_) wcache_ = wpub_.load(std::memory_order_relaxed), wlook_ = rpos_ + kLookGap;
            if (rpos_ + 1 < wcache_) __builtin_prefetch(line_[(rpos_ + 1) & mask_], 0, 3);
            if (rpos_ + 15 < wcache_) __builtin_prefetch(line_[(rpos_ + 15) & mask_], 0, 3);
        }
#else
        if (hint_) {
            bool fresh = false; // the producer has just been found ahead: the start of a burst, or of a backlog
            if (streak_ < kStreak) {
                fresh = ++streak_ == kStreak;
                if (HSKR_PLACED_QUEUE_WPUB_PF && streak_ == 1) __builtin_prefetch(&wpub_, 0, 3);
            }
            if (streak_ >= kStreak) {
                // Ask how far ahead it is (one read of its line: now, and then rarely) and fetch every slot that
                // is already published, up to kWave ahead, each once. The next slot is left to front().
                if (fresh || rpos_ >= wlook_) {
                    wcache_ = wpub_.load(std::memory_order_relaxed);
                    // Far ahead (a long burst, a backlog): look again shortly before what is known runs out.
                    // Otherwise rarely: each look takes the line away from the producer.
                    wlook_ = HSKR_PLACED_QUEUE_WAVE_RELOOK && wcache_ >= rpos_ + kWave ? wcache_ - kWave / 2 : rpos_ + kLookGap;
                }
                const uint64_t end = wcache_ < rpos_ + kWave ? wcache_ : rpos_ + kWave;
                if (pf_ < rpos_ + 1) pf_ = rpos_ + 1;
                for (unsigned k = 0; pf_ < end && (HSKR_PLACED_QUEUE_WAVE_STEP == 0 || k < HSKR_PLACED_QUEUE_WAVE_STEP); ++pf_, ++k)
                    __builtin_prefetch(line_[pf_ & mask_], 0, HSKR_PLACED_QUEUE_WAVE_LOCALITY);
            }
        }
#endif
        rpub_.store(rpos_, std::memory_order_release);
    }
    // Whether front() would return a message; changes nothing.
    bool ready() const noexcept { return (line_[rpos_ & mask_]->word.load(std::memory_order_acquire) & kSeqMask) == rpos_ + 1; }

  private:
    // A store of type T, not memcpy: after a store through a character pointer the compiler has to assume that
    // any field of the queue may have changed and reloads them (a saturated stream: 10.3 against 8.2 ns per message).
    static void put(Slot *s, const T &v) noexcept { ::new (static_cast<void *>(s->value)) T(v); }
    bool room() noexcept {
        if (wpos_ - rcache_ > mask_) {
            rcache_ = rpub_.load(std::memory_order_acquire);
            if (wpos_ - rcache_ > mask_) return false;
        }
        return true;
    }
    void after_push() noexcept {
        if (HSKR_PLACED_QUEUE_PFW && wpos_ + HSKR_PLACED_QUEUE_PFW - rcache_ <= mask_) prefetch_own(line_[(wpos_ + HSKR_PLACED_QUEUE_PFW - 1) & mask_]);
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
        // write_ahead: in a continuous stream, ownership of a slot ahead that the consumer is known to be done with.
        if ((always_ || (ahead_ && stream_)) && wpos_ + kWriteAheadBy - rcache_ <= mask_) prefetch_own(line_[(wpos_ + kWriteAheadBy - 1) & mask_]);
#endif
        // The hint: how many messages are published. Never used to read a slot, only to decide what to prefetch.
        // The line stays the producer's own until the consumer looks.
        if (hint_ && wpos_ - wpubbed_ >= kPublishEvery) wpub_.store(wpubbed_ = wpos_, std::memory_order_relaxed);
        // Adaptive demote and write_ahead: is this a continuous stream? One look at the clock per window of 16 or
        // more pushes.
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
        if (((adaptive_ && demote_w_) || ahead_) && wpos_ - win_pos_ >= kWindow) {
#else
        if (adaptive_ && demote_w_ && wpos_ - win_pos_ >= kWindow) {
#endif
            const uint64_t now = ticks_now(), pushes = wpos_ - win_pos_;
            fast_ = now - win_tsc_ < pushes * kFastTicksPerPush ? (fast_ < kFastWindows ? fast_ + 1 : fast_) : 0;
            stream_ = fast_ >= kFastWindows;
            win_tsc_ = now, win_pos_ = wpos_;
        }
        // The cached read position is refreshed once per lap, and that reads a line the consumer writes on every
        // pop. Do it here, behind the message, when the next push would need it: no message waits for it.
        if (wpos_ - rcache_ > mask_) rcache_ = rpub_.load(std::memory_order_acquire);
    }

    Slot **const line_; // read-only after construction
    const uint64_t mask_;
    const bool hint_, demote_r_, demote_w_, adaptive_, track_;
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
    const bool ahead_, always_; // write_ahead, write_ahead_always
#endif
    alignas(128) uint64_t wpos_ = 0; // producer only
    uint64_t rcache_ = 0;
    uint64_t wpubbed_ = 0;               // the position last published for the hint
    uint64_t win_pos_ = 0, win_tsc_ = 0; // adaptive demote, write_ahead: where and when the current window of pushes began
    uint32_t fast_ = 0;                  // fast windows in a row
    bool stream_ = false;                // pushing continuously: do not demote; write ahead
    alignas(128) uint64_t rpos_ = 0;     // consumer only
    uint64_t wcache_ = 0, wlook_ = 0;    // the producer's position as last read, and when to read it next
    uint64_t pf_ = 0;                    // positions below this have been prefetched (wave)
    uint64_t ann_at_ = ~uint64_t(0);     // position of the last chunk head seen
    uint32_t ann_ = 0;                   // messages of that chunk still to come after the one at rpos_
    uint32_t streak_ = 0;                // pops in a row that did not have to wait (saturates at kStreak)
    alignas(128) std::atomic<uint64_t> wpub_{0}; // hint: written by the producer, read by the consumer under a backlog
    alignas(128) std::atomic<uint64_t> rpub_{0}; // written by the consumer on every pop, read by the producer once per lap
};

// ---- Any other T: constructed in its slot, one or more whole lines per slot ----
template <class T> class any_core {
  public:
    // Where the sequence number sits. A slot of one or two lines has it first, before the value: the consumer
    // polls the first line and the adjacent-line prefetcher brings the second with it. A slot of three or more
    // lines has it in its last 8 bytes, after the value: otherwise the consumer's polling of the first line (and
    // the prefetcher's pull on the second) keeps taking away lines the producer is still filling.
    static constexpr size_t first_offset = alignof(T) > sizeof(uint64_t) ? alignof(T) : sizeof(uint64_t);
    static constexpr bool seq_last = first_offset + sizeof(T) > 128;
    static constexpr size_t value_offset = seq_last ? 0 : first_offset;
    static constexpr size_t slot_bytes = ((seq_last ? sizeof(T) + sizeof(uint64_t) : first_offset + sizeof(T)) + 63) / 64 * 64; // whole cache lines
    static constexpr size_t seq_offset = seq_last ? slot_bytes - sizeof(uint64_t) : 0;

    // table[i] is the address of slot i: 64-byte aligned, slot_bytes long, used by nothing else. n is a power of two.
    any_core(void **table, size_t n, unsigned opts) noexcept
        : slot_(reinterpret_cast<uint8_t **>(table)), mask_(n - 1), demote_r_(opts & kDemoteRead), demote_w_(opts & kDemoteWrite),
          adaptive_(opts & kDemoteAdaptive)
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
          ,
          ahead_(opts & kWriteAhead), always_(opts & kWriteAheadAlways)
#endif
    {
        for (size_t i = 0; i < n; ++i) (new (static_cast<uint8_t *>(table[i]) + seq_offset) std::atomic<uint64_t>)->store(0, std::memory_order_relaxed);
    }
    ~any_core() {
        if (!std::is_trivially_destructible<T>::value)
            for (uint64_t p = rpos_; p != wpos_; ++p) value(slot_[p & mask_])->~T();
    }
    any_core(const any_core &) = delete;
    any_core &operator=(const any_core &) = delete;

    size_t capacity() const noexcept { return mask_ + 1; }

    // Producer. If the constructor throws, nothing is published.
    template <class... A> bool try_emplace(A &&...a) noexcept(std::is_nothrow_constructible<T, A &&...>::value) {
        if (wpos_ - rcache_ > mask_) {
            rcache_ = rpub_.load(std::memory_order_acquire);
            if (wpos_ - rcache_ > mask_) return false;
        }
        uint8_t *s = slot_[wpos_ & mask_];
        ::new (static_cast<void *>(s + value_offset)) T(std::forward<A>(a)...);
        seq(s).store(++wpos_, std::memory_order_release);
        if (demote_w_ && !stream_) demote(s);
        if (HSKR_PLACED_QUEUE_PFW && wpos_ + HSKR_PLACED_QUEUE_PFW - rcache_ <= mask_) { // ownership of a slot ahead (experimental, as line_core)
            uint8_t *const ahead = slot_[(wpos_ + HSKR_PLACED_QUEUE_PFW - 1) & mask_];
            for (size_t off = 0; off < slot_bytes; off += 64) prefetch_own(ahead + off);
        }
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
        if ((always_ || (ahead_ && stream_)) && wpos_ + kWriteAheadBy - rcache_ <= mask_) { // write_ahead (as line_core): every line of the slot
            uint8_t *const ahead = slot_[(wpos_ + kWriteAheadBy - 1) & mask_];
            for (size_t off = 0; off < slot_bytes; off += 64) prefetch_own(ahead + off);
        }
        if (((adaptive_ && demote_w_) || ahead_) && wpos_ - win_pos_ >= kWindow) { // a continuous stream? (as line_core)
#else
        if (adaptive_ && demote_w_ && wpos_ - win_pos_ >= kWindow) { // a continuous stream? (as line_core)
#endif
            const uint64_t now = ticks_now(), pushes = wpos_ - win_pos_;
            fast_ = now - win_tsc_ < pushes * kFastTicksPerPush ? (fast_ < kFastWindows ? fast_ + 1 : fast_) : 0;
            stream_ = fast_ >= kFastWindows;
            win_tsc_ = now, win_pos_ = wpos_;
        }
        // The once-per-lap refresh of the read position, behind the message (as line_core).
        if (wpos_ - rcache_ > mask_) rcache_ = rpub_.load(std::memory_order_acquire);
        return true;
    }
    template <class... A> void emplace(A &&...a) noexcept(std::is_nothrow_constructible<T, A &&...>::value) {
        while (!try_emplace(std::forward<A>(a)...)) { // a failed try has not moved from the arguments
        }
    }
    void prepare() noexcept { // experimental, as line_core
        uint8_t *const s = slot_[wpos_ & mask_];
        for (size_t off = 0; off < slot_bytes; off += 64) prefetch_own(s + off);
    }
    bool try_push(const T &v) noexcept(std::is_nothrow_copy_constructible<T>::value) { return try_emplace(v); }
    bool try_push(T &&v) noexcept(std::is_nothrow_move_constructible<T>::value) { return try_emplace(std::move(v)); }
    void push(const T &v) noexcept(std::is_nothrow_copy_constructible<T>::value) { emplace(v); }
    void push(T &&v) noexcept(std::is_nothrow_move_constructible<T>::value) { emplace(std::move(v)); }
    void push_batch(const T *v, size_t n, size_t) noexcept(std::is_nothrow_copy_constructible<T>::value) {
        for (size_t i = 0; i < n; ++i) emplace(v[i]); // one at a time: slots of several lines have no chunk announcement yet
    }
    size_t try_push_batch(const T *v, size_t n, size_t) noexcept(std::is_nothrow_copy_constructible<T>::value) {
        size_t i = 0;
        while (i < n && try_emplace(v[i])) ++i;
        return i;
    }
    size_t size_approx() const noexcept { return size_t(wpos_ - rpub_.load(std::memory_order_acquire)); }

    // Consumer. The message may be moved from; it stays valid until pop(), which destroys it.
    T *front() noexcept {
        uint8_t *s = slot_[rpos_ & mask_];
        if (seq(s).load(std::memory_order_acquire) == rpos_ + 1) return value(s);
        if (adaptive_ && !waited_) waited_ = true; // once per message: a store on every failed poll slows the polling loop
        return nullptr;
    }
    void pop() noexcept {
        uint8_t *s = slot_[rpos_ & mask_];
        if (!std::is_trivially_destructible<T>::value) value(s)->~T();
        if (demote_r_ && (!adaptive_ || waited_)) demote(s); // adaptive: only a message it waited for
        waited_ = false;
        rpub_.store(++rpos_, std::memory_order_release);
    }
    bool ready() const noexcept { return seq(slot_[rpos_ & mask_]).load(std::memory_order_acquire) == rpos_ + 1; }

  private:
    static std::atomic<uint64_t> &seq(uint8_t *s) noexcept { return *std::launder(reinterpret_cast<std::atomic<uint64_t> *>(s + seq_offset)); }
    static T *value(uint8_t *s) noexcept { return std::launder(reinterpret_cast<T *>(s + value_offset)); }
    static void demote(uint8_t *s) noexcept { // every line of the slot
        for (size_t off = 0; off < slot_bytes; off += 64) demote_line(s + off);
    }

    uint8_t **const slot_; // read-only after construction
    const uint64_t mask_;
    const bool demote_r_, demote_w_, adaptive_;
#if HSKR_PLACED_QUEUE_WRITE_AHEAD
    const bool ahead_, always_; // write_ahead, write_ahead_always
#endif
    alignas(128) uint64_t wpos_ = 0; // producer only
    uint64_t rcache_ = 0;
    uint64_t win_pos_ = 0, win_tsc_ = 0; // adaptive demote, write_ahead: where and when the current window of pushes began
    uint32_t fast_ = 0;                  // fast windows in a row
    bool stream_ = false;                // pushing continuously: do not demote; write ahead
    alignas(128) uint64_t rpos_ = 0;             // consumer only
    bool waited_ = false;                        // front() found nothing since the last pop
    alignas(128) std::atomic<uint64_t> rpub_{0}; // written by the consumer on every pop, read by the producer once per lap
};

template <class T>
using one_line = std::integral_constant<bool, std::is_trivially_copyable<T>::value && std::is_trivially_copy_constructible<T>::value &&
                                                 sizeof(T) <= 56 && alignof(T) <= 8>;
template <class T> using core_for = typename std::conditional<one_line<T>::value, line_core<T>, any_core<T>>::type;

constexpr size_t kPage = size_t(2) << 20;
constexpr size_t kTail = size_t(32) << 10; // of a kept page: the record of what was chosen

#if defined(__linux__)
inline bool pin(int cpu) noexcept {
    if (cpu < 0 || cpu >= CPU_SETSIZE) return false;
    cpu_set_t s;
    CPU_ZERO(&s);
    CPU_SET(cpu, &s);
    return pthread_setaffinity_np(pthread_self(), sizeof s, &s) == 0;
}

// One calibration at a time in a process: two that run together time each other's traffic. A sleeping lock, so a
// constructor that waits leaves its CPU idle.
inline std::mutex &calibration_mutex() {
    static std::mutex m;
    return m;
}

// Ticks per handoff of each line between CPUs a and b: both CPUs write the line in turn (compare-and-swap), as a
// lock word does; `rounds` timed round trips after a warm-up, `passes` passes over all lines in shuffled order,
// the median per line. a drives and times: the calling thread is pinned to a (run it on a thread of its own) and
// a partner thread to b. Empty
// when a thread cannot be pinned. The lines must stay at the same physical address afterwards (hugepages).
inline std::vector<double> handoff_ticks(const std::vector<void *> &lines, int a, int b, unsigned passes) {
    struct alignas(128) Go {
        std::atomic<uint64_t> seq{0};
        std::atomic<std::atomic<uint64_t> *> x{nullptr};
        std::atomic<int> state{0}; // 1 = partner pinned, -1 = it could not pin
        std::atomic<bool> quit{false};
    } go;
    struct alignas(128) Ack {
        std::atomic<uint64_t> seq{0};
    } ack;
    const uint32_t warmup = 16, rounds = 50, total = warmup + rounds;
    if (passes < 1) passes = 1;
    // Everything that allocates comes before the partner thread exists: an exception while it is joinable would
    // end the program.
    std::vector<std::vector<double>> samples(lines.size());
    for (std::vector<double> &v : samples) v.reserve(passes);
    std::vector<size_t> order(lines.size());
    std::iota(order.begin(), order.end(), size_t(0));
    std::vector<double> med(lines.size());
    std::thread partner([&] {
        go.state.store(pin(b) ? 1 : -1, std::memory_order_release);
        if (go.state.load(std::memory_order_relaxed) < 0) return;
        uint64_t seen = 0;
        for (;;) {
            while (go.seq.load(std::memory_order_acquire) == seen) cpu_relax();
            seen = go.seq.load(std::memory_order_acquire);
            if (go.quit.load(std::memory_order_acquire)) return;
            std::atomic<uint64_t> &x = *go.x.load(std::memory_order_relaxed);
            ack.seq.store(seen, std::memory_order_release);
            for (uint32_t r = 0; r < total; ++r) {
                uint64_t want = 2 * uint64_t(r) + 1;
                while (x.load(std::memory_order_acquire) != want) cpu_relax();
                x.compare_exchange_strong(want, want + 1, std::memory_order_acq_rel);
            }
        }
    });
    while (go.state.load(std::memory_order_acquire) == 0) cpu_relax();
    if (go.state.load(std::memory_order_acquire) < 0 || !pin(a)) {
        go.quit.store(true, std::memory_order_release);
        go.seq.store(1, std::memory_order_release);
        partner.join();
        return {};
    }
    std::mt19937_64 rng(1);
    uint64_t job = 0;
    for (unsigned pass = 0; pass < passes; ++pass) {
        std::shuffle(order.begin(), order.end(), rng);
        for (size_t i : order) {
            auto *x = new (lines[i]) std::atomic<uint64_t>(0);
            go.x.store(x, std::memory_order_relaxed);
            go.seq.store(++job, std::memory_order_release);
            while (ack.seq.load(std::memory_order_acquire) != job) cpu_relax(); // the partner is about to spin on the line
            uint64_t t0 = 0;
            for (uint32_t r = 0; r < total; ++r) {
                if (r == warmup) t0 = ticks_now();
                uint64_t want = 2 * uint64_t(r);
                x->compare_exchange_strong(want, want + 1, std::memory_order_acq_rel);
                while (x->load(std::memory_order_acquire) != 2 * uint64_t(r) + 2) cpu_relax();
            }
            samples[i].push_back(double(ticks_now() - t0) / (2.0 * rounds));
        }
    }
    go.quit.store(true, std::memory_order_release);
    go.seq.store(++job, std::memory_order_release);
    partner.join();
    for (size_t i = 0; i < lines.size(); ++i) {
        std::vector<double> &v = samples[i];
        std::nth_element(v.begin(), v.begin() + long(v.size() / 2), v.end());
        med[i] = v[v.size() / 2];
    }
    return med;
}

// The record at the end of a kept page: which blocks were chosen, and for what.
struct kept_record {
    uint64_t magic;
    uint32_t version, a, b, n, slot_bytes, block_bytes, head_bytes, reserved;
    uint64_t sum; // over the fields after magic and the n picks (magic is written last, as the "complete" mark)
    uint16_t pick[1]; // n block positions (offset / 64) follow
};
constexpr uint64_t kMagic = 0x68736b722d707131ull; // "hskr-pq1"
constexpr uint32_t kRecordVersion = 2;             // 2: picks count 64-byte lines (1 counted 128-byte blocks)
inline uint64_t record_sum(const kept_record *r) noexcept {
    uint64_t h = 1469598103934665603ull;
    auto mix = [&](const void *p, size_t len) {
        for (size_t i = 0; i < len; ++i) h = (h ^ static_cast<const unsigned char *>(p)[i]) * 1099511628211ull;
    };
    mix(&r->version, offsetof(kept_record, sum) - offsetof(kept_record, version));
    mix(r->pick, size_t(r->n) * sizeof(uint16_t));
    return h;
}
#endif

// Where a queue's memory came from, and how to give it back.
struct storage {
    uint8_t *base = nullptr;
    bool huge = false;  // a 2 MiB hugepage (munmap); otherwise aligned operator new
    int fd = -1;        // the locked cache file, if any
    bool placed = false;
    const char *status = "";
};

inline void release(storage &s) noexcept {
    if (!s.base) return;
#if defined(__linux__)
    if (s.huge) munmap(s.base, kPage);
    if (s.fd >= 0) close(s.fd); // drops the lock
#endif
    if (!s.huge) ::operator delete(s.base, std::align_val_t(4096));
    s = storage{};
}

// Lay out a queue of n slots (a power of two) of slot_bytes each for CPUs a and b: the table of n pointers at
// base, the slots elsewhere in the same memory. Returns the storage with *table set.
inline storage layout(int a, int b, size_t n, size_t slot_bytes, const placed_queue_options &o, void ***table) {
    storage s;
    const size_t head = (n * sizeof(void *) + 4095) / 4096 * 4096;
    const char *why = o.place ? "not placed: placement needs Linux" : "not placed: placement is switched off";
#if defined(__linux__)
    const size_t per = o.pair_slots && slot_bytes == 64 && n >= 2 ? 2 : 1; // slots per block
    // A one-line slot can be any line of the page. (Until 2026-12-14 it was the first line of a 128-byte block, to
    // keep two slots out of one adjacent-line prefetcher pair. Measured on a Xeon Gold 6314U, that bought nothing
    // at 256 slots, with the prefetcher on or off, and cost larger queues half of their fast lines: round trip
    // 200 against 190 ns at 4096 slots, 213 against 200 at 8192. Graviton4, Graviton5, Sapphire Rapids and
    // Granite Rapids agree: no change at 256 slots, 7 to 9 ns less at 4096.) Slots of two or more lines, and the
    // pairs of pair_slots, are whole 128-byte blocks as before.
    const size_t block = slot_bytes == 64 && per == 1 ? 64 : (slot_bytes * per + 127) / 128 * 128, lines = slot_bytes * per / 64, need = n / per;
    while (o.place) { // one pass; `break` leaves for the heap layout
        if (a < 0 || b < 0 || a == b) {
            why = "not placed: needs two different CPUs";
            break;
        }
        const bool cached_wanted = o.cache_file && *o.cache_file;
        const size_t limit = kPage - (cached_wanted ? kTail : 0);
        if (head >= limit || (limit - head) / block < need || (cached_wanted && n > (kTail - sizeof(kept_record)) / sizeof(uint16_t))) {
            why = "not placed: the capacity does not fit one 2 MiB page";
            break;
        }
        // The page: the kept file if one is asked for and usable, else an anonymous hugepage.
        void *m = MAP_FAILED;
        const char *cache_note = nullptr;
        if (cached_wanted) {
            bool created = false;
            s.fd = open(o.cache_file, O_RDWR | O_CLOEXEC);
            if (s.fd < 0) s.fd = open(o.cache_file, O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600), created = s.fd >= 0;
            if (s.fd < 0) s.fd = open(o.cache_file, O_RDWR | O_CLOEXEC); // another queue created it just now
            struct statfs fs;
            if (s.fd < 0) cache_note = "placed on a fresh page: the cache file cannot be opened";
            else if (fstatfs(s.fd, &fs) != 0 || fs.f_type != 0x958458f6 || size_t(fs.f_bsize) != kPage) {
                cache_note = "placed on a fresh page: the cache file is not on a hugetlbfs mount with 2 MiB pages";
                if (created) unlink(o.cache_file);
            }
            else if (flock(s.fd, LOCK_EX | LOCK_NB) != 0) cache_note = "placed on a fresh page: the cache file is in use by another queue";
            else if (ftruncate(s.fd, off_t(kPage)) != 0 || (m = mmap(nullptr, kPage, PROT_READ | PROT_WRITE, MAP_SHARED, s.fd, 0)) == MAP_FAILED)
                cache_note = "placed on a fresh page: the cache file cannot be mapped (no free hugepage?)";
            if (m == MAP_FAILED && s.fd >= 0) close(s.fd), s.fd = -1;
        }
        const bool kept = m != MAP_FAILED;
        if (!kept) {
#ifndef MAP_HUGE_SHIFT
#define MAP_HUGE_SHIFT 26
#endif
            m = mmap(nullptr, kPage, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB | (21 << MAP_HUGE_SHIFT), -1, 0);
            if (m == MAP_FAILED) {
                why = "not placed: no free explicit 2 MiB hugepage (vm.nr_hugepages)";
                break;
            }
        }
        s.base = static_cast<uint8_t *>(m), s.huge = true;
        // If anything below throws (std::bad_alloc from a vector), the page and the cache file are given back.
        struct give_back_on_throw {
            storage &s;
            int before = std::uncaught_exceptions();
            ~give_back_on_throw() {
                if (std::uncaught_exceptions() > before) release(s);
            }
        } give_back{s};
        *table = reinterpret_cast<void **>(s.base);
        kept_record *rec = kept ? reinterpret_cast<kept_record *>(s.base + limit) : nullptr;
        // A kept page that was calibrated for the same queue: use its record.
        if (kept && !o.recalibrate && o.calibration_pick == 0 && rec->magic == kMagic && rec->version == kRecordVersion && rec->a == uint32_t(a) && rec->b == uint32_t(b) && rec->n == n &&
            rec->slot_bytes == slot_bytes && rec->block_bytes == block && rec->head_bytes == head && rec->reserved == per && rec->sum == record_sum(rec)) {
            bool ok = true;
            for (size_t i = 0; i < need && ok; ++i) {
                const size_t off = size_t(rec->pick[i]) * 64;
                ok = off >= head && off + block <= limit && (off - head) % block == 0;
            }
            if (ok) {
                for (size_t i = 0; i < need; ++i)
                    for (size_t j = 0; j < per; ++j) (*table)[i * per + j] = s.base + size_t(rec->pick[i]) * 64 + j * slot_bytes;
                s.placed = true, s.status = "placed: blocks from the kept page, not calibrated again";
                return s;
            }
        }
        if (kept) rec->magic = 0; // the page's record is no longer true once it is written to
        s.base[0] = 0;            // fault it in
        std::vector<void *> all;  // every line of every candidate block's slot
        const size_t ncand = (limit - head) / block;
        all.reserve(ncand * lines);
        for (size_t i = 0; i < ncand; ++i)
            for (size_t j = 0; j < lines; ++j) all.push_back(s.base + head + i * block + j * 64);
        std::vector<double> tl;
        try { // on a thread of its own: it pins its calling thread
            std::lock_guard<std::mutex> one_at_a_time(calibration_mutex());
            std::thread th([&] {
                try {
                    // The consumer's CPU drives and times the exchange. Driven from the producer's CPU the
                    // same procedure gives a slower queue for most pairs of cores (Xeon Gold 6314U, 8 pairs,
                    // 56-byte messages: one way 102-105 ns against 95-97 on five of them, the same on three).
                    // Why is not known. On Sapphire Rapids (Xeon 8488C) the round trip was the same either way.
                    tl = o.calibrate_from_producer ? handoff_ticks(all, a, b, o.calibration_passes) : handoff_ticks(all, b, a, o.calibration_passes);
                } catch (...) {
                    tl.clear();
                }
            });
            th.join();
        } catch (...) {
            tl.clear();
        }
        if (tl.size() != all.size()) {
            munmap(s.base, kPage);
            if (s.fd >= 0) close(s.fd);
            s = storage{};
            why = "not placed: calibration could not run (a thread could not be started or pinned, or memory ran out)";
            break;
        }
        // A slot's time is the sum over its lines: every one of them is handed over with each message.
        std::vector<double> t(ncand, 0.0);
        for (size_t i = 0; i < ncand; ++i)
            for (size_t j = 0; j < lines; ++j) t[i] += tl[i * lines + j];
        std::vector<size_t> idx(ncand);
        std::iota(idx.begin(), idx.end(), size_t(0));
        if (o.calibration_pick == 0) std::partial_sort(idx.begin(), idx.begin() + long(need), idx.end(), [&](size_t x, size_t y) { return t[x] < t[y]; });
        else if (o.calibration_pick == 2) std::shuffle(idx.begin(), idx.end(), std::mt19937_64(12345));
        else if (o.calibration_pick == 4) {
            std::partial_sort(idx.begin(), idx.begin() + long(need), idx.end(), [&](size_t x, size_t y) { return t[x] < t[y]; });
            std::sort(idx.begin(), idx.begin() + long(need));
        } else if (o.calibration_pick == 3 || o.calibration_pick == 5) {
            // Candidate blocks by 4 KiB region; regions in the order they are taken; blocks of a region best first.
            const size_t region_of_first = head / 4096, nregions = (head + ncand * block + 4095) / 4096 - region_of_first;
            std::vector<std::vector<size_t>> by_region(nregions);
            double limit = 0;
            if (o.calibration_pick == 5) {
                std::vector<double> sorted(t);
                std::nth_element(sorted.begin(), sorted.begin() + long(need - 1), sorted.end());
                limit = sorted[need - 1] * (1.0 + o.pick_tolerance);
            }
            for (size_t i = 0; i < ncand; ++i)
                if (o.calibration_pick == 3 || t[i] <= limit) by_region[(head + i * block) / 4096 - region_of_first].push_back(i);
            std::vector<size_t> regions(nregions);
            std::iota(regions.begin(), regions.end(), size_t(0));
            std::mt19937_64 rng(12345);
            if (o.calibration_pick == 3) {
                std::shuffle(regions.begin(), regions.end(), rng);
                for (std::vector<size_t> &r : by_region) std::shuffle(r.begin(), r.end(), rng);
            } else {
                for (std::vector<size_t> &r : by_region) std::sort(r.begin(), r.end(), [&](size_t x, size_t y) { return t[x] < t[y]; });
                std::stable_sort(regions.begin(), regions.end(), [&](size_t x, size_t y) { return by_region[x].size() > by_region[y].size(); });
            }
            // How many blocks from each region: mode 3, need / pick_pages; mode 5, all that are fast enough.
            const size_t want_regions = o.pick_pages < 1 ? 1 : o.pick_pages;
            const size_t per_region = o.calibration_pick == 3 ? (need + want_regions - 1) / want_regions : ~size_t(0);
            std::vector<std::vector<size_t>> taken;
            size_t have = 0;
            for (size_t r = 0; r < nregions && have < need; ++r) {
                std::vector<size_t> &src = by_region[regions[r]];
                const size_t k = std::min(std::min(src.size(), per_region), need - have);
                if (!k) continue;
                taken.emplace_back(src.begin(), src.begin() + long(k));
                std::sort(taken.back().begin(), taken.back().end()); // address order inside a region
                have += k;
            }
            if (have == need) {
                std::sort(taken.begin(), taken.end()); // regions in address order (by their first block)
                size_t out = 0;
                if (o.pick_round_robin) {
                    for (size_t depth = 0; out < need; ++depth)
                        for (const std::vector<size_t> &r : taken)
                            if (depth < r.size()) idx[out++] = r[depth];
                } else
                    for (const std::vector<size_t> &r : taken)
                        for (size_t i : r) idx[out++] = i;
            } else // not enough blocks that way (a tolerance of 0 with ties, too few regions): the fastest
                std::partial_sort(idx.begin(), idx.begin() + long(need), idx.end(), [&](size_t x, size_t y) { return t[x] < t[y]; });
        }
        for (size_t i = 0; i < need; ++i)
            for (size_t j = 0; j < per; ++j) (*table)[i * per + j] = s.base + head + idx[i] * block + j * slot_bytes;
        if (kept && o.calibration_pick == 0) {
            rec->version = kRecordVersion, rec->a = uint32_t(a), rec->b = uint32_t(b), rec->n = uint32_t(n), rec->slot_bytes = uint32_t(slot_bytes);
            rec->block_bytes = uint32_t(block), rec->head_bytes = uint32_t(head), rec->reserved = uint32_t(per);
            for (size_t i = 0; i < need; ++i) rec->pick[i] = uint16_t((head + idx[i] * block) / 64);
            rec->sum = record_sum(rec);
            rec->magic = kMagic;
        }
        s.placed = true, s.status = o.calibration_pick != 0 ? "placed: calibrated, slots picked for measurement (not the fastest)"
                                    : kept                    ? "placed: calibrated, and recorded in the kept page"
                                    : cache_note              ? cache_note
                                                              : "placed: calibrated";
        return s;
    }
#else
    (void)a, (void)b;
#endif
    // Not placed: one block from the heap, the slots contiguous behind the head.
    s.base = static_cast<uint8_t *>(::operator new(head + n * slot_bytes, std::align_val_t(4096)));
    *table = reinterpret_cast<void **>(s.base);
    for (size_t i = 0; i < n; ++i) (*table)[i] = s.base + head + i * slot_bytes;
    s.status = why;
    return s;
}

// A queue's memory, laid out, and the options resolved; released when the queue is gone.
struct built {
    storage mem;
    void **table = nullptr;
    size_t n = 1;
    unsigned flags = 0;
    built(int a, int b, size_t capacity, size_t slot_bytes, bool one_line_slots, const placed_queue_options &o) {
        // A capacity whose table and slots have no size in bytes: there is no such block of memory. (Without this
        // the loop below does not end for a capacity over half of SIZE_MAX, and the sizes in layout() wrap.)
        if (capacity > (std::numeric_limits<size_t>::max() / 2 - 4096) / (slot_bytes + sizeof(void *))) throw std::bad_alloc();
        while (n < capacity) n <<= 1;
        mem = layout(a, b, n, slot_bytes, o, &table);
        flags = o.flags;
        if (flags == placed_queue_options::defaults)
            flags = mem.placed && one_line_slots ? unsigned(placed_queue_options::hint) : 0u;
    }
    ~built() { release(mem); }
    built(const built &) = delete;
    built &operator=(const built &) = delete;
};

} // namespace placed_queue_detail

// The object holds the queue's own state: what each thread keeps to itself (its position, its cached copy of the
// other's) in a 128-byte block per thread, and the fields both read. It is aligned and padded to 128 bytes so that
// none of this shares a cache line with anything else (a queue object beside a loop counter on the stack otherwise
// cost a request/response 100 ns). Give both threads a reference or a pointer to it; it cannot be copied or moved.
template <class T> class alignas(128) placed_queue {
    static_assert(std::is_nothrow_destructible<T>::value, "pop() destroys the message and must not throw");
    static_assert(alignof(T) <= 64, "a slot is aligned to one cache line");
    using core = placed_queue_detail::core_for<T>;

  public:
    // Whether a T travels as one cache line (trivially copyable, at most 56 bytes, alignment at most 8).
    static constexpr bool one_line = placed_queue_detail::one_line<T>::value;
    // Bytes of a slot: 64 for a one-line T, otherwise the T and its sequence number rounded up to whole lines.
    static constexpr size_t slot_bytes = core::slot_bytes;

    // A queue for a producer on producer_cpu and a consumer on consumer_cpu. Calibration takes a few seconds and
    // keeps both CPUs busy: build queues at start-up, while the two CPUs are otherwise idle and at the clocks
    // they will run at. Constructors that run at the same time in one process calibrate in turn. Throws
    // std::bad_alloc only (if calibration cannot start its threads the queue is not placed).
    placed_queue(int producer_cpu, int consumer_cpu, size_t capacity, const placed_queue_options &o = placed_queue_options())
        : mem_(producer_cpu, consumer_cpu, capacity, core::slot_bytes, one_line, o), prod_(producer_cpu), cons_(consumer_cpu),
          q_(mem_.table, mem_.n, mem_.flags) {}
    // A queue that is not placed (contiguous slots on the heap), for any two threads. Its default options differ
    // from a placed queue's: no backlog hint, since contiguous lines have the hardware prefetchers.
    // To compare placement alone, give both queues the same explicit `flags` (and place = false for this one).
    explicit placed_queue(size_t capacity) : placed_queue(-1, -1, capacity, unplaced()) {}
    // Destroys the messages still queued. Both threads must have stopped using the queue.
    ~placed_queue() = default;
    placed_queue(const placed_queue &) = delete;
    placed_queue &operator=(const placed_queue &) = delete;

    // Whether the slots are calibrated lines of a hugepage, and a sentence on how the queue was built.
    bool placed() const noexcept { return mem_.mem.placed; }
    const char *status() const noexcept { return mem_.mem.status; }
    size_t capacity() const noexcept { return q_.capacity(); }
    int producer_cpu() const noexcept { return prod_; }
    int consumer_cpu() const noexcept { return cons_; }

    // ---- Producer thread ----
    // try_*: false when the queue is full, and then the arguments are untouched. The others spin until there is room.
    bool try_push(const T &v) noexcept(noexcept(std::declval<core &>().try_push(v))) { return on(prod_), q_.try_push(v); }
    void push(const T &v) noexcept(noexcept(std::declval<core &>().push(v))) { on(prod_), q_.push(v); }
    template <class U = T, class = typename std::enable_if<!placed_queue_detail::one_line<U>::value>::type>
    bool try_push(T &&v) noexcept(std::is_nothrow_move_constructible<T>::value) {
        return on(prod_), q_.try_push(std::move(v));
    }
    template <class U = T, class = typename std::enable_if<!placed_queue_detail::one_line<U>::value>::type>
    void push(T &&v) noexcept(std::is_nothrow_move_constructible<T>::value) {
        on(prod_), q_.push(std::move(v));
    }
    template <class... A> bool try_emplace(A &&...a) noexcept(std::is_nothrow_constructible<T, A &&...>::value) {
        return on(prod_), q_.try_emplace(std::forward<A>(a)...);
    }
    template <class... A> void emplace(A &&...a) noexcept(std::is_nothrow_constructible<T, A &&...>::value) {
        on(prod_), q_.emplace(std::forward<A>(a)...);
    }
    // Experimental. prepare_push(): ask for ownership of the slot the next push will write, before the message is
    // ready. push_with(f) (one-line T only): f(T *) fills the message in its slot.
    void prepare_push() noexcept { on(prod_), q_.prepare(); }
    template <class F, class U = T, class = typename std::enable_if<placed_queue_detail::one_line<U>::value>::type> void push_with(F &&f) {
        on(prod_);
        while (!q_.try_write(f)) {
        }
    }
    // n messages that are ready together. For a one-line T they are published in chunks of `chunk` (1 to 256):
    // nothing of a chunk is visible until all of it is written, and the consumer then finds the rest prefetched.
    // This trades the first message of a chunk for the last. For a larger T it is push() in a loop.
    void push_batch(const T *v, size_t n, size_t chunk = 8) noexcept(noexcept(std::declval<core &>().push_batch(v, n, chunk))) {
        on(prod_), q_.push_batch(v, n, chunk);
    }
    // As push_batch, but it never waits: pushes the first messages of v that there is room for and returns how
    // many (0 to n). It looks at the consumer's position at most once.
    size_t try_push_batch(const T *v, size_t n, size_t chunk = 8) noexcept(noexcept(std::declval<core &>().try_push_batch(v, n, chunk))) {
        return on(prod_), q_.try_push_batch(v, n, chunk);
    }
    // Messages queued, as the producer sees it (the consumer may have taken some since). It reads the consumer's
    // line, which costs a line transfer: keep it out of the hot path.
    size_t size_approx() const noexcept { return on(prod_), q_.size_approx(); }

    // ---- Consumer thread ----
    // The oldest message, or nullptr when the queue is empty. It may be moved from, and stays valid until pop().
    T *front() noexcept { return on(cons_), q_.front(); }
    // Removes (and destroys) the message front() returned.
    void pop() noexcept { on(cons_), q_.pop(); }
    bool try_pop(T &out) noexcept(std::is_nothrow_move_assignable<T>::value) {
        T *p = front();
        if (!p) return false;
        out = std::move(*p);
        q_.pop();
        return true;
    }
    // Up to max messages moved into out[0..]; how many. It takes what is there and does not wait.
    size_t pop_batch(T *out, size_t max) noexcept(std::is_nothrow_move_assignable<T>::value) {
        on(cons_);
        size_t k = 0;
        for (T *p; k < max && (p = q_.front()); ++k) {
            out[k] = std::move(*p);
            q_.pop();
        }
        return k;
    }
    // f(T &) for each message that is there, up to max of them, each popped after f returns; how many. Messages
    // that arrive while it runs are taken too, so give a max where the loop must end. If f throws, its message
    // stays at the front.
    template <class F> size_t consume(F &&f, size_t max = ~size_t(0)) {
        on(cons_);
        size_t k = 0;
        for (T *p; k < max && (p = q_.front()); ++k) {
            f(*p);
            q_.pop();
        }
        return k;
    }
    // Whether front() would return nullptr. Unlike front() it does not count as the consumer having waited.
    bool empty() const noexcept { return on(cons_), !q_.ready(); }

    // ---- Any thread, once both threads have stopped using the queue ----
    // f(T &) for each message still queued, each popped after f returns; how many. For shutdown: a queue of
    // pointers whose owner frees what was never consumed. (The destructor already destroys the queued T
    // themselves.) Not checked by HSKR_PLACED_QUEUE_CHECK_CPU.
    template <class F> size_t drain(F &&f) {
        size_t k = 0;
        for (T *p; (p = q_.front()); ++k) {
            f(*p);
            q_.pop();
        }
        return k;
    }

  private:
    static placed_queue_options unplaced() noexcept {
        placed_queue_options o;
        o.place = false;
        return o;
    }
    // -DHSKR_PLACED_QUEUE_CHECK_CPU: on every call, stop the program if the thread is not on the CPU the queue was
    // built for (also in a build with NDEBUG). For finding a thread that was not pinned; it costs a system call's
    // worth of time per call. A shutdown that empties the queue from another thread uses drain(), which is exempt.
    static void on(int cpu) noexcept {
#if defined(HSKR_PLACED_QUEUE_CHECK_CPU) && defined(__linux__)
        if (cpu >= 0 && sched_getcpu() != cpu) {
            std::fprintf(stderr, "hskr::placed_queue: called on CPU %d, built for CPU %d\n", sched_getcpu(), cpu);
            std::abort();
        }
#else
        (void)cpu;
#endif
    }

    placed_queue_detail::built mem_; // first: constructed before the queue, released after it
    int prod_, cons_;
    core q_;
};

} // namespace hskr
