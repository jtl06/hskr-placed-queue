// The queue under test in tick_to_trade, chosen at compile time with -DQ=n. One interface for all of them:
//   Queue<T>(producer_cpu, consumer_cpu); push_copy(const T &) (spins while full); front(); pop().
//   3  hskr::placed_queue, not placed   4  hskr::placed_queue, placed
//   9  no queue: an array filled and read by one thread (the single-thread replay)
// -DTTT_CAP=n: slots per queue (default 256).
#pragma once
#include <cstddef>
#include <cstdint>
#include <vector>

#ifndef Q
#error "compile with -DQ=3|4|9 (or -DQ=8 for the built-in test ring)"
#endif
#ifndef TTT_CAP
#define TTT_CAP 256
#endif
#if Q == 3 || Q == 4
#include <hskr/placed_queue.hpp>
#endif

namespace tq {

#if Q == 3 || Q == 4
constexpr const char *kQueue = Q == 3 ? "not-placed" : "placed";
template <class T> struct Queue {
    hskr::placed_queue<T> q;
#if Q == 3
    Queue(int, int) : q(TTT_CAP) {}
#else
    Queue(int producer, int consumer) : q(producer, consumer, TTT_CAP) {}
#endif
    void push_copy(const T &v) noexcept { q.push(v); }
    const T *front() noexcept { return q.front(); }
    void pop() noexcept { q.pop(); }
    const char *status() const { return q.status(); }
};
#elif Q == 9
constexpr const char *kQueue = "none";
template <class T> struct Queue {
    std::vector<T> v;
    size_t r = 0;
    Queue(int, int) { v.resize(size_t(1) << 22), v.clear(); } // touched: no page faults while the engine is timed
    void push_copy(const T &x) { v.push_back(x); }
    const T *front() noexcept { return r < v.size() ? &v[r] : nullptr; }
    void pop() noexcept { ++r; }
    const char *status() const { return ""; }
};
#else
#error "queues.hpp: -DQ=3, 4 or 9"
#endif

} // namespace tq
