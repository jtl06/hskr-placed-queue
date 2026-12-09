// A request/response pair of queues between two pinned threads.
//
//   request_response A B      A = CPU of the client, B = CPU of the server
#include <hskr/placed_queue.hpp>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

struct Order {
    uint64_t id;
    int64_t price, quantity;
};
struct Fill {
    uint64_t id;
    int64_t price;
};

static void pin(int cpu) {
#if defined(__linux__)
    cpu_set_t s;
    CPU_ZERO(&s);
    CPU_SET(cpu, &s);
    pthread_setaffinity_np(pthread_self(), sizeof s, &s);
#else
    (void)cpu;
#endif
}

int main(int argc, char **argv) {
    const int client = argc > 2 ? std::atoi(argv[1]) : 0, server = argc > 2 ? std::atoi(argv[2]) : 1;
    // Build the queues first, while both CPUs are idle: each calibration keeps the two of them busy for a few seconds.
    hskr::placed_queue<Order> orders(client, server, 256); // the client produces, the server consumes
    hskr::placed_queue<Fill> fills(server, client, 256);   // and the other way round
    std::printf("orders: %s\nfills:  %s\n", orders.status(), fills.status());

    const uint64_t n = 1000000;
    std::thread srv([&orders, &fills, server] {
        pin(server);
        for (uint64_t i = 0; i < n; ++i) {
            Order *o;
            while (!(o = orders.front())) {
            }
            const Fill f{o->id, o->price};
            orders.pop();
            fills.push(f);
        }
    });
    pin(client);
    const auto t0 = std::chrono::steady_clock::now();
    for (uint64_t i = 0; i < n; ++i) {
        orders.push(Order{i, 100 + int64_t(i % 7), 1});
        Fill *f;
        while (!(f = fills.front())) {
        }
        if (f->id != i) std::printf("unexpected fill %llu\n", static_cast<unsigned long long>(f->id));
        fills.pop();
    }
    const double ns = double(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - t0).count());
    srv.join();
    std::printf("%.1f ns per request and response\n", ns / double(n));
    return 0;
}
