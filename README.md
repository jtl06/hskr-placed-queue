# hskr-placed-queue

A demo, not a library: `hskr::placed_queue<T>` is a single-producer single-consumer queue that shows what cache
line placement is worth. It moves one cache line per message, and it picks the cache lines its slots live on by
measuring which ones hand off fastest between the two CPUs that will use it. The measurements are written up in
[Optimizing a Queue with Cache Line Placement](https://jacen.li/writings/queue-cache-line-placement/); this
repository is the code and the raw results behind them, so that you can run the comparison yourself.

- **What it shows.** Between two neighboring cores, a request/response round trip is about 20% faster on Ice
  Lake-SP and 31% faster on Sapphire Rapids than the same queue on ordinary heap lines.
- **Where it does not help.** Cores far apart gain about 4%. In a continuous stream the placed queue carries 31 to 55%
  fewer messages per second, a burst sent one message at a time can arrive later, and p99.9 can be higher. See "Where it costs".
- **What it needs.** Linux on bare metal, two pinned threads, one free 2 MiB hugepage per queue, and a few seconds
  of calibration per queue at start-up with both CPUs otherwise idle.
- **What it is not.** It is not hardened for production use: see "Known problems".

One header, C++17, GCC or Clang.

## What is different

**One line per message.** The usual SPSC ring publishes a message by writing the slot and then a shared write
index: two cache lines change hands per message. Here the "published" mark is a sequence number in the message's
own slot, the consumer polls the slot, and there is no shared write index. A message of up to 56 bytes travels as
one 64-byte line. This part is prior art: FastForward (2008), MengRao's `SPSCQueueOPT`, Vyukov's sequence numbers.

**Placement.** On Intel server CPUs with a mesh, a line handed between two cores travels through the L3 slice it is
homed on, so for a given pair of cores some lines are faster than others. Which ones depends on an undocumented
hash of the physical address, but it can be measured. The constructor maps one 2 MiB hugepage, times every cache
line of it between the two CPUs and builds the queue on the fastest. This is the part that is new, and it is where the
gain over `SPSCQueueOPT` comes from.

## Use

```cpp
#include <hskr/placed_queue.hpp>

hskr::placed_queue<Order> q(prod_cpu, cons_cpu, 256);   // at start-up: calibration takes a few seconds

q.push(order);                                          // producer thread, pinned to prod_cpu

if (Order *o = q.front()) {                             // consumer thread, pinned to cons_cpu
    handle(*o);
    q.pop();
}
```

The interface is the usual one: `try_push`, `push`, `try_emplace`, `emplace`, `push_batch`, `front`, `pop`,
`try_pop`, `empty`, `size_approx`, `capacity`. Coming from `rigtorp::SPSCQueue`, the calls are the same; the
constructor takes the two CPUs.

For a framework's queue adapter there are also `try_push_batch` (a range push that takes what fits and returns
how many), `pop_batch` and `consume` (up to `max` messages in one call), and `drain`, which empties the queue from
any thread once both ends have stopped. Two calls are experimental: `prepare_push()` asks for ownership of the slot
the next push will write before the message is ready, and `push_with(f)` fills a one-line message in its slot.
Queues constructed at the same time in one process calibrate one after the
other, so the caller needs no lock; N placed queues take N calibrations.

`placed()` says whether the queue got its placement and `status()` says how it was built. The constructor never
fails: without Linux, without a free explicit hugepage or with a capacity that does not fit one page, the queue
uses contiguous slots on the heap and still works.

## Requirements and rules

- One producer thread, one consumer thread. Both spin; nothing blocks.
- Each thread stays on the CPU the queue was built for. On another CPU the queue is still correct and the
  placement is lost. Build with `-DHSKR_PLACED_QUEUE_CHECK_CPU` to stop the program on a call from the wrong CPU.
- The queue object cannot be copied or moved: give both threads a reference to it.
- Placement needs Linux and explicit 2 MiB hugepages (`sysctl vm.nr_hugepages=64`): one page per queue.
- Calibrate while both CPUs are otherwise idle and at the clocks they will run at.
- Where the uncore frequency scales (Sapphire Rapids as AWS boots it), pin it at its maximum: see "Measured".
- Capacity is rounded up to a power of two; up to 16384 slots of one line fit a page (8192 when the page is kept
  in a file).
- `T` is nothrow destructible with alignment at most 64. A trivially copyable `T` of at most 56 bytes takes one
  line per slot; anything else is constructed in a slot of whole lines and may be move-only.

## Keeping the calibration

```cpp
hskr::placed_queue_options o;
o.cache_file = "/mnt/huge/orders-queue";    // a file on a hugetlbfs mount with 2 MiB pages, one per queue
hskr::placed_queue<Order> q(prod_cpu, cons_cpu, 256, o);
```

The file keeps the queue's page, and the page records which of its blocks were chosen. A later run with the same
CPUs, capacity and message size starts without calibrating. The record lasts until the file is deleted or the
machine reboots. On Ice Lake a queue on a kept page measures within about 1% of one on a freshly calibrated page
(the benchmark's `--cache-dir` uses one). Not checked on CPUs with `cldemote`.

## Measured

Nanoseconds throughout. Queues of 256 slots. 56-byte messages for this queue and `SPSCQueueOPT`, 64-byte for
`rigtorp::SPSCQueue` (its better size on Ice Lake; on Sapphire Rapids it is 4% faster at 56). Release builds, g++ (15.2 on Ice Lake, 13.3 on Sapphire Rapids). Each figure
is the median over the core pairs of the per-pair median over the rounds.

### Ice Lake-SP

Xeon Gold 6314U, eight pairs of nearby cores, clocks fixed, machine otherwise idle. These two tables are the output
of this repository's benchmark; the raw rows are in `bench/results/xeon-gold-6314u/`.

```sh
bench/readme_tables.sh build/bench_placed_queue 0:4,6:9,10:7,14:8,16:19,20:17,24:18,28:18 out /mnt/huge
python3 bench/summarize.py out/*.csv
```

| | placed | not placed | MengRao `SPSCQueueOPT` | `rigtorp::SPSCQueue` |
|---|---|---|---|---|
| request/response round trip, back to back | 180 | 227 | 223 | 394 |
| one way, a message per microsecond, p50 / p99 | 97 / 103 | 122 / 143 | 120 / 174 | 255 / 273 |
| request/response, client idle 2 us, p50 / p99 | 184 / 193 | 235 / 267 | 230 / 303 | 444 / 497 |
| saturated stream, per message | 8.1-9.3 | 7.5-14.5 | 8.2-9.6 | 18.1-26.4 |
| burst of 16 from idle, last message | 343 (324 with `push_batch`) | 363 | 338 | 487 |
| the same, receiver stamping every message | 981 (477 with `push_batch`) | 660 | 635 | 779 |

Round trip by message size:

| bytes | 32 | 56 | 64 | 120 | 128 | 248 |
|---|---|---|---|---|---|---|
| placed | 178 | 180 | 198 | 200 | 248 | 337 |
| not placed | 226 | 227 | 243 | 246 | 308 | 369 |
| MengRao `SPSCQueueOPT` | 224 | 223 | 246 | 255 | 317 | 421 |
| `rigtorp::SPSCQueue` | 394 | 411 | 394 | 526 | 493 | 500 |

Reading the tables:

- Placement is the difference between the first two columns: the same queue on chosen lines and on ordinary ones.
  One thing besides the lines differs: a placed queue of one-line messages also turns on its backlog hint, which
  costs a round trip about 3 ns on Ice Lake (181 against 178 with `--flags none`, the same eight pairs). The queue can also `cldemote` its slots (`flags`); that is off unless asked for.
  The Ice Lake tables were measured with it on, as it was by default until 2026-12. On that chip the instruction
  does nothing, and a recheck on two pairs with it off agrees: the 56-byte rows are within 1 ns, and at 64 bytes
  the round trip is 3 ns slower and the last message of a burst 6 ns earlier.
  Not placed, the queue is level with `SPSCQueueOPT`, which has the same one-line design.
- The saturated row is a range over five ratios of producer to consumer speed, and it is for 256 slots. With 1024
  or 4096 slots (`--slots`) the ring that is not placed is faster: 5.0 to 5.9 ns per message in the three
  ratios with the producer at or near full speed, where the placed queue stays at 8.2 to 8.8 (with the producer
  slowed further the ring varies from run to run, 5.7 to 9.2). See "Where it costs"; rows in
  `bench/results/xeon-gold-6314u-2026-12-10/`.
- The two burst rows differ only in the receiver. In the first it reads and uses every message and takes a
  timestamp for the first and the last. In the second it takes a serialized timestamp for every message, so it
  cannot start fetching the next slot before it has finished with the current one. Scattered slots lose the most
  from that; `push_batch` gets most of it back. A real consumer is somewhere between the two.
- In a later run (2026-12-09, `cldemote` off, the same pairs; rows in
  `bench/results/xeon-gold-6314u-2026-12-09/`) the queue that is not placed was given `push_batch` too. Last
  message: 358 placed (332 with `push_batch`) and 359 not placed (357); with the stamping receiver 993 (477)
  and 655 (490). So with that receiver most of what `push_batch` gets back is the batch, not the placement.
- `rigtorp::SPSCQueue` varies by about 10% from process to process.

### Sapphire Rapids

Xeon Platinum 8488C (AWS c7i.metal-24xl, 2026-12-09), eight core pairs, two of them far apart on the die, three
rounds. **Uncore frequency pinned at its maximum** (2.5 GHz; see below); otherwise the instance as it boots. The
same benchmark; raw rows, logs and the machine's description in `bench/results/xeon-platinum-8488c-2026-12-09/`.

| | placed | not placed | MengRao `SPSCQueueOPT` | `rigtorp::SPSCQueue` |
|---|---|---|---|---|
| request/response round trip, back to back | 206 | 299 | 300 | 476 |
| one way, a message per microsecond, p50 / p99 | 109 / 115 | 156 / 208 | 158 / 223 | 344 / 398 |
| request/response, client idle 2 us, p50 / p99 | 211 / 220 | 305 / 369 | 304 / 413 | 578 / 718 |
| saturated stream, per message | 14.9-15.7 | 14.5-72.7 | 49.0-75.9 | 141.5-148.9 |
| burst of 16 from idle, last message | 328 (326 with `push_batch`) | 374 | 440 | 583 |
| the same, receiver stamping every message | 1095 (468 with `push_batch`) | 615 | 650 | 1127 |

Round trip by message size:

| bytes | 32 | 56 | 64 | 120 | 128 | 248 |
|---|---|---|---|---|---|---|
| placed | 204 | 206 | 249 | 334 | 361 | 390 |
| not placed | 298 | 299 | 360 | 391 | 449 | 458 |
| MengRao `SPSCQueueOPT` | 299 | 300 | 317 | 360 | 440 | 461 |
| `rigtorp::SPSCQueue` | | 519 | 476 | | | |

- Measured with the queue as it is now: no `cldemote` unless asked for. This CPU has that instruction, and an
  earlier run with it on (`--flags hint,write,adaptive` at 56 bytes, `read,write,adaptive` above; raw rows in
  `bench/results/xeon-platinum-8488c/`) gave a round trip of 199 at 56 bytes and 214 to 223 from 64 to 248
  bytes. So for messages of more than one line it is worth a great deal here, and the price is a stream: see
  "Where it costs". `rigtorp::SPSCQueue` was run at 56 and 64 bytes only this time.
- The saturated row is not a misprint. With the producer at full speed the 256-slot queue runs full, and the
  queue that is not placed and `SPSCQueueOPT` then take 71 to 76 ns per message here, against 15 to 16 placed;
  only with a slowed producer are they faster (14.5 and 49.0). All three rounds agree. Why a full ring costs this
  much on this chip has not been isolated, and it points the other way from the ZeroMQ result under "Where it
  costs", which uses larger slots and 4096 of them. On Ice Lake the slot count is what differs (the note under
  that table); other slot counts have not been run on this chip.
- A burst sent one message at a time: the last message arrives 8 to 18% earlier placed on the six near pairs and
  16% and 27% later on the two far ones (465 against 366 on the worst). With a receiver that stamps every message
  the placed queue is far behind (1095 against 615); `push_batch` gets that back (468).

**Pin the uncore frequency on this CPU.** As it boots, the instance lets the uncore clock (the mesh and the shared
cache) run anywhere from 0.8 to 2.5 GHz. Under paced traffic it can step down within a few tenths of a second
(to 1.4 GHz in most of the runs watched), and every cross-core transfer slows with it, for each of the queues
measured that way. One way, p50, with the uncore pinned at a frequency (one pair of cores; an earlier run, with
`cldemote` on):

| uncore, GHz | 2.5 | 2.2 | 1.9 | 1.6 | 1.4 | 1.0 | 0.8 |
|---|---|---|---|---|---|---|---|
| placed | 108 | 117 | 128 | 148 | 162 | 207 | 249 |
| not placed | 156 | 171 | 191 | 218 | 242 | 320 | 392 |

Left to scale, the same machine gave 126 / 145 one way and 291 / 316 with an idle client for the placed queue
(107 / 112 and 204 / 214 pinned, in that earlier run), and 239 / 357 and 474 / 653 for `SPSCQueueOPT` (156 / 219
and 306 / 405).

```sh
d=/sys/devices/system/cpu/intel_uncore_frequency/package_00_die_00
cat $d/max_freq_khz | sudo tee $d/min_freq_khz
```

The Ice Lake machine above kept its uncore near the maximum by itself in the same test, and its one-way figures
were the same pinned or not.

### Capacity

Ice Lake, the same eight pairs, round trip, three rounds twice (2026-12-14, `--slots N`; rows in
`bench/results/xeon-gold-6314u-2026-12-14/any-line/`, the `after` files):

| slots | 256 | 1024 | 4096 | 8192 | 16384 |
|---|---|---|---|---|---|
| placed | 181 | 181 | 190 | 200 | 215 |
| not placed | 227 | 228 | 228 | 228 | 228 |
| change, median over pairs | -20% | -20% | -16% | -13% | -6% |

The gain holds to about a thousand slots and then falls; 16384 is the most one page places. A
2 MiB page has about 32,000 cache lines and each of this chip's 32 homes owns about 1,000 of them, so a
queue of up to about a thousand slots sits on the best home and a larger one has to take slower
lines. Until 2026-12-14 a one-line slot had to be the first line of a 128-byte block, which left half as many
lines to choose from: 186, 199 and 213 ns at 1024, 4096 and 8192 slots, and 8192 the most a page placed (rows in
`bench/results/xeon-gold-6314u-2026-12-09/`; 64 slots took 182 ns). At 256 slots the change makes no difference,
here or on Sapphire Rapids, Granite Rapids, Graviton4 and Graviton5, and the other tables in this file were
measured before it. The queue uses one page; spreading a large queue over several pages is not implemented. Not measured
on Sapphire Rapids.

### Notes

- The gain shrinks with the distance between the two cores: on Sapphire Rapids the round trip is 196-209 for the
  six near pairs against about 300 not placed, and 248 and 290 for the two that are far apart.
- Three things changed between the research harness this benchmark was derived from and this repository, all
  found by comparing the two on one machine:
  the consumer's CPU now drives the calibration (one way 5 to 10 ns faster on five of eight Ice Lake pairs, none
  slower; the reason is not known; on Sapphire Rapids the round trip was the same either way and the paced rows
  have not been compared with the uncore pinned), a message is stored as a `T`
  and not with `memcpy` (about 2 ns per message saturated), and the queue's state lives in the `placed_queue`
  object and not behind a pointer.
- clang++ 21 builds the placed queue slower than g++ 15 (two pairs): 2 to 6% on the round trip, and in two of the
  five saturated cases 15.0 against 9.5 and 10.7 against 8.5 ns per message.

## Where it costs

Placement is for a queue that is nearly empty: a request and its reply, or messages a few hundred nanoseconds
apart. Measured against the same queue not placed:

- **A continuous stream.** The fastest blocks are scattered over the page, and the hardware prefetchers do not
  follow them the way they follow a ring of consecutive lines: neither the consumer's next message nor ownership
  of the line the producer writes next. On Ice Lake, with one-line messages and 4096 slots, a saturated stream
  costs 8.3 to 8.8 ns per message placed against 5.0 to 6.7 not placed in four of five ratios of producer to
  consumer speed (the saturated row above is 256 slots, where the ring that is not placed is slower). The
  exception is a queue that stays full because the consumer is much the slower side: there the placed queue is
  ahead (9.1 against 13.2). With this queue in place of ZeroMQ's pipe, `inproc_thr` with
  32-byte messages carries 31% fewer messages per second on Ice Lake (11.0 against 16.1 million). On Sapphire
  Rapids it is 39% fewer on a near pair (9.7 against 15.8 million) and 55% fewer on a far pair. With the
  `cldemote` flags on it is 70% and 78% fewer, which is one reason they are off by default. For a continuous
  stream through 1024 slots or more, or of messages over one line, set `placed_queue_options::place = false`.
  The header has an option for this case that is compiled out by default. Built with
  `-DHSKR_PLACED_QUEUE_WRITE_AHEAD=8`, the flag `placed_queue_options::write_ahead` has the producer, while it is
  pushing continuously, ask for ownership of the slot 8 positions ahead. On Ice Lake with the flag on, a saturated
  stream of one-line messages costs 6.6 ns per message at 4096 slots (8.8 without it, 5.0 not placed) and 7.4 at
  256 (8.2 without); ZeroMQ's `inproc_thr` carries 13.2 million messages per second (11.0 without, 15.7 not
  placed); round trips are within 1 ns. With the consumer much the slower side it costs (10.4 against 9.1), and
  it does nothing for the benchmark's saturated stream of 64-byte messages (15.0 either way). It is compiled out
  so that a program that does not ask for it runs the code it ran before: with the macro unset, the header
  preprocesses to the same tokens as before the option existed. What compiling it in costs a queue with the flag
  off is not settled. On 2026-12-10 the queue that is not placed was 0.5 ns per message slower in a saturated
  stream at 4096 slots and 0.8 to 1.6 at 256. Measured again on 2026-12-13 with the current header it is between
  1.2 ns faster and 3.7 slower, depending on the row and on the build of the benchmark, and flat out between 0.7
  faster and 0.5 slower (rows in `bench/results/xeon-gold-6314u-2026-12-13/compiled-in/`). After a stream
  stops, up to 16 pushes still write ahead. Not measured: a stream with busy neighbours, the flag together with
  the `cldemote` flags, the flag on a queue that is not placed. Rows in
  `bench/results/xeon-gold-6314u-2026-12-10/write-ahead/`.
  The flag's test for "pushing continuously" is a fixed 240 counter ticks per push: 104 ns on Ice Lake, 100 on
  Sapphire Rapids, 89 on Granite Rapids. Through ZeroMQ on a near pair the flag takes the placed queue from 46%
  slower than not placed to 4% on Sapphire Rapids (9.6 to 16.9 million messages per second, 17.6 not placed).
  On Granite Rapids, where a push takes 124 ns and never passes the test, it changes nothing (8.1 and 8.2
  million, 20.1 not placed). `placed_queue_options::write_ahead_always`, in the same build, makes the request
  after every push without the test, for a queue that is known to carry a stream. On Granite Rapids, builds that
  asked after every push carried 16.1 to 17.3 million; the flag itself has not run there. On Ice Lake it is the
  gated flag in a stream (13.2 million through ZeroMQ; 5.5 ns per one-line message at 4096 slots) and costs an
  idle client's reply 4 ns at the median and 8 at p99. One result goes the other way and is not understood: on
  Granite Rapids write-ahead made this benchmark's saturated stream of one-line messages at 4096 slots slower,
  59 ns per message against 8.5. Rows in `bench/results/xeon-6975p-c-2026-12-13/write-ahead/` and
  `bench/results/xeon-gold-6314u-2026-12-13/write-ahead-always/`.
- **A burst sent one message at a time.** See the burst rows above. On Sapphire Rapids the last of 16 messages
  arrives 8 to 18% earlier on the six near pairs and 16% and 27% later on the two far ones. On Ice Lake it arrives up to 10% earlier, except with a receiver that stamps every message, where
  it is 49% later (981 against 660), and 78% later on Sapphire Rapids (1095 against 615). `push_batch` is ahead
  of the queue that is not placed in the medians of every burst row, but behind it on both far Sapphire Rapids
  pairs (428 against 366, 374 against 368), and it delays the first message of the burst by 25 to 40 ns. Given the same call on Ice Lake, the queue that is not placed is 7% and 3% behind the placed one (357 against 332, 490 against 477); `SPSCQueueOPT` and `rigtorp::SPSCQueue` have no batch call.
  Since 2026-12-11 a consumer that finds a message without having waited for it (no empty poll since its last
  pop) fetches the slot after the next one, published or not; this is part of the backlog hint, for one-line
  messages. It is for a consumer that works on each message while more arrive: every message waiting costs it
  one more line handoff, which a ring's prefetchers hide. On Ice Lake, eight pairs, 256 slots: the last of 16
  messages arrives at 317 instead of 358 (362 not placed), and at 344 instead of 382 with 4096 slots; with a
  receiver that runs 128 nops per message the last of 8 arrives at 334 instead of 417 (370 not placed) and the
  last of 32 at 936 instead of 1320 (976 not placed). In a three-thread replay of the NASDAQ open (not in this
  repository) the p99 from tick to order went from 30% above the queue that is not placed to 4% above, with the
  median unchanged; the same prefetch aimed at the slot just popped did nothing. It costs: in bursts of 2 to 4
  messages with no work between them the first message is 2 to 6 ns later and the last up to 4, and a saturated
  stream whose consumer is much the slower side is 9.5 ns per message instead of 9.2. The round trip, the idle
  client and the other saturated cases are within 1 ns. `-DHSKR_PLACED_QUEUE_FETCH_BEHIND=0` compiles it out,
  and the header then preprocesses to the same tokens as before. The tables above were measured before it. Not
  measured: any machine but Ice Lake, the row with a receiver that stamps every message. Rows in
  `bench/results/xeon-gold-6314u-2026-12-11/fetch-behind/`.
- **The pair.** On Ice Lake, over 90 pairs, the round trip not placed is 219-244 whichever two cores are used.
  Placed it is 178-187 for neighboring cores and 218-234 for cores 8 or more hops apart: a gain of 26% down to 4%.
- **A consumer that walks memory of its own.** In a three-thread exchange pipeline on Ice Lake (someone else's
  matching engine between the queues) the placed queue has the lower median and p99 and the higher p99.9 (644-674
  against 456-473): with scattered slots the prefetchers bring the engine's own next line later.

## Build

```sh
cmake -S . -B build && cmake --build build
./build/test_placed_queue             # anywhere: two unpinned threads, queues that are not placed
./build/test_placed_queue 2 3         # CPUs 2 and 3: also the placed queue (skipped if it cannot be placed)
HSKR_PQ_REQUIRE_PLACED=1 ./build/test_placed_queue 2 3   # the same, failing instead of skipping
./build/bench_placed_queue --pairs 2:3
./build/bench_placed_queue --pairs 2:3 --measures rt --slots 4096   # another capacity (placed and not placed)
```

`-DRIGTORP_INCLUDE=<dir containing rigtorp/SPSCQueue.h>` and `-DMENGRAO_INCLUDE=<dir containing SPSCQueueOPT.h>`
add those queues to the benchmark.

## Known problems

From a code review of the header (2026-12). Fixed since: an unchecked capacity (it could hang the constructor or
overrun the heap; it now throws `std::bad_alloc`), and running out of memory inside the constructor (it could
leak the hugepage or end the process). Still open:

- Calibration waits for its partner thread with no timeout. If the consumer's CPU is held by a real-time
  spinning thread, the constructor may never return. Build queues before the threads start.
- The kept page (`cache_file`) is trusted: a damaged or hostile file can make two slots share a line or point
  the queue at other memory. Use a directory only you can write to.
- The one-line queue stops delivering after 2^56 messages (about 18 years at 8 ns per message).
- `size_approx()` may only be called from the producer and `empty()` only from the consumer.
- `emplace` needs a `T` with a matching constructor (an aggregate needs C++20).

## Not done

- Messages of more than one line have no backlog hint and no chunked `push_batch`.
- A slot is at least one cache line, so a queue of pointers moves one line per pointer where a ring packs eight.
  Under a deep backlog of small messages a ring is denser.
- A placed queue holds at most 16384 one-line slots (one 2 MiB page); a larger capacity is not placed. Apart
  from the capacity table, every latency figure here is for 256 slots, and capacity was measured on Ice Lake only.
- Calibrations in different processes are not kept apart: build the queues of one machine one process at a time.
- The tables here are from Ice Lake-SP and Sapphire Rapids. On Granite Rapids, Graviton4 and Graviton5 only the
  round trip and the one-way latency have been measured; those numbers are in the
  [article](https://jacen.li/writings/queue-cache-line-placement/) (the header's opening comment still
  says placement is x86-64 only). A three-thread pipeline on real NASDAQ messages, on the three Xeons, is in
  [bench/tick_to_trade](bench/tick_to_trade/). Nothing has been measured on AMD with this queue, on a loaded machine, or
  between the two hyperthreads of one core. `cldemote` on and off has only
  been compared on Sapphire Rapids, on two pairs.

## License

Apache-2.0.
