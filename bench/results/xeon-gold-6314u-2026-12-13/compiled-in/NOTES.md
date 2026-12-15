Xeon Gold 6314U (Ice Lake), 2026-12-13, header 01ea9ab. What does compiling the write-ahead option in cost a queue
with the flag off? Clocks fixed at their maximum, kept pages, the README's eight pairs, 3 rounds, two passes
(48 samples per cell), 56-byte messages, the saturated rows.

`option-out`: built without the macro. `option-in`: built with -DHSKR_PLACED_QUEUE_WRITE_AHEAD=8, default flags
(the option is off). `bench-old`: bench_placed_queue.cpp at 4157605, where the per-message work loop is inlined
into each receiver. `bench-new`: at 01ea9ab, one shared loop.

Median of option-in minus option-out, ns per message, the queue that is not placed:

| | c32 | c8 | flat out | p4 | p16 |
|---|---|---|---|---|---|
| bench-old, 256 slots | +0.55 | +0.78 | +0.52 | +0.40 | 0.00 |
| bench-old, 4096 slots | +0.64 | +0.64 | -0.31 | +0.04 | +0.04 |
| bench-new, 256 slots | +0.24 | -0.64 | -0.66 | -1.15 | +2.08 |
| bench-new, 4096 slots | +0.43 | -0.26 | +0.01 | +0.84 | +3.66 |

(cN: N nops after each receive; pN: N nops after each send.) The placed queue is within 0.15 either way except
c32 with bench-new (+0.4). The 2026-12-10 rows (`../../xeon-gold-6314u-2026-12-10/write-ahead/`, an earlier header)
had +0.5 flat out at 4096 slots, +1.2 at 256 and +2.9 to +3.4 at c32; they do not reproduce. The size and the sign
depend on the row and on the build of the benchmark, so no cost is stated.
