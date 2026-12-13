Xeon Gold 6314U (Ice Lake), 2026-12-13, the header with write_ahead_always, built with
-DHSKR_PLACED_QUEUE_WRITE_AHEAD=8. Machine as it was (no clock or prefetcher changes), first thread under taskset.

`zeromq-inproc_thr.txt`: pair 17:20, 5 runs, order rotated. np0 not placed; head-* the header before the flag
(7dcec21), write_ahead off / on; proto-* this header, off / write_ahead / write_ahead_always.

Bench rows: hops 17:20, 20:16, 0:4, 4:6, placed, 3 rounds, each 256-slot step twice (a, b). `head-hint` the header
before the flag; `proto-hint`, `proto-ahead`, `proto-always` this header with --flags hint / hint,ahead /
hint,always. c256: rt, idle, burst, sat at 256 slots; c4096: rt and sat at 4096.
