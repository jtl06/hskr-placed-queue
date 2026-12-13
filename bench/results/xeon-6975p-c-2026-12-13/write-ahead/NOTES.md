Xeon 6975P-C (Granite Rapids, c8i.metal-48xl, 3 nodes), 2026-12-13, header 7dcec21, pair 12:14 (and 14:13 in the
bench rows), everything started under taskset on node 0, uncore frequency held at its maximum. Counter 2.7 GHz.

`zeromq-inproc_thr.txt`: ZeroMQ `inproc_thr 32 10000000` with the queue as its pipe, 5 runs, order rotated.
np0 not placed; pl0 placed; pl8-off / pl8-on placed, built with -DHSKR_PLACED_QUEUE_WRITE_AHEAD=8, flag
write_ahead off / on; t600-on the same with -DHSKR_PLACED_QUEUE_FAST_TICKS=600; fw0-on with
-DHSKR_PLACED_QUEUE_FAST_WINDOWS=0 (the stream test always passes); pfw8 built with -DHSKR_PLACED_QUEUE_PFW=8 and
no write-ahead (an ownership request after every push, no test: what write_ahead_always does).

Bench rows (`--bytes 56 --queues placed` unless the name says not placed): `rt.csv` round trips; `sat-*.csv`
4096 slots (new: no option in the build; k8-hint: option compiled in, flag off; k8-ahead: flag on); `cost-*.csv`
256 slots, round trips and bursts (k8: test as shipped; t600: 600 ticks; fw0: test always passes).
