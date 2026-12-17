# Tick to trade

The pipeline behind the "In a Pipeline" table of
[Optimizing a Queue with Cache Line Placement](https://jacen.li/writings/queue-cache-line-placement/): a slice of a
real NASDAQ day replayed through three threads and two queues, with the queue not placed and placed.

```
feed handler (CPU a) --events--> book and strategy (CPU b) --orders--> order gateway (CPU c)
```

- **Feed handler.** Decodes each TotalView-ITCH 5.0 order message from the exchange's bytes and sends it on at the
  pace of the day's own timestamps.
- **Book thread.** Keeps the order book of every stock, starting from the orders live at the start of the window,
  and sends an order whenever a best bid or best ask price moves.
- **Gateway.** Encodes the order and stamps it.

All three threads spin. The "strategy" is deliberately trivial: the point is real decoding and real book work
between the two hops, with real arrival times, not a trading model.

`tick_to_trade` is the time from the moment a message was due (its timestamp in the day) to the gateway's stamp on
the order it caused, so it includes any time the message waited behind earlier ones.

**Check on every round.** The gateway must receive the same orders, by count and checksum, as a one-thread replay
of the same window, and the book must add up. A round that fails this prints `FAILED` in its log line.

## Results

Each cell is the range over 9 rounds (3 processes, 3 rounds each; a new process calibrates the placed queue again).
600,000 events from 09:30:00, 256 slots, ns.

| Machine | | Not placed | Placed |
|---|---|---|---|
| Xeon Gold 6314U (Ice Lake), CPUs 17,20,16 | p50 | 402 to 410 | 351 to 357 |
| | p99 | 1183 to 1839 | 1245 to 1827 |
| Xeon Platinum 8488C (Sapphire Rapids), CPUs 3,2,9 | p50 | 495 to 502 | 411 to 414 |
| | p99 | 1270 to 1912 | 1207 to 1779 |
| Xeon 6975P-C (Granite Rapids), CPUs 12,14,13 | p50 | 486 to 502 | 460 to 469 |
| | p99 | 1556 to 2451 | 1354 to 2336 |

The median is 7 to 17% lower placed. The p99 ranges overlap on all three machines: at the open, events arrive
faster than the book thread works through them, and a backlog is where a placed queue loses the hardware
prefetching a ring gets (see "Where it costs" in the main README).

The raw rows and logs are in `results/`. The cores were not isolated. The header was the one at commit `f40c06f`
on Ice Lake and `7dcec21` on the other two; `cldemote` off; uncore frequency held fixed (at its maximum on Ice Lake, 2.5 GHz on Sapphire Rapids).

Not measured: Graviton, far-apart cores on Ice Lake and Granite Rapids, any window other than the open, and a
strategy that does more work per event.

## Running it

The data is NASDAQ's public sample file `01302019.NASDAQ_ITCH50.gz` (4.8 GB, from NASDAQ's ITCH sample data
site). Cut the window once:

```console
$ g++ -O2 -std=c++20 itch_prep.cpp -o itch_prep
$ zcat 01302019.NASDAQ_ITCH50.gz | ./itch_prep --from 09:30:00 --count 3000000 --out open.bin
```

`itch_prep` reads the day from the start, checks every message's length against its type, and keeps the table of
live orders so the window starts from the real state of every book.

Then, with explicit 2 MiB hugepages and three idle cores:

```console
$ sudo sysctl vm.nr_hugepages=16
$ bash run.sh open.bin 17,20,16
```

`run.sh` builds both variants (`-DQ=3` not placed, `-DQ=4` placed, `-DTTT_STAMP=1`), runs 3 processes of 3 rounds
each, and prints every round's `tick_to_trade` row: `engine,queue,cores,mode,round,measure,n,p50,p90,p99,p999,mean`.

Other measures (`tick_to_book`, `book_work`, `book_to_gateway`, ...) and options (`--gap NS` for a fixed pace,
`--trace PATH`, `-DTTT_MIX` to place only one of the two queues) are described at the top of `tick_to_trade.cpp`.

## Provenance

The pipeline was written with Claude, to my specification, for this measurement. It is a benchmark harness, not
part of the queue.
