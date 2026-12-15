# One-line slots on any cache line (9004399), before and after

Xeon Gold 6314U, the README's eight pairs, 56-byte messages unless the file name says otherwise, 3 rounds, two
passes, the two builds alternating cell by cell. `before` is the header at 01ea9ab (a one-line slot is the first
line of a 128-byte block), `after` is 9004399 (any cache line). Same benchmark source for both.

- `s1024`, `s4096`, `s8192`, `s16384`: `--slots N --measures rt,ow,sat --queues placed,not-placed`, kept pages
  (`--cache-dir`), except `s16384`, which does not fit a kept page's record and calibrates every time. 16384 slots
  are not placed by the header before the change, so there is no `before` file.
- `core56`, `stamp56`, `rt64`, `rt32`, `rt120`, `rt128`, `rt248`: the README's cells (`bench/readme_tables.sh`).
  Messages over 56 bytes take two or more lines per slot, whose layout did not change.
- `summary.txt`: for every cell, queue and measure, the median over the pairs of each pair's median, before and
  after, and the per-pair difference.

Round trip, placed, before / after: 256 slots 181.0 / 180.8; 1024 185.7 / 181.2; 4096 199.9 / 190.4;
8192 213.3 / 200.1; 16384 not placed / 215.1. The queue that is not placed did not move in any cell.
Pair 28:18 at 128 bytes varies from round to round (239 to 352 ns) in both builds.
