#!/bin/bash
# The measurements behind the README's tables.
#
#   bench/readme_tables.sh BENCH PAIRS OUTDIR [CACHE_DIR]
#
# BENCH = the bench_placed_queue binary (built with RIGTORP_INCLUDE and MENGRAO_INCLUDE for the comparison),
# PAIRS = A:B,C:D,... (sender CPU : receiver CPU), CACHE_DIR = a directory on a hugetlbfs mount with 2 MiB pages
# (optional: one calibration per pair and round instead of one per queue). Needs explicit hugepages
# (vm.nr_hugepages), an otherwise idle machine and fixed clocks. Then: python3 bench/summarize.py OUTDIR/*.csv
set -u
B=${1:?bench binary}; PAIRS=${2:?pairs}; OUT=${3:?output directory}; CACHE=${4:-}
mkdir -p "$OUT"
C=(); [ -n "$CACHE" ] && C=(--cache-dir "$CACHE")
run() { local name=$1; shift; "$B" --pairs "$PAIRS" "${C[@]}" "$@" > "$OUT/$name.csv" 2> "$OUT/$name.log"; echo "$name rc=$? $(date -u +%FT%TZ)" >> "$OUT/progress"; }
# The first table: this queue and SPSCQueueOPT with 56-byte messages, rigtorp with 64.
run core56 --bytes 56 --queues placed,not-placed,spscqueueopt
run core64 --bytes 64 --queues rigtorp
run stamp56 --bytes 56 --queues placed,not-placed,spscqueueopt --measures burst --stamp-all
run stamp64 --bytes 64 --queues rigtorp --measures burst --stamp-all
# Round trip by size.
run rt56 --bytes 56 --queues rigtorp --measures rt
run rt64 --bytes 64 --queues placed,not-placed,spscqueueopt --measures rt
for s in 32 120 128 248; do run rt$s --bytes $s --measures rt; done
grep -h ERROR "$OUT"/*.log
echo "done $(date -u +%FT%TZ)" >> "$OUT/progress"
