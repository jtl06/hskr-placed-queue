#!/bin/bash
# Build and run the tick-to-trade pipeline, not placed and placed, and print each round's tick_to_trade row.
#   bash run.sh DATA "A,B,C" [REPS] [ROUNDS] [N]
# DATA is a window cut by itch_prep (see README.md); A,B,C are the CPUs of the feed handler, the book thread and the
# gateway. Each repetition is a new process, so the placed queue calibrates again. Needs explicit 2 MiB hugepages
# (sudo sysctl vm.nr_hugepages=16) and three idle cores at steady clocks.
set -eu
DATA=${1:?data file}; CORES=${2:?cores a,b,c}; REPS=${3:-3}; ROUNDS=${4:-3}; N=${5:-600000}
HERE=$(cd "$(dirname "$0")" && pwd); OUT=${OUT:-$HERE/out}; mkdir -p "$OUT"
CXX=${CXX:-g++}; FLAGS="-O3 -DNDEBUG -std=c++20 -pthread -Wall -Wno-interference-size -DTTT_STAMP=1 -I$HERE -I$HERE/../../include"
$CXX $FLAGS -DQ=3 "$HERE/tick_to_trade.cpp" -o "$OUT/tt-not-placed"
$CXX $FLAGS -DQ=4 "$HERE/tick_to_trade.cpp" -o "$OUT/tt-placed"
for rep in $(seq 1 "$REPS"); do
  for q in not-placed placed; do
    "$OUT/tt-$q" --data "$DATA" --rounds "$ROUNDS" --real 1 --n "$N" --cores "$CORES" > "$OUT/$q-rep$rep.csv" 2> "$OUT/$q-rep$rep.log"
    echo "$q rep$rep: checks $(grep -c 'check round.*ok' "$OUT/$q-rep$rep.log")/$(grep -c 'check round' "$OUT/$q-rep$rep.log") ok"
    grep ',tick_to_trade,' "$OUT/$q-rep$rep.csv"
  done
done
