#!/bin/bash
# run.sh <trace> <format> <heap> <policy> <power> <arm> <seed> <warmup> <out> [max]
set -u
D=$C161_DIR
B=${BENCH:-$CARGO_TARGET_DIR/release/crucible-cache-bench}
source $D/mkcfg.sh
trace=$1 fmt=$2 heap=$3 pol=$4 pow=$5 arm=$6 seed=$7 warm=$8 out=$9 max=${10:-}
mkdir -p $D/runs
cfg=$D/runs/$out.toml
mkcfg $cfg $heap $pol $pow $trace $fmt $warm "$max" $seed
if [ "$arm" = A1 ]; then export C161_A1=1; else unset C161_A1; fi
/usr/bin/time -f "%e s %M KB" $B $cfg > $D/runs/$out.out 2> $D/runs/$out.err
echo "exit=$?" >> $D/runs/$out.out
