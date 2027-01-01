#!/bin/bash
# killloop.sh BIN OUTDIR JOBS RUNS
mkdir -p $2; run(){ "$1" --exact voters_killed_mid_write_keep_every_answer_under_replay --nocapture > $2/$3.log 2>&1; c=$?; echo "$3 exit=$c $(grep -m1 -E 'did not answer|panicked' $2/$3.log | cut -c1-200)" >> $2/summary; [ $c = 0 ] && rm $2/$3.log; }
export -f run
seq $4 | xargs -P $3 -I{} bash -c "run $1 $2 {}"
echo DONE >> $2/summary
