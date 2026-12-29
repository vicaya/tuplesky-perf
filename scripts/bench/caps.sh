#!/bin/bash
# What the runner's disk sustains: 45 s each, MB/s and IOPS every second.
d=$1; o=$2; mkdir -p "$d"
run() { n=$1; shift; fio --name=$n --directory="$d" --filename=caps --size=2G --direct=1 --ioengine=libaio --time_based --runtime=45 --group_reporting --write_bw_log="$o/$n" --write_iops_log="$o/$n" --log_avg_msec=1000 "$@" --output="$o/$n.txt"; grep -E "write:|sync|lat .*avg" "$o/$n.txt" | head -4; }
run seq --rw=write --bs=1M --iodepth=8
run rand32 --rw=randwrite --bs=4k --iodepth=32
run sync4 --rw=write --bs=4k --iodepth=1 --fdatasync=1
run sync5 --rw=write --bs=16k --iodepth=1 --fdatasync=1 --numjobs=5
