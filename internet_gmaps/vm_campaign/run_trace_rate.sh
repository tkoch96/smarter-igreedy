#!/bin/bash
# on the VM: 100k random routed /24s, traceroute at rising rates; count replies and AWS conntrack drops
cd ~; ct(){ ethtool -S ens5 | awk '/conntrack_allowance_exceeded/{print $2}'; }; tx(){ cat /sys/class/net/ens5/statistics/tx_packets; }
run(){ n=$1; shift; c0=$(ct); p0=$(tx); s=$(date +%s.%N); "$@" > log_$n.txt 2>&1; e=$(date +%s.%N); echo "$n: $(echo "$e-$s"|bc) s, sent $(( $(tx)-p0 )), conntrack drops $(( $(ct)-c0 )), hop replies $(grep -vc '^#' rt_$n.yrp 2>/dev/null)"; sleep 40; }
for m in ICMP UDP TCP_ACK; do for r in 10000 50000 150000; do run ${m}_$r sudo yarrp -i trace100k.txt -o rt_${m}_$r.yrp -t $m -r $r -m 16; done; done
