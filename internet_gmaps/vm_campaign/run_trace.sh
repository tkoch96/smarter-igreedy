#!/bin/bash
# on the VM: traceroute targets.txt with several tools/modes; log time, packets sent (interface counter) and AWS conntrack drops
cd ~; ct(){ ethtool -S ens5 | awk '/conntrack_allowance_exceeded/{print $2}'; }; tx(){ cat /sys/class/net/ens5/statistics/tx_packets; }
run(){ n=$1; shift; c0=$(ct); p0=$(tx); s=$(date +%s.%N); "$@" > log_$n.txt 2>&1; e=$(date +%s.%N); echo "$n: $(echo "$e-$s"|bc) s, packets sent $(( $(tx)-p0 )), conntrack drops $(( $(ct)-c0 ))"; sleep 25; }
run scamper_icmp sudo scamper -p 5000 -O json -o tr_scamper_icmp.json -c "trace -P icmp-paris -q 1 -w 1 -g 5" -f targets.txt
run scamper_udp  sudo scamper -p 5000 -O json -o tr_scamper_udp.json  -c "trace -P udp-paris -q 1 -w 1 -g 5" -f targets.txt
run yarrp_icmp   sudo yarrp -i targets.txt -o tr_yarrp_icmp.yrp -t ICMP    -r 5000 -m 32
run yarrp_udp    sudo yarrp -i targets.txt -o tr_yarrp_udp.yrp  -t UDP     -r 5000 -m 32
run yarrp_tcp    sudo yarrp -i targets.txt -o tr_yarrp_tcp.yrp  -t TCP_ACK -r 5000 -m 32
ls -la tr_*; tar czf tr.tgz tr_*
