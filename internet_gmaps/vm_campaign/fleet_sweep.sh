#!/bin/bash
# on the VM: fleet_sweep.sh <shard> <nshards>  -> one probe to every address of corpus24.cidr in this shard
cd ~; ping -c1 -W1 $(ip route | awk '/default/{print $3}') >/dev/null; G=$(ip neigh show | awk '/lladdr/{print $5; exit}')
ct(){ ethtool -S ens5 | awk '/conntrack_allowance_exceeded/{print $2}'; }; c0=$(ct); s=$(date +%s)
sudo ~/zmap4/src/zmap -q -G $G --batch=1 --seed=4242 --shards=$2 --shard=$1 -M icmp_echo_time -w corpus24.cidr -r ${3:-4000} -c 5 -f "saddr,rtt_us" --output-filter="success = 1 && repeat = 0" -o sweep${4}.csv 2>&1 | grep -iE "fatal|error"
echo "shard $1/$2: $(( $(date +%s)-s )) s, replies $(( $(wc -l < sweep${4}.csv)-1 )), conntrack drops $(( $(ct)-c0 ))"
