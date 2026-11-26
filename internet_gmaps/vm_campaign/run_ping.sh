#!/bin/bash
# on the VM: ping targets.txt with three tools so their RTTs can be compared
cd ~; ping -c1 -W1 $(ip route | awk '/default/{print $3}') >/dev/null; G=$(ip neigh show | awk '/lladdr/{print $5; exit}')
s=$(date +%s.%N); sudo scamper -p 2000 -O json -o ping_scamper.json -c "ping -c 3 -i 1 -W 2" -f targets.txt; e=$(date +%s.%N); echo "scamper $(echo "$e-$s"|bc) s"
sed 's/$/\/32/' targets.txt > t32.txt
for k in 1 2 3; do s=$(date +%s.%N); sudo zmap -q -G $G -M icmp_echo_time -w t32.txt -r 2000 -c 4 -f "saddr,sent-timestamp-ts,sent-timestamp-us,timestamp-ts,timestamp-us" --output-filter="success = 1 && repeat = 0" -o ping_zmap$k.csv 2>/dev/null; e=$(date +%s.%N); echo "zmap$k $(echo "$e-$s"|bc) s"; done
s=$(date +%s.%N); sudo fping -C 3 -q -i 1 -p 1000 -t 2000 -f targets.txt > ping_fping.txt 2>&1; e=$(date +%s.%N); echo "fping $(echo "$e-$s"|bc) s"
wc -l ping_scamper.json ping_zmap1.csv ping_fping.txt
