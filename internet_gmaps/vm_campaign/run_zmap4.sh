#!/bin/bash
cd ~; ping -c1 -W1 $(ip route | awk '/default/{print $3}') >/dev/null; G=$(ip neigh show | awk '/lladdr/{print $5; exit}')
~/zmap4/src/zmap -M icmp_echo_time --list-output-fields 2>/dev/null | awk '{print $1}' | tr '\n' ' '; echo
for k in 1 2 3; do sudo ~/zmap4/src/zmap -q -G $G -M icmp_echo_time -w t32.txt -r 2000 -c 4 -f "saddr,sent_timestamp_ts,sent_timestamp_us,timestamp_ts,timestamp_us" --output-filter="success = 1 && repeat = 0" -o z4_$k.csv 2>&1 | grep -iE "fatal|error"; done; wc -l z4_1.csv; head -2 z4_1.csv
