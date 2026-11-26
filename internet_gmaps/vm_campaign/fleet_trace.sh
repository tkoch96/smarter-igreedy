#!/bin/bash
cd ~; IF=$(ip route | awk '/default/{print $5; exit}'); AL=$(ethtool -S $IF | awk '/conntrack_allowance_available/{print $2}'); RATE=$(( ${AL:-40000} / 40 ))
ct(){ ethtool -S $IF | awk '/conntrack_allowance_exceeded/{print $2}'; }; c0=$(ct); s=$(date +%s)
sudo scamper -p $RATE -O json -o trace.json -c "trace -P icmp-paris -q 1 -w 1 -g 5" -f trace.txt
echo "trace: rate $RATE, $(( $(date +%s)-s )) s, records $(grep -c '"type":"trace"' trace.json) of $(wc -l < trace.txt), conntrack drops $(( $(ct)-c0 ))"; gzip -f trace.json
