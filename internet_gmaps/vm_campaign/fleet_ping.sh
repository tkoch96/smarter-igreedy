#!/bin/bash
# on the VM: 3 pings to every target, 1 s apart; rate scaled to this VM's AWS connection-tracking allowance
cd ~; which scamper >/dev/null || (sudo apt-get update -y; sudo DEBIAN_FRONTEND=noninteractive apt-get install -y scamper ethtool bc) >/dev/null 2>&1
IF=$(ip route | awk '/default/{print $5; exit}'); AL=$(ethtool -S $IF | awk '/conntrack_allowance_available/{print $2}'); RATE=$(( ${AL:-40000} / 40 ))
ct(){ ethtool -S $IF | awk '/conntrack_allowance_exceeded/{print $2}'; }; c0=$(ct); s=$(date +%s)
sudo scamper -p $RATE -O json -o ping.json -c "ping -c ${PINGS:-3} -i 1 -W 2" -f targets.txt
echo "ping: rate $RATE, $(( $(date +%s)-s )) s, records $(grep -c '"type":"ping"' ping.json), conntrack drops $(( $(ct)-c0 ))"; gzip -f ping.json
