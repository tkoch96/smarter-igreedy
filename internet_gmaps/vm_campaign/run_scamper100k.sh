#!/bin/bash
cd ~; for p in $(pgrep -f run_trace_rate.sh) $(pgrep -x yarrp); do sudo kill $p; done; sleep 20
ct(){ ethtool -S ens5 | awk '/conntrack_allowance_exceeded/{print $2}'; }; tx(){ cat /sys/class/net/ens5/statistics/tx_packets; }
c0=$(ct); p0=$(tx); s=$(date +%s.%N)
sudo scamper -p 10000 -O json -o sc100k.json -c "trace -P icmp-paris -q 1 -w 1 -g 5" -f trace100k.txt
e=$(date +%s.%N); echo "scamper 100k @10k pps: $(echo "$e-$s"|bc) s, sent $(( $(tx)-p0 )), conntrack drops $(( $(ct)-c0 ))"
python3 - <<'PY'
import json
n=h=r=0
for l in open('sc100k.json'):
    j=json.loads(l)
    if j.get('type')!='trace': continue
    n+=1; hs=j.get('hops',[]); h+=len(hs); r+=any(x['addr']==j['dst'] for x in hs)
print('traces',n,'hops/trace',round(h/n,2),'reached',round(r/n,3))
PY
ls -la sc100k.json
