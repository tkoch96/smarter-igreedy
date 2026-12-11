"""run4 -> the prior files the harness reads, including stand-ins for silent targets.

    python build_prior.py [run_dir]          # from internet_gmaps/vm_campaign/

Writes into <run_dir>:
  ping_min_all.json  {vm: {target: rtt_ms}}   answered pings, PLUS for targets that answered no VM
                                             the RTT of the last router that answered their traceroute
  standins.json      {target: {"net": last-hop /24, "vms": n, "of": n_traced}}   which targets are stand-ins
  anycast_all.json   targets no single location can explain (two VMs too fast for the distance between them)

Stand-in rule (access networks filter near the destination, so the last answering router stands in for it):
a traceroute can also die early, far from the target, and a short path would give a falsely small RTT.
Paths from different directions converge near the destination, so a target gets stand-in readings only if
its most common last-hop /24 is the last hop from at least MIN_VMS VMs and MIN_SHARE of the VMs that traced
it; only the VMs ending in that /24 contribute a reading.
"""
import collections, json, math, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(HERE, '..', '..'))
from vm_prior import vm_location
RUN = sys.argv[1] if len(sys.argv) > 1 else 'run4'
MIN_VMS, MIN_SHARE = 5, 0.5

def hav(a, b):
    p = math.pi / 180; x = math.sin((b[0]-a[0])*p/2)**2 + math.cos(a[0]*p)*math.cos(b[0]*p)*math.sin((b[1]-a[1])*p/2)**2
    return 12742 * math.asin(math.sqrt(x))

P = json.load(open(f'{RUN}/ping_min.json')); L = json.load(open(f'{RUN}/lasthop.json')); sites = json.load(open(f'{HERE}/vm_sites.json'))
by = collections.defaultdict(dict)
for vm, d in L.items():
    for t, (hop, rtt, ttl) in d.items(): by[t][vm] = (hop.rsplit('.', 1)[0], float(rtt))
stand = {}; shares = []
for t, d in by.items():
    c = collections.Counter(n for n, _ in d.values()); net, k = c.most_common(1)[0]; shares.append(k / len(d))
    if k >= MIN_VMS and k >= MIN_SHARE * len(d):
        stand[t] = {'net': net, 'vms': k, 'of': len(d)}
        for vm, (n, r) in d.items():
            if n == net: P.setdefault(vm, {})[t] = r
loc = {vm: vm_location(vm, sites) for vm in P}; names = sorted(P)
D = {(a, b): hav(loc[a], loc[b]) / 100 for a in names for b in names}
rows = collections.defaultdict(list)
for vm, d in P.items():
    for t, r in d.items(): rows[t].append((vm, r))
anyc = set()
for t, v in rows.items():
    v.sort(key=lambda x: x[1]); v = v[:12]                # the fastest readings decide
    if any(v[i][1] + v[k][1] < 0.98 * D[(v[i][0], v[k][0])] for i in range(len(v)) for k in range(i + 1, len(v))): anyc.add(t)
json.dump(P, open(f'{RUN}/ping_min_all.json', 'w')); json.dump(stand, open(f'{RUN}/standins.json', 'w')); json.dump(sorted(anyc), open(f'{RUN}/anycast_all.json', 'w'))
import statistics
print(f'silent targets traced: {len(by)} | accepted as stand-ins: {len(stand)} ({100*len(stand)/max(len(by),1):.0f}%) | share of VMs agreeing on the last-hop /24, median {statistics.median(shares):.2f}')
print(f'targets with a prior now: {len(rows)} | flagged anycast: {len(anyc)} ({sum(1 for t in anyc if t in stand)} of them stand-ins)')
b = [min(r for _, r in rows[t]) for t in stand if t not in anyc]
print(f'stand-ins: lowest RTT median {statistics.median(b):.1f} ms | under 10 ms {100*sum(x<10 for x in b)/len(b):.0f}% | under 20 ms {100*sum(x<20 for x in b)/len(b):.0f}%')
for t in sys.argv[2:]:
    print(t, 'stand-in' if t in stand else 'answered' if t in rows else 'nothing', stand.get(t), sorted((r, vm) for vm, r in rows.get(t, []))[:4])
