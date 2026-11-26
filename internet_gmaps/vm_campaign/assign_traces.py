"""Min echo-reply RTT per (VM, target) -> run1/ping_min.json; trace list per VM = targets for which it is among the 5 lowest-RTT VMs."""
import json, gzip, collections, sys, numpy as np
RUN = sys.argv[1] if len(sys.argv) > 1 else 'run1'
VMS = [l.split()[0] for l in open('vms.txt')]; tg = [l.strip() for l in open('run1/targets.txt')]
P = {}
for r in VMS:
    d = {}
    for l in gzip.open(f'{RUN}/ping_{r}.json.gz', 'rt'):
        j = json.loads(l)
        if j.get('type') != 'ping': continue
        v = [x['rtt'] for x in j.get('responses', []) if x.get('icmp_type') == 0 and x['from'] == j['dst']]
        if v: d[j['dst']] = min(v)
    P[r] = d; print(f'{r:16s} answered {len(d)} of {len(tg)}  median rtt {np.median(list(d.values())):.1f} ms')
json.dump(P, open(f'{RUN}/ping_min.json', 'w'))
lists = collections.defaultdict(list); nv = collections.Counter(); best = collections.Counter()
for a in tg:
    v = sorted((P[r][a], r) for r in VMS if a in P[r]); nv[len(v)] += 1
    if v: best[v[0][1]] += 1
    for _, r in v[:5]: lists[r].append(a)
for r in VMS: open(f'{RUN}/trace_{r}.txt', 'w').write(''.join(a+'\n' for a in lists[r]))
print('targets answering k VMs:', sorted(nv.items()))
print('traces per VM:', {r: len(lists[r]) for r in VMS})
print('lowest-RTT VM count:', dict(best.most_common()))
