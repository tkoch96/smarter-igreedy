"""Checks on run1 (corpus /24 pass, 17 AWS regions): pings, anycast, anchors, traceroutes."""
import json, gzip, math, collections, ipaddress, numpy as np
VM = {'us-east-1': (39.04, -77.49), 'us-east-2': (39.96, -83.0), 'us-west-1': (37.35, -121.96), 'us-west-2': (45.84, -119.7), 'ca-central-1': (45.5, -73.6),
      'sa-east-1': (-23.55, -46.63), 'eu-west-1': (53.35, -6.26), 'eu-west-2': (51.51, -0.13), 'eu-west-3': (48.86, 2.35), 'eu-central-1': (50.11, 8.68),
      'eu-north-1': (59.33, 18.07), 'ap-south-1': (19.08, 72.88), 'ap-southeast-1': (1.35, 103.82), 'ap-southeast-2': (-33.87, 151.21),
      'ap-northeast-1': (35.68, 139.69), 'ap-northeast-2': (37.57, 126.98), 'ap-northeast-3': (34.69, 135.5)}
def hav(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (a[0], a[1], b[0], b[1])); h = math.sin((la2-la1)/2)**2 + math.cos(la1)*math.cos(la2)*math.sin((lo2-lo1)/2)**2
    return 12742*math.asin(math.sqrt(h))
pc = lambda a, q: np.percentile(a, q).round(2)
tg = [l.split('\t') for l in open('run1/targets.tsv')]; kind = {a: k for a, k, _ in tg}; T = [a for a, _, _ in tg]
corp = set(l.split('\t')[0] for l in open('run1/corpus_addrs.txt'))
N4 = ipaddress.ip_network('240.0.0.0/4'); C = ipaddress.ip_network('100.64.0.0/10')
def pub(a):
    x = ipaddress.ip_address(a); return not (x in N4 or x.is_private or x in C)

print('== PING ==')
P = {}; tot = collections.Counter(); spread = []
for r in VM:
    d = {}; recs = 0
    for l in gzip.open(f'run1/ping_{r}.json.gz', 'rt'):
        j = json.loads(l)
        if j.get('type') != 'ping': continue
        recs += 1; rs = [x for x in j.get('responses', [])]
        tot['non-echo responses'] += sum(x.get('icmp_type') != 0 for x in rs)
        e = [x for x in rs if x.get('icmp_type') == 0]; tot['echo from another address'] += any(x['from'] != j['dst'] for x in e)
        v = [x['rtt'] for x in e if x['from'] == j['dst']]; tot['rtt<=0'] += any(x <= 0 for x in v); tot['rtt>1s'] += any(x > 1000 for x in v)
        s = [x['seq'] for x in e]; tot['duplicate replies'] += len(s) != len(set(s)); tot[f'targets with {len(set(s))} replies'] += 1
        if v: d[j['dst']] = min(v)
        if len(v) >= 2: spread.append(max(v)-min(v))
    assert recs == len(T), (r, recs)
    P[r] = d
print('one record per target on every VM:', len(T), 'x', len(VM)); print(dict(sorted(tot.items())))
print('max-min rtt within a (VM, target), ms p50/90/99:', pc(spread, [50, 90, 99]))
names = list(VM); D = {(a, b): hav(VM[a], VM[b])/100 for a in names for b in names}
any1 = [a for a in T if any(a in P[r] for r in VM)]
anyc = set()
for a in any1:
    v = [(r, P[r][a]) for r in names if a in P[r]]
    if any(v[i][1]+v[k][1] < 0.98*D[(v[i][0], v[k][0])] for i in range(len(v)) for k in range(i+1, len(v))): anyc.add(a)
print(f'targets answering at least one VM: {len(any1)} of {len(T)}; physically impossible for one location (anycast): {len(anyc)} = {len(anyc)/len(any1):.1%}')
print('   anycast by target source:', dict(collections.Counter(kind[a] for a in anyc)))
json.dump(sorted(anyc), open('run1/anycast.json', 'w'))
uni = [a for a in any1 if a not in anyc]; best = np.array([min(P[r][a] for r in VM if a in P[r]) for a in uni])
print(f'unicast targets: {len(uni)}; lowest RTT to any VM, ms p10/25/50/75/90: {pc(best,[10,25,50,75,90])}')
for th in (2, 5, 10, 20, 50, 100): print(f'   within {th:3d} ms of some VM (at most {th*100:5d} km away): {np.mean(best<=th):.1%}')
anc = {l.split('\t')[0]: (float(l.split('\t')[1]), float(l.split('\t')[2])) for l in open('data/anchors.tsv')}
ok = [a for a in anc if a in set(uni)]; agree = viol = 0; n = 0; rat = []; top3 = 0
for a in ok:
    v = {r: P[r][a] for r in VM if a in P[r]}; ds = {r: hav(VM[r], anc[a]) for r in v}
    viol += sum(v[r] < ds[r]/100*0.99 for r in v); n += len(v); rat += [v[r]/(ds[r]/100) for r in v if ds[r] > 300]
    b = min(v, key=v.get); agree += b == min(ds, key=ds.get); top3 += b in sorted(ds, key=ds.get)[:3]
print(f'anchors with known location among targets: {len(ok)} (+{len(set(anc)&anyc)} flagged anycast); lowest-RTT VM is the nearest VM {agree/len(ok):.1%}, among the 3 nearest {top3/len(ok):.1%}')
print(f'   faster-than-light (VM, anchor) pairs: {viol} of {n}; rtt / straight-line floor p1/10/50/90/99: {pc(rat,[1,10,50,90,99])}')

print('\n== TRACEROUTE ==')
n = 0; stop = collections.Counter(); reach = 0; fake = 0; loops = 0; pubh = []; routers = set(); priv = 0; allh = 0; ld = []; probes = 0; per = collections.Counter(); slow = 0; hs_n = 0
for r in VM:
    for l in gzip.open(f'run1/trace_{r}.json.gz', 'rt'):
        j = json.loads(l)
        if j.get('type') != 'trace': continue
        n += 1; per[j['dst']] += 1; stop[j['stop_reason']] += 1; probes += j.get('probe_count', 0); hs = j.get('hops', [])
        te = sorted([h for h in hs if h.get('icmp_type') == 11], key=lambda h: h['probe_ttl']); er = [h for h in hs if h.get('icmp_type') == 0]
        reach += bool(er); fake += any(h['addr'] != j['dst'] for h in er)
        ad = [h['addr'] for h in te]; seen = {}; lp = False
        for i, a in enumerate(ad):
            if a in seen and seen[a] != i-1: lp = True
            seen[a] = i
        loops += lp; p = [a for a in set(ad) if pub(a)]; pubh.append(len(p)); routers |= set(p); allh += len(ad); priv += len(ad)-sum(pub(a) for a in ad)
        if er:
            d = min(h['rtt'] for h in er); slow += sum(h['rtt'] > d+20 for h in te); hs_n += len(te)
            if j['dst'] in P[r]: ld.append(d-P[r][j['dst']])
print(f'traces {n} to {len(per)} targets; traces per target: {dict(sorted(collections.Counter(per.values()).items()))}; probes sent {probes} ({probes/n:.1f} per trace)')
print('stop reasons', dict(stop))
print(f'reached destination {reach/n:.1%}; echo reply from a different address {fake}; loops {loops/n:.2%}; AWS-internal/private hops {priv/allh:.1%} of hops')
print(f'public hops per trace p10/50/90 {pc(pubh,[10,50,90])}; distinct public router addresses {len(routers)}; not seen in corpus before {len(routers-corp)}; new /24s {len({a.rsplit(".",1)[0] for a in routers}-{a.rsplit(".",1)[0] for a in corp})}')
ld = np.array(ld); print(f'traceroute destination rtt minus ping min, ms p10/50/90/99 {pc(ld,[10,50,90,99])}; |diff|>10 ms {np.mean(abs(ld)>10):.1%}; hops >20 ms slower than destination {slow/hs_n:.1%}')
