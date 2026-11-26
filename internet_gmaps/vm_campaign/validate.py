"""Sanity checks on the pilot's raw output: is what came back usable, or garbage?"""
import json, csv, gzip, math, collections, ipaddress, numpy as np
VM = {'us-east-1': (39.04, -77.49), 'eu-central-1': (50.11, 8.68), 'ap-northeast-1': (35.68, 139.69)}
def hav(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((la2-la1)/2)**2 + math.cos(la1)*math.cos(la2)*math.sin((lo2-lo1)/2)**2
    return 12742*math.asin(math.sqrt(h))
tg = [l.strip() for l in open('data/targets.txt')]; T = set(tg)
anc = {l.split('\t')[0]: (float(l.split('\t')[1]), float(l.split('\t')[2])) for l in open('data/anchors.tsv')}
pc = lambda a, q: np.percentile(a, q).round(2)
SPECIAL = [ipaddress.ip_network(n) for n in ('10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16', '100.64.0.0/10', '240.0.0.0/4', '169.254.0.0/16', '127.0.0.0/8')]
special = lambda a: any(ipaddress.ip_address(a) in n for n in SPECIAL)

print('== PING (scamper, 3 probes per target) ==')
P = {}
for r in VM:
    recs = collections.Counter(); wrong = 0; dup = 0; neg = 0; big = 0; spread = []; nrep = collections.Counter(); mn = {}; ttl = {}
    for l in open(f'results/{r}/ping_scamper.json'):
        j = json.loads(l)
        if j.get('type') != 'ping': continue
        recs[j['dst']] += 1
        rs = [x for x in j.get('responses', []) if x.get('icmp_type') == 0]
        other = [x for x in j.get('responses', []) if x.get('icmp_type') != 0]
        wrong += any(x['from'] != j['dst'] for x in rs)
        seqs = [x['seq'] for x in rs]; dup += len(seqs) != len(set(seqs))
        v = [x['rtt'] for x in rs if x['from'] == j['dst']]
        neg += any(x <= 0 for x in v); big += any(x > 1000 for x in v)
        nrep[len(set(seqs))] += 1
        if v: mn[j['dst']] = min(v); ttl[j['dst']] = rs[0]['reply_ttl']
        if len(v) >= 2: spread.append(max(v)-min(v))
    P[r] = mn
    print(f'{r}: records {sum(recs.values())} for {len(recs)} targets (expected {len(tg)}; not in list {len(set(recs)-T)}; repeated {sum(c>1 for c in recs.values())})')
    print(f'   replies per target 0/1/2/3: {[nrep[k] for k in range(4)]}; reply from another address {wrong}; duplicate replies {dup}; rtt<=0 {neg}; rtt>1s {big}')
    print(f'   max-min rtt within a target, ms p50/90/99: {pc(spread,[50,90,99])}; min rtt ms p1/50/99: {pc(list(mn.values()),[1,50,99])}')

print('\n== PING: zmap 4 with DEFAULT batching (z4_*.csv) against scamper, same targets ==')
for r in VM:
    runs = []
    for k in (1, 2, 3):
        d = {}; n = 0; out = 0
        for x in csv.DictReader(open(f'results/{r}/z4_{k}.csv')):
            n += 1; out += x['saddr'] not in T
            t = (int(x['timestamp_ts'])-int(x['sent_timestamp_ts']))*1e3 + (int(x['timestamp_us'])-int(x['sent_timestamp_us']))/1e3
            d[x['saddr']] = min(d.get(x['saddr'], 1e9), t)
        runs.append(d); extra = (n-len(d), out)
    z = {a: min(d[a] for d in runs if a in d) for a in set().union(*runs)}
    b = [a for a in z if a in P[r]]; df = np.array([z[a]-P[r][a] for a in b])
    print(f'{r}: zmap answered {len(z)}, scamper {len(P[r])}, both {len(b)}; only zmap {len(set(z)-set(P[r]))}, only scamper {len(set(P[r])-set(z))}; last run dup rows {extra[0]}, rows from unprobed addresses {extra[1]}')
    print(f'   zmap-scamper min rtt ms p1/10/50/90/99: {pc(df,[1,10,50,90,99])}; |diff|>5 ms: {np.mean(abs(df)>5):.1%}; rtt<=0: {sum(v<=0 for v in z.values())}')

print('\n== PING: cross-VM physics on all targets (not only anchors) ==')
names = list(VM); allv = [a for a in tg if all(a in P[r] for r in VM)]
any_viol = set()
for i in range(3):
    for k in range(i+1, 3):
        A, B = names[i], names[k]; floor = hav(VM[A], VM[B])/100
        bad = [a for a in allv if P[A][a]+P[B][a] < floor*0.98]; any_viol |= set(bad)
        print(f'{A} + {B}: straight-line floor between VMs {floor:.0f} ms; targets whose two RTTs sum to less (impossible for one place): {len(bad)} of {len(allv)}')
lowall = [a for a in allv if all(P[r][a] < 20 for r in VM)]
print(f'targets under 20 ms from all three continents: {len(lowall)}; any physics violation (anycast or a middlebox answering): {len(any_viol)} = {len(any_viol)/len(allv):.1%}; of these anchors: {len(any_viol & set(anc))}')
json.dump(sorted(any_viol), open('results/anycast_suspects.json', 'w'))
rat = []; bad_anchor = []
for a in anc:
    for r in VM:
        if a in P[r]:
            d = hav(VM[r], anc[a])
            if d > 300:
                q = P[r][a]/(d/100); rat.append(q)
                if q < 1 or q > 6: bad_anchor.append((a, r, round(d), P[r][a]))
print(f'anchor rtt / straight-line floor (>300 km): p1/10/50/90/99 {pc(rat,[1,10,50,90,99])}; below 1.0 or above 6: {len(bad_anchor)} of {len(rat)}')
for x in bad_anchor[:8]: print('   ', x)

print('\n== TRACEROUTE (scamper ICMP-paris) ==')
def check_traces(lines, pingmin=None, label=''):
    n = 0; stop = collections.Counter(); reach = 0; fake = 0; loops = 0; gaps = []; hopn = []; nonmono = 0; lastdiff = []; sp = 0; allhops = 0; over = 0; hopsum = 0; empty = 0; dsts = collections.Counter()
    for l in lines:
        j = json.loads(l)
        if j.get('type') != 'trace': continue
        n += 1; stop[j['stop_reason']] += 1; dsts[j['dst']] += 1
        hs = [h for h in j.get('hops', [])]
        if not hs: empty += 1; continue
        te = [h for h in hs if h.get('icmp_type') == 11]; er = [h for h in hs if h.get('icmp_type') == 0]
        reach += bool(er); fake += any(h['addr'] != j['dst'] for h in er)
        addrs = [h['addr'] for h in sorted(te, key=lambda h: h['probe_ttl'])]
        # loop: an address that reappears after a different address
        seen = {}; lp = False
        for i, a in enumerate(addrs):
            if a in seen and seen[a] != i-1: lp = True
            seen[a] = i
        loops += lp
        ttls = sorted(set(h['probe_ttl'] for h in hs)); gaps.append((ttls[-1]-len(ttls))/ttls[-1]); hopn.append(len(ttls))
        allhops += len(te); sp += sum(special(a) for a in addrs)
        if er:
            d = min(h['rtt'] for h in er)
            over += sum(h['rtt'] > d+20 for h in te); hopsum += len(te)
            if pingmin and j['dst'] in pingmin: lastdiff.append(d-pingmin[j['dst']])
    print(f'{label}: traces {n} (distinct targets {len(dsts)}, repeated {sum(c>1 for c in dsts.values())}), no hops at all {empty}')
    print(f'   stop reasons {dict(stop)}')
    print(f'   reached destination {reach/n:.1%}; echo reply from a different address {fake}; traces with a loop {loops/n:.1%}')
    print(f'   responding hops per trace p10/50/90 {pc(hopn,[10,50,90])}; share of TTLs silent, mean {np.mean(gaps):.1%}; hop addresses in private/reserved space {sp/allhops:.1%}')
    if hopsum: print(f'   intermediate hops slower than the destination by >20 ms: {over/hopsum:.1%}')
    if lastdiff:
        ld = np.array(lastdiff); print(f'   traceroute destination rtt minus ping min rtt, ms p10/50/90/99 {pc(ld,[10,50,90,99])}; |diff|>10 ms {np.mean(abs(ld)>10):.1%} (n={len(ld)})')
for r in VM:
    check_traces(open(f'results/{r}/tr_scamper_icmp.json'), P[r], r)
check_traces(gzip.open('results/us-east-1/sc100k.json.gz', 'rt'), None, '100k random /24s, us-east-1')

print('\n== TRACEROUTE: yarrp ICMP vs scamper ICMP, same (target, TTL) ==')
for r in VM:
    sc = {}
    for l in open(f'results/{r}/tr_scamper_icmp.json'):
        j = json.loads(l)
        if j.get('type') == 'trace':
            for h in j.get('hops', []):
                if h.get('icmp_type') == 11: sc[(j['dst'], h['probe_ttl'])] = (h['addr'], h['rtt'])
    same = diff = 0; dr = []
    for l in open(f'results/{r}/tr_yarrp_icmp.yrp'):
        if l[0] == '#': continue
        f = l.split(); k = (f[0], int(f[5]))
        if k in sc:
            if sc[k][0] == f[6]: same += 1; dr.append(int(f[7])/1e3 - sc[k][1])
            else: diff += 1
    print(f'{r}: hops seen by both {same+diff}; same router address {same/(same+diff):.1%}; yarrp-scamper rtt on those, ms p10/50/90 {pc(dr,[10,50,90])}')
