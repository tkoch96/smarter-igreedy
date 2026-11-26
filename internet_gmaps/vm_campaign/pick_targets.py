"""One target per corpus /24: a responding corpus address if any (best source first, then fastest), else the fastest sweep responder."""
import csv, glob, collections
PRI = {k: i for i, k in enumerate(['campaign_dst', 'anchor', 'probe', 'mesh_hop', 'pilot_hop', 'probe_old'])}
corp = dict(l.rstrip('\n').split('\t') for l in open('run1/corpus_addrs.txt'))
rtt = {}
for f in glob.glob('run1/sweep*_*.csv'):
    for x in csv.DictReader(open(f)):
        t = int(x['rtt_us'])/1e3
        if t > 0: rtt[x['saddr']] = min(rtt.get(x['saddr'], 1e9), t)
blk = collections.defaultdict(list)
for a, t in rtt.items(): blk[a.rsplit('.', 1)[0]].append((t, a))
blocks = [l.strip()[:-5] for l in open('run1/corpus24.cidr')]
out = []; how = collections.Counter()
for b in blocks:
    r = blk.get(b)
    if not r: how['no responder']; how['no responder'] += 1; continue
    c = [(PRI[corp[a]], t, a) for t, a in r if a in corp]
    if c: p, t, a = min(c); how['corpus address: '+corp[a]] += 1; out.append((a, corp[a], t))
    else: t, a = min(r); how['sweep fallback'] += 1; out.append((a, 'sweep', t))
open('run1/targets.tsv', 'w').write(''.join(f'{a}\t{k}\t{t:.3f}\n' for a, k, t in out))
open('run1/targets.txt', 'w').write(''.join(a+'\n' for a, _, _ in out))
print('responding addresses', len(rtt), 'of', 256*len(blocks), '| corpus addresses responding', sum(a in rtt for a in corp), 'of', len(corp))
print('blocks', len(blocks), 'targets', len(out)); [print(f'  {k:32s}{v}') for k, v in how.most_common()]
