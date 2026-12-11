"""Place every pinged address by its nearest VM.   python locate_routers.py run4 run5 [address ...]

An address whose lowest RTT from some VM is r ms lies within 100*r km of that VM (fibre, round trip):
under ~2 ms that is the VM's own metro, with no location database involved.
-> <last run>/vm_locations.json  {address: [vm, rtt_ms, lat, lon]}   (lowest-RTT VM per address)
Also compares against the hop-location database the traceroute model was built on
(../traceroutes/data/geolocations_*.csv.bz2) for addresses within METRO_MS of a VM.
"""
import bz2, collections, glob, json, math, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(HERE, '..', '..'))
from vm_prior import vm_location
METRO_MS = 2.0
runs = [a for a in sys.argv[1:] if a.startswith('run')]; show = [a for a in sys.argv[1:] if not a.startswith('run')]
sites = json.load(open(f'{HERE}/vm_sites.json'))
best = {}; n_vm = collections.Counter()
for r in runs:
    fn = f'{r}/ping_min.json'                      # answered pings only: stand-ins are not locations
    for vm, d in json.load(open(fn)).items():
        for a, x in d.items():
            n_vm[a] += 1
            if a not in best or x < best[a][0]: best[a] = (float(x), vm)
def hav(a, b):
    p = math.pi / 180; x = math.sin((b[0]-a[0])*p/2)**2 + math.cos(a[0]*p)*math.cos(b[0]*p)*math.sin((b[1]-a[1])*p/2)**2
    return 12742 * math.asin(math.sqrt(x))
out = {a: [vm, round(x, 3), *vm_location(vm, sites)] for a, (x, vm) in best.items()}
json.dump(out, open(f'{runs[-1]}/vm_locations.json', 'w'))
kind = dict(l.rstrip('\n').split('\t') for l in open(f'{HERE}/run1/corpus_addrs.txt'))
hops = [a for a in best if kind.get(a) in ('mesh_hop', 'pilot_hop')]
n_h = sum(1 for k in kind.values() if k in ('mesh_hop', 'pilot_hop'))
b = sorted(best[a][0] for a in hops)
pc = lambda q: b[int(q * (len(b) - 1))]
print(f'addresses answering some VM: {len(best)} | router (hop) addresses: {len(hops)} of {n_h} in the corpus')
print(f'routers: lowest RTT to a VM p25/50/75 {pc(.25):.1f}/{pc(.5):.1f}/{pc(.75):.1f} ms | within 1 ms {sum(x<1 for x in b)} | within {METRO_MS:g} ms {sum(x<METRO_MS for x in b)} ({100*sum(x<METRO_MS for x in b)/len(b):.0f}%) | within 5 ms {sum(x<5 for x in b)} ({100*sum(x<5 for x in b)/len(b):.0f}%) | within 10 ms {sum(x<10 for x in b)} ({100*sum(x<10 for x in b)/len(b):.0f}%)')
db = {}
for fn in glob.glob(f'{HERE}/../traceroutes/data/geolocations_*.csv.bz2'):
    for line in bz2.open(fn, 'rt'):
        f = line.rstrip('\n').split(',')
        if f[0].endswith('/32'):
            try: db[f[0][:-3]] = (f[2], f[5], float(f[-3]), float(f[-2]))
            except (ValueError, IndexError): pass
near = [a for a in best if best[a][0] < METRO_MS and a in db]
d = [hav(db[a][2:], vm_location(best[a][1], sites)) for a in near]
if near:
    bad = [a for a, x in zip(near, d) if x > 100 * best[a][0] + 150]
    print(f'database check: {len(near)} addresses are within {METRO_MS:g} ms of a VM and have a database location; '
          f'the database puts {len(bad)} of them ({100*len(bad)/len(near):.0f}%) farther from that VM than the RTT allows (+150 km slack); '
          f'median database-to-VM distance {sorted(d)[len(d)//2]:.0f} km')
    worst = sorted(zip(d, near), reverse=True)[:5]
    for x, a in worst: print(f'   {a:16s} database: {db[a][0]}, {db[a][1]:3s} | {best[a][1]} at {best[a][0]:.1f} ms  ({x:,.0f} km apart)')
for a in show:
    r = sorted((x, vm) for run in runs for vm, dd in json.load(open(f'{run}/ping_min.json')).items() for a2, x in dd.items() if a2 == a) if False else None
    print(a, out.get(a), '| database:', db.get(a))
print('->', f'{runs[-1]}/vm_locations.json')
