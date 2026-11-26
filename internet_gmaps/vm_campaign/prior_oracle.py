"""How good is the cloud-VM prior on its own, and what does it add to RIPE pings?  (first look, outside the harness)

Set A: every RIPE probe with a known location whose exact address was pinged from the 61 AWS VMs.
Set B: the campaign destinations among them (these also have RIPE source->destination min RTTs).
All estimates are scored by great-circle distance to the probe's registered location.
"""
import json, math, re, sqlite3, collections, sys, numpy as np
sys.path.insert(0, '.')
src = open('validate_run.py').read(); exec(src[src.index('LOC = {'):src.index('def hav')])     # VM name -> (lat, lon)
rng = np.random.default_rng(1); R = 6371.0
def hv(lat1, lon1, lat2, lon2):
    la1, lo1, la2, lo2 = map(np.radians, (lat1, lon1, lat2, lon2)); h = np.sin((la2-la1)/2)**2 + np.cos(la1)*np.cos(la2)*np.sin((lo2-lo1)/2)**2
    return 2*R*np.arcsin(np.sqrt(np.clip(h, 0, 1)))
P = json.load(open('run3/ping_min_all.json')); anyc = set(json.load(open('run3/anycast_all.json')))
names = sorted(P); vlat = np.array([VM[n][0] for n in names]); vlon = np.array([VM[n][1] for n in names])
inv = {}
for f in ('../mesh_campaign/data/probe_inventory.json',):
    for p in json.load(open(f))['probes']: inv[p['id']] = p
def stats(e): e = np.asarray(e); return f'median {np.median(e):6.0f}  mean {e.mean():6.0f}  p75 {np.percentile(e,75):6.0f}  p90 {np.percentile(e,90):6.0f} km | <=100 km {np.mean(e<=100):5.1%}  <=500 km {np.mean(e<=500):5.1%}  <=1000 km {np.mean(e<=1000):5.1%}'

def vm_prior(ip):
    """-> rtt vector over VMs (nan = no answer)"""
    return np.array([P[n].get(ip, np.nan) for n in names])
def disk_centre(r):
    """Centre of the intersection of the discs dist(VM_i) <= rtt_i * 100 km (sampled); None if empty."""
    ok = np.isfinite(r); i = np.nanargmin(r); rad = r[i]*100
    d = rad*np.sqrt(rng.random(3000)); b = rng.random(3000)*2*np.pi                      # points in the tightest disc
    la1 = np.radians(vlat[i]); lo1 = np.radians(vlon[i]); ang = d/R
    la = np.arcsin(np.sin(la1)*np.cos(ang)+np.cos(la1)*np.sin(ang)*np.cos(b)); lo = lo1+np.arctan2(np.sin(b)*np.sin(ang)*np.cos(la1), np.cos(ang)-np.sin(la1)*np.sin(la))
    la, lo = np.degrees(la), np.degrees(lo); keep = np.ones(3000, bool)
    for k in np.where(ok)[0]: keep &= hv(la, lo, vlat[k], vlon[k]) <= r[k]*100
    if not keep.any(): return None, 0.0
    x = np.cos(np.radians(la[keep]))*np.cos(np.radians(lo[keep])); y = np.cos(np.radians(la[keep]))*np.sin(np.radians(lo[keep])); z = np.sin(np.radians(la[keep]))
    m = np.array([x.mean(), y.mean(), z.mean()]); m /= np.linalg.norm(m)
    return (math.degrees(math.asin(m[2])), math.degrees(math.atan2(m[1], m[0]))), keep.mean()*math.pi*rad**2

# ---------- Set A
MEAS = set().union(*[set(d) for d in P.values()]) - anyc
A = [p for p in inv.values() if p['ip'] in MEAS and p.get('lat') is not None]
e_nn = []; e_disk = []; e_floor = []; radius = []; inside = []; area = []
prior = {}
for p in A:
    r = vm_prior(p['ip']); i = np.nanargmin(r); dv = hv(p['lat'], p['lon'], vlat, vlon)
    e_nn.append(dv[i]); e_floor.append(dv.min()); radius.append(r[i]*100); inside.append(dv[i] <= r[i]*100)
    c, ar = disk_centre(r); c = c or (vlat[i], vlon[i]); e_disk.append(hv(p['lat'], p['lon'], c[0], c[1])); area.append(ar)
    prior[p['id']] = dict(nn=(vlat[i], vlon[i]), disk=c, rtt=r[i], e_nn=dv[i], e_disk=e_disk[-1])
print(f'SET A: {len(A)} located RIPE probes measured from the VMs (of {len(inv)} in the inventory)')
print('  no prior, no pings            : no estimate (the harness scores this 10,000 km)')
print('  prior: lowest-RTT VM location :', stats(e_nn))
print('  prior: centre of disc overlap :', stats(e_disk))
print('  best possible VM-site pick    :', stats(e_floor), '(distance to the nearest VM)')
print(f'  belief radius (min RTT x 100 km): median {np.median(radius):.0f} km, p25 {np.percentile(radius,25):.0f}, p75 {np.percentile(radius,75):.0f}; truth inside the disc {np.mean(inside):.1%}')
print(f'  area left by all 61 discs: median {np.median(area):,.0f} km2 (a single disc of the median radius is {math.pi*np.median(radius)**2:,.0f} km2)')

# ---------- Set B
c = sqlite3.connect('file:../mesh_campaign/data/state.sqlite?mode=ro', uri=True)
dst_ip = dict(c.execute('select dst_prb, dst_ip from measurements'))
B = [d for d in dst_ip if d in prior and inv[d]['ip'] == dst_ip[d]]
print(f'\nSET B: {len(B)} campaign destinations with both VM prior and RIPE source pings')
KS = [1, 2, 3, 5, 10, 20, 50, 100]
res = collections.defaultdict(list); nsrc = []
Bset = set(B); located = {i for i, p in inv.items() if p.get('lat') is not None}; by = collections.defaultdict(list)
for s_, d_, t_ in c.execute("select src, dst, min_rtt from pairs where status='ok'"):          # one pass over the table
    if d_ in Bset and s_ in located and s_ != d_: by[d_].append((s_, t_))
for d in B:
    rows = by[d]
    if len(rows) < 100: continue
    sl = np.array([inv[s]['lat'] for s, _ in rows]); so = np.array([inv[s]['lon'] for s, _ in rows]); rt = np.array([t for _, t in rows]); nsrc.append(len(rows))
    tl, to = inv[d]['lat'], inv[d]['lon']; es = hv(tl, to, sl, so); pr = prior[d]
    res['oracle, RIPE only (nearest measured source)'].append(es.min())
    res['oracle + prior (better of the two)'].append(min(es.min(), pr['e_disk']))
    res['all RIPE sources, lowest RTT'].append(es[rt.argmin()])
    res['prior only (disc centre)'].append(pr['e_disk']); res['prior only (lowest-RTT VM)'].append(pr['e_nn'])
    dp = hv(pr['disk'][0], pr['disk'][1], sl, so); order = np.argsort(dp)                 # sources nearest the prior estimate
    for k in KS:
        e = []
        for _ in range(5):
            idx = rng.choice(len(rt), k, replace=False); e.append(es[idx[rt[idx].argmin()]])
        res[f'random {k} RIPE pings, lowest RTT'].append(np.mean(e))
        idx = order[:k]; j = idx[rt[idx].argmin()]
        # prior-guided: ping the k sources nearest the prior estimate; keep the prior if it had the lower RTT
        res[f'prior-guided {k} RIPE pings'].append(es[j] if rt[j] < pr['rtt'] else pr['e_disk'])
print(f'  destinations used {len(nsrc)}; RIPE sources per destination: median {np.median(nsrc):.0f}')
for k, v in res.items(): print(f'  {k:46s}', stats(v))
json.dump({k: [float(x) for x in v] for k, v in res.items()}, open('run3/prior_oracle.json', 'w'))
