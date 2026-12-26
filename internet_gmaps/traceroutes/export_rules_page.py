"""Data files of the rules explorer page: every rule of rules_vs_model.py with each M-Lab traceroute behind it, and the
RIPE Atlas anchor paths between the same two countries.  No client or router addresses are written.

usage: python export_rules_page.py --detours DIR/detours_by_network.json --base BASE.pkl --atlas-csv rules_atlas_check.csv --out DIR DAY_DIR [DAY_DIR ...]
  -> OUT/rules.json, OUT/traces.json (a record per rule), OUT/atlas.json (a record per country pair), OUT/places.json
Stops if a rule's traces or detours, on any day, differ from detours_by_network.json, or the Atlas counts from the csv.
"""
import argparse
import collections
import csv
import glob
import hashlib
import json
import os

import numpy as np

import eval_extra_paths as E
from atlas_vs_mlab import _hubs
from detour_days import detour, load_day, short_city
from rules_vs_model import rules


class Places:
    def __init__(self):
        self.ix, self.rows = {}, []

    def __call__(self, city, cc, lat, lon):
        k = (city, cc, round(lat, 2), round(lon, 2))
        if k not in self.ix:
            self.ix[k] = len(self.rows); self.rows.append(k)
        return self.ix[k]


def dump(fn, rows):
    with open(fn, 'w') as f:
        f.write('[\n' + ',\n'.join(json.dumps(r, separators=(',', ':'), ensure_ascii=False) for r in rows) + '\n]\n')
    print('%-60s %5d records %7.0f KB' % (fn, len(rows), os.path.getsize(fn) / 1e3))


def mlab(days, folder, R, place):
    """rule number -> its usable traces: [day, detours, position of the detour hop, rtt, direct model, extra, [[place, as, rtt], ...]]"""
    rows, cols = set(), set()
    for T in days.values():
        for t in T:
            w = [x[0] for x in t['way']]; rows.update(w[:-1] if len(w) > 1 else w); cols.update(w)
    rk, ck = sorted(rows), sorted(cols | rows); h = hashlib.sha1(json.dumps([rk, ck]).encode()).hexdigest()[:12]
    F = np.load(glob.glob('%s/floor_rect_%s.npy' % (folder, h))[0], mmap_mode='r'); ri = {k: i for i, k in enumerate(rk)}; ci = {k: i for i, k in enumerate(ck)}
    want = {(r['client_as'], r['server_as'], r['src_cc'], r['dst_cc']): n for n, r in enumerate(R)}; out = collections.defaultdict(list); sites = collections.defaultdict(collections.Counter)
    for d, day in enumerate(days):
        for t in days[day]:
            n = want.get((t['dst_as'], t['server_as'], t['src_cc'], t['dst_cc']))
            r = detour(t, F, ri, ci) if n is not None else None
            if r is None:
                continue
            at = next(i for i, w in enumerate(t['way']) if w is r['hub']) if r['det'] else -1; sites[n][t['site']] += 1
            hops = [[place(short_city(w[3]), w[4], *w[0]), w[2], round(w[1], 1)] for w in t['way']]
            out[n].append([d, int(r['det']), at, round(t['rtt'], 1), round(r['model'], 1), round(r['extra'], 1), hops])
    return out, sites


def atlas(P, pairs, place):
    """country pair -> its usable anchor paths: [source network, destination network, position of the detour hop, rtt, [[place, as], ...]]"""
    import reverse_geocoder as rg
    _, phys = E.usable(P); sp, _ = E._probes(P); cc = E.place_countries(P.meta['places']); names = P.meta['as_names']
    near = [r['name'] for r in rg.search([tuple(p) for p in P.meta['places']], mode=1, verbose=False)]
    net = lambda n: str(names.get(int(P.node_as[n]), '?')); g = collections.defaultdict(list); E.W['P'] = P
    for i in np.flatnonzero(phys & (sp > 0)):
        s, d = P.src_node[P.src[i]], P.dst_node[P.dst[i]]; k = (cc[P.node_place[s]], cc[P.node_place[d]])
        if k not in pairs:
            continue
        h = _hubs([i])[0]; way = [int(x) for x in P.path_nodes(i)]; seq = []
        for x in way:
            p = int(P.node_place[x]); seq.append([place(near[p], cc[p], *map(float, P.meta['places'][p])), net(x)])
        g[k].append([net(s), net(d), way.index(h) if h >= 0 else -1, round(float(P.rtt[i]), 1), seq])
    return g


def main():
    ap = argparse.ArgumentParser(); ap.add_argument('days', nargs='+')
    for x in ('detours', 'base', 'atlas-csv', 'out'):
        ap.add_argument('--' + x, required=True)
    a = ap.parse_args(); os.makedirs(a.out, exist_ok=True); J = json.load(open(a.detours)); R = rules(J); place = Places()
    days = {os.path.basename(d.rstrip('/')).replace('paths_', ''): load_day(d) for d in sorted(a.days)}; assert list(days) == J['days']
    T, sites = mlab(days, os.path.dirname(a.detours), R, place)
    raw = {(n['asn'], r['server_as'], r['src_cc'], r['dst_cc']): r['per_day'] for n in J['networks'] for r in n['routes']}
    for n, r in enumerate(R):
        got = [[sum(t[0] == d for t in T[n]), sum(t[0] == d and t[1] for t in T[n])] for d in range(len(days))]
        r['per_day'] = [list(raw[r['client_as'], r['server_as'], r['src_cc'], r['dst_cc']][d]) for d in days]
        assert got == r['per_day'] and len(T[n]) == r['traces'] and sum(t[1] for t in T[n]) == r['detours'], (n, got, r)
        r['site_names'] = [s for s, _ in sites[n].most_common()]
    A = list(csv.DictReader(open(a.atlas_csv))); assert len(A) == len(R)
    G = atlas(E.load_base(a.base), {(r['src_cc'], r['dst_cc']) for r in R}, place)
    for r, x in zip(R, A):
        assert (str(r['client_as']), str(r['server_as']), r['src_cc'], r['dst_cc']) == (x['client_as'], x['server_as'], x['src_cc'], x['dst_cc'])
        g = G.get((r['src_cc'], r['dst_cc']), []); assert len(g) == int(x['atlas_paths']) and sum(p[2] >= 0 for p in g) == int(x['atlas_detours']), (r, len(g))
        r.update(hub_cc=x['hub_cc'], atlas=x['atlas_verdict'], atlas_clear=x['atlas_clear'] == 'True', atlas_paths=len(g), atlas_nets=int(x['atlas_src_nets']), atlas_detours=int(x['atlas_detours']), atlas_via=int(x['atlas_via_rule']))
    names = {}
    for n in json.load(open(os.path.expanduser('~/data/peeringdb/net.json')))['data']:
        names[str(n['asn'])] = n['name']
    names.update({k: v for k, v in J['carrier_names'].items() if v})
    used = {str(h[1]) for ts in T.values() for t in ts for h in t[6]} | {str(h[1]) for g in G.values() for p in g for h in p[4]} | {p[k] for g in G.values() for p in g for k in (0, 1)}
    dump(a.out + '/rules.json', [{k: v for k, v in r.items() if k[0] != '_'} for r in R])
    dump(a.out + '/traces.json', [T[n] for n in range(len(R))])
    dump(a.out + '/atlas.json', [[*k, v] for k, v in sorted(G.items())])
    dump(a.out + '/places.json', place.rows)
    dump(a.out + '/networks.json', sorted([k, v] for k, v in names.items() if k in used))
    print('all counts match: %d rules, %d M-Lab traces, %d detours; %d Atlas paths on %d country pairs' % (
        len(R), sum(map(len, T.values())), sum(t[1] for v in T.values() for t in v), sum(map(len, G.values())), len(G)))


if __name__ == '__main__':
    main()
