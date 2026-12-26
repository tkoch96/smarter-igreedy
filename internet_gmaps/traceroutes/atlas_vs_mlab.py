"""Do the M-Lab detour rules hold for a country, or only for the server that was measured?  Each rule of rules_vs_model.py
is checked against the RIPE Atlas anchor-to-anchor paths between the same two countries, with the same detour definition.

usage: python atlas_vs_mlab.py --detours detours_by_network.json --base BASE.pkl --out DIR
Labels, fixed before running:
  not covered         fewer than 5 Atlas paths, or all from one source network
  confirmed           at least half of the Atlas paths detour, most often through the rule's country
  detours elsewhere   at least half detour, most often through another country
  not country-wide    fewer than half detour: the rule may still be true of its own server, Atlas does not test that
clear: the 95% Wilson interval of the detour share excludes one half (paths treated as independent, so it is optimistic).
Atlas has one traceroute per pair of anchors: nothing here says whether its routes are stable.
"""
import argparse
import collections
import json
import multiprocessing as mp
import os

import numpy as np

import eval_extra_paths as E
from detour_days import detour
from rules_vs_model import rules, write_csv

C = collections.Counter
MIN_PATHS, MIN_NETS = 5, 2
VERDICTS = ('confirmed', 'detours elsewhere', 'not country-wide', 'not covered')


def wilson(k, n, z=1.96):
    p = k / n; m = p + z * z / (2 * n); h = z * np.sqrt(p * (1 - p) / n + z * z / (4 * n * n)); d = 1 + z * z / n
    return (m - h) / d, (m + h) / d


def check(paths, hub_cc):
    n = len(paths); det = [p for p in paths if p['hub_cc'] is not None]; hubs = C(p['hub_cc'] for p in det); nets = len({p['src_net'] for p in paths})
    top = max(hubs, key=lambda h: (hubs[h], h == hub_cc)) if hubs else ''
    lo, hi = wilson(len(det), n) if n else (0., 1.)
    v = 'not covered' if n < MIN_PATHS or nets < MIN_NETS else 'not country-wide' if len(det) < .5 * n else 'confirmed' if top == hub_cc else 'detours elsewhere'
    return dict(verdict=v, clear=bool(v != 'not covered' and (lo > .5 or hi < .5)), paths=n, src_nets=nets, detours=len(det), via_rule=hubs[hub_cc], top_hub=top,
                hubs='; '.join('%s %d' % h for h in hubs.most_common(4)), carriers='; '.join('AS%s %d' % c for c in C(p['carrier'] for p in det).most_common(3)))


def _hubs(ix):
    P, same = E.W['P'], range(len(E.W['P'].F)); out = []
    for i in ix:
        d = detour(dict(way=[(int(P.node_place[x]), int(x)) for x in P.path_nodes(i)], rtt=P.rtt[i]), P.F, same, same)
        out.append(d['hub'][1] if d and d['det'] else -1)
    return out


def atlas_paths(P, workers=24):
    """(source country, destination country) -> its anchor-to-anchor paths."""
    _, phys = E.usable(P); sp, _ = E._probes(P); ix = np.flatnonzero(phys & (sp > 0)); E.W['P'] = P
    with mp.get_context('fork').Pool(workers) as pool:
        hub = np.concatenate(pool.map(_hubs, np.array_split(ix, workers * 16), chunksize=1)).astype(int)
    cc = E.place_countries(P.meta['places']); names = P.meta['as_names']; net = lambda n: str(names.get(int(P.node_as[n]), '?')); at = lambda n: cc[P.node_place[n]]
    g = collections.defaultdict(list)
    for i, h in zip(ix, hub):
        s, d = P.src_node[P.src[i]], P.dst_node[P.dst[i]]
        g[at(s), at(d)].append(dict(src=int(P.src[i]), src_net=net(s), dst_net=net(d), hub_cc=at(h) if h >= 0 else None, carrier=net(h) if h >= 0 else None))
    return g


def main():
    ap = argparse.ArgumentParser()
    for x in ('detours', 'base', 'out'):
        ap.add_argument('--' + x, required=True)
    a = ap.parse_args(); R = rules(json.load(open(a.detours))); G = atlas_paths(E.load_base(a.base)); rows = []
    for r in R:
        by = C()
        for (_, cc), c in r['_cities'].items():
            by[cc] += c
        hub = by.most_common(1)[0][0]; at = G.get((r['src_cc'], r['dst_cc']), [])
        own = lambda k, asn: check([p for p in at if p[k] == str(asn)], hub)
        c, s = own('dst_net', r['client_as']), own('src_net', r['server_as'])
        rows.append(dict({k: r[k] for k in ('src_cc', 'dst_cc', 'client_as', 'client', 'server_as', 'server', 'carrier', 'carrier_name', 'cities', 'traces')}, hub_cc=hub,
                         domestic=r['src_cc'] == r['dst_cc'], **{'atlas_' + k: v for k, v in check(at, hub).items()}, same_client_paths=c['paths'], same_client_via=c['via_rule'],
                         same_client_detours=c['detours'], same_server_paths=s['paths'], same_server_via=s['via_rule'], same_server_detours=s['detours']))
    write_csv(os.path.join(a.out, 'rules_atlas_check.csv'), rows)
    pairs = collections.defaultdict(list)
    for r in rows:
        pairs[r['src_cc'], r['dst_cc'], r['hub_cc']].append(r)
    keep = ('verdict', 'clear', 'paths', 'src_nets', 'detours', 'via_rule', 'top_hub', 'hubs', 'carriers')
    T = [dict(src_cc=k[0], dst_cc=k[1], hub_cc=k[2], rules=len(v), server_nets=len({r['server_as'] for r in v}), **{x: v[0]['atlas_' + x] for x in keep}) for k, v in pairs.items()]
    T.sort(key=lambda t: (VERDICTS.index(t['verdict']), -t['rules'])); write_csv(os.path.join(a.out, 'routes_atlas_check.csv'), T)
    for label, X, v in (('rules', rows, 'atlas_verdict'), ('routes (country pair + detour country)', T, 'verdict')):
        for part, m in (('all', None), ('between two countries', False), ('within one country', True)):
            Y = [x for x in X if m is None or (x['src_cc'] == x['dst_cc']) == m]; n = C(x[v] for x in Y)
            print('%-40s %-22s %3d: %s' % (label, part, len(Y), ', '.join('%s %d' % (k, n[k]) for k in VERDICTS)))
    B = [check(v, None) for k, v in G.items() if k[0] != k[1]]; B = [b for b in B if b['verdict'] != 'not covered']
    t = [x for x in T if x['verdict'] != 'not covered' and x['src_cc'] != x['dst_cc']]; u = {(x['src_cc'], x['dst_cc']): x['detours'] >= .5 * x['paths'] for x in t}
    print('for scale: Atlas mostly detours on %.0f%% of all %d covered pairs of two countries, and on %d of the %d covered pairs with an M-Lab rule' % (
        100 * np.mean([b['detours'] >= .5 * b['paths'] for b in B]), len(B), sum(u.values()), len(u)))
    print('rules whose own client network has Atlas paths from that country: %d; whose own server network does: %d' % (sum(r['same_client_paths'] > 0 for r in rows), sum(r['same_server_paths'] > 0 for r in rows)))
    for r in rows:
        if r['same_client_paths'] or r['same_server_paths']:
            print('   %(src_cc)s>%(dst_cc)s via %(hub_cc)s  client AS%(client_as)s: %(same_client_detours)d of %(same_client_paths)d detour, %(same_client_via)d via the same country | server AS%(server_as)s: %(same_server_detours)d of %(same_server_paths)d, %(same_server_via)d' % r)
    print()
    for x in T:
        print('  %(verdict)-18s %(src_cc)s>%(dst_cc)s via %(hub_cc)s  %(rules)2d rules, %(server_nets)d server nets | Atlas %(paths)3d paths from %(src_nets)2d nets, %(detours)3d detour, %(via_rule)3d via rule country | %(hubs)s | %(carriers)s | clear %(clear)s' % x)


if __name__ == '__main__':
    main()
