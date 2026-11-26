"""Mine routing regularities from the mapped anchor traceroutes.

  1. country-pair rules: pairs of countries whose traffic consistently detours through
     the same third country (the 'examples' corpus: rules_country_pairs.csv)
  2. region-level hubs and domestic paths that leave the country
  3. what predicts the detour hub: source network, destination network, or the countries
  4. cables the fiber model routes over but observed traffic never corroborates
     (cables.csv) -- candidates for 'exists in the data set, off limits in practice'

A trace has a DETOUR when its farthest-out-of-the-way city W adds, on the fiber floor,
1.3*(floor(src,W)+floor(W,dst)-floor(src,dst)) > 20 ms and > 30% of the direct floor.
Open floors, symmetric routing assumed.   usage: python mine_rules.py DATA_DIR
"""
import sys, os, json, gzip, glob, csv, collections
import numpy as np
from scipy.sparse import csr_matrix
from scipy.sparse.csgraph import dijkstra
HERE = os.path.dirname(os.path.abspath(__file__)); IGM = os.path.dirname(HERE)
sys.path.insert(0, IGM); sys.path.insert(0, os.path.dirname(IGM))
SLACK = 1.3
C = collections.Counter


def region(lat, lon):
    if lon < -30:
        return 'N America' if lat > 13 else 'Latin America'
    if 12 < lat <= 42 and 34 <= lon < 63:
        return 'Middle East'
    if lat <= 37 and -20 <= lon < 52:
        return 'Africa'
    if lat > 35 and lon < 45:
        return 'Europe'
    if lat < -10 and lon > 105 or lon > 150 and lat < 0:
        return 'Oceania'
    if lat > 45 and 45 <= lon:
        return 'Russia/C Asia'
    return 'Asia'


def main():
    D = os.path.abspath(sys.argv[1])
    anchors = {x['probe']: x for x in json.load(open(D + '/anchors.json')) if x.get('geometry')}
    pts, pid, pname = [], {}, []

    def P(lat, lon, name, cc):
        k = (round(lat, 3), round(lon, 3))
        if k not in pid:
            pid[k] = len(pts); pts.append(k); pname.append((name, cc))
        return pid[k]
    T = []
    for line in gzip.open(D + '/paths.jsonl.gz', 'rt'):
        r = json.loads(line)
        s, d = anchors[r['src']], anchors[r['dst']]
        way = [(P(s['geometry']['coordinates'][1], s['geometry']['coordinates'][0], s['city'], s['country']), 0.0)]
        for h in r['hops']:
            if h is None or h['lat'] is None or not h.get('keep'):
                continue
            p = P(h['lat'], h['lon'], h['city'], h['cc'])
            if p != way[-1][0]:
                way.append((p, h['rtt']))
        p = P(d['geometry']['coordinates'][1], d['geometry']['coordinates'][0], d['city'], d['country'])
        if p != way[-1][0]:
            way.append((p, r['rtt']))
        T.append((r['src'], r['dst'], r['rtt'], way))
    lat = np.array([p[0] for p in pts]); lon = np.array([p[1] for p in pts]); n_p = len(pts)
    print('traceroutes %d, places %d' % (len(T), n_p), flush=True)

    import geo
    from fiber_graph import FiberGraph
    from floor_query import FloorEstimator, DEFAULT_LASTMILE_KM_MAX as LM, DEFAULT_DIRECT_KM_MAX as DM
    os.chdir(IGM)
    z = np.load(sorted(glob.glob('data/graph_*.npz'))[-1])
    graph = FiberGraph(z['node_lat'], z['node_lon'], z['edge_src'], z['edge_dst'], z['edge_rtt_ms'],
                       edge_feature=z['edge_feature'], feature_names=tuple(z['feature_names']))
    cache = D + '/floor_%d.npy' % n_p
    if os.path.exists(cache):
        F = np.load(cache)
    else:
        F = FloorEstimator(graph, lat, lon).floor_many_ms(lat, lon).astype(np.float32); np.save(cache, F)
    F = np.minimum(F, F.T)

    # ---- per-trace detour
    rows = []
    for src, dst, rtt, way in T:
        a, b = way[0][0], way[-1][0]
        direct = float(F[a, b])
        if not np.isfinite(direct) or direct <= 0:
            continue
        via = float(sum(F[way[i][0], way[i + 1][0]] for i in range(len(way) - 1)))
        if not np.isfinite(via) or via > rtt + 2:
            continue
        hub, extra = None, 0.0
        for p, _ in way[1:-1]:
            e = float(F[a, p] + F[p, b] - direct)
            if e > extra:
                hub, extra = p, e
        det = hub is not None and SLACK * extra > 20 and extra > 0.3 * direct
        rows.append(dict(src=src, dst=dst, rtt=rtt, direct=direct, via=via, way=way, det=det, hub=hub if det else None,
                         extra=extra, short=rtt - SLACK * direct))
    A = lambda p: anchors[p]
    n = len(rows); nd = sum(r['det'] for r in rows)
    print('usable traces %d; with a detour %d (%.0f%%)' % (n, nd, 100 * nd / n))
    sh = np.array([r['short'] for r in rows]); dt = np.array([r['det'] for r in rows])
    print('model shortfall, median: detour traces %.0f ms, others %.0f ms; detour traces hold %.0f%% of all shortfall above 30 ms' % (
        np.median(sh[dt]), np.median(sh[~dt]), 100 * sh[dt & (sh > 30)].sum() / sh[sh > 30].sum()))

    # ---- 1. country-pair rules
    G = collections.defaultdict(list)
    for r in rows:
        G[(A(r['src'])['country'], A(r['dst'])['country'])].append(r)
    rules = []
    for (sc, dc), rs in G.items():
        srcs = {r['src'] for r in rs}; sas = {A(r['src'])['as_v4'] for r in rs}
        if len(rs) < 6 or len(sas) < 2:
            continue
        hubs = C(pname[r['hub']][1] for r in rs if r['det'] and pname[r['hub']][1] not in (sc, dc))
        if not hubs:
            continue
        hc, k = hubs.most_common(1)[0]
        cities = C(pname[r['hub']][0] for r in rs if r['det'] and pname[r['hub']][1] == hc).most_common(2)
        rules.append(dict(src_cc=sc, dst_cc=dc, traces=len(rs), src_networks=len(sas),
                          dst_networks=len({A(r['dst'])['as_v4'] for r in rs}),
                          hub_cc=hc, share=k / len(rs), hub_cities='/'.join(c for c, _ in cities),
                          med_rtt=float(np.median([r['rtt'] for r in rs])),
                          med_model=float(np.median([SLACK * r['direct'] for r in rs])),
                          med_shortfall=float(np.median([r['short'] for r in rs]))))
    strong = sorted([x for x in rules if x['share'] >= 0.6], key=lambda x: -x['med_shortfall'] * min(x['traces'], 50))
    with open(D + '/rules_country_pairs.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rules[0])); w.writeheader()
        for x in sorted(rules, key=lambda x: -x['share']):
            w.writerow({k: (round(v, 2) if isinstance(v, float) else v) for k, v in x.items()})
    print('\n== 1. country pairs with >=6 traces from >=2 source networks: %d; of those, >=60%% of traces detour '
          'through the SAME third country: %d' % (sum(1 for (k, rs) in G.items() if len(rs) >= 6), len(strong)))
    print('%-5s %-5s %6s %5s %-4s %6s  %-34s %8s %8s' % ('from', 'to', 'traces', 'nets', 'via', 'share', 'hub cities', 'rtt', 'model'))
    for x in strong[:45]:
        print('%-5s %-5s %6d %5d %-4s %5.0f%%  %-34s %8.0f %8.0f' % (x['src_cc'], x['dst_cc'], x['traces'], x['src_networks'],
              x['hub_cc'], 100 * x['share'], x['hub_cities'][:34], x['med_rtt'], x['med_model']))
    print('\nhub countries across the strong rules:', C(x['hub_cc'] for x in strong).most_common(15))

    # ---- 2. regions and domestic
    reg = lambda p: region(lat[p], lon[p])
    RG = collections.defaultdict(list)
    for r in rows:
        RG[(reg(r['way'][0][0]), reg(r['way'][-1][0]))].append(r)
    print('\n== 2. region pairs: share of traces that detour, and where through')
    for (ra, rb), rs in sorted(RG.items(), key=lambda kv: -len(kv[1])):
        if len(rs) < 300:
            continue
        ds = [r for r in rs if r['det']]
        hubs = C(pname[r['hub']][0] for r in ds).most_common(4)
        out = C(reg(r['hub']) for r in ds if reg(r['hub']) not in (ra, rb))
        print('%-14s -> %-14s %7d traces, detour %3.0f%%, via a third region %3.0f%% %s | top hubs: %s' % (
            ra, rb, len(rs), 100 * len(ds) / len(rs), 100 * sum(out.values()) / len(rs),
            ('(' + out.most_common(1)[0][0] + ')') if out else '', ', '.join('%s %d' % h for h in hubs)))
    dom = collections.defaultdict(list)
    for r in rows:
        if A(r['src'])['country'] == A(r['dst'])['country']:
            dom[A(r['src'])['country']].append(r)
    print('\ndomestic pairs whose path leaves the country (>=5 traces):')
    for cc, rs in sorted(dom.items(), key=lambda kv: -np.mean([any(pname[p][1] not in (kv[0], None) for p, _ in r['way'][1:-1]) for r in kv[1]])):
        if len(rs) < 5:
            continue
        ab = [r for r in rs if any(pname[p][1] not in (cc, None) for p, _ in r['way'][1:-1])]
        if len(ab) / len(rs) < 0.2:
            break
        print('  %s: %d of %d traces go abroad, mostly via %s; median rtt %.0f ms vs model %.0f' % (
            cc, len(ab), len(rs), C(pname[p][1] for r in ab for p, _ in r['way'][1:-1] if pname[p][1] != cc).most_common(1)[0][0],
            np.median([r['rtt'] for r in ab]), np.median([SLACK * r['direct'] for r in ab])))

    # ---- 3. what predicts the hub (leave-one-out majority vote within a group)
    ds = [r for r in rows if r['det']]
    keys = {'source country + destination country': lambda r: (A(r['src'])['country'], A(r['dst'])['country']),
            'source NETWORK + destination country': lambda r: (A(r['src'])['as_v4'], A(r['dst'])['country']),
            'source country + destination NETWORK': lambda r: (A(r['src'])['country'], A(r['dst'])['as_v4']),
            'source network only': lambda r: A(r['src'])['as_v4'],
            'destination network only': lambda r: A(r['dst'])['as_v4'],
            'source anchor + destination country': lambda r: (r['src'], A(r['dst'])['country']),
            'source country + destination anchor': lambda r: (A(r['src'])['country'], r['dst'])}
    print('\n== 3. predicting the detour hub city of a trace from other traces sharing a key (%d detour traces)' % len(ds))
    for name, kf in keys.items():
        g = collections.defaultdict(C)
        for r in ds:
            g[kf(r)][pname[r['hub']][0]] += 1
        hit = tot = 0
        for r in ds:
            c = g[kf(r)].copy(); h = pname[r['hub']][0]; c[h] -= 1
            if sum(c.values()) == 0:
                continue
            tot += 1; hit += c.most_common(1)[0][0] == h
        print('  %-40s correct %3.0f%%  (covers %3.0f%% of traces)' % (name, 100 * hit / max(tot, 1), 100 * tot / len(ds)))

    # ---- 4. cables: model use vs observed support
    base = graph.csr.tocoo(); N = graph.n_nodes
    ekey = {}
    for u, v, w_, f_ in zip(z['edge_src'], z['edge_dst'], z['edge_rtt_ms'], z['edge_feature']):
        k = (min(u, v), max(u, v))
        if k not in ekey or w_ < ekey[k][0]:
            ekey[k] = (w_, int(f_))
    fn = [str(x) for x in z['feature_names']]
    rng = np.random.default_rng(31415)
    bad = [r for r in rows if r['det'] and r['short'] > 30]
    good = [r for r in rows if not r['det'] and abs(r['short']) < 10 and r['direct'] > 15]
    good = [good[i] for i in rng.choice(len(good), size=min(len(good), 40000), replace=False)]
    if len(bad) > 40000:
        bad = [bad[i] for i in rng.choice(len(bad), size=40000, replace=False)]
    need = collections.defaultdict(list)                       # source point -> [(dest point, tag)]
    for tag, rs in (('bad', bad), ('good', good)):
        for r in rs:
            need[r['way'][0][0]].append((r['way'][-1][0], tag, (A(r['src'])['country'], A(r['dst'])['country'])))
    seen_tr = set()
    for r in rows:                                             # observed city-to-city steps, RTT-consistent with the floor
        w = r['way']
        for i in range(len(w) - 1):
            a, b = w[i][0], w[i + 1][0]
            if (a, b) in seen_tr or (b, a) in seen_tr:
                continue
            f = float(F[a, b]); dr = w[i + 1][1] - w[i][1]
            if np.isfinite(f) and f > 3 and dr <= 2.0 * SLACK * f + 10:
                seen_tr.add((a, b)); need[a].append((b, 'obs', None))
    use = {t: C() for t in ('bad', 'good', 'obs')}; ex = collections.defaultdict(C)
    xyz_nodes_lat, xyz_nodes_lon = graph.node_lat, graph.node_lon
    for si, (a, lst) in enumerate(need.items()):
        km = geo.haversine_km(lat[a], lon[a], xyz_nodes_lat, xyz_nodes_lon)
        ent = np.flatnonzero(km <= LM)
        if len(ent) == 0:
            continue
        aug = csr_matrix((np.concatenate([base.data, geo.rtt_ms(km[ent])]),
                          (np.concatenate([base.row, np.full(len(ent), N)]), np.concatenate([base.col, ent]))), shape=(N + 1, N + 1))
        dist, pred = dijkstra(aug, directed=True, indices=N, return_predecessors=True)
        for b, tag, ccs in lst:
            kmb = geo.haversine_km(lat[b], lon[b], xyz_nodes_lat, xyz_nodes_lon)
            ex_ = np.flatnonzero(kmb <= LM)
            if len(ex_) == 0:
                continue
            tot = dist[ex_] + geo.rtt_ms(kmb[ex_]); j = int(np.argmin(tot))
            dd = float(geo.haversine_km(lat[a], lon[a], lat[b], lon[b]))
            if not np.isfinite(tot[j]) or (dd <= DM and geo.rtt_ms(dd) <= tot[j]):
                continue
            node = int(ex_[j]); cabs = set()
            while pred[node] != N and pred[node] >= 0:
                u = int(pred[node]); cabs.add(ekey[(min(u, node), max(u, node))][1]); node = u
            for c in cabs:
                use[tag][c] += 1
                if tag == 'bad':
                    ex[c][ccs] += 1
        if si % 300 == 0:
            print('  paths from %d/%d places' % (si, len(need)), flush=True)
    print('\n== 4. cables on the model\'s shortest paths.  bad = pairs with a detour and >30 ms shortfall (%d); '
          'good = well-predicted pairs (%d); observed = distinct city-to-city steps seen in traceroutes whose RTT fits the floor (%d)' % (
              len(bad), len(good), len(seen_tr)))
    out = []
    for c in range(len(fn)):
        b, g, o = use['bad'][c], use['good'][c], use['obs'][c]
        out.append(dict(cable=fn[c], bad=b, good=g, observed_steps=o, bad_rate=(b / len(bad)) / max((g + 1) / len(good), 1e-9),
                        examples=' '.join('%s>%s:%d' % (k[0], k[1], v) for k, v in ex[c].most_common(4))))
    with open(D + '/cables.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(out[0])); w.writeheader()
        for x in sorted(out, key=lambda x: -x['bad']):
            w.writerow({k: (round(v, 2) if isinstance(v, float) else v) for k, v in x.items()})
    print('cables in graph %d; on some model path here %d; never on a path corroborated by an observed step: %d' % (
        len(fn), sum(1 for x in out if x['bad'] + x['good'] + x['observed_steps'] > 0),
        sum(1 for x in out if x['bad'] + x['good'] > 0 and x['observed_steps'] == 0)))
    print('\nmodel leans on these in BAD pairs, traffic never corroborates them (observed steps <= 2):')
    print('%-52s %6s %6s %5s  %s' % ('cable', 'bad', 'good', 'obs', 'typical country pairs'))
    for x in sorted([x for x in out if x['observed_steps'] <= 2 and x['bad'] >= 40], key=lambda x: -x['bad'])[:25]:
        print('%-52s %6d %6d %5d  %s' % (x['cable'][:52], x['bad'], x['good'], x['observed_steps'], x['examples']))
    print('\nmost over-represented in BAD vs GOOD pairs (bad >= 200):')
    for x in sorted([x for x in out if x['bad'] >= 200], key=lambda x: -x['bad_rate'])[:20]:
        print('%-52s %6d %6d %5d  x%.0f  %s' % (x['cable'][:52], x['bad'], x['good'], x['observed_steps'], x['bad_rate'], x['examples']))


if __name__ == '__main__':
    main()
