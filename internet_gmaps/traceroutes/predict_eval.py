"""If the routing knowledge in the traceroutes were built into the model, how far would
the model's RTT error fall?  Held-out evaluation on the anchor mesh.

Predictors of rtt (all x1.3, open floors):
  direct          fiber floor between the endpoints (today's model, no policy)
  country rule    if most OTHER traces between the two countries (different destination
                  anchor) detour via one hub city, route via that hub; else direct
  dest rule       same, keyed on (source country, destination anchor), learned from OTHER
                  source anchors -- the 'few traceroutes per destination' design
  dest rule k=2   as above but using only 2 random other sources per (country, destination)
  own route       floor along the cities of the pair's own traceroute (upper bound for
                  city-level knowledge; not a prediction)
Errors are reported raw and after removing one offset per source and per destination.

usage: python predict_eval.py DATA_DIR
"""
import sys, os, json, gzip, glob, collections
import numpy as np
HERE = os.path.dirname(os.path.abspath(__file__)); IGM = os.path.dirname(HERE)
sys.path.insert(0, IGM); sys.path.insert(0, os.path.dirname(IGM))
SLACK = 1.3
C = collections.Counter


def load(D):
    D = os.path.abspath(D)
    anchors = {x['probe']: x for x in json.load(open(D + '/anchors.json')) if x.get('geometry')}
    pts, pid, pname = [], {}, []

    def P(lat, lon, name):
        k = (round(lat, 3), round(lon, 3))
        if k not in pid:
            pid[k] = len(pts); pts.append(k); pname.append(name)
        return pid[k]
    T = []
    for line in gzip.open(D + '/paths.jsonl.gz', 'rt'):
        r = json.loads(line)
        s, d = anchors[r['src']], anchors[r['dst']]
        way = [P(s['geometry']['coordinates'][1], s['geometry']['coordinates'][0], s['city'])]
        for h in r['hops']:
            if h is None or h['lat'] is None or not h.get('keep'):
                continue
            p = P(h['lat'], h['lon'], h['city'])
            if p != way[-1]:
                way.append(p)
        p = P(d['geometry']['coordinates'][1], d['geometry']['coordinates'][0], d['city'])
        if p != way[-1]:
            way.append(p)
        T.append((r['src'], r['dst'], r['rtt'], way))
    lat = np.array([p[0] for p in pts]); lon = np.array([p[1] for p in pts])
    from fiber_graph import FiberGraph
    from floor_query import FloorEstimator
    os.chdir(IGM)
    z = np.load(sorted(glob.glob('data/graph_*.npz'))[-1])
    graph = FiberGraph(z['node_lat'], z['node_lon'], z['edge_src'], z['edge_dst'], z['edge_rtt_ms'],
                       edge_feature=z['edge_feature'], feature_names=tuple(z['feature_names']))
    cache = D + '/floor_%d.npy' % len(pts)
    if os.path.exists(cache):
        F = np.load(cache)
    else:
        F = FloorEstimator(graph, lat, lon).floor_many_ms(lat, lon).astype(np.float32); np.save(cache, F)
    F = np.minimum(F, F.T)

    src, dst, rtt, direct, via, hub, a_, b_ = [], [], [], [], [], [], [], []
    for s, d, r, way in T:
        a, b = way[0], way[-1]; dr = float(F[a, b])
        if not np.isfinite(dr) or dr <= 0:
            continue
        v = float(sum(F[way[i], way[i + 1]] for i in range(len(way) - 1)))
        if not np.isfinite(v) or v > r + 2:
            continue
        h, extra = -1, 0.0
        for p in way[1:-1]:
            e = float(F[a, p] + F[p, b] - dr)
            if e > extra:
                h, extra = p, e
        if not (SLACK * extra > 20 and extra > 0.3 * dr):
            h = -1
        src.append(s); dst.append(d); rtt.append(r); direct.append(dr); via.append(v); hub.append(h); a_.append(a); b_.append(b)
    src, dst, rtt, direct, via, hub, a_, b_ = map(np.array, (src, dst, rtt, direct, via, hub, a_, b_))
    return dict(src=src, dst=dst, rtt=rtt, direct=direct, via=via, hub=hub, a=a_, b=b_, F=F, lat=lat, lon=lon, anchors=anchors, pname=pname)


def main():
    L = load(sys.argv[1]); src, dst, rtt, direct, via, hub, a_, b_, F, anchors = (L[k] for k in ('src', 'dst', 'rtt', 'direct', 'via', 'hub', 'a', 'b', 'F', 'anchors'))
    n = len(rtt); scc = np.array([anchors[s]['country'] for s in src]); dcc = np.array([anchors[d]['country'] for d in dst])
    print('pairs %d, with a detour %.1f%%' % (n, 100 * (hub >= 0).mean()), flush=True)

    def rule_pred(keyf, exclf, k=None, seed=0):
        """majority hub among traces sharing key but not the excluded id; hub -1 = no detour"""
        g = collections.defaultdict(lambda: collections.defaultdict(list))   # key -> excl id -> [hub]
        for i in range(n):
            g[keyf(i)][exclf(i)].append(hub[i])
        rng = np.random.default_rng(seed)
        pred = direct.copy(); cover = np.zeros(n, bool); fired = np.zeros(n, bool)
        for i in range(n):
            grp = g[keyf(i)]; me = exclf(i)
            others = [x for e, hs in grp.items() if e != me for x in hs]
            if not others:
                continue
            if k is not None and len(others) > k:
                others = list(rng.choice(others, size=k, replace=False))
            cover[i] = True
            h, c = C(others).most_common(1)[0]
            if h >= 0 and c / len(others) >= 0.5:
                pred[i] = F[a_[i], h] + F[h, b_[i]]; fired[i] = True
        return pred, cover, fired

    def offsets(e):
        e = e.copy()
        for _ in range(6):
            for ids in (src, dst):
                o = np.argsort(ids, kind='stable'); ids_s = ids[o]; es = e[o]
                cut = np.flatnonzero(np.diff(ids_s)) + 1
                for seg in np.split(np.arange(n), cut):
                    es[seg] -= np.median(es[seg])
                e[o] = es
        return e
    spread = lambda e: 1.4826 * np.median(np.abs(e - np.median(e)))
    det = hub >= 0
    preds = {'direct (today, no policy)': (direct, None, None)}
    p, c, f = rule_pred(lambda i: (scc[i], dcc[i]), lambda i: dst[i]); preds['country rule (held-out destination)'] = (p, c, f)
    p, c, f = rule_pred(lambda i: (scc[i], dst[i]), lambda i: src[i]); preds['dest rule (held-out source)'] = (p, c, f)
    p, c, f = rule_pred(lambda i: (scc[i], dst[i]), lambda i: src[i], k=2); preds['dest rule, 2 traces per (country, dest)'] = (p, c, f)
    preds['own route (upper bound)'] = (via, None, None)
    print('\n%-42s %9s %9s %9s %9s | %9s %9s | %7s %7s' % ('error = rtt - 1.3 x prediction (ms)', 'med|e|', 'mean|e|', 'P90|e|', 'spread',
          'spread*', 'mean|e|*', 'covers', 'fires'))
    for name, (p, c, f) in preds.items():
        e = rtt - SLACK * p; eo = offsets(e)
        print('%-42s %9.1f %9.1f %9.1f %9.1f | %9.1f %9.1f | %6s %6s' % (name, np.median(np.abs(e)), np.abs(e).mean(), np.percentile(np.abs(e), 90),
              spread(e), spread(eo), np.abs(eo).mean(), '' if c is None else '%.0f%%' % (100 * c.mean()), '' if f is None else '%.1f%%' % (100 * f.mean())))
    print('(* after removing one offset per source anchor and one per destination anchor)')
    print('\nsame, only on the %d detour pairs:' % det.sum())
    for name, (p, c, f) in preds.items():
        e = (rtt - SLACK * p)[det]
        print('%-42s med|e| %7.1f  mean|e| %7.1f  P90|e| %7.1f' % (name, np.median(np.abs(e)), np.abs(e).mean(), np.percentile(np.abs(e), 90)))
    print('\nand on the %d pairs without one:' % (~det).sum())
    for name, (p, c, f) in preds.items():
        e = (rtt - SLACK * p)[~det]
        print('%-42s med|e| %7.1f  mean|e| %7.1f  P90|e| %7.1f' % (name, np.median(np.abs(e)), np.abs(e).mean(), np.percentile(np.abs(e), 90)))


if __name__ == '__main__':
    main()
