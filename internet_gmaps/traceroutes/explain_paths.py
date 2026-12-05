"""Does the observed route explain where the fiber model is wrong?

For every anchor pair with a traceroute, compare three numbers:
  rtt      measured end-to-end RTT
  direct   fiber floor between the two endpoints (what the model predicts, x1.3)
  via      fiber floor summed along the cities the traceroute actually visited (x1.3)
The share of the model's shortfall (rtt - 1.3*direct) that the observed detour accounts
for is  1.3*(via - direct) / (rtt - 1.3*direct).

Open (no-policy) floors are used. Routing is assumed symmetric: only the forward path
is seen, and it is taken to describe the return path too.

usage: python explain_paths.py DATA_DIR [--examples 12]
"""
import sys, os, json, gzip, glob, argparse, collections
import numpy as np
HERE = os.path.dirname(os.path.abspath(__file__))
IGM = os.path.dirname(HERE)
sys.path.insert(0, IGM); sys.path.insert(0, os.path.dirname(IGM))
SLACK = 1.3


def main():
    ap = argparse.ArgumentParser(); ap.add_argument('data'); ap.add_argument('--examples', type=int, default=12)
    a = ap.parse_args(); a.data = os.path.abspath(a.data)
    sys.path.insert(0, HERE)
    from map_hops import all_anchors
    anchors = {x['probe']: x for x in all_anchors(a.data) if x.get('geometry')}
    pts, pid = [], {}

    def P(lat, lon):
        k = (round(lat, 3), round(lon, 3))
        if k not in pid:
            pid[k] = len(pts); pts.append(k)
        return pid[k]
    paths = []
    for line in gzip.open(a.data + '/paths.jsonl.gz', 'rt'):
        r = json.loads(line)
        s, d = anchors[r['src']], anchors[r['dst']]
        way = [P(s['geometry']['coordinates'][1], s['geometry']['coordinates'][0])]
        names = [s['city']]; ases = [str(s['as_v4'])]
        nh = nl = 0
        for h in r['hops']:
            if h is None:
                continue
            nh += 1
            if h['as'] and h['as'] != ases[-1]:
                ases.append(h['as'])
            if h['lat'] is None or not h.get('keep'):
                continue
            nl += 1
            p = P(h['lat'], h['lon'])
            if p != way[-1]:
                way.append(p); names.append(h['city'])
        p = P(d['geometry']['coordinates'][1], d['geometry']['coordinates'][0])
        if p != way[-1]:
            way.append(p); names.append(d['city'])
        if str(d['as_v4']) != ases[-1]:
            ases.append(str(d['as_v4']))
        paths.append((r['src'], r['dst'], r['rtt'], way, names, ases, nh, nl))
    lat = np.array([p[0] for p in pts]); lon = np.array([p[1] for p in pts])
    print('traceroutes %d, distinct places %d' % (len(paths), len(pts)), flush=True)

    from fiber_graph import FiberGraph
    from floor_query import FloorEstimator
    os.chdir(IGM)
    npz = np.load(sorted(glob.glob('data/graph_*.npz'))[-1])
    graph = FiberGraph(npz['node_lat'], npz['node_lon'], npz['edge_src'], npz['edge_dst'], npz['edge_rtt_ms'],
                       edge_feature=npz['edge_feature'] if 'edge_feature' in npz else None,
                       feature_names=tuple(npz['feature_names']) if 'feature_names' in npz else ())
    # The floor cache is named by place COUNT only; the sidecar pins the actual place list (order matters:
    # indices come from first-seen order in paths.jsonl.gz), so a relabelled path set with the same count
    # can never be served another set's floors.
    cache = a.data + '/floor_%d.npy' % len(pts); side = a.data + '/floor_%d.places.npy' % len(pts)
    P_now = np.array(pts, dtype=np.float64)
    if os.path.exists(cache) and os.path.exists(side) and np.array_equal(np.load(side), P_now):
        F = np.load(cache)
    else:
        F = FloorEstimator(graph, lat, lon).floor_many_ms(lat, lon).astype(np.float32)
        np.save(cache, F); np.save(side, P_now)
    F = np.minimum(F, F.T)
    rows = []
    for src, dst, rtt, way, names, ases, nh, nl in paths:
        direct = float(F[way[0], way[-1]])
        via = float(sum(F[way[i], way[i + 1]] for i in range(len(way) - 1)))
        if not np.isfinite(direct) or not np.isfinite(via) or direct <= 0:
            continue
        rows.append((rtt, direct, via, len(way) - 2, nh, nl, src, dst, names, ases))
    rtt = np.array([r[0] for r in rows]); direct = np.array([r[1] for r in rows]); via = np.array([r[2] for r in rows])
    nmid = np.array([r[3] for r in rows])
    imposs = via > rtt + 2
    print('pairs with floors: %d; path through the mapped cities is physically impossible (via > rtt) for %.1f%% '
          '-> a hop location is wrong; those are excluded below' % (len(rows), 100 * imposs.mean()))
    ok = ~imposs
    short = rtt - SLACK * direct
    gain = SLACK * (via - direct)
    print('\nmodel shortfall = rtt - 1.3*direct floor;  explained = 1.3*(via - direct)')
    print('%-22s %8s %10s %10s %12s %12s' % ('shortfall (ms)', 'pairs', 'med rtt', 'med direct', 'med explained', 'share expl.'))
    for lo, hi in ((-1e9, 5), (5, 15), (15, 30), (30, 60), (60, 120), (120, 1e9)):
        m = ok & (short >= lo) & (short < hi)
        if m.sum() < 5:
            continue
        sh = np.clip(gain[m] / np.maximum(short[m], 1e-9), 0, 1) if lo >= 5 else np.array([np.nan])
        print('%-22s %8d %10.1f %10.1f %12.1f %12s' % (
            '%s to %s' % ('<' if lo < -1e8 else '%g' % lo, '+' if hi > 1e8 else '%g' % hi), m.sum(),
            np.median(rtt[m]), np.median(SLACK * direct[m]), np.median(gain[m]),
            '' if lo < 5 else '%.0f%%' % (100 * np.median(sh))))
    m = ok
    print('\nall usable pairs: robust spread of the error  rtt - 1.3*direct: %.1f ms   rtt - 1.3*via: %.1f ms' % (
        1.4826 * np.median(np.abs(short[m] - np.median(short[m]))),
        1.4826 * np.median(np.abs((rtt - SLACK * via)[m] - np.median((rtt - SLACK * via)[m])))))
    print('median |error|: direct %.1f ms, via %.1f ms' % (np.median(np.abs(short[m])), np.median(np.abs((rtt - SLACK * via)[m]))))

    # worked examples: big shortfall, mostly explained, each from a different source/destination country pair
    frac = np.array([r[5] / max(r[4], 1) for r in rows])
    cand = np.flatnonzero(ok & (short > 40) & (np.abs(rtt - SLACK * via) < 0.15 * rtt) & (nmid >= 2) & (frac >= 0.6))
    cand = cand[np.argsort(-(gain[cand]))]
    seen, shown = set(), 0
    print('\nexamples (largest detours the traceroute explains):')
    for i in cand:
        r = rows[i]
        key = (r[8][0], r[8][-1])
        cc = (anchors[r[6]]['country'], anchors[r[7]]['country'])
        if key in seen or cc in seen:
            continue
        seen.add(key); seen.add(cc); shown += 1
        print('\n%s (%s, AS%s) -> %s (%s, AS%s)   probes %d -> %d' % (
            r[8][0], cc[0], anchors[r[6]]['as_v4'], r[8][-1], cc[1], anchors[r[7]]['as_v4'], r[6], r[7]))
        print('  measured %.0f ms | model 1.3 x direct floor %.0f ms | 1.3 x floor along observed cities %.0f ms' % (
            r[0], SLACK * r[1], SLACK * r[2]))
        print('  cities: ' + ' > '.join(str(x) for x in r[8]))
        print('  networks: ' + ' > '.join('AS' + x for x in r[9]) + '   (%d of %d hops located and RTT-consistent)' % (r[5], r[4]))
        if shown >= a.examples:
            break
    json.dump([{'src': r[6], 'dst': r[7], 'rtt': r[0], 'direct': r[1], 'via': r[2], 'cities': r[8], 'ases': r[9]}
               for r, k in zip(rows, ok) if k], gzip.open(a.data + '/explained.json.gz', 'wt'))


if __name__ == '__main__':
    main()
