"""Detour rules per destination NETWORK, under the country-pair rules of mine_rules.py.

A country-pair rule ("PK -> IN goes through Singapore") averages over every network in the
destination country. This splits each country pair by the destination AS and reports, per AS,
how often its traces detour, through which city, and which network's routers carry the detour
there (the "carrier": the AS of the hop placed at the hub city).

Same detour definition as mine_rules.py (farthest-out-of-the-way city W adds, on the fiber floor,
1.3 x (floor(src,W) + floor(W,dst) - floor(src,dst)) > 20 ms and > 30% of the direct floor), and
the same place indexing, so it reuses mine_rules' cached DATA_DIR/floor_<n>.npy -- run
mine_rules.py on DATA_DIR first.

usage: python as_rules.py DATA_DIR [--min-traces 5] [--pairs PK:IN CO:VE ...]
  -> DATA_DIR/rules_as.csv, and a per-pair breakdown on stdout
"""
import sys, os, json, gzip, csv, argparse, collections
import numpy as np

SLACK = 1.3
C = collections.Counter


def load(D):
    """mine_rules' load loop, verbatim in its indexing, plus the AS of each way point."""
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
        way = [(P(s['geometry']['coordinates'][1], s['geometry']['coordinates'][0], s['city'], s['country']), 0.0, None)]
        for h in r['hops']:
            if h is None or h['lat'] is None or not h.get('keep'):
                continue
            p = P(h['lat'], h['lon'], h['city'], h['cc'])
            if p != way[-1][0]:
                way.append((p, h['rtt'], h.get('as')))
        p = P(d['geometry']['coordinates'][1], d['geometry']['coordinates'][0], d['city'], d['country'])
        if p != way[-1][0]:
            way.append((p, r['rtt'], None))
        T.append((r['src'], r['dst'], r['rtt'], way))
    return anchors, pts, pname, T


def detours(T, F):
    rows = []
    for src, dst, rtt, way in T:
        a, b = way[0][0], way[-1][0]
        direct = float(F[a, b])
        if not np.isfinite(direct) or direct <= 0:
            continue
        via = float(sum(F[way[i][0], way[i + 1][0]] for i in range(len(way) - 1)))
        if not np.isfinite(via) or via > rtt + 2:
            continue
        hub, extra, hub_as = None, 0.0, None
        for p, _, asn in way[1:-1]:
            e = float(F[a, p] + F[p, b] - direct)
            if np.isfinite(e) and e > extra:      # a place with no floor from the source is not a hub
                hub, extra, hub_as = p, e, asn
        det = hub is not None and SLACK * extra > 20 and extra > 0.3 * direct
        rows.append(dict(src=src, dst=dst, rtt=rtt, model=SLACK * direct, det=det,
                         hub=hub if det else None, hub_as=hub_as if det else None))
    return rows


def summarize(rs, pname):
    det = [r for r in rs if r['det']]
    hubs = C('%s, %s' % ((pname[r['hub']][0] or '?').split('-')[0], pname[r['hub']][1] or '?') for r in det)
    carriers = C(r['hub_as'] for r in det if r['hub_as'] is not None)
    top = hubs.most_common(1)[0] if hubs else (None, 0)
    return dict(traces=len(rs), detour_share=len(det) / len(rs), top_hub=top[0],
                top_hub_share=top[1] / len(rs), carrier=carriers.most_common(1)[0][0] if carriers else None,
                med_rtt=float(np.median([r['rtt'] for r in rs])), med_model=float(np.median([r['model'] for r in rs])))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('data'); ap.add_argument('--min-traces', type=int, default=5)
    ap.add_argument('--pairs', nargs='*', default=[])
    a = ap.parse_args()
    D = os.path.abspath(a.data)
    anchors, pts, pname, T = load(D)
    fn = D + '/floor_%d.npy' % len(pts)
    if not os.path.exists(fn):
        sys.exit('%s missing: run mine_rules.py %s first' % (fn, D))
    F = np.load(fn, mmap_mode='r')
    F = np.minimum(F, F.T)
    rows = detours(T, F)
    A = lambda p: anchors[p]
    by_pair = collections.defaultdict(list)
    for r in rows:
        by_pair[(A(r['src'])['country'], A(r['dst'])['country'])].append(r)

    out, split_pairs, hetero = [], 0, C()
    for (sc, dc), rs in sorted(by_pair.items(), key=lambda kv: -len(kv[1])):
        if len(rs) < a.min_traces:
            continue
        cp = summarize(rs, pname)
        by_as = collections.defaultdict(list)
        for r in rs:
            by_as[A(r['dst'])['as_v4']].append(r)
        ases = []
        for asn, ars in by_as.items():
            if len(ars) < a.min_traces:
                continue
            s = summarize(ars, pname)
            s.update(src_cc=sc, dst_cc=dc, dst_as=asn, pair_detour_share=cp['detour_share'], pair_top_hub=cp['top_hub'])
            ases.append(s); out.append(s)
        if len(ases) >= 2:
            split_pairs += 1
            sh = [s['detour_share'] for s in ases]
            # does the per-AS answer disagree with the pair-level one?  (detours mostly vs mostly not)
            mostly = [x >= 0.5 for x in sh]
            hetero['pairs_with_2plus_ases'] += 1
            hetero['pairs_where_ases_disagree'] += (any(mostly) and not all(mostly))
            hetero['pairs_where_detouring_ases_use_different_hubs'] += len({s['top_hub'] for s in ases if s['detour_share'] >= 0.5}) >= 2

    with open(D + '/rules_as.csv', 'w', newline='') as f:
        cols = ['src_cc', 'dst_cc', 'dst_as', 'traces', 'detour_share', 'top_hub', 'top_hub_share', 'carrier',
                'med_rtt', 'med_model', 'pair_detour_share', 'pair_top_hub']
        w = csv.DictWriter(f, fieldnames=cols); w.writeheader()
        for s in out:
            w.writerow({k: (round(s[k], 3) if isinstance(s[k], float) else s[k]) for k in cols})

    print('traces %d usable %d; AS-level groups (>= %d traces) %d' % (len(T), len(rows), a.min_traces, len(out)))
    print('country pairs with >= 2 such destination networks: %d; networks disagree on detour-or-not: %d; '
          'detouring networks use different hub cities: %d' % (
              hetero['pairs_with_2plus_ases'], hetero['pairs_where_ases_disagree'],
              hetero['pairs_where_detouring_ases_use_different_hubs']))
    pairs = [tuple(p.upper().split(':')) for p in a.pairs] or \
        [k for k, rs in sorted(by_pair.items(), key=lambda kv: -len(kv[1]))
         if sum(s['src_cc'] == k[0] and s['dst_cc'] == k[1] for s in out) >= 2][:8]
    for sc, dc in pairs:
        rs = by_pair.get((sc, dc))
        if not rs:
            continue
        cp = summarize(rs, pname)
        print('\n%s -> %s  %d traces, %.0f%% detour, mostly via %s (country level)' % (
            sc, dc, cp['traces'], 100 * cp['detour_share'], cp['top_hub']))
        print('   %-9s %6s %7s  %-24s %8s %8s %8s' % ('dest AS', 'traces', 'detour', 'via (share of traces)', 'carrier', 'rtt', 'model'))
        for s in sorted((s for s in out if s['src_cc'] == sc and s['dst_cc'] == dc), key=lambda s: -s['traces'])[:10]:
            via = '%s (%.0f%%)' % (s['top_hub'], 100 * s['top_hub_share']) if s['top_hub'] else '-'
            print('   AS%-7s %6d %6.0f%%  %-24s %8s %8.0f %8.0f' % (
                s['dst_as'], s['traces'], 100 * s['detour_share'], via[:24], 'AS%s' % s['carrier'] if s['carrier'] else '-',
                s['med_rtt'], s['med_model']))


if __name__ == '__main__':
    main()
