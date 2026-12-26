"""Detours across several days of HERMES M-Lab traceroutes, per (M-Lab server network, client network), on one floor matrix.

mine_rules.py builds an all-pairs fiber-floor matrix over every place (54 min for one day). The
detour test only ever needs floors FROM a source site or a hop place TO any place (sites and hops
are the only places a detour is measured from), so this builds that rectangle instead, once for the
union of all days, split over processes. The detour definition is mine_rules'/as_rules': the
farthest-out-of-the-way city W adds 1.3 x (floor(src,W) + floor(W,dst) - floor(src,dst)) > 20 ms
and > 30% of the direct floor. (mine_rules also takes min(F, F.T); floors here are one-directional
from the row place, a sub-ms difference that can flip only borderline traces.)

usage: python detour_days.py OUT_DIR DAY_DIR [DAY_DIR ...] [--jobs 60] [--min-traces 5]
  DAY_DIR = hermes_paths.py output for one day (named paths_YYYY-MM-DD)
  -> OUT_DIR/floor_rect.npy (cache), stability.txt, detours_by_network.json (for the explorer page)
"""
import sys, os, json, gzip, glob, argparse, collections
import numpy as np
from concurrent.futures import ProcessPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__)); IGM = os.path.dirname(HERE)
SLACK = 1.3
C = collections.Counter


def _floors(args):
    rlat, rlon, clat, clon = args
    sys.path.insert(0, IGM)
    from fiber_graph import FiberGraph
    from floor_query import FloorEstimator
    z = np.load(sorted(glob.glob(os.path.join(IGM, 'data', 'graph_*.npz')))[-1])
    g = FiberGraph(z['node_lat'], z['node_lon'], z['edge_src'], z['edge_dst'], z['edge_rtt_ms'],
                   edge_feature=z['edge_feature'], feature_names=tuple(z['feature_names']))
    return FloorEstimator(g, rlat, rlon).floor_many_ms(clat, clon).T.astype(np.float32)   # (rows, cols)


def floor_rect(rows, cols, jobs):
    rl = np.array([p[0] for p in rows]); ro = np.array([p[1] for p in rows])
    cl = np.array([p[0] for p in cols]); co = np.array([p[1] for p in cols])
    chunks = np.array_split(np.arange(len(rows)), max(1, min(jobs * 4, len(rows))))
    with ProcessPoolExecutor(jobs) as ex:
        parts = list(ex.map(_floors, [(rl[c], ro[c], cl, co) for c in chunks if len(c)]))
    return np.vstack(parts)


def load_day(d):
    anchors = {x['probe']: x for x in json.load(open(d + '/anchors.json'))}
    T = []
    for line in gzip.open(d + '/paths.jsonl.gz', 'rt'):
        r = json.loads(line)
        s, t = anchors[r['src']], anchors[r['dst']]
        way = [((round(s['geometry']['coordinates'][1], 3), round(s['geometry']['coordinates'][0], 3)), 0.0, None,
                s['city'], s['country'])]
        for h in r['hops']:
            if h is None or h['lat'] is None or not h.get('keep'):
                continue
            k = (round(h['lat'], 3), round(h['lon'], 3))
            if k != way[-1][0]:
                way.append((k, h['rtt'], h.get('as'), h['city'], h['cc']))
        k = (round(t['geometry']['coordinates'][1], 3), round(t['geometry']['coordinates'][0], 3))
        if k != way[-1][0]:
            way.append((k, r['rtt'], None, t['city'], t['country']))
        T.append(dict(site=s.get('site', s['as_v4']), server_as=s['as_v4'] if 'site' in s else None,
                      src_cc=s['country'], dst_as=t['as_v4'], dst_name=t.get('as_name') or '', dst_cc=t['country'],
                      dst_city=t['city'], rtt=r['rtt'], way=way))
    return T


def detour(t, F, ri, ci):
    way = t['way']
    a, b = way[0][0], way[-1][0]
    direct = float(F[ri[a], ci[b]])
    if not np.isfinite(direct) or direct <= 0:
        return None
    via = float(sum(F[ri[way[i][0]], ci[way[i + 1][0]]] for i in range(len(way) - 1)))
    if not np.isfinite(via) or via > t['rtt'] + 2:
        return None
    hub, extra = None, 0.0
    for w in way[1:-1]:
        e = float(F[ri[a], ci[w[0]]] + F[ri[w[0]], ci[b]] - direct)
        if np.isfinite(e) and e > extra:        # a hop place with no floor from the source is not a hub
            hub, extra = w, e
    det = hub is not None and SLACK * extra > 20 and extra > 0.3 * direct
    return dict(det=det, hub=hub if det else None, model=SLACK * direct, extra=SLACK * extra if det else 0.0)


def short_city(c):
    return (c or '?').split('-')[0]


def by_carrier(day_detours, dl):
    """The detours of one route (day -> results) per network of the hub router, counted trace by trace, most used first."""
    g = collections.defaultdict(list)
    for d in dl:
        for r in day_detours.get(d, []):
            g[r['hub'][2]].append((d, short_city(r['hub'][3]), r['hub'][4], r['extra']))
    out = []
    for carrier, x in sorted(g.items(), key=lambda kv: -len(kv[1])):
        cities = [[c, cc, {d: sum((e[0], e[1], e[2]) == (d, c, cc) for e in x) for d in dl}] for (c, cc), _ in C((e[1], e[2]) for e in x).most_common()]
        out.append({'carrier': carrier, 'traces': len(x), 'per_day': {d: sum(e[0] == d for e in x) for d in dl},
                    'extra_ms': round(float(np.median([e[3] for e in x])), 1), 'cities': cities})
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('out'); ap.add_argument('days', nargs='+')
    ap.add_argument('--jobs', type=int, default=60); ap.add_argument('--min-traces', type=int, default=5)
    ap.add_argument('--pdb', default=os.path.expanduser('~/data/peeringdb'))
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    days = {os.path.basename(d.rstrip('/')).replace('paths_', ''): load_day(d) for d in sorted(a.days)}
    rows, cols = {}, {}
    for T in days.values():
        for t in T:
            for i, w in enumerate(t['way']):
                if i < len(t['way']) - 1 or len(t['way']) == 1:
                    rows.setdefault(w[0], len(rows))
                cols.setdefault(w[0], len(cols))
    for k in list(rows):
        cols.setdefault(k, len(cols))
    # index places in sorted order, so the same place set gives the same matrix whatever order the
    # export returned rows in; name the cache by a hash of the place lists, so a matrix built for a
    # different place set can never load (keying by shape alone silently misaligned it once)
    rk, ck = sorted(rows), sorted(cols)
    rows = {k: i for i, k in enumerate(rk)}; cols = {k: i for i, k in enumerate(ck)}
    import hashlib
    h = hashlib.sha1(json.dumps([rk, ck]).encode()).hexdigest()[:12]
    print('days %s; traces %s; floor rectangle %d x %d (%s)' % (
        list(days), [len(T) for T in days.values()], len(rows), len(cols), h), flush=True)
    fn = '%s/floor_rect_%s.npy' % (a.out, h)
    if os.path.exists(fn):
        F = np.load(fn, mmap_mode='r')
    else:
        F = floor_rect(rk, ck, a.jobs); np.save(fn, F)
    print('floors ready', flush=True)

    # ---- per day, per (destination AS, source country, destination country): detour share and hubs
    names = {}
    try:
        names = {n['asn']: n['name'] for n in json.load(open(a.pdb + '/net.json'))['data']}
    except OSError:
        pass
    G = collections.defaultdict(lambda: collections.defaultdict(list))     # key -> day -> [result]
    hermes_names = {}
    src_side = C()                                                          # detours whose hub router is the server's network
    for day, T in days.items():
        st = C()
        for t in T:
            r = detour(t, F, rows, cols)
            if r is None:
                continue
            st['usable'] += 1; st['det'] += r['det']
            r.update(t=t)
            hermes_names.setdefault(t['dst_as'], t['dst_name'])
            if r['det'] and t['server_as'] is not None:
                src_side['detours'] += 1; src_side['hub_in_server_as'] += r['hub'][2] == t['server_as']
                src_side['hub_in_client_as'] += r['hub'][2] == t['dst_as']
            G[(t['dst_as'], t['server_as'], t['src_cc'], t['dst_cc'])][day].append(r)
        print('%s: usable %d, detour %.1f%%' % (day, st['usable'], 100 * st['det'] / max(st['usable'], 1)), flush=True)

    # ---- stability: groups with >= min traces on every day
    dl = list(days)
    lines = []
    full = {k: v for k, v in G.items() if all(len(v.get(d, [])) >= a.min_traces for d in dl)}
    share = {k: [np.mean([r['det'] for r in v[d]]) for d in dl] for k, v in full.items()}
    hub = {k: [C(short_city(r['hub'][3]) for r in v[d] if r['det']).most_common(1) for d in dl] for k, v in full.items()}
    if src_side['detours']:
        lines.append('detour traces whose hub router is in the M-Lab server\'s network: %.1f%%; in the client\'s network: %.1f%% '
                     '(of %d detour traces)' % (100 * src_side['hub_in_server_as'] / src_side['detours'],
                                                 100 * src_side['hub_in_client_as'] / src_side['detours'], src_side['detours']))
    lines.append('groups (client AS x M-Lab server AS x server country x client country) with >= %d traces on all %d days: %d'
                 % (a.min_traces, len(dl), len(full)))
    S = np.array(list(share.values()))
    if len(S):
        for i in range(len(dl)):
            for j in range(i + 1, len(dl)):
                lines.append('  detour share %s vs %s: Pearson r = %.2f, median |diff| = %.2f' % (
                    dl[i], dl[j], np.corrcoef(S[:, i], S[:, j])[0, 1], np.median(np.abs(S[:, i] - S[:, j]))))
        mostly = S >= 0.5
        lines.append('  verdict "mostly detours" identical on all days: %.1f%% of groups' % (
            100 * np.mean(mostly.all(1) | (~mostly).all(1))))
        same_hub = [len({h[0][0] for h in hs if h}) == 1 for k, hs in hub.items() if all(hs) and min(share[k]) >= 0.5]
        lines.append('  groups that mostly detour on every day: %d; same top hub city on every day: %.1f%%' % (
            len(same_hub), 100 * np.mean(same_hub) if same_hub else float('nan')))
        sd = S.std(1)
        lines.append('  per-group std of detour share across days: median %.2f, 90th pct %.2f' % (
            np.median(sd), np.percentile(sd, 90)))
    open(a.out + '/stability.txt', 'w').write('\n'.join(lines) + '\n')
    print('\n'.join(lines), flush=True)

    # ---- explorer payload: per destination network, its detours (source country -> hub), per-day shares
    nets = {}
    for (asn, sas, scc, dcc), v in G.items():
        allr = [r for d in dl for r in v.get(d, [])]
        if len(allr) < a.min_traces:
            continue
        det = [r for r in allr if r['det']]
        hubs = collections.defaultdict(list)
        for r in det:
            hubs[(short_city(r['hub'][3]), r['hub'][4])].append(r)
        n = nets.setdefault(asn, {'asn': asn, 'name': names.get(asn if isinstance(asn, int) else -1, '') or hermes_names.get(asn, ''),
                                  'countries': C(), 'traces': 0, 'routes': []})
        n['countries'][dcc] += len(allr); n['traces'] += len(allr)
        per_day = {d: [len(v.get(d, [])), sum(r['det'] for r in v.get(d, []))] for d in dl}
        detours = []
        for (city, cc), rs in sorted(hubs.items(), key=lambda kv: -len(kv[1]))[:4]:
            ex = min(rs, key=lambda r: abs(r['t']['rtt'] - np.median([x['t']['rtt'] for x in rs])))
            seq = []
            for w in ex['t']['way']:
                if not seq or seq[-1][0] != short_city(w[3]):
                    seq.append([short_city(w[3]), w[4], round(w[1], 1), w[0][0], w[0][1]])
            detours.append({'hub': city, 'hub_cc': cc, 'hub_lat': rs[0]['hub'][0][0], 'hub_lon': rs[0]['hub'][0][1],
                            'traces': len(rs), 'carrier': C(r['hub'][2] for r in rs).most_common(1)[0][0],
                            'carrier_is_server': C(r['hub'][2] for r in rs).most_common(1)[0][0] == sas,
                            'extra_ms': round(float(np.median([r['extra'] for r in rs])), 1),
                            'per_day': {d: sum(1 for r in v.get(d, []) if r['det'] and short_city(r['hub'][3]) == city) for d in dl},
                            'example': seq})
        n['routes'].append({'server_as': sas, 'src_cc': scc, 'dst_cc': dcc, 'traces': len(allr), 'detour_share': round(len(det) / len(allr), 3),
                            'per_day': per_day, 'med_rtt': round(float(np.median([r['t']['rtt'] for r in allr])), 1),
                            'med_model': round(float(np.median([r['model'] for r in allr])), 1),
                            'sites': sorted({r['t']['site'] for r in allr}), 'detours': detours,
                            'by_carrier': by_carrier({d: [r for r in v.get(d, []) if r['det']] for d in dl}, dl)})
    out = []
    for n in nets.values():
        n['countries'] = [c for c, _ in n['countries'].most_common()]
        n['routes'].sort(key=lambda r: -r['traces'])
        n['detour_share'] = round(sum(r['detour_share'] * r['traces'] for r in n['routes']) / n['traces'], 3)
        n['carriers'] = sorted({d['carrier'] for r in n['routes'] for d in r['detours'] + r['by_carrier'] if d['carrier']})
        out.append(n)
    out.sort(key=lambda n: -n['traces'])
    carrier_names = {c: names.get(c, '') for n in out for c in n['carriers'] if isinstance(c, int)}
    carrier_names.update({r['server_as']: names.get(r['server_as'], '') for n in out for r in n['routes'] if isinstance(r['server_as'], int)})
    json.dump({'days': dl, 'networks': out, 'carrier_names': carrier_names,
               'min_traces': a.min_traces}, open(a.out + '/detours_by_network.json', 'w'), separators=(',', ':'))
    print('explorer payload: %d networks, %.1f MB' % (len(out), os.path.getsize(a.out + '/detours_by_network.json') / 1e6))


if __name__ == '__main__':
    main()
