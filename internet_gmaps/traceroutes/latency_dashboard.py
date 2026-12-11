"""Latency inspector: how well do we predict the RTT between two places, and why not?

    python latency_dashboard.py DATA_DIR [out.html]        # default out: ../../figures/dashboards/latency.html

Question: given two anchors of known location, predict their RTT WITHOUT that pair's own
measurements.  Every anchor pair is scored held out: pairs are split into 5 folds by
UNORDERED pair (so a->b and b->a are always held out together), the sink-tree model
(internet_gmaps/sink_tree.py: fiber floor + routes, node and edge delays learned from the
other folds' traceroutes) is fitted on four folds and predicts the fifth with a guessed route:
the middle prediction of several candidate routes (sink_tree.STITCH_K; route='ensemble').

The page lists the worst pairs and, per pair, shows: the fiber path between the endpoints,
the route the model chose and where each millisecond of the prediction comes from, the pair's
own traceroute (held out: the answer, never an input), and the most closely related
traceroutes that WERE inputs (same source to a nearby destination; a nearby source to the
same destination), every hop labelled with network and location.
"""
import collections
import glob
import gzip
import json
import os
import pickle
import sys
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
IGM = os.path.dirname(HERE)
sys.path.insert(0, IGM); sys.path.insert(0, os.path.dirname(IGM)); sys.path.insert(0, HERE)
from sink_tree import SinkTreeModel, SLACK, edges_of          # noqa: E402
from eval_sink_tree import setup, train_of                          # noqa: E402

K_FOLDS = 5
N_LOW, N_HIGH, N_SAMPLE = 240, 120, 90            # model too low / too high / random sample
CAP_PER_ANCHOR = 4                                # so a handful of odd anchors cannot fill the list
REL_KM, N_REL = 600.0, 3
MAX_RTT_MS = 450.0
AS_NAMES = {'1299': 'Arelion', '3356': 'Lumen', '2914': 'NTT', '6939': 'Hurricane Electric', '174': 'Cogent', '3257': 'GTT',
            '6762': 'Sparkle', '12956': 'Telxius', '6453': 'Tata', '1273': 'Vodafone', '5511': 'Orange', '3320': 'Deutsche Telekom',
            '20965': 'GEANT', '37468': 'Angola Cables', '16509': 'Amazon', '15169': 'Google', '13335': 'Cloudflare', '9002': 'RETN',
            '6461': 'Zayo', '7018': 'AT&T', '701': 'Verizon', '3491': 'PCCW', '4637': 'Telstra', '2516': 'KDDI', '4134': 'China Telecom'}


def gc_km(a, b):
    la1, lo1, la2, lo2 = map(np.radians, (a[0], a[1], b[0], b[1]))
    h = np.sin((la2 - la1) / 2) ** 2 + np.cos(la1) * np.cos(la2) * np.sin((lo2 - lo1) / 2) ** 2
    return 12742.0 * np.arcsin(np.sqrt(np.minimum(1.0, h)))


def predictions(P, ok, cache, route='ensemble'):
    """Held-out prediction for every usable pair -> dict(pred, parts, fold, routes)."""
    if os.path.exists(cache):
        return pickle.load(open(cache, 'rb'))
    sp = np.asarray(P.meta['src_probe'])[P.src]; dp = np.asarray(P.meta['dst_probe'])[P.dst]
    fold = ((np.minimum(sp, dp).astype(np.int64) * 1000003 + np.maximum(sp, dp)) % 7919) % K_FOLDS
    n = len(P)
    pred = np.full(n, np.nan); parts = {k: np.full(n, np.nan) for k in ('fiber', 'path', 'nodal', 'edge', 'other')}
    routes = {}                                    # path index -> (node list, how list, per-edge floor, per-edge learned cost)
    for f in range(K_FOLDS):
        t0 = time.time()
        test = np.flatnonzero(ok & (fold == f)); train = train_of(P, ok, fold, f)
        m = SinkTreeModel(route=route).fit(P, train)
        g, gp, (gn, goff), hows = m.predict_pairs(P.src[test], P.dst[test])
        pred[test] = g
        for k in parts:
            parts[k][test] = gp[k]
        dn = P.dst_node[P.dst[test]]
        for j, i in enumerate(test):
            seq = gn[goff[j]:goff[j + 1]]
            if len(seq) > 1:
                u, v = seq[:-1], seq[1:]
                fl = P.F[P.node_place[u], P.node_place[v]].astype(float)
                co = m.edge_cost(u, v, np.full(len(u), dn[j]))
            else:
                fl = co = np.zeros(0)
            routes[int(i)] = (seq.astype(np.int32), list(hows[j]), fl.astype(np.float32), co.astype(np.float32))
        print('fold %d: fitted on %d, predicted %d pairs in %.0fs' % (f, len(train), len(test), time.time() - t0), flush=True)
    out = dict(pred=pred, parts=parts, fold=fold, routes=routes)
    pickle.dump(out, open(cache, 'wb'), protocol=4)
    return out


def reverse_rtt(P):
    """Measured RTT of the opposite direction of every pair (nan if not traced)."""
    sp = np.asarray(P.meta['src_probe'])[P.src].astype(np.int64); dp = np.asarray(P.meta['dst_probe'])[P.dst].astype(np.int64)
    key = sp * 10 ** 7 + dp; order = np.argsort(key); sk = key[order]
    want = dp * 10 ** 7 + sp; j = np.clip(np.searchsorted(sk, want), 0, len(sk) - 1)
    return np.where(sk[j] == want, P.rtt[order[j]], np.nan)


def pick(err, P, ok, rng):
    """Case list: worst under-predictions, worst over-predictions, and a random sample."""
    chosen, cat = [], {}
    def take(order, n, label):
        cs, cd = collections.Counter(), collections.Counter(); k = 0
        for i in order:
            s, d = int(P.src[i]), int(P.dst[i])
            if i in cat or cs[s] >= CAP_PER_ANCHOR or cd[d] >= CAP_PER_ANCHOR:
                continue
            cs[s] += 1; cd[d] += 1; cat[int(i)] = label; chosen.append(int(i)); k += 1
            if k >= n:
                break
    # a measured RTT above MAX_RTT_MS is a broken or satellite path, not something a fiber model should explain:
    # such pairs stay in the summary statistics but are kept out of the case list
    idx = np.flatnonzero(ok & np.isfinite(err) & (P.rtt <= MAX_RTT_MS))
    take(idx[np.argsort(err[idx])], N_LOW, 'low')
    take(idx[np.argsort(-err[idx])], N_HIGH, 'high')
    take(rng.permutation(idx), N_SAMPLE, 'sample')
    return chosen, cat


def main():
    D = os.path.abspath(sys.argv[1])
    out_html = sys.argv[2] if len(sys.argv) > 2 else os.path.join(os.path.dirname(IGM), 'figures', 'dashboards', 'latency.html')
    P, direct, via, ok = setup(D)
    n = len(P)
    R = predictions(P, ok, os.path.join(D, 'latency_heldout_%d_ensemble.pkl' % n))
    held = lambda name: np.where(ok, np.where(np.isfinite(name['pred']), name['pred'], SLACK * direct) - P.rtt, np.nan)
    # earlier route guessers, for comparison only: the network/country rules, and one location-first walk per pair
    err_old = held(predictions(P, ok, os.path.join(D, 'latency_heldout_%d_legacy.pkl' % n), route='legacy'))
    err_one = held(predictions(P, ok, os.path.join(D, 'latency_heldout_%d_location.pkl' % n), route='location'))
    fib = SLACK * direct
    pred = np.where(np.isfinite(R['pred']), R['pred'], fib)
    err = np.where(ok, pred - P.rtt, np.nan); err_f = np.where(ok, fib - P.rtt, np.nan)
    sc = np.flatnonzero(ok)
    stat = lambda e: dict(med=float(np.median(np.abs(e))), mean=float(np.mean(np.abs(e))), p90=float(np.percentile(np.abs(e), 90)), p99=float(np.percentile(np.abs(e), 99)), w10=float(100 * np.mean(np.abs(e) <= 10)),
                          w25=float(100 * np.mean(np.abs(e) <= 25)), bias=float(np.median(e)))
    edges = np.arange(-160, 161, 10)
    hist = lambda e: np.histogram(np.clip(e, -159.9, 159.9), bins=edges)[0].tolist()
    summary = dict(max_rtt=MAX_RTT_MS, n_over=int((P.rtt[sc] > MAX_RTT_MS).sum()), n=int(len(sc)), n_anchors=int(len(set(P.meta['src_probe']) | set(P.meta['dst_probe']))), folds=K_FOLDS,
                   model=stat(err[sc]), fiber=stat(err_f[sc]), legacy=stat(err_old[sc]), single=stat(err_one[sc]), over100=int((err[sc] > 100).sum()), over100_legacy=int((err_old[sc] > 100).sum()),
                   over100_single=int((err_one[sc] > 100).sum()), under100=int((err[sc] < -100).sum()), under100_single=int((err_one[sc] < -100).sum()), edges=edges.tolist(), hist_model=hist(err[sc]), hist_fiber=hist(err_f[sc]),
                   mean_rtt=float(P.rtt[sc].mean()))
    print('scored pairs %d | fiber x%.1f: median |err| %.1f ms, within 10 ms %.0f%% | model (held out): median |err| %.1f ms, within 10 ms %.0f%%' % (
        len(sc), SLACK, summary['fiber']['med'], summary['fiber']['w10'], summary['model']['med'], summary['model']['w10']), flush=True)

    # One traceroute is one sample: a congested moment can add hundreds of ms.  The other direction of the pair is an
    # independent sample of the same two places, so the case list ranks under-predictions against the LOWER of the two.
    rev = reverse_rtt(P)
    best = np.fmin(P.rtt, rev)
    err_low = np.where(ok, pred - best, np.nan)
    cases, cat = pick(np.where(err < 0, err_low, err), P, ok, np.random.RandomState(1))

    # ---- names
    pts = np.array(P.meta['places'], dtype=float)
    try:
        import reverse_geocoder as rg
        res = rg.search([tuple(p) for p in pts], mode=1)
        pname = ['%s, %s' % (r['name'], r['cc']) for r in res]
    except Exception:
        pname = ['%.1f, %.1f' % (a, b) for a, b in pts]
    asn_of = P.meta['as_names']
    def as_label(a):
        a = asn_of.get(int(a)) if not isinstance(a, str) else a
        if not a:
            return ''
        return 'AS%s%s' % (a, (' ' + AS_NAMES[str(a)]) if str(a) in AS_NAMES else '')
    anchors = P.meta['anchors']
    sprobe, dprobe = P.meta['src_probe'], P.meta['dst_probe']
    def host(probe, node):
        c, cc, a = anchors[probe]; pl = int(P.node_place[node])
        return dict(name='%s, %s' % (c, cc), asn=as_label(str(a)), lat=float(pts[pl][0]), lon=float(pts[pl][1]), probe=int(probe))

    # ---- related traceroutes: same source to a nearby destination; a nearby source to the same destination
    key = P.src.astype(np.int64) * len(dprobe) + P.dst
    order = np.argsort(key); skey = key[order]
    def path_of(s, d):
        k = s * len(dprobe) + d; j = np.searchsorted(skey, k)
        return int(order[j]) if j < len(skey) and skey[j] == k else None
    sloc = pts[P.node_place[P.src_node]]; dloc = pts[P.node_place[P.dst_node]]
    related = {}
    for i in cases:
        s, d = int(P.src[i]), int(P.dst[i]); rel = []
        dd = gc_km(dloc[d], dloc.T); dd[d] = 1e9
        for d2 in np.argsort(dd)[:40]:
            if dd[d2] > REL_KM or dprobe[d2] == sprobe[s]:
                continue
            j = path_of(s, int(d2))
            if j is not None and ok[j]:
                rel.append((j, 'same source, destination %d km from this one' % round(dd[d2])))
            if sum(1 for r in rel if r[1].startswith('same source')) >= N_REL:
                break
        ds = gc_km(sloc[s], sloc.T); ds[s] = 1e9
        for s2 in np.argsort(ds)[:40]:
            if ds[s2] > REL_KM or sprobe[s2] == dprobe[d]:
                continue
            j = path_of(int(s2), d)
            if j is not None and ok[j]:
                rel.append((j, 'same destination, source %d km from this one' % round(ds[s2])))
            if sum(1 for r in rel if r[1].startswith('same destination')) >= N_REL:
                break
        related[i] = rel
    # ---- citations: the training traceroutes each leg of the guessed route was learned from
    nn = len(P.node_place)
    epath, eu, ev = edges_of(P.nodes, P.off)
    ekey = eu.astype(np.int64) * nn + ev; eorder = np.argsort(ekey); esk = ekey[eorder]
    pkey = P.node_place[eu].astype(np.int64) * nn + ev; porder = np.argsort(pkey); psk = pkey[porder]
    dnode = P.dst_node[P.dst]; dst_as = P.node_as[dnode]; dst_cc = np.asarray(P.dst_cc)[P.dst]
    fold = R['fold']
    if getattr(P, '_pdist', None) is None:              # place-to-place distances (the model builds them when it fits; predictions may be cached)
        q = np.radians(np.asarray(P.meta['places'], dtype=float))
        xyz = np.stack([np.cos(q[:, 0]) * np.cos(q[:, 1]), np.cos(q[:, 0]) * np.sin(q[:, 1]), np.sin(q[:, 0])], axis=-1)
        P._pdist = (6371.0 * np.arccos(np.clip(xyz @ xyz.T, -1.0, 1.0))).astype(np.float32)
    vorder = np.argsort(ev, kind='stable'); vsk = ev[vorder]
    dplace = P.node_place[dnode]; eplace = P.node_place[eu]
    def cite(i, a, b, how):
        """Training traceroutes behind leg a->b of pair i's guessed route -> (n matching the rule, example (path id, place the example left))."""
        if how in ('prior', 'arrive'):
            return 0, None
        if how.startswith('own:'):                      # a step of this source's own traced path to another destination
            return 1, (int(how[4:]), int(P.node_place[a]))
        lo, hi = np.searchsorted(vsk, b), np.searchsorted(vsk, b, 'right'); E = vorder[lo:hi]
        pa = int(P.node_place[a]); pd_ = int(dplace[i]); pth = epath[E]
        if how == 'tree':
            m = (eu[E] == a) & (dnode[pth] == dnode[i])
        elif how.startswith('net'):
            m = (eu[E] == a) & (dplace[pth] == pd_)
        elif how.split(':')[0] in ('pnn', 'nn', 'cn', 'nc'):    # votes; an area-widened step is '<rule>:<source km>:<destination km>'
            q = how.split(':'); rs, rd = (float(q[1]), float(q[2])) if len(q) == 3 else (0.0, 0.0)
            m = (P._pdist[pd_, dplace[pth]] <= max(rd, 50.0)) & (P._pdist[pa, eplace[E]] <= max(rs, 50.0))
            if q[0] != 'nc':
                m &= dst_as[pth] == dst_as[i]
            if q[0] != 'cn':
                m &= P.node_as[eu[E]] == P.node_as[a]
        else:
            _, rs, rd = how.split(':'); rs, rd = float(rs), float(rd)
            m = ((eplace[E] == pa) if rs == 0 else (P._pdist[pa, eplace[E]] <= rs)) & ((dplace[pth] == pd_) if rd == 0 else (P._pdist[pd_, dplace[pth]] <= rd))
        m &= (fold[pth] != fold[i]) & ok[pth]
        if not m.any():
            return 0, None
        E = E[m]; pth = epath[E]
        best = np.lexsort((P.rtt[pth], P._pdist[pd_, dplace[pth]], P._pdist[pa, eplace[E]]))[0]     # nearest source, then nearest destination
        return int(len(np.unique(pth))), (int(pth[best]), int(eplace[E[best]]))
    cites = {}
    for i in cases:
        seq, hows = R['routes'].get(i, (np.zeros(0, int), []))[:2]
        cites[i] = [cite(i, int(seq[k]), int(seq[k + 1]), hows[k]) for k in range(len(seq) - 1)]
    need = set(cases) | {j for r in related.values() for j, _ in r} | {c[1][0] for cs in cites.values() for c in cs if c[1]}
    raw = {}
    for ln, line in enumerate(gzip.open(os.path.join(D, 'paths.jsonl.gz'), 'rt')):
        if ln in need:
            raw[ln] = json.loads(line)
            if len(raw) == len(need):
                break
    vmloc = {}
    vfn = sorted(glob.glob(os.path.join(IGM, 'vm_campaign', 'run*', 'vm_locations.json')))      # the latest run's file covers all runs
    if vfn:
        vmloc = json.load(open(vfn[-1]))
    def row(h):
        if h is None:
            return None
        lab = h.get('city') or ''
        if lab and h.get('cc'):
            lab += ', ' + h['cc']
        if h.get('loc_src') == 'vm':
            v = vmloc.get(h['ip'])
            lab = 'near VM %s' % lab.replace('vm:', '') + (' (%.1f ms)' % v[1] if v else '')
        src = {'ipmap': 'db', 'vm': 'vm', 'rtt': 'anchor', 'ipinfo': 'ipinfo', 'ix': 'ix'}.get(h.get('loc_src'), '')
        return [h['ip'], round(h['rtt'], 1), as_label(h['as']) if h.get('as') else '', lab, src, 1 if h.get('keep') else 0]
    def hops_of(j):
        return [row(h) for h in raw[j]['hops']]
    def place_rtts(j):
        """RTT at the first used hop of each place on path j (source 0, destination the end-to-end RTT)"""
        out = {}
        for h in raw[j]['hops']:
            if h and h.get('lat') is not None and h.get('keep'):
                out.setdefault((round(h['lat'], 3), round(h['lon'], 3)), round(h['rtt'], 1))
        return out
    def excerpt(j, pa, pb):
        """the stretch of traceroute j around its step from place pa to place pb: (first hop number, rows)"""
        H = raw[j]['hops']; ka = (round(float(pts[pa][0]), 3), round(float(pts[pa][1]), 3)); kb = (round(float(pts[pb][0]), 3), round(float(pts[pb][1]), 3))
        pl = [((round(h['lat'], 3), round(h['lon'], 3)) if (h and h.get('lat') is not None and h.get('keep')) else None) for h in H]
        seen_a = pa == int(P.node_place[P.src_node[P.src[j]]]); a = -1; b = None
        for k, q in enumerate(pl):
            if q == ka:
                seen_a = True; a = k
            elif q == kb and seen_a:
                b = k; break
        if b is None:
            b = len(H) - 1 if pb == int(P.node_place[P.dst_node[P.dst[j]]]) else None
        if b is None:
            return 1, []
        lo, hi = max(0, a - 1), min(len(H), b + 2)
        return lo + 1, [row(h) for h in H[lo:hi]]

    # ---- fiber path between the endpoints
    from fiber_graph import FiberGraph
    from floor_query import floor_path_ms
    npz = np.load(sorted(glob.glob(os.path.join(IGM, 'data', 'graph_*.npz')))[-1])
    graph = FiberGraph(npz['node_lat'], npz['node_lon'], npz['edge_src'], npz['edge_dst'], npz['edge_rtt_ms'],
                       edge_feature=npz['edge_feature'] if 'edge_feature' in npz else None,
                       feature_names=tuple(npz['feature_names']) if 'feature_names' in npz else ())
    def thin(path, m=70):
        if len(path) <= m:
            return [[round(a, 2), round(b, 2)] for a, b in path]
        ix = np.unique(np.linspace(0, len(path) - 1, m).astype(int))
        return [[round(path[k][0], 2), round(path[k][1], 2)] for k in ix]

    out_cases = []
    t0 = time.time()
    for i in cases:
        s, d = int(P.src[i]), int(P.dst[i])
        S, Dn = host(sprobe[s], P.src_node[s]), host(dprobe[d], P.dst_node[d])
        seq, hows, fl, co = R['routes'].get(i, (np.zeros(0, int), [], np.zeros(0), np.zeros(0)))
        route = []; cum = 0.0
        for k, nd in enumerate(seq):
            pl = int(P.node_place[nd])
            r = dict(p=pname[pl].replace('vm:', ''), lat=round(float(pts[pl][0]), 2), lon=round(float(pts[pl][1]), 2), asn=as_label(P.node_as[nd]),
                     how=(hows[k - 1] if k else ''), floor=(round(float(fl[k - 1]), 1) if k else None), cost=(round(float(co[k - 1]), 1) if k else None))
            if k:
                cum += float(co[k - 1]); r['cum'] = round(cum, 1)
                n_t, ex = cites[i][k - 1]
                r['cite'] = dict(n=n_t)
                if ex:
                    j, pa_ex = ex; first, rows = excerpt(j, pa_ex, pl)
                    r['cite'].update(s=host(sprobe[int(P.src[j])], P.src_node[int(P.src[j])])['name'], d=host(dprobe[int(P.dst[j])], P.dst_node[int(P.dst[j])])['name'],
                                     dasn=as_label(P.node_as[P.dst_node[int(P.dst[j])]]), rtt=round(float(P.rtt[j]), 1), first=first, hops=rows,
                                     dkm=round(float(P._pdist[int(dplace[j]), int(dplace[i])]), 0))
            route.append(r)
        try:
            fms, fpath = floor_path_ms(graph, (S['lat'], S['lon']), (Dn['lat'], Dn['lon']))
        except Exception:
            fms, fpath = float('nan'), []
        own_nodes = P.path_nodes(i)
        prt = place_rtts(i)
        own = [dict(p=pname[int(P.node_place[nd])], lat=round(float(pts[int(P.node_place[nd])][0]), 2), lon=round(float(pts[int(P.node_place[nd])][1]), 2),
                    asn=as_label(P.node_as[nd]),
                    rtt=(0.0 if q == 0 else round(float(P.rtt[i]), 1) if q == len(own_nodes) - 1 else prt.get((round(float(pts[int(P.node_place[nd])][0]), 3), round(float(pts[int(P.node_place[nd])][1]), 3)))))
               for q, nd in enumerate(own_nodes)]
        out_cases.append(dict(
            i=int(i), cat=cat[i], s=S, d=Dn, km=round(float(gc_km((S['lat'], S['lon']), (Dn['lat'], Dn['lon'])))),
            rtt=round(float(P.rtt[i]), 1), rev=(round(float(rev[i]), 1) if np.isfinite(rev[i]) else None), floor=round(float(direct[i]), 1), fib=round(float(fib[i]), 1), pred=round(float(pred[i]), 1),
            via=round(float(SLACK * via[i]), 1),
            parts={k: round(float(R['parts'][k][i]), 1) if np.isfinite(R['parts'][k][i]) else None for k in R['parts']},
            route=route, fpath=thin(fpath), own_route=own, own=hops_of(i),
            rel=[dict(why=why, s=host(sprobe[int(P.src[j])], P.src_node[int(P.src[j])]), d=host(dprobe[int(P.dst[j])], P.dst_node[int(P.dst[j])]),
                      rtt=round(float(P.rtt[j]), 1), pred=round(float(pred[j]), 1), hops=hops_of(j)) for j, why in related[i]]))
    print('assembled %d cases in %.0fs' % (len(out_cases), time.time() - t0), flush=True)

    sys.path.insert(0, os.path.dirname(IGM))
    try:
        from geoloc_dashboard import _land_mask_b64
        land = _land_mask_b64()
    except Exception:
        land = None
    payload = dict(summary=summary, cases=out_cases, land=land, slack=SLACK, built=time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime()))
    html = open(os.path.join(HERE, 'latency_template.html')).read().replace('/*__DATA__*/null', json.dumps(payload, separators=(',', ':')).replace('</', '<\\/'))
    os.makedirs(os.path.dirname(out_html), exist_ok=True)
    open(out_html, 'w').write(html)
    print('latency inspector: %s (%.2f MB, %d cases)' % (out_html, len(html) / 1e6, len(out_cases)), flush=True)


if __name__ == '__main__':
    main()
