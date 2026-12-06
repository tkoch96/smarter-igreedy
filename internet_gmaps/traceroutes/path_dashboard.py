"""Path prediction inspector: do we predict the CITIES traffic passes through, and if not, why?

    python path_dashboard.py DATA_DIR [out.html]        # default out: ../../figures/dashboards/paths.html

Companion of latency_dashboard.py (same held-out split, same model: sink_tree.SinkTreeModel, route='ensemble'), but
the thing scored is the route, not the RTT.  For every anchor pair the model's route (the pair's own traceroute held
out) is compared with the traced one as a sequence of cities (places within sink_tree.ARRIVE_KM merged).

Per pair the page shows: the real path, every candidate route the model built and which one it chose, the first
wrong turn with the rule that made it and what the training traceroutes said at that city, per step of the real
path how many training traceroutes showed it, and the traceroutes themselves.

Each wrong route gets one cause, first match:
  near       different cities, but route length within NEAR_MS of the real one
  truth      the real path is doubtful: under half its hops located, or one hop adds 100+ ms its cities cannot explain
  choice     another candidate the model built was right (same cities, or length within NEAR_MS); the vote dropped it
  unused     every step of the real path was in training traceroutes toward destinations within EVID_KM, unused
  coverage   some step of the real path was never seen toward any destination within EVID_KM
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
from scipy.sparse import csr_matrix
from scipy.sparse.csgraph import connected_components

HERE = os.path.dirname(os.path.abspath(__file__))
IGM = os.path.dirname(HERE)
sys.path.insert(0, IGM); sys.path.insert(0, os.path.dirname(IGM)); sys.path.insert(0, HERE)
from sink_tree import SinkTreeModel, SLACK, ARRIVE_KM, edges_of          # noqa: E402
from eval_sink_tree import setup, train_of                                     # noqa: E402
from latency_dashboard import K_FOLDS, AS_NAMES, gc_km, reverse_rtt, MAX_RTT_MS                   # noqa: E402

NEAR_MS = 10.0
EVID_KM = 1500.0
JUMP_MS = 100.0
N_SAMPLE_CAUSE = 3000                              # random pairs the cause shares are estimated on
N_LOW, N_HIGH, N_SAMPLE = 240, 120, 90
CAP_PER_ANCHOR = 4
RADII = (0, 150, 500, 1500, 3000, 1e9)


def runs(seq):
    """Collapse consecutive repeats -> (values, index of the first element of each run)."""
    seq = np.asarray(seq)
    first = np.r_[True, seq[1:] != seq[:-1]]
    return seq[first], np.flatnonzero(first)


def main():
    D = os.path.abspath(sys.argv[1])
    out_html = sys.argv[2] if len(sys.argv) > 2 else os.path.join(os.path.dirname(IGM), 'figures', 'dashboards', 'paths.html')
    P, direct, via, ok = setup(D)
    n = len(P); t0 = time.time()
    R = pickle.load(open(os.path.join(D, 'latency_heldout_%d_ensemble.pkl' % n), 'rb'))
    fold = R['fold']; routes = R['routes']
    pred = np.where(np.isfinite(R['pred']), R['pred'], SLACK * direct)

    # ---- cities: places within ARRIVE_KM of each other, merged
    pts = np.array(P.meta['places'], dtype=float); q = np.radians(pts)
    xyz = np.stack([np.cos(q[:, 0]) * np.cos(q[:, 1]), np.cos(q[:, 0]) * np.sin(q[:, 1]), np.sin(q[:, 0])], axis=-1)
    pdist = (6371.0 * np.arccos(np.clip(xyz @ xyz.T, -1.0, 1.0))).astype(np.float32)
    P._pdist = pdist
    n_city, city = connected_components(csr_matrix(pdist <= ARRIVE_KM), directed=False)
    use = np.bincount(P.node_place[P.nodes], minlength=len(pts))
    rep = np.zeros(n_city, dtype=np.int64)          # the most used place of each city names it
    for p in np.argsort(use):
        rep[city[p]] = p
    try:
        import reverse_geocoder as rg
        res = rg.search([tuple(pts[p]) for p in rep], mode=1)
        cname = ['%s, %s' % (r['name'], r['cc']) for r in res]
    except Exception:
        cname = ['%.1f, %.1f' % tuple(pts[p]) for p in rep]
    ncity = city[P.node_place]                      # city of every node

    # ---- city sequences, real and guessed, and the scores, for every pair
    okx = np.flatnonzero(ok)
    exact = np.zeros(n, dtype=bool); cover = np.full(n, np.nan); extra = np.full(n, np.nan); glen = np.full(n, np.nan)
    for i in okx:
        t = runs(ncity[P.nodes[P.off[i]:P.off[i + 1]]])[0]
        seq, _, fl, _ = routes[int(i)]
        g = runs(ncity[seq])[0]
        glen[i] = SLACK * float(fl.sum())
        exact[i] = len(t) == len(g) and bool((t == g).all())
        ts, gs = set(t.tolist()), set(g.tolist())
        cover[i] = len(ts & gs) / len(ts); extra[i] = len(gs - ts) / len(gs)
    tlen = SLACK * via
    dlen = glen - tlen                              # guessed route length minus real route length, ms of fibre delay
    err = pred - P.rtt
    print('scored %d pairs in %.0fs: same city sequence %.1f%%' % (len(okx), time.time() - t0, 100 * exact[okx].mean()), flush=True)

    # ---- case list
    rng = np.random.RandomState(1)
    cases, cat = [], {}

    def take(order, k, label):
        cs, cd = collections.Counter(), collections.Counter(); got = 0
        for i in order:
            s, d = int(P.src[i]), int(P.dst[i])
            if int(i) in cat or cs[s] >= CAP_PER_ANCHOR or cd[d] >= CAP_PER_ANCHOR:
                continue
            cs[s] += 1; cd[d] += 1; cat[int(i)] = label; cases.append(int(i)); got += 1
            if got >= k:
                break
    # ranked by LATENCY error (Tom, 2026-12-05).  As in the latency inspector: under-predictions are ranked against the
    # lower of the pair's two directions (one congested reading does not make the list), pairs above MAX_RTT_MS are left out.
    rank = np.where(err < 0, pred - np.fmin(P.rtt, reverse_rtt(P)), err)
    lst = okx[P.rtt[okx] <= MAX_RTT_MS]
    take(lst[np.argsort(rank[lst])], N_LOW, 'low')
    take(lst[np.argsort(-rank[lst])], N_HIGH, 'high')
    take(rng.permutation(okx), N_SAMPLE, 'sample')
    sample = rng.permutation(okx)[:N_SAMPLE_CAUSE]
    work = np.array(sorted(set(cases) | set(sample.tolist())))

    # ---- every candidate route of the pairs we look at (refit per fold; the cache keeps only the chosen route)
    cpath = os.path.join(D, 'path_cands_%d.pkl' % n)
    cands = pickle.load(open(cpath, 'rb')) if os.path.exists(cpath) else {}
    if not all(int(i) in cands for i in work):
        cands = {}
        for f in range(K_FOLDS):
            m = SinkTreeModel().fit(P, train_of(P, ok, fold, f))
            for i in work[fold[work] == f]:
                s, d = int(P.src[i]), int(P.dst[i])
                c = [m.walk_loc(int(P.src_node[s]), d)] + m.stitched(s, d)
                nodes = [x for seq, _ in c for x in seq]; off = np.cumsum([0] + [len(seq) for seq, _ in c])
                p = m.predict_paths(nodes, off, [s] * len(c), [d] * len(c))[0]
                dn = int(P.dst_node[d]); item = []
                for (seq, how), pp in zip(c, p):
                    seq = np.asarray(seq, dtype=np.int64)
                    fl = P.F[P.node_place[seq[:-1]], P.node_place[seq[1:]]].astype(float) if len(seq) > 1 else np.zeros(0)
                    co = m.edge_cost(seq[:-1], seq[1:], np.full(len(seq) - 1, dn)) if len(seq) > 1 else np.zeros(0)
                    item.append((seq.astype(np.int32), list(how), fl.astype(np.float32), co.astype(np.float32), float(pp)))
                cands[int(i)] = item
            print('fold %d: candidates built (%.0fs)' % (f, time.time() - t0), flush=True)
        pickle.dump(cands, open(cpath, 'wb'), protocol=4)

    # ---- training evidence: every city-changing step of every usable path
    epath, eu, ev = edges_of(P.nodes, P.off)
    ca, cb = ncity[eu], ncity[ev]
    m_ = (ca != cb) & (ok | P.train_extra)[epath]
    epath, ca, cb = epath[m_], ca[m_], cb[m_]
    edp = P.node_place[P.dst_node[P.dst[epath]]]; efold = np.where(P.train_extra[epath], -1, fold[epath])
    o = np.argsort(ca, kind='stable'); epath, ca, cb, edp, efold = epath[o], ca[o], cb[o], edp[o], efold[o]
    a_off = np.searchsorted(ca, np.arange(n_city + 1))

    def leaving(a, i):
        """Training steps out of city a, usable for pair i -> (next city, km from that path's destination to this one, path id)."""
        sl = slice(a_off[a], a_off[a + 1]); k = efold[sl] != fold[i]
        return cb[sl][k], pdist[edp[sl][k], P.node_place[P.dst_node[P.dst[i]]]], epath[sl][k]

    # ---- raw traceroutes we need, and the largest lasting jump of each real path
    pid = {tuple(p): k for k, p in enumerate(P.meta['places'])}
    need_raw = set(cases); want_jump = set(work.tolist())
    example = {}                                    # case -> {city next: example path id} filled below
    info = {}

    def analyse(i):
        i = int(i)
        t, t_at = runs(ncity[P.nodes[P.off[i]:P.off[i + 1]]])
        C = cands[i]
        preds = np.array([c[4] for c in C])
        chosen = int(np.argsort(np.where(np.isfinite(preds), preds, np.inf), kind='stable')[(len(C) - 1) // 2])
        cs = []
        for seq, how, fl, co, pp in C:
            g = runs(ncity[seq])[0]
            ln = SLACK * float(fl.sum())
            cs.append(dict(exact=len(t) == len(g) and bool((t == g).all()), dlen=ln - float(tlen[i]), len=ln,
                           cover=len(set(t.tolist()) & set(g.tolist())) / len(set(t.tolist()))))
        steps = []                                  # per step of the real path: was it in the training traceroutes?
        for a, b in zip(t[:-1], t[1:]):
            nxt, dd, _ = leaving(int(a), i)
            hit = nxt == b
            steps.append([int(a), int(b)] + [int((hit & (dd <= r)).sum()) for r in (ARRIVE_KM, 150, 500, EVID_KM)] + [int(hit.sum())])
        g, g_at = runs(ncity[C[chosen][0]])
        div = None
        if not cs[chosen]['exact']:
            k = next((j for j in range(min(len(t), len(g))) if t[j] != g[j]), min(len(t), len(g)))
            at = int(t[k - 1]); real_next = int(t[k]) if k < len(t) else None; guess_next = int(g[k]) if k < len(g) else None
            how = C[chosen][1][g_at[k] - 1] if k < len(g) else ''
            nxt, dd, pth = leaving(at, i)
            ev_rows = []
            for r in RADII:
                kk = dd <= max(r, ARRIVE_KM); cnt = collections.Counter(nxt[kk].tolist())
                ev_rows.append([None if r > 1e8 else int(r), int(kk.sum()), [[int(c_), int(v)] for c_, v in cnt.most_common(4)],
                                int(cnt.get(real_next, 0)), int(cnt.get(guess_next, 0))])
            ex = {}
            for nm, c_ in (('real', real_next), ('guess', guess_next)):
                kk = np.flatnonzero(nxt == c_) if c_ is not None else []
                if len(kk):
                    j = kk[np.argmin(dd[kk])]; ex[nm] = (int(pth[j]), float(dd[j]))
            div = dict(k=int(k), at=at, real=real_next, guess=guess_next, how=how, ev=ev_rows, ex=ex)
        info[i] = dict(t=t, chosen=chosen, cs=cs, steps=steps, div=div)

    for i in work:
        analyse(i)
    for i in cases:
        d = info[i]['div']
        if d:
            need_raw |= {v[0] for v in d['ex'].values()}
    raw, jump = {}, {}
    for ln, line in enumerate(gzip.open(os.path.join(D, 'paths.jsonl.gz'), 'rt')):
        if ln in need_raw or ln in want_jump:
            r = json.loads(line)
            if ln in need_raw:
                raw[ln] = r
            if ln in want_jump:
                sp = int(P.node_place[P.src_node[P.src[ln]]]); dp = int(P.node_place[P.dst_node[P.dst[ln]]])
                H = [(0.0, sp)] + [(h['rtt'], pid.get((round(h['lat'], 3), round(h['lon'], 3))) if (h['lat'] is not None and h.get('keep')) else None)
                                   for h in r['hops'] if h is not None] + [(r['rtt'], dp)]
                rt = np.array([h[0] for h in H]); env = np.minimum.accumulate(rt[::-1])[::-1]
                j = np.diff(env); k = int(np.argmax(j)) + 1
                a = next(H[x][1] for x in range(k - 1, -1, -1) if H[x][1] is not None)
                b = next(H[x][1] for x in range(k, len(H)) if H[x][1] is not None)
                jump[ln] = (float(j[k - 1]) - SLACK * (float(P.F[a, b]) if a != b else 0.0), int(city[a]), int(city[b]))
    frac_loc = P.meta['n_loc'] / np.maximum(P.meta['n_hops'], 1)

    def cause(i):
        d = info[int(i)]; cs = d['cs']; ch = cs[d['chosen']]
        if ch['exact']:
            return 'ok'
        if abs(ch['dlen']) <= NEAR_MS:
            return 'near'
        if frac_loc[i] < 0.5 or jump[int(i)][0] > JUMP_MS:
            return 'truth'
        if any((c['exact'] or abs(c['dlen']) <= NEAR_MS) for c in cs):
            return 'choice'
        if all(s[5] > 0 for s in d['steps']):
            return 'unused'
        return 'coverage'
    cz = {int(i): cause(i) for i in work}
    share = collections.Counter(cz[int(i)] for i in sample)
    fam = lambda h: 'none' if not h else h.split(':')[0]
    turn = collections.Counter(fam(info[int(i)]['div']['how']) for i in sample if info[int(i)]['div'] and cz[int(i)] not in ('ok', 'near'))
    print('causes on %d random pairs: %s' % (len(sample), ', '.join('%s %.0f%%' % (k, 100 * v / len(sample)) for k, v in share.most_common())), flush=True)
    print('rule behind the first wrong turn: %s' % ', '.join('%s %d' % kv for kv in turn.most_common()), flush=True)

    # ---- page payload
    asn_of = P.meta['as_names']

    def as_label(a):
        a = asn_of.get(int(a)) if not isinstance(a, str) else a
        return '' if not a else 'AS%s%s' % (a, (' ' + AS_NAMES[str(a)]) if str(a) in AS_NAMES else '')
    anchors = P.meta['anchors']; sprobe, dprobe = P.meta['src_probe'], P.meta['dst_probe']

    def host(probe, node):
        c, cc, a = anchors[probe]; pl = int(P.node_place[node])
        return dict(name='%s, %s' % (c, cc), asn=as_label(str(a)), lat=float(pts[pl][0]), lon=float(pts[pl][1]), probe=int(probe))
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

    def stops(seq, how=None, fl=None, co=None):
        out = []
        for k, nd in enumerate(seq):
            pl = int(P.node_place[nd])
            r = dict(c=int(ncity[nd]), lat=round(float(pts[pl][0]), 2), lon=round(float(pts[pl][1]), 2), asn=as_label(P.node_as[nd]))
            if how is not None and k:
                r.update(how=how[k - 1], floor=round(float(fl[k - 1]), 1), cost=round(float(co[k - 1]), 1))
            out.append(r)
        return out

    from fiber_graph import FiberGraph
    from floor_query import floor_path_ms
    npz = np.load(sorted(glob.glob(os.path.join(IGM, 'data', 'graph_*.npz')))[-1])
    graph = FiberGraph(npz['node_lat'], npz['node_lon'], npz['edge_src'], npz['edge_dst'], npz['edge_rtt_ms'],
                       edge_feature=npz['edge_feature'] if 'edge_feature' in npz else None,
                       feature_names=tuple(npz['feature_names']) if 'feature_names' in npz else ())

    def thin(path, m=70):
        ix = np.unique(np.linspace(0, len(path) - 1, min(m, len(path))).astype(int)) if len(path) else []
        return [[round(path[k][0], 2), round(path[k][1], 2)] for k in ix]

    used = set(); REV = reverse_rtt(P)
    out_cases = []
    for i in cases:
        s, d = int(P.src[i]), int(P.dst[i]); I = info[i]
        S, Dn = host(sprobe[s], P.src_node[s]), host(dprobe[d], P.dst_node[d])
        own_nodes = P.path_nodes(i)
        prt = {}
        for h in raw[i]['hops']:
            if h and h.get('lat') is not None and h.get('keep'):
                prt.setdefault(int(city[pid[(round(h['lat'], 3), round(h['lon'], 3))]]), round(h['rtt'], 1))
        real = stops(own_nodes)
        for k, r in enumerate(real):
            r['rtt'] = 0.0 if k == 0 else round(float(P.rtt[i]), 1) if k == len(real) - 1 else prt.get(r['c'])
        cl = []
        for k, (seq, how, fl, co, pp) in enumerate(cands[i]):
            c = I['cs'][k]
            cl.append(dict(chosen=k == I['chosen'], kind='walk' if k == 0 else 'stitched', pred=round(pp, 1), len=round(c['len'], 1), dlen=round(c['dlen'], 1),
                           exact=c['exact'], cover=round(c['cover'], 2), stops=stops(seq, how, fl, co)))
        div = None
        if I['div']:
            dv = I['div']; div = dict(k=dv['k'], at=dv['at'], real=dv['real'], guess=dv['guess'], how=dv['how'], ev=dv['ev'], ex={})
            for nm, (j, dkm) in dv['ex'].items():
                div['ex'][nm] = dict(s=host(sprobe[int(P.src[j])], P.src_node[int(P.src[j])])['name'], d=host(dprobe[int(P.dst[j])], P.dst_node[int(P.dst[j])])['name'],
                                     dkm=round(dkm), rtt=round(float(P.rtt[j]), 1), hops=[row(h) for h in raw[j]['hops']])
        try:
            fms, fpath = floor_path_ms(graph, (S['lat'], S['lon']), (Dn['lat'], Dn['lon']))
        except Exception:
            fpath = []
        jm = jump[i]
        out_cases.append(dict(i=i, cat=cat[i], cause=cz[i], s=S, d=Dn, km=round(float(gc_km((S['lat'], S['lon']), (Dn['lat'], Dn['lon'])))),
                              rtt=round(float(P.rtt[i]), 1), rev=(round(float(REV[i]), 1) if np.isfinite(REV[i]) else None), pred=round(float(pred[i]), 1), fib=round(float(SLACK * direct[i]), 1),
                              tlen=round(float(tlen[i]), 1), glen=round(float(glen[i]), 1), cover=round(float(cover[i]), 2), extra=round(float(extra[i]), 2),
                              loc=round(float(frac_loc[i]), 2), jump=[round(jm[0]), jm[1], jm[2]],
                              real=real, cands=cl, steps=I['steps'], div=div, fpath=thin(fpath), own=[row(h) for h in raw[i]['hops']]))
        for r in real:
            used.add(r['c'])
        for c in cl:
            used |= {x['c'] for x in c['stops']}
        used |= {x for st in I['steps'] for x in st[:2]}
        if div:
            used |= {x for x in (div['at'], div['real'], div['guess']) if x is not None} | {c_ for e in div['ev'] for c_, _ in e[2]}
        used |= {jm[1], jm[2]}
    e_ = dlen[okx]
    edges = np.arange(-160, 161, 10)
    a_err = np.abs(err[okx])
    summary = dict(n=int(len(okx)), n_anchors=int(len(set(sprobe) | set(dprobe))), folds=K_FOLDS, n_city=int(n_city), arrive_km=ARRIVE_KM,
                   near_ms=NEAR_MS, evid_km=EVID_KM, n_sample=int(len(sample)),
                   exact=float(100 * exact[okx].mean()), cover=float(100 * np.nanmean(cover[okx])), extra=float(100 * np.nanmean(extra[okx])),
                   len10=float(100 * np.mean(np.abs(e_) <= NEAR_MS)), short50=int((e_ < -50).sum()), long50=int((e_ > 50).sum()),
                   med_len=float(np.median(np.abs(e_))), mean_len=float(np.mean(np.abs(e_))), lat_med=float(np.median(a_err)), lat_mean=float(np.mean(a_err)),
                   lat_w10=float(100 * np.mean(a_err <= 10)), lat_p99=float(np.percentile(a_err, 99)), err_exact=float(np.median(a_err[exact[okx]])), err_diff=float(np.median(a_err[~exact[okx]])),
                   err_len10=float(np.median(a_err[np.abs(e_) <= NEAR_MS])), err_short50=float(np.median(a_err[e_ < -50])),
                   edges=edges.tolist(), hist=np.histogram(np.clip(e_, -159.9, 159.9), bins=edges)[0].tolist(),
                   causes={k: int(v) for k, v in share.items()}, turn={k: int(v) for k, v in turn.items()})
    sys.path.insert(0, os.path.dirname(IGM))
    try:
        from geoloc_dashboard import _land_mask_b64
        land = _land_mask_b64()
    except Exception:
        land = None
    payload = dict(summary=summary, cases=out_cases, cities={int(c): cname[c].replace('vm:', '') for c in used}, land=land, slack=SLACK,
                   built=time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime()))
    html = open(os.path.join(HERE, 'path_template.html')).read().replace('/*__DATA__*/null', json.dumps(payload, separators=(',', ':')).replace('</', '<\\/'))
    os.makedirs(os.path.dirname(out_html), exist_ok=True)
    open(out_html, 'w').write(html)
    print('path inspector: %s (%.2f MB, %d cases, %.0fs)' % (out_html, len(html) / 1e6, len(out_cases), time.time() - t0), flush=True)


if __name__ == '__main__':
    main()
