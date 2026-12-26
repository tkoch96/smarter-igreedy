"""Do M-Lab routes help the sink-tree model?  (design: docs/superpowers/specs/2026-12-25-mlab-extra-training-design.md)

usage: python eval_extra_paths.py {anchors|mlab} --base BASE.pkl --mlab MLAB_DIR --anchors-json ANCHORS.json --out DIR
       [--folds 0,1,2,3,4] [--arms A,B,C] [--jobs 10] [--workers 3]

Arms, on identical folds and an identical delay fit:
  A  anchors + cloud VMs (the model as it is)
  B  A + M-Lab routes
  C  A + the same M-Lab paths with the clients' networks shuffled within each country (placebo)
M-Lab paths inform routes only (SinkTreeModel.fit route_idx).

anchors   splits: 'anchor' holds out every trace from or to a fifth of the anchors (scored: new destination, new source,
          both); 'pair' holds out a fifth of the unordered pairs. Same fold formulas as Tom's benchmarks. Forward only.

mlab      holds out a fifth of the M-Lab client NETWORKS at a time and asks whether the predicted route detours when the
          real one does, and through the same country (detour_days' definition). Routes only: these RTTs include the
          client's access link. The placebo here shuffles within country and fold, so no label crosses folds.
          In this split no arm ever sees the held-out network, so B and C can only differ by accident. A second split holds
          out the servers' cities instead: there the client's network IS known, from other cities, and B minus C is what
          knowing it is worth.

Predictions are cached in DIR, keyed by the inputs and by the content of the code that made them.
"""
import argparse
import hashlib
import json
import multiprocessing as mp
import os
import subprocess
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
IGM = os.path.dirname(HERE)
sys.path[:0] = [HERE, IGM]
import sink_tree                                                     # noqa: E402
from sink_tree import SLACK, SinkTreeModel                           # noqa: E402
from extra_paths import anchor_ips, as_fold, extend, load_base, usable     # noqa: E402
from detour_days import detour                                        # noqa: E402

CODE = [os.path.join(IGM, 'sink_tree.py'), os.path.join(HERE, 'extra_paths.py'), os.path.join(HERE, 'eval_extra_paths.py')]
KM = 25.0
MAX_PROCS = 30
KINDS = ('new_dst', 'new_src', 'both')
W = {}                                      # what forked workers share: P, direct, phys, info; the model while predicting


# ------------------------------------------------------------------ folds
def anchor_fold(probe, k=5):
    return ((np.asarray(probe, dtype=np.int64) * 2654435761) % 7919) % k


def pair_fold(sp, dp, k=5):
    sp = np.asarray(sp, dtype=np.int64); dp = np.asarray(dp, dtype=np.int64)
    return ((np.minimum(sp, dp) * 1000003 + np.maximum(sp, dp)) % 7919) % k


def _probes(P):
    return np.asarray(P.meta['src_probe'])[P.src], np.asarray(P.meta['dst_probe'])[P.dst]


def anchor_split(P, phys, extra, f):
    """Fold f of the anchors held out as sources and as destinations -> index arrays."""
    sp, dp = _probes(P)
    s = (sp > 0) & (anchor_fold(sp) == f); d = (dp > 0) & (anchor_fold(dp) == f)
    pool = phys & ~extra; scored = pool & (sp > 0)
    return dict(train=np.flatnonzero(pool & ~s & ~d), new_src=np.flatnonzero(scored & s & ~d),
                new_dst=np.flatnonzero(scored & ~s & d), both=np.flatnonzero(scored & s & d))


def pair_split(P, phys, extra, f):
    """Fold f of the unordered anchor pairs held out; VM paths always train."""
    sp, dp = _probes(P)
    held = (sp > 0) & (pair_fold(sp, dp) == f); pool = phys & ~extra
    return dict(train=np.flatnonzero(pool & ~held), pair=np.flatnonzero(pool & held))


def route_idx(phys, info, arm):
    return np.flatnonzero({'A': np.zeros_like(phys), 'B': info['mlab'], 'C': info['placebo_all']}[arm] & phys)


def hold_fold(P, info, mask, by):
    """Fold of each M-Lab path (-1 outside mask): by client network, or by the server's place ('site'; sites in one
    city share a fold, or a twin next door would give the answer away)."""
    out = np.full(len(mask), -1); ix = np.flatnonzero(mask)
    out[ix] = [as_fold(x) for x in (info['client_as'][ix] if by == 'network' else P.node_place[P.src_node[P.src[ix]]].astype(str))]
    return out


def mlab_route_idx(P, phys, info, f, arm, by='network'):
    """Route-only training paths when fold f is held out."""
    if arm == 'A':
        return np.zeros(0, dtype=np.int64)
    mask = info['mlab' if arm == 'B' else 'placebo_fold' if by == 'network' else 'placebo_all'] & phys
    return np.flatnonzero(mask & (hold_fold(P, info, mask, by) != f))


# ---------------------------------------------------------------- detours
def place_countries(places):
    import reverse_geocoder as rg
    return [r['cc'] for r in rg.search([tuple(p) for p in places], mode=1, verbose=False)]


def detour_country(place_seq, rtt, F, place_cc):
    """Country of the farthest out-of-the-way place of a route, None if the route does not detour."""
    same = range(len(F))                    # places are already row and column numbers of F
    d = detour(dict(way=[(int(p),) for p in place_seq], rtt=rtt), F, same, same)
    return place_cc[d['hub'][0]] if d and d['det'] else None


def route_scores(true, pred):
    det = [(t, p) for t, p in zip(true, pred) if t is not None]; non = [p for t, p in zip(true, pred) if t is None]
    share = lambda x: sum(x) / len(x) if x else float('nan')
    return dict(n_detours=len(det), found=share([p is not None for _, p in det]),
                right_country=share([p == t for t, p in det]), false_alarm=share([p is not None for p in non]))


# ------------------------------------------------------------- prediction
def _chunk(ix):
    rtt, _, (nodes, off), _ = W['model'].predict_pairs(*ix)
    return rtt, nodes, off


def predict(m, P, direct, idx, workers):
    """(RTT, (nodes, off)) of the paths idx, from their endpoints only; 1.3 x fiber where the model has no answer."""
    n = max(1, min(workers * 8, len(idx))) if workers > 1 else 1
    chunks = [(P.src[c], P.dst[c]) for c in np.array_split(np.asarray(idx), n)]
    W['model'] = m
    if workers > 1:
        with mp.get_context('fork').Pool(workers) as pool:
            parts = pool.map(_chunk, chunks, chunksize=1)
    else:
        parts = [_chunk(c) for c in chunks]
    rtt = np.concatenate([p[0] for p in parts])
    lens = np.concatenate([np.diff(p[2]) for p in parts])
    return (np.where(np.isfinite(rtt), rtt, SLACK * direct[idx]),
            (np.concatenate([p[1] for p in parts]).astype(np.int64), np.r_[0, np.cumsum(lens)]))


# ------------------------------------------------------------- statistics
def summary(err):
    e = np.abs(err)
    return dict(n=len(e), median=float(np.median(e)), mean=float(e.mean()), w10=float(100 * np.mean(e <= 10)),
                over100=int((err > 100).sum()), under100=int((err < -100).sum()))


def cluster_boot(err_a, err_b, cluster, n=1000, seed=0, stat='median'):
    """Change (b minus a, negative = b better) in the median or mean absolute error, with a 95% interval from
    resampling whole clusters: pairs toward one destination network are not independent."""
    _, c = np.unique(cluster, return_inverse=True); k = int(c.max()) + 1
    sides = []
    for e in (err_a, err_b):
        a = np.abs(np.asarray(e, dtype=float))
        o = np.argsort(a, kind='stable')
        sides.append((a[o], c[o], np.bincount(c, weights=a, minlength=k)))
    size = np.bincount(c, minlength=k)

    def value(side, w):
        a, co, tot = side
        if stat == 'mean':
            return (w * tot).sum() / (w * size).sum()
        cw = np.cumsum(w[co])
        lo, hi = np.searchsorted(cw, cw[-1] / 2, side='left'), np.searchsorted(cw, cw[-1] / 2, side='right')
        return (a[lo] + a[min(hi, len(a) - 1)]) / 2
    rng = np.random.RandomState(seed)
    one = np.ones(k, dtype=np.int64)
    draws = [value(sides[1], w) - value(sides[0], w) for w in (np.bincount(rng.randint(k, size=k), minlength=k) for _ in range(n))]
    lo, hi = np.percentile(draws, [2.5, 97.5])
    return float(value(sides[1], one) - value(sides[0], one)), float(lo), float(hi)


# ------------------------------------------------------------------- runs
def prepare_rules(P):
    """Load the single-upstream tables once, before forking. Without them the model skips its 'up' rule without a word."""
    prep = getattr(sink_tree, '_prep_single_up', None)
    if prep is None or 'up' not in sink_tree.RULES:
        return
    prep(P)
    if not P._single_up_map or not P._up_present_places:
        sys.exit("no single-upstream table under %s/asdata: the model's 'up' rule would be silently off" % P._data_dir)


def run_key(a):
    h = hashlib.sha1()
    for fn in CODE:
        h.update(open(fn, 'rb').read())
    for fn in (a.base, os.path.join(a.mlab, 'paths.jsonl.gz'), os.path.join(a.mlab, 'anchors.json'), a.anchors_json):
        st = os.stat(fn); h.update(('%s %d %d' % (os.path.abspath(fn), st.st_size, st.st_mtime_ns)).encode())
    h.update(str(KM).encode())
    return h.hexdigest()[:12]


def _anchor_job(split, f, arm, fn, workers):
    t0 = time.time(); P, direct, phys, info = (W[k] for k in ('P', 'direct', 'phys', 'info'))
    extra = np.zeros(len(P), dtype=bool); extra[W['n_base']:] = True
    s = (anchor_split if split == 'anchor' else pair_split)(P, phys, extra, f)
    m = SinkTreeModel().fit(P, s['train'], route_idx=route_idx(phys, info, arm))
    t1 = time.time(); out = {}
    for kind in (KINDS if split == 'anchor' else ('pair',)):
        out[kind] = s[kind]; out[kind + '_rtt'] = predict(m, P, direct, s[kind], workers)[0]
    _save(fn, out)
    return '%s fold %d arm %s: %d training paths, fit %.0fs, predict %.0fs' % (split, f, arm, len(s['train']), t1 - t0, time.time() - t1)


def _mlab_job(by, f, arm, fn, workers):
    """f = -1: every network (arm A learns nothing from M-Lab, so its folds are all the same model)."""
    t0 = time.time(); P, direct, phys, info = (W[k] for k in ('P', 'direct', 'phys', 'info'))
    real = info['mlab'] & phys; fold = hold_fold(P, info, real, by)
    idx = np.flatnonzero(real if f < 0 else fold == f)
    m = SinkTreeModel().fit(P, np.flatnonzero(phys[:W['n_base']]), route_idx=mlab_route_idx(P, phys, info, f, arm, by))
    _, (nodes, off) = predict(m, P, direct, idx, workers)
    _save(fn, dict(idx=idx, nodes=nodes, off=off))
    return 'mlab %s fold %d arm %s: %d paths scored (%.0fs)' % (by, f, arm, len(idx), time.time() - t0)


def _save(fn, out):
    tmp = fn + '.tmp.npz'; np.savez_compressed(tmp, **out); os.replace(tmp, fn)


def run_jobs(jobs, n_jobs, workers):
    """jobs: (function, *args, output file). Existing outputs are kept."""
    todo = [j for j in jobs if not os.path.exists(j[-1])]
    print('%d jobs, %d cached' % (len(jobs), len(jobs) - len(todo)), flush=True)
    if not todo:
        return
    with ProcessPoolExecutor(min(n_jobs, len(todo)), mp_context=mp.get_context('fork')) as ex:
        for r in as_completed([ex.submit(j[0], *j[1:], workers) for j in todo]):
            print(r.result(), flush=True)


def _fmt(d):
    return '%+.2f [%+.2f, %+.2f]' % d


def compare(err, cluster, arms):
    """Each arm's summary and the paired differences, printed and returned."""
    res = {arm: summary(err[arm]) for arm in arms}
    for arm in arms:
        s = res[arm]
        print('    %s  median %6.2f  mean %6.2f  within 10 ms %5.1f%%  over/under by 100+ %d / %d' % (
            arm, s['median'], s['mean'], s['w10'], s['over100'], s['under100']))
    for x, y in (('A', 'B'), ('A', 'C'), ('C', 'B')):
        if x in arms and y in arms:
            r = {st: cluster_boot(err[x], err[y], cluster, stat=st) for st in ('median', 'mean')}
            res['%s-%s' % (y, x)] = r
            print('    %s minus %s: median %s ms, mean %s ms' % (y, x, _fmt(r['median']), _fmt(r['mean'])))
    return res


def report_anchors(name, folds, arms):
    P, phys, info = W['P'], W['phys'], W['info']
    net = P.node_as[P.dst_node[P.dst]]
    seen = {k for k, v in P.meta['as_names'].items() if v in set(info['client_as'][info['mlab'] & phys])}
    covered = np.isin(net, list(seen)); out = {}
    for split, kinds in (('pair', ('pair',)), ('anchor', KINDS)):
        for kind in kinds:
            D = {arm: [np.load(name(split, f, arm)) for f in folds] for arm in arms}
            idx = np.concatenate([d[kind] for d in D[arms[0]]])
            for arm in arms:
                assert np.array_equal(idx, np.concatenate([d[kind] for d in D[arm]]))
            err = {arm: np.concatenate([d[kind + '_rtt'] for d in D[arm]]) - P.rtt[idx] for arm in arms}
            for label, m in (('all', np.ones(len(idx), dtype=bool)), ('covered', covered[idx]), ('not covered', ~covered[idx])):
                if not m.any():
                    continue
                print('\n  %s, %s: %d pairs, %d destination networks' % (kind, label, m.sum(), len(np.unique(net[idx][m]))))
                out['%s/%s' % (kind, label)] = compare({k: e[m] for k, e in err.items()}, net[idx][m], arms)
    return out


def mlab_part(by, f, arm):
    return ('all', 'A') if arm == 'A' else (by, f, arm)         # arm A is one model whatever is held out


def report_mlab(name, folds, arms, by):
    P, phys, info = W['P'], W['phys'], W['info']
    cc = place_countries(P.meta['places']); real = info['mlab'] & phys; fold = hold_fold(P, info, real, by)
    idx = np.flatnonzero(np.isin(fold, folds))
    true = [detour_country(P.node_place[P.path_nodes(i)], P.rtt[i], P.F, cc) for i in idx]
    hub = {}
    for arm in arms:
        got = {}
        for f in ([-1] if arm == 'A' else folds):
            d = np.load(name(*mlab_part(by, f, arm))); places = P.node_place[d['nodes']]; off = d['off']
            got.update((int(i), detour_country(places[off[j]:off[j + 1]], np.inf, P.F, cc)) for j, i in enumerate(d['idx']))
        hub[arm] = [got[int(i)] for i in idx]
    net = info['client_as'][idx] if by == 'network' else P.node_place[P.src_node[P.src[idx]]]
    det = np.array([t is not None for t in true])
    hit = {arm: dict(found=np.array([p is not None for p in h])[det], right_country=np.array([p == t for t, p in zip(true, h)])[det],
                     false_alarm=np.array([p is not None for p in h])[~det]) for arm, h in hub.items()}
    out = dict(n=len(idx), units=len(set(net)), n_real=int(det.sum()))
    print('\n  held-out M-Lab %s: %d paths, %d held-out units, %d real detours' % (
        'client networks' if by == 'network' else 'server cities', len(idx), out['units'], det.sum()))
    for arm in arms:
        s = out[arm] = route_scores(true, hub[arm])
        print('    %s  detours found %5.1f%%  right country %5.1f%%  false alarms %4.1f%%' % (
            arm, 100 * s['found'], 100 * s['right_country'], 100 * s['false_alarm']))
    for x, y in (('A', 'B'), ('A', 'C'), ('C', 'B')):
        if x in arms and y in arms:
            r = out['%s-%s' % (y, x)] = {k: tuple(100 * v for v in cluster_boot(hit[x][k], hit[y][k], net[det if k != 'false_alarm' else ~det], stat='mean'))
                                         for k in ('found', 'right_country', 'false_alarm')}
            print('    %s minus %s, points: found %s, right country %s, false alarms %s' % (y, x, *(_fmt(r[k]) for k in r)))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('test', choices=['anchors', 'mlab'])
    for x in ('base', 'mlab', 'anchors-json', 'out'):
        ap.add_argument('--' + x, required=True)
    ap.add_argument('--folds', default='0,1,2,3,4'); ap.add_argument('--arms', default='A,B,C')
    ap.add_argument('--jobs', type=int, default=10); ap.add_argument('--workers', type=int, default=3)
    a = ap.parse_args()
    if a.jobs * a.workers > MAX_PROCS:
        sys.exit('jobs x workers must stay at or below %d on this shared machine' % MAX_PROCS)
    dirty = subprocess.run(['git', 'status', '--porcelain', '--'] + CODE, cwd=HERE, capture_output=True, text=True, check=True).stdout
    if dirty:
        sys.exit('commit first, results must point at a commit:\n' + dirty)
    folds = [int(x) for x in a.folds.split(',')]; arms = a.arms.split(',')
    os.makedirs(a.out, exist_ok=True); key = run_key(a); t0 = time.time()
    B = load_base(a.base)
    P, info = extend(B, a.mlab, km=KM, drop_ips=anchor_ips(a.anchors_json))
    direct, phys = usable(P)
    prepare_rules(P)
    W.update(P=P, direct=direct, phys=phys, info=info, n_base=len(B))
    commit = subprocess.run(['git', 'rev-parse', '--short', 'HEAD'], cwd=HERE, capture_output=True, text=True, check=True).stdout.strip()
    sp, _ = _probes(P)
    print('commit %s, key %s, base %s\n%s\nscored anchor pairs %d, usable M-Lab paths %d  (%.0fs)' % (
        commit, key, os.path.basename(a.base), info['stats'], (phys[:len(B)] & (sp[:len(B)] > 0)).sum(),
        (phys & info['mlab']).sum(), time.time() - t0), flush=True)

    def name(*parts):
        return os.path.join(a.out, '_'.join([a.test] + [str(x) for x in parts] + [key]) + '.npz')
    if a.test == 'mlab':
        jobs = {name(*mlab_part(by, f, arm)): (by, -1 if arm == 'A' else f, arm) for arm in arms for by in ('network', 'site') for f in folds}
        run_jobs([(_mlab_job, *j, fn) for fn, j in jobs.items()], a.jobs, a.workers)
        res = {by: report_mlab(name, folds, arms, by) for by in ('network', 'site')}
    else:
        run_jobs([(_anchor_job, split, f, arm, name(split, f, arm)) for f in folds for split in ('pair', 'anchor') for arm in arms],
                 a.jobs, a.workers)
        res = report_anchors(name, folds, arms)
    fn = os.path.join(a.out, '%s_%s_folds%s.json' % (a.test, key, ''.join(map(str, folds))))
    json.dump(dict(commit=commit, key=key, base=a.base, folds=folds, stats=info['stats'], results=res), open(fn, 'w'), indent=1)
    print('\nwrote %s  (%.0fs)' % (fn, time.time() - t0))


if __name__ == '__main__':
    main()
