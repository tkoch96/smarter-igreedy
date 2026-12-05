"""Why is the latency model 100+ ms too low for some pairs?  (the under-prediction tail)

    python tail_report.py DATA_DIR

Reads the held-out predictions written by latency_dashboard.py (latency_heldout_<n>_ensemble.pkl) and asks, for
every pair predicted 100+ ms below its measured RTT:

  1. Would knowing the pair's real route fix it?  Each fold's model predicts the pair again along its own traced
     nodes (costs still learned from other pairs).  Fixed = the route guess was the problem.
  2. If the route was the problem: did any of the candidate routes the model built come close (so the vote picked
     wrong), or was no candidate close (so the candidates are the problem)?
  3. If the real route does not fix it: where in the pair's own traceroute does the delay appear?  The largest
     lasting jump in hop RTT is compared with the fibre delay between the located hops either side of it.

Also prints how often the guessed route visits the same cities as the real one, over all pairs.
Results of 2026-12-05 are in TAIL_FINDINGS.md.  Caches (data dir): latency_known_<n>.npy, tail_hops_<n>.pkl,
tail_cands_<n>.pkl.
"""
import gzip
import json
import os
import pickle
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE)); sys.path.insert(0, HERE)
from sink_tree import SinkTreeModel, SLACK, ARRIVE_KM          # noqa: E402
from eval_sink_tree import setup                               # noqa: E402
from latency_dashboard import K_FOLDS, reverse_rtt             # noqa: E402

TAIL_MS = 100.0


def known_route(P, ok, fold, cache):
    """Held-out prediction of every pair along its own traced route."""
    if os.path.exists(cache):
        return np.load(cache)
    known = np.full(len(P), np.nan)
    for f in range(K_FOLDS):
        test = np.flatnonzero(ok & (fold == f))
        m = SinkTreeModel(route='location').fit(P, np.flatnonzero(ok & (fold != f)))
        nodes, off = P.take(test)
        known[test] = m.predict_paths(nodes, off, P.src[test], P.dst[test])[0]
    np.save(cache, known)
    return known


def biggest_jumps(P, D, want, cache):
    """Per path in `want`: the largest lasting jump in hop RTT and the fibre floor between the located hops around it."""
    if os.path.exists(cache):
        return pickle.load(open(cache, 'rb'))
    pid = {tuple(p): i for i, p in enumerate(P.meta['places'])}
    want = set(int(i) for i in want); out = {}
    for ln, line in enumerate(gzip.open(os.path.join(D, 'paths.jsonl.gz'), 'rt')):
        if ln not in want:
            continue
        r = json.loads(line)
        sp = int(P.node_place[P.src_node[P.src[ln]]]); dp = int(P.node_place[P.dst_node[P.dst[ln]]])
        H = [(0.0, sp)] + [(h['rtt'], pid.get((round(h['lat'], 3), round(h['lon'], 3))) if (h['lat'] is not None and h.get('keep')) else None)
                           for h in r['hops'] if h is not None] + [(r['rtt'], dp)]
        rt = np.array([h[0] for h in H])
        env = np.minimum.accumulate(rt[::-1])[::-1]             # delay that is still there at every later hop
        j = np.diff(env); k = int(np.argmax(j)) + 1             # the jump is between H[k-1] and H[k]
        a = next(H[q][1] for q in range(k - 1, -1, -1) if H[q][1] is not None)
        b = next(H[q][1] for q in range(k, len(H)) if H[q][1] is not None)
        out[ln] = dict(jump=float(j[k - 1]), floor=float(P.F[a, b]) if a != b else 0.0, a=a, b=b, last=(k == len(H) - 1))
    pickle.dump(out, open(cache, 'wb'))
    return out


def candidates(P, ok, fold, want, cache):
    """Per pair in `want`: the prediction of every candidate route the ensemble builds (walk first, then stitched)."""
    if os.path.exists(cache):
        return pickle.load(open(cache, 'rb'))
    want = np.asarray(want); out = {}
    for f in range(K_FOLDS):
        m = SinkTreeModel().fit(P, np.flatnonzero(ok & (fold != f)))
        for i in want[fold[want] == f]:
            s, d = int(P.src[i]), int(P.dst[i])
            c = [m.walk_loc(int(P.src_node[s]), d)] + m.stitched(s, d)
            nodes = [x for seq, _ in c for x in seq]; off = np.cumsum([0] + [len(seq) for seq, _ in c])
            out[int(i)] = m.predict_paths(nodes, off, [s] * len(c), [d] * len(c))[0].tolist()
    pickle.dump(out, open(cache, 'wb'))
    return out


def city_match(P, R, ok, pdist, n=30000, seed=0):
    """How close is the guessed route's city sequence to the real one's?  Cities = places merged within ARRIVE_KM."""
    idx = np.random.RandomState(seed).permutation(np.flatnonzero(ok))[:n]
    place = P.node_place

    def cities(nodes):
        out = []
        for p in place[np.asarray(nodes, dtype=np.int64)]:
            if not out or pdist[out[-1], p] > ARRIVE_KM:
                out.append(int(p))
        return out
    exact = np.zeros(len(idx), dtype=bool); cover = np.zeros(len(idx)); extra = np.zeros(len(idx))
    for q, i in enumerate(idx):
        t = cities(P.path_nodes(i)); g = cities(R['routes'][int(i)][0])
        exact[q] = len(t) == len(g) and all(pdist[a, b] <= ARRIVE_KM for a, b in zip(t, g))
        G = np.array(g); T = np.array(t)
        cover[q] = np.mean([(pdist[a, G] <= ARRIVE_KM).any() for a in t])      # real cities the guess visits
        extra[q] = np.mean([not (pdist[a, T] <= ARRIVE_KM).any() for a in g])   # guessed cities not on the real path
    return idx, exact, cover, extra


def main():
    D = os.path.abspath(sys.argv[1])
    P, direct, via, ok = setup(D)
    n = len(P)
    R = pickle.load(open(os.path.join(D, 'latency_heldout_%d_ensemble.pkl' % n), 'rb'))
    fold = R['fold']
    pred = np.where(np.isfinite(R['pred']), R['pred'], SLACK * direct)
    err = pred - P.rtt
    known = known_route(P, ok, fold, os.path.join(D, 'latency_known_%d.npy' % n))
    ek = known - P.rtt
    e, k = err[ok], ek[ok]
    line = lambda name, x: print('  %-22s median |err| %4.1f ms | within 10 ms %2.0f%% | p99 %3.0f ms | over by 100+ %5d | under by 100+ %5d' % (
        name, np.median(np.abs(x)), 100 * np.mean(np.abs(x) <= 10), np.percentile(np.abs(x), 99), (x > TAIL_MS).sum(), (x < -TAIL_MS).sum()))
    print('held out, %d pairs' % ok.sum()); line('route guessed', e); line('route known', k)

    pts = np.radians(np.asarray(P.meta['places'], dtype=float))
    xyz = np.stack([np.cos(pts[:, 0]) * np.cos(pts[:, 1]), np.cos(pts[:, 0]) * np.sin(pts[:, 1]), np.sin(pts[:, 0])], axis=-1)
    pdist = (6371.0 * np.arccos(np.clip(xyz @ xyz.T, -1.0, 1.0))).astype(np.float32)
    idx, exact, cover, extra = city_match(P, R, ok, pdist)
    print('\nguessed route vs real route, %d sampled pairs (cities = places within %d km):' % (len(idx), ARRIVE_KM))
    print('  same city sequence %.0f%% | real cities the guess visits: mean %.0f%% | guessed cities not on the real path: mean %.0f%%' % (
        100 * exact.mean(), 100 * cover.mean(), 100 * extra.mean()))
    a = np.abs(err[idx])
    print('  median |err|: same sequence %.1f ms, different %.1f ms' % (np.median(a[exact]), np.median(a[~exact])))

    U = np.flatnonzero(ok & (err < -TAIL_MS))
    fixed = ek[U] > -TAIL_MS / 2; notf = ek[U] <= -TAIL_MS; part = ~fixed & ~notf
    print('\nunder-prediction tail: %d pairs, measured RTT median %.0f ms (all pairs %.0f ms)' % (len(U), np.median(P.rtt[U]), np.median(P.rtt[ok])))
    print('  1. with the real route known:  fixed (within 50 ms) %d (%.0f%%) | partly %d (%.0f%%) | still 100+ ms low %d (%.0f%%)' % (
        fixed.sum(), 100 * fixed.mean(), part.sum(), 100 * part.mean(), notf.sum(), 100 * notf.mean()))
    print('     fixed group: the real route carries %.0f ms more fibre delay than the direct path (median); the guessed one %.0f ms' % (
        np.median(SLACK * (via - direct)[U][fixed]), np.nanmedian(R['parts']['path'][U][fixed])))

    C = candidates(P, ok, fold, U, os.path.join(D, 'tail_cands_%d.pkl' % n))
    near = np.array([min(abs(x - P.rtt[i]) for x in C[int(i)]) <= TAIL_MS / 2 for i in U])
    print('  2. fixed group: some candidate route was within 50 ms for %.0f%% (the vote picked wrong); none was for %.0f%%' % (
        100 * near[fixed].mean(), 100 * (1 - near[fixed].mean())))

    J = biggest_jumps(P, D, U, os.path.join(D, 'tail_hops_%d.pkl' % n))
    exc = np.array([J[int(i)]['jump'] - SLACK * J[int(i)]['floor'] for i in U]) > TAIL_MS
    same = np.array([J[int(i)]['floor'] == 0 for i in U]); last = np.array([J[int(i)]['last'] for i in U])
    rev = reverse_rtt(P)
    revlow = np.isfinite(rev[U]) & (P.rtt[U] - rev[U] > TAIL_MS)
    print('  3. still low with the real route (%d pairs), first matching reason:' % notf.sum())
    left = notf.copy()
    for name, b in (('the other direction of the pair measured 100+ ms faster (one-way or momentary delay)', revlow),
                    ('100+ ms jump into the destination host itself', exc & last),
                    ('100+ ms jump between two hops placed in the same city', exc & same),
                    ('100+ ms more than fibre allows between two hops placed in different cities', exc),
                    ('no single jump: the delay is spread along the path', np.ones(len(U), dtype=bool))):
        m = left & b; left &= ~b
        print('     %5d (%2.0f%%)  %s' % (m.sum(), 100 * m.sum() / max(notf.sum(), 1), name))
    print('     measured above 450 ms: %.0f%% of this group' % (100 * np.mean(P.rtt[U][notf] > 450)))


if __name__ == '__main__':
    main()
