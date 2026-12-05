"""Held-out evaluation of the sink-tree latency model (internet_gmaps/sink_tree.py)
on the anchor mesh.

Default      random 20% of (source, destination) pairs held out, plus the
             four-part breakdown (fiber / path / nodal / edge) of what was learned.
--fewshot    10% of source hosts held out; each gives k of its own measurements
             (random destinations) to training and the rest are scored.

Predictors of the end-to-end RTT, scored on the same held-out pairs:
  fiber model       1.3 x fiber floor between the endpoints
  node offsets      fiber + one learned offset per source host and per destination host
  route known       the pair's own traced nodes, costs learned from OTHER pairs
  route guessed     route read off the trees from the source's node (the pair's
                    traceroute is not used)

usage: python eval_sink_tree.py DATA_DIR [--fewshot]
"""
import collections
import os
import sys
import time

import numpy as np
from scipy.sparse import csr_matrix
from scipy.sparse.linalg import lsqr

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sink_tree import SinkTreeModel, load_anchor_mesh, edges_of, SLACK   # noqa: E402


def node_offsets(P, y, train, damp=3.0):
    n = len(y); n_s = len(P.src_node); n_d = len(P.dst_node)
    X = csr_matrix((np.ones(3 * n), (np.tile(np.arange(n), 3), np.r_[P.src, n_s + P.dst, np.full(n, n_s + n_d)])),
                   shape=(n, n_s + n_d + 1))
    w = lsqr(X[train], np.clip(y[train], -40, 250), damp=damp, iter_lim=300)[0]
    return X @ w


def setup(data):
    P = load_anchor_mesh(data)
    n = len(P)
    direct = P.F[P.node_place[P.src_node[P.src]], P.node_place[P.dst_node[P.dst]]].astype(float)
    path, u, v = edges_of(P.nodes, P.off)
    floor = P.F[P.node_place[u], P.node_place[v]].astype(float)
    via = np.bincount(path, weights=np.where(np.isfinite(floor), floor, 1e9), minlength=n)
    ok = np.isfinite(direct) & (direct > 0) & (via < 1e8) & (via <= P.rtt + 2)
    # paths from cloud VMs (negative source ids, map_hops.py --vm-traces) are training data only: they are never
    # scored and never held out.  SINK_NO_VM=1 leaves them out of training too (for a with/without comparison).
    vm = np.asarray(P.meta['src_probe'])[P.src] < 0
    P.train_extra = ok & vm & (os.environ.get('SINK_NO_VM') != '1')
    return P, direct, via, ok & ~vm


def train_of(P, ok, fold, f):
    """Training paths when fold f is held out: the other folds' scored pairs plus every training-only path."""
    return np.flatnonzero((ok & (fold != f)) | P.train_extra)


def score(p, rtt, m=slice(None)):
    e = np.abs(rtt - p)[m]
    return np.median(e), 100 * np.mean(e <= 10)


def main():
    t0 = time.time()
    P, direct, via, ok = setup(os.path.abspath(sys.argv[1]))
    n = len(P)
    print('paths %d, usable %d, nodes (AS, place) %d, source hosts %d, destination hosts %d  (%.0fs)' % (
        n, ok.sum(), len(P.node_place), len(P.src_node), len(P.dst_node), time.time() - t0))
    rng = np.random.RandomState(0)
    test = ok & (rng.rand(n) < 0.2); train = ok & ~test
    t1 = time.time()
    m = SinkTreeModel().fit(P, np.flatnonzero(train))
    print('fitted on %d paths in %.0fs: ' % (train.sum(), time.time() - t1) + ', '.join('%s %d' % (lv, len(m.cols[lv])) for lv in m.cols)
          + ' | global stretch %+.3f, base %+.1f ms' % (m.w[m.col0['stretch']], m.w[m.col0['base']]))
    ti = np.flatnonzero(test); rtt = P.rtt[ti]
    nodes, off = P.take(ti)
    known, kparts = m.predict_paths(nodes, off, P.src[ti], P.dst[ti])
    t1 = time.time()
    guess, gparts, (gn, goff), hows = m.predict_pairs(P.src[ti], P.dst[ti])
    guess = np.where(np.isfinite(guess), guess, SLACK * direct[ti])
    same = np.array([np.array_equal(gn[goff[i]:goff[i + 1]], nodes[off[i]:off[i + 1]]) for i in range(len(ti))])
    tags = collections.Counter(t for h in hows for t in h)
    print('route guessing (%.0fs): identical to the traced route for %.0f%% of pairs; steps by kind: %s' % (
        time.time() - t1, 100 * same.mean(), ', '.join('%s %.0f%%' % (k, 100 * c / sum(tags.values())) for k, c in tags.most_common())))
    preds = collections.OrderedDict()
    preds['fiber model'] = SLACK * direct[ti]
    preds['node offsets'] = SLACK * direct[ti] + node_offsets(P, P.rtt - SLACK * direct, train)[ti]
    preds['sink tree, route known'] = known
    preds['sink tree, route guessed'] = guess
    short = (P.rtt - SLACK * direct)[ti]
    frac = (P.meta['n_loc'] / np.maximum(P.meta['n_hops'], 1))[ti]
    for label, mask in (('all held-out pairs', np.ones(len(ti), dtype=bool)), ('>=70% of hops located', frac >= 0.7),
                        ('inefficient (fiber model 20+ ms short)', short >= 20)):
        print('\n%s  (n=%d)' % (label, mask.sum()))
        for name, p in preds.items():
            print('  %-26s median |err| %5.1f ms | within 10 ms %3.0f%%' % ((name,) + score(p, rtt, mask)))
    print('\nwhere the latency is, mean ms per held-out pair (route known):')
    print('  %-40s %8s %8s %8s %8s %8s %8s' % ('', 'measured', 'fiber', 'path', 'nodal', 'edge', 'other'))
    for label, mask in (('all', np.ones(len(ti), dtype=bool)), ('inefficient (20+ ms short)', short >= 20)):
        print('  %-40s %8.1f %8.1f %8.1f %8.1f %8.1f %8.1f' % (label, rtt[mask].mean(), *(kparts[k][mask].mean() for k in ('fiber', 'path', 'nodal', 'edge', 'other'))))
    e = rtt - known
    print('  spread across pairs (sd, ms): path %.1f, nodal %.1f, edge %.1f, other %.1f, unexplained %.1f' % (
        kparts['path'].std(), kparts['nodal'].std(), kparts['edge'].std(), kparts['other'].std(), np.clip(e, -100, 200).std()))
    nd = m.node_delay[m.cols['node']]
    names = P.meta['places']; asn = P.meta['as_names']
    print('  node delays: 10th/50th/90th percentile %.1f / %.1f / %.1f ms over %d nodes' % (*np.percentile(nd, [10, 50, 90]), len(nd)))


def fewshot():
    P, direct, via, ok = setup(os.path.abspath(sys.argv[1]))
    n = len(P)
    rng = np.random.RandomState(0)
    held = rng.rand(len(P.src_node)) < 0.1
    cand = np.flatnonzero(ok & held[P.src])
    o = rng.permutation(cand)
    o = o[np.argsort(P.src[o], kind='stable')]
    first = np.r_[True, P.src[o][1:] != P.src[o][:-1]]
    start = np.maximum.accumulate(np.where(first, np.arange(len(o)), 0))
    rank = np.full(n, 10 ** 9, dtype=np.int64); rank[o] = np.arange(len(o)) - start
    test = cand[rank[cand] >= 100]                # the same scored pairs for every k
    rtt = P.rtt[test]
    ineff = (rtt - SLACK * direct[test]) >= 20
    print('held-out source hosts %d, scored pairs %d (inefficient %d); each host gives k measurements to training' % (held.sum(), len(test), ineff.sum()))
    print('fiber model on these pairs: median |err| %.1f ms, within 10 ms %.0f%%' % score(SLACK * direct[test], rtt))
    print('%4s | %-18s | %-18s | %-18s | %-22s' % ('k', 'node offsets', 'route known', 'route guessed', 'guessed, inefficient'))
    for k in (0, 1, 2, 3, 5, 10, 20, 50, 100):
        train = ok & ~held[P.src]
        train[cand[rank[cand] < k]] = True
        m = SinkTreeModel().fit(P, np.flatnonzero(train))
        nodes, off = P.take(test)
        known, _ = m.predict_paths(nodes, off, P.src[test], P.dst[test])
        guess, _, _, _ = m.predict_pairs(P.src[test], P.dst[test])
        guess = np.where(np.isfinite(guess), guess, SLACK * direct[test])
        no = SLACK * direct[test] + node_offsets(P, P.rtt - SLACK * direct, train)[test]
        f = lambda p, mk=slice(None): '%5.1f ms  %3.0f%%    ' % score(p, rtt, mk)
        print('%4d | %s | %s | %s | %s' % (k, f(no), f(known), f(guess), f(guess, ineff)), flush=True)


if __name__ == '__main__':
    fewshot() if '--fewshot' in sys.argv else main()
