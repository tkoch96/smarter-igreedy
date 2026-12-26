"""How solid is the held-out anchor result of eval_extra_paths.py?  Covered new-destination pairs only.

usage: python extra_paths_robustness.py --base BASE.pkl --mlab MLAB_DIR --anchors-json ANCHORS.json --out DIR --key KEY
KEY: the run key of a finished `eval_extra_paths.py anchors` run in DIR (seed 0, all folds and arms), which is reused.

1. repeats the placebo with seven more shuffles, since B minus C otherwise rests on one;
2. per fold, per network (each network counted once), and without the networks that gain the most.
"""
import argparse
import json
import os

import numpy as np

import eval_extra_paths as E

SEEDS = range(1, 8)


def _job(seed, f, arm, idx, fn, workers):
    P, direct, phys, info, n_base = E.W[seed]
    extra = np.zeros(len(P), dtype=bool); extra[n_base:] = True
    m = E.SinkTreeModel().fit(P, E.anchor_split(P, phys, extra, f)['train'], route_idx=E.route_idx(phys, info, arm))
    E._save(fn, dict(idx=idx, rtt=E.predict(m, P, direct, idx, workers)[0]))
    return 'seed %d fold %d arm %s: %d pairs' % (seed, f, arm, len(idx))


def main():
    ap = argparse.ArgumentParser()
    for x in ('base', 'mlab', 'anchors-json', 'out', 'key'):
        ap.add_argument('--' + x, required=True)
    a = ap.parse_args()
    B = E.load_base(a.base); ips = E.anchor_ips(a.anchors_json)
    for seed in (0, *SEEDS):
        P, info = E.extend(B, a.mlab, km=E.KM, drop_ips=ips, seed=seed)
        direct, phys = E.usable(P); E.prepare_rules(P); E.W[seed] = (P, direct, phys, info, len(B))
    P, _, phys, info, _ = E.W[0]
    net = P.node_as[P.dst_node[P.dst]]
    seen = {k for k, v in P.meta['as_names'].items() if v in set(info['client_as'][info['mlab'] & phys])}
    covered = np.isin(net, list(seen))
    z = {(f, arm): np.load(os.path.join(a.out, 'anchors_anchor_%d_%s_%s.npz' % (f, arm, a.key))) for f in range(5) for arm in 'ABC'}
    keep = {f: covered[z[f, 'A']['new_dst']] for f in range(5)}
    idx = {f: z[f, 'A']['new_dst'][keep[f]] for f in range(5)}
    name = lambda s, f, arm: os.path.join(a.out, 'robust_%d_%d_%s_%s.npz' % (s, f, arm, a.key))
    # the extra (seed 1, fold 1, arm B) job must equal the cached run: another shuffle may not leak into arm B
    E.run_jobs([(_job, s, f, arm, idx[f], name(s, f, arm)) for s, f, arm in [(1, 1, 'B')] + [(s, f, 'C') for s in SEEDS for f in range(5)]], 10, 3)
    gap = np.abs(np.load(name(1, 1, 'B'))['rtt'] - z[1, 'B']['new_dst_rtt'][keep[1]]).max()
    print('arm B under another shuffle: largest prediction change %.2g ms' % gap)

    I = np.concatenate([idx[f] for f in range(5)]); fold = np.concatenate([np.full(len(idx[f]), f) for f in range(5)]); n = net[I]
    err = {arm: np.concatenate([z[f, arm]['new_dst_rtt'][keep[f]] for f in range(5)]) - P.rtt[I] for arm in 'ABC'}
    err['C0'] = err.pop('C')
    for s in SEEDS:
        err['C%d' % s] = np.concatenate([np.load(name(s, f, 'C'))['rtt'] for f in range(5)]) - P.rtt[I]
    C = ['C%d' % s for s in (0, *SEEDS)]; out = {}
    both = lambda x, y, m=slice(None): {st: E.cluster_boot(err[x][m], err[y][m], n[m], stat=st) for st in ('median', 'mean')}

    def show(label, r):
        out[label] = r; print('%-44s median %s  mean %s' % (label, E._fmt(r['median']), E._fmt(r['mean'])), flush=True)
    show('B minus A', both('A', 'B'))
    for c in C:
        show('B minus %s' % c, both(c, 'B'))
        show('   %s minus A' % c, both('A', c))
    err['Cavg'] = np.mean([np.abs(err[c]) for c in C], axis=0)
    show('B minus average placebo (pairwise mean error)', both('Cavg', 'B'))
    for f in range(5):
        show('fold %d: B minus A' % f, both('A', 'B', fold == f)); show('fold %d: B minus average placebo' % f, both('Cavg', 'B', fold == f))
    u, k = np.unique(n, return_inverse=True); size = np.bincount(k)
    for x in ('A', 'Cavg'):
        d = np.bincount(k, weights=np.abs(err['B']) - np.abs(err[x])); order = np.argsort(d)
        r = np.random.RandomState(0); per = d / size
        bs = [per[r.randint(len(u), size=len(u))].mean() for _ in range(2000)]
        out['networks vs ' + x] = dict(better=int((per < -.01).sum()), worse=int((per > .01).sum()), mean_per_network=float(per.mean()), ci=[float(v) for v in np.percentile(bs, [2.5, 97.5])],
                                       gain_top10=float(-d[order[:10]].sum()), net_gain=float(-d.sum()))
        print('networks, B vs %s:' % x, out['networks vs ' + x])
        for top in (5, 10, 20):
            show('without the %d most improved: B minus %s' % (top, x), both(x, 'B', ~np.isin(k, order[:top])))
    json.dump(out, open(os.path.join(a.out, 'robustness_%s.json' % a.key), 'w'), indent=1)


if __name__ == '__main__':
    main()
