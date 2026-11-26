"""Upper bound: geolocation on the anchor mesh if the sink-tree latency model
were available for every candidate location.

World: every destination anchor is a target; every source anchor can ping it
(the measured anchor-mesh RTT). The budget is a TOTAL number of pings shared by
all targets, as in assess_geolocators; a target with no ping scores the
10,000 km missing-estimate penalty.

Two estimators:
  nearest   the place of the lowest-RTT source pinged
  match     candidate locations are the places of all destination anchors; a
            latency model predicts the RTT M[s, c] from source s to a host at
            candidate c; the estimate is the candidate whose predictions best
            match the pings taken (least sum of absolute errors)

Ping selection:
  random        random (source, target) pairs
  round robin   every target gets one ping in turn, from a random source
  adaptive      round robin over targets; the source whose predictions differ
                most across the 10 best candidates so far
  ORACLE PROBER (perfect_geolocator.py's idea) knows the truth and always takes
                the single ping, over all sources and targets, that reduces the
                true error the most under the arm's own estimator. For
                `nearest` that is exactly smart_perfect: each target's closest
                source once, nearest targets first.

What makes the traceroute-model arms an UPPER BOUND: M[s, c] for the true
location uses the target's own tree and host delay (learned from the other
sources' measurements to it; a pair's own RTT is never used for its own
prediction, 5-fold cross-fitting). An unlocated target's tree is not known in
advance in a real run.

usage: python upper_bound_geoloc.py DATA_DIR [--out FIG.png]
"""
import heapq
import os
import sys
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE)); sys.path.insert(0, HERE)
from sink_tree import SinkTreeModel, SLACK   # noqa: E402
from eval_sink_tree import setup, node_offsets   # noqa: E402

PER_TARGET = (0.25, 0.5, 1, 2, 3, 5, 8, 12, 20, 30)     # budgets as average pings per target
KMAX = 30
MISSING_KM = 10000.0
ARMS = ['random pings + nearest', 'fiber + node offsets, round robin', 'traceroute model, round robin',
        'traceroute model, adaptive', 'oracle prober + nearest', 'oracle prober + traceroute model']


def hav(lat1, lon1, lat2, lon2):
    p1, p2 = np.radians(lat1), np.radians(lat2); dl = np.radians(lon2 - lon1)
    h = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
    return 2 * 6371.0 * np.arcsin(np.minimum(1.0, np.sqrt(h)))


def model_matrices(P, direct, ok, t0):
    n_s, n_d = len(P.src_node), len(P.dst_node)
    s_place = P.node_place[P.src_node]; d_place = P.node_place[P.dst_node]
    R = np.full((n_s, n_d), np.nan)
    R[P.src[ok], P.dst[ok]] = P.rtt[ok]
    fiber = SLACK * P.F[s_place][:, d_place].astype(float)
    fiber[~np.isfinite(fiber)] = np.nan
    rng = np.random.RandomState(0)
    fold = rng.randint(0, 5, size=len(P))
    tree = np.full((n_s, n_d), np.nan); offs = np.full((n_s, n_d), np.nan)
    for f in range(5):
        tr = ok & (fold != f); te = np.flatnonzero(ok & (fold == f))
        m = SinkTreeModel().fit(P, np.flatnonzero(tr))
        nodes, off = P.take(te)
        tree[P.src[te], P.dst[te]] = m.predict_paths(nodes, off, P.src[te], P.dst[te])[0]
        offs[P.src[te], P.dst[te]] = (SLACK * direct + node_offsets(P, P.rtt - SLACK * direct, tr))[te]
        print('fold %d fitted (%.0fs)' % (f, time.time() - t0), flush=True)
    miss = np.argwhere(np.isnan(tree) & np.isfinite(fiber))     # pairs never traced: route guessed
    if len(miss):
        m = SinkTreeModel().fit(P, np.flatnonzero(ok))
        g = m.predict_pairs(miss[:, 0], miss[:, 1])[0]
        tree[miss[:, 0], miss[:, 1]] = np.where(np.isfinite(g), g, fiber[miss[:, 0], miss[:, 1]])
        offs[miss[:, 0], miss[:, 1]] = fiber[miss[:, 0], miss[:, 1]]
    big = np.nanmax(R) * 3
    for M in (tree, offs):
        bad = np.isnan(M); M[bad] = fiber[bad]
        M[np.isnan(M)] = big
    return R, tree.astype(np.float32), offs.astype(np.float32)


def main():
    data = os.path.abspath(sys.argv[1])
    out = sys.argv[sys.argv.index('--out') + 1] if '--out' in sys.argv else os.path.join(data, 'upper_bound_geoloc.png')
    t0 = time.time()
    P, direct, via, ok = setup(data)
    n_s, n_d = len(P.src_node), len(P.dst_node)
    pl = np.asarray(P.meta['places'])
    s_ll = pl[P.node_place[P.src_node]]; d_ll = pl[P.node_place[P.dst_node]]
    R, tree, offs = model_matrices(P, direct, ok, t0)
    cand_dist = hav(d_ll[:, None, 0], d_ll[:, None, 1], d_ll[None, :, 0], d_ll[None, :, 1])      # target x candidate
    src_dist = hav(s_ll[:, None, 0], s_ll[:, None, 1], d_ll[None, :, 0], d_ll[None, :, 1])       # source x target
    same_host = np.array(P.meta['src_probe'])[:, None] == np.array(P.meta['dst_probe'])[None, :]
    avail = np.isfinite(R) & ~same_host
    targets = np.flatnonzero(avail.sum(axis=0) >= KMAX)
    nt = len(targets)
    print('targets %d, sources %d, candidates %d' % (nt, n_s, n_d))
    rng = np.random.RandomState(1)
    # traj[arm][j, k] = error of target j after its k-th ping (k = 0: nothing yet)
    traj = {a: np.full((nt, KMAX + 1), MISSING_KM) for a in ARMS[1:]}
    for j, t in enumerate(targets):
        S_all = np.flatnonzero(avail[:, t])
        r = R[S_all, t].astype(np.float32)
        order = rng.permutation(len(S_all))[:KMAX]
        cd = cand_dist[t]
        for name, M in (('fiber + node offsets, round robin', offs), ('traceroute model, round robin', tree)):
            sc = np.cumsum(np.abs(r[order][:, None] - M[S_all[order], :]), axis=0)
            traj[name][j, 1:] = cd[np.argmin(sc, axis=1)]
        A = np.abs(r[:, None] - tree[S_all, :])                 # source x candidate misfit
        # adaptive: spread of predictions over the 10 best candidates
        used = np.zeros(len(S_all), dtype=bool); sc = np.zeros(n_d, dtype=np.float32)
        for k in range(1, KMAX + 1):
            if k <= 2:
                i = int(order[k - 1])
            else:
                top = np.argpartition(sc, 10)[:10]
                sp = tree[np.ix_(S_all, top)].std(axis=1); sp[used] = -1
                i = int(np.argmax(sp))
            used[i] = True; sc = sc + A[i]
            traj['traceroute model, adaptive'][j, k] = cd[np.argmin(sc)]
        # oracle prober with the model estimator: the ping that leaves the smallest true error
        used = np.zeros(len(S_all), dtype=bool); sc = np.zeros(n_d, dtype=np.float32)
        for k in range(1, KMAX + 1):
            tot = sc[None, :] + A
            best_c = np.argmin(tot, axis=1)
            e = cd[best_c].copy(); e[used] = np.inf
            # ties on error: the ping that separates the winner from the runner-up most
            cand = np.flatnonzero(e <= e.min() + 1e-9)
            if len(cand) > 1:
                part = np.partition(tot[cand], 1, axis=1)
                i = int(cand[np.argmax(part[:, 1] - part[:, 0])])
            else:
                i = int(cand[0])
            used[i] = True; sc = tot[i]
            traj['oracle prober + traceroute model'][j, k] = e[i]
        # oracle prober with nearest: one ping, the closest source (further pings cannot help)
        traj['oracle prober + nearest'][j, 1:] = src_dist[S_all, t].min()
        if j % 150 == 0:
            print('  target %d/%d (%.0fs)' % (j, nt, time.time() - t0), flush=True)
    budgets = [int(round(x * nt)) for x in PER_TARGET]
    err = {}
    # round-robin arms: target j has floor(B / nt) pings, the first B mod nt targets one more
    perm = rng.permutation(nt)
    for a in ARMS[1:4]:
        err[a] = np.empty((len(budgets), nt))
        for bi, B in enumerate(budgets):
            k = np.full(nt, B // nt); k[perm[:B % nt]] += 1
            err[a][bi] = traj[a][np.arange(nt), np.minimum(k, KMAX)]
    # oracle probers: always the ping with the largest true-error reduction anywhere
    for a in ARMS[4:]:
        T = traj[a]; k = np.zeros(nt, dtype=int)
        heap = [(-(T[j, 0] - T[j, 1]), j) for j in range(nt)]
        heapq.heapify(heap)
        err[a] = np.empty((len(budgets), nt)); spent = 0; bi = 0
        while bi < len(budgets):
            if spent == budgets[bi]:
                err[a][bi] = T[np.arange(nt), k]; bi += 1
                continue
            if not heap or -heap[0][0] <= 0:           # no ping helps any more: the curve is flat from here
                err[a][bi:] = T[np.arange(nt), k]; break
            g, j = heapq.heappop(heap)
            k[j] += 1; spent += 1
            if k[j] < KMAX:
                heapq.heappush(heap, (-(T[j, k[j]] - T[j, k[j] + 1]), j))
    # random pairs + nearest
    pairs = np.argwhere(avail[:, targets]); pairs = pairs[rng.permutation(len(pairs))]
    a = ARMS[0]; err[a] = np.empty((len(budgets), nt))
    for bi, B in enumerate(budgets):
        s, j = pairs[:B, 0], pairs[:B, 1]
        best = np.full(nt, np.inf); who = np.full(nt, -1)
        o = np.argsort(-R[s, targets[j]])               # ascending RTT wins the last write
        best_src = np.full(nt, -1); best_src[j[o]] = s[o]
        e = np.full(nt, MISSING_KM); got = best_src >= 0
        e[got] = src_dist[best_src[got], targets[got]]
        err[a][bi] = e
    print('\n%-36s' % 'total pings' + ''.join('%9d' % b for b in budgets))
    print('%-36s' % 'average pings per target' + ''.join('%9g' % x for x in PER_TARGET))
    for stat, fn in (('mean km', np.mean), ('median km', np.median)):
        print(stat)
        for a in ARMS:
            print('  %-34s' % a + ''.join('%9.0f' % fn(err[a][bi]) for bi in range(len(budgets))))
    print('within 50 km')
    for a in ARMS:
        print('  %-34s' % a + ''.join('%8.0f%%' % (100 * np.mean(err[a][bi] <= 50)) for bi in range(len(budgets))))
    np.savez(os.path.splitext(out)[0] + '.npz', budgets=np.asarray(budgets), arms=np.asarray(ARMS), **{'err_%d' % i: err[a] for i, a in enumerate(ARMS)})
    plot(err, budgets, out, nt)
    print('figure: ' + out)


def plot(err, budgets, out, n_t):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    col = {ARMS[0]: '#7f7f7f', ARMS[1]: '#D55E00', ARMS[2]: '#56B4E9', ARMS[3]: '#0072B2', ARMS[4]: '#000000', ARMS[5]: '#009E73'}
    x = np.asarray(budgets) / n_t
    fig, axes = plt.subplots(1, 2, figsize=(13.5, 5.4), sharex=True)
    for ax, (stat, fn) in zip(axes, (('Mean error (km)', np.mean), ('Median error (km)', np.median))):
        ends = []
        for a in ARMS:
            y = [max(fn(err[a][bi]), 1.0) for bi in range(len(budgets))]
            ax.plot(x, y, color=col[a], lw=2, ls='--' if a.startswith('oracle') else '-', marker='o', ms=4)
            ends.append((y[-1], a))
        ends.sort(); last = None
        for yv, a in ends:                              # direct labels, pushed apart where lines end together
            ly = yv if last is None else max(yv, last * 1.4)
            ax.annotate(a, (x[-1], ly), xytext=(8, 0), textcoords='offset points', va='center', fontsize=8.5, color=col[a])
            last = ly
        ax.set_xscale('log'); ax.set_yscale('log')
        ax.set_xticks(x); ax.set_xticklabels(['%g' % v for v in PER_TARGET])
        ax.set_xlabel('Total budget, as average pings per target'); ax.set_title(stat, loc='left', fontsize=11)
        ax.grid(True, which='major', color='#dddddd', lw=0.6); ax.set_axisbelow(True)
        for sp in ('top', 'right'):
            ax.spines[sp].set_visible(False)
        ax.set_xlim(x[0] * 0.9, x[-1] * 9)
    axes[1].text(x[0], 1.15, 'bottom of the axis = exact location (0 km)', fontsize=8, color='#666666')
    fig.suptitle('Anchor mesh, %d targets, shared ping budget (unpinged target = 10,000 km). Dashed: oracle probers.' % n_t,
                 x=0.01, ha='left', fontsize=11)
    fig.tight_layout(rect=(0, 0, 1, 0.95))
    fig.savefig(out, dpi=150)


if __name__ == '__main__':
    main()
