"""How far does a routing observation carry over to another source, and does it depend on where one is?  (Tom's question)
RIPE Atlas anchor-to-anchor paths, detours as in detour_days.py.

usage: python extendability.py --base BASE.pkl --out DIR
Two sources, all destinations both reached: transfer S = 2 x (both detour through the same country) / (detours of one +
detours of the other). Pairs of sources with >= 20 detours together, <= 2000 km apart, same country or not.
Then S is predicted (ridge regression, penalty chosen inside the training pairs) from distance; + border; + same network;
+ location (smooth bumps over the map at the pair's midpoint, separately for pairs across a border); or, instead of
location, + the country names. Scored on held-out sources (no training pair touches them) and on held-out countries.
Every country pair weighs the same in the main score, or Germany's 100+ anchors would be most of it.
"""
import argparse
import collections
import os

import multiprocessing as mp
import numpy as np

import eval_extra_paths as E
from atlas_vs_mlab import _hubs
from extra_paths import _xyz
from rules_vs_model import write_csv

MAX_KM, MIN_DET = 2000., 20
BINS = [0, 50, 200, 500, 1000, 2000]
SHOW = [('FR', 'GB'), ('IN', 'PK'), ('DE', 'NL'), ('DE', 'FR'), ('ES', 'PT'), ('CA', 'US'), ('IN', 'SG'), ('GR', 'TR'), ('AR', 'BR'), ('JP', 'KR'), ('RU', 'KZ'), ('AU', 'NZ')]


def transfer(H, a, b):
    """H: source x destination, country detoured through (-1 direct, -2 not measured) -> (same detours, detours on both sides) per pair."""
    x, y = H[a], H[b]; ok = (x != -2) & (y != -2)
    return ((x == y) & (x >= 0) & ok).sum(1), ((x >= 0) & ok).sum(1) + ((y >= 0) & ok).sum(1)


def r2(y, p, w):
    return 1 - (w * (y - p) ** 2).sum() / (w * (y - (w * y).sum() / w.sum()) ** 2).sum()


def ridge(X, y, w, lam):
    mx, my = (w[:, None] * X).sum(0) / w.sum(), (w * y).sum() / w.sum(); Z = (X - mx) * np.sqrt(w / w.mean())[:, None]
    b = np.linalg.solve(Z.T @ Z + lam * len(y) * np.eye(X.shape[1]), Z.T @ ((y - my) * np.sqrt(w / w.mean())))
    return lambda Q: (Q - mx) @ b + my


def held_out(X, y, w, fa, fb, k=5):
    """Prediction of each pair whose two ends are in the same fold, from pairs with neither end in it (NaN elsewhere)."""
    p = np.full(len(y), np.nan)
    for f in range(k):
        te = (fa == f) & (fb == f); tr = (fa != f) & (fb != f); g = (f + 1) % k; iv = tr & (fa == g) & (fb == g); it = tr & (fa != g) & (fb != g)
        if not te.any():
            continue
        lam = min((1e-5, 1e-4, 1e-3, 1e-2, 1e-1), key=lambda l: (w[iv] * (y[iv] - ridge(X[it], y[it], w[it], l)(X[iv])) ** 2).sum())
        p[te] = np.clip(ridge(X[tr], y[tr], w[tr], lam)(X[te]), 0, 1)
    return p


def country_weights(ca, cb):
    k = [tuple(sorted(x)) for x in zip(ca, cb)]; n = collections.Counter(k)
    return np.array([1 / n[x] for x in k])


def load(base, workers=16):
    P = E.load_base(base); direct, phys = E.usable(P); sp, _ = E._probes(P); ix = np.flatnonzero(phys & (sp > 0)); E.W['P'] = P
    with mp.get_context('fork').Pool(workers) as pool:
        hub = np.concatenate(pool.map(_hubs, np.array_split(ix, workers * 16), chunksize=1)).astype(int)
    cc = np.array(E.place_countries(P.meta['places'])); names = sorted(set(cc)); cid = np.array([names.index(c) for c in cc])
    S = np.unique(P.src[ix]); ns = P.src_node[S]; row = np.searchsorted(S, P.src[ix])
    H = np.full((len(S), int(P.dst.max()) + 1), -2, dtype=np.int16); H[row, P.dst[ix]] = np.where(hub >= 0, cid[P.node_place[np.maximum(hub, 0)]], -1)
    L = np.full(H.shape, np.nan, dtype=np.float32); L[row, P.dst[ix]] = np.log2(P.rtt[ix] / direct[ix]); far = np.full(H.shape, np.nan, dtype=np.float32); far[row, P.dst[ix]] = direct[ix]
    up = [collections.Counter() for _ in S]                     # commonest first network after the source's own
    for i, r in zip(ix, row):
        a = P.node_as[P.path_nodes(i)]; o = a[(a > 0) & (a != P.node_as[ns[r]])]
        if len(o):
            up[r][int(o[0])] += 1
    return dict(H=H, L=L, far=far, probe=np.asarray(P.meta['src_probe'])[S],
                cc=cc[P.node_place[ns]], net=P.node_as[ns], xyz=_xyz([P.meta['places'][p] for p in P.node_place[ns]]), up=np.array([u.most_common(1)[0][0] if u else -1 for u in up]))


def main():
    ap = argparse.ArgumentParser(); ap.add_argument('--base', required=True); ap.add_argument('--out', required=True); a = ap.parse_args(); s = load(a.base)
    H, cc, xyz = s['H'], s['cc'], s['xyz']; n = len(H); A, B = np.triu_indices(n, 1)
    km = 2 * 6371 * np.arcsin(np.minimum(np.linalg.norm(xyz[A] - xyz[B], axis=1) / 2, 1)); m = km <= MAX_KM; A, B, km = A[m], B[m], km[m]
    parts = [transfer(H, A[c], B[c]) for c in np.array_split(np.arange(len(A)), 200)]
    same, det = (np.concatenate(x) for x in zip(*parts)); m = det >= MIN_DET; A, B, km, same, det = A[m], B[m], km[m], same[m], det[m]
    y = 2 * same / det; ca, cb = cc[A], cc[B]; border = ca != cb; net = (s['net'][A] == s['net'][B]) & (s['net'][A] > 0); up = (s['up'][A] == s['up'][B]) & (s['up'][A] >= 0); w = country_weights(ca, cb)
    print('%d sources, %d pairs of sources up to %d km apart (%d across a border, %d in one network), %d countries' % (n, len(y), MAX_KM, border.sum(), net.sum(), len(set(ca) | set(cb))))
    halves = [transfer(H[:, h::2], A, B) for h in (0, 1)]; ok = (halves[0][1] >= 10) & (halves[1][1] >= 10); u, v = (2 * h[0][ok] / h[1][ok] for h in halves)
    r = np.corrcoef(u, v)[0, 1]; print('reliability: S on half of the destinations against the other half r = %.2f, so about %.2f of its variance can be predicted at all\n' % (r, 2 * r / (1 + r)))
    avg = lambda q: '%5.2f (%6d)' % ((w[q] * y[q]).sum() / w[q].sum(), q.sum()) if q.sum() >= 10 else '   -  (%6d)' % q.sum()
    print('mean transfer (pairs), country pairs weighted equally\n  %-12s %-16s %-16s | %-16s %-16s | %-16s %-16s' % ('km', 'same country', 'across a border', 'same network', 'other network', 'same upstream', 'other upstream'))
    for lo, hi in zip(BINS, BINS[1:]):
        b = (km >= lo) & (km < hi) if hi < 2000 else km >= lo
        print('  %4d-%-6d ' % (lo, hi), avg(b & ~border), avg(b & border), '|', avg(b & net), avg(b & ~net), '|', avg(b & up & ~net), avg(b & ~up & ~net))
    short = np.where(np.nan_to_num(s['far'], nan=1e9) <= 60, H, -2); long = np.where(np.nan_to_num(s['far'], nan=-1) > 60, H, -2)
    for label, K in (('destinations within 60 ms of fiber', short), ('destinations farther', long)):
        t, d = transfer(K, A, B); q = d >= 10; z = 2 * t[q] / d[q]; print('  %-36s same country %.2f, across a border %.2f  (%d pairs)' % (label, *((w[q] * z)[g].sum() / w[q][g].sum() for g in (~border[q], border[q])), q.sum()))
    rows = []
    g = collections.defaultdict(list)
    for i, k in enumerate(zip(ca, cb)):
        g[tuple(sorted(k))].append(i)
    for k, i in g.items():
        ends = set(A[i]) | set(B[i]); rtt = [float(np.nanmedian(np.abs(s['L'][A[j]] - s['L'][B[j]]))) for j in i[:300]]
        rows.append(dict(cc1=k[0], cc2=k[1], pairs=len(i), sources=len(ends), networks=len(set(s['net'][list(ends)])), transfer=round(float(y[i].mean()), 3), transfer_other_networks=round(float(y[i][~net[i]].mean()), 3) if (~net[i]).any() else '',
                         lowest_quarter=round(float(np.percentile(y[i], 25)), 3), highest_quarter=round(float(np.percentile(y[i], 75)), 3), median_km=round(float(np.median(km[i]))), rtt_ratio=round(2 ** float(np.median(rtt)), 2)))
    rows.sort(key=lambda r: -r['transfer']); write_csv(os.path.join(a.out, 'extendability_countries.csv'), rows); T = {(r['cc1'], r['cc2']): r for r in rows}
    line = lambda r: print('  %(cc1)s-%(cc2)s  transfer %(transfer).2f (middle half %(lowest_quarter).2f-%(highest_quarter).2f)  %(pairs)5d pairs of %(sources)3d sources in %(networks)3d networks, %(median_km)4d km, typical delay ratio %(rtt_ratio).2f' % r)
    print('\nwithin one country, at least 5 sources: highest and lowest'); d = [r for r in rows if r['cc1'] == r['cc2'] and r['sources'] >= 5]
    for r in d[:10] + d[-12:]:
        line(r)
    print('named pairs')
    for k in SHOW + [('FR', 'FR'), ('GB', 'GB'), ('IN', 'IN'), ('PK', 'PK')]:
        line(T[tuple(sorted(k))]) if tuple(sorted(k)) in T else print('  %s-%s  too few detours or too far' % k)
    # ---- what predicts transfer
    lk = np.log10(np.maximum(km, 10)); dist = np.stack([np.maximum(0, lk - c) for c in np.linspace(1, 3.1, 6)], 1); mid = xyz[A] + xyz[B]; mid /= np.linalg.norm(mid, axis=1)[:, None]
    C0 = [xyz[0]]
    while len(C0) < 120:                                         # spread the bumps over where the sources are
        C0.append(xyz[np.argmax(np.min(np.stack([np.linalg.norm(xyz - c, axis=1) for c in C0]), 0))])
    gap = np.stack([2 * 6371 * np.arcsin(np.minimum(np.linalg.norm(mid - c, axis=1) / 2, 1)) for c in C0], 1); bump = np.concatenate([np.exp(-.5 * (gap / z) ** 2) for z in (500., 2000.)], 1)
    b1 = border[:, None].astype(float); n1 = net[:, None].astype(float); names = sorted(set(cc)); hot = np.stack([(ca == c).astype(float) + (cb == c) for c in names], 1)
    base = np.concatenate([dist, b1, b1 * dist], 1); own = np.concatenate([base, n1, n1 * dist], 1); u1 = up[:, None].astype(float)
    M = collections.OrderedDict([('distance', dist), ('+ border', base), ('+ same network', own), ('+ location', np.concatenate([own, bump, b1 * bump], 1)), ('+ country names (instead)', np.concatenate([own, hot, b1 * hot], 1)),
                                 ('+ location + same upstream', np.concatenate([own, bump, b1 * bump, u1, u1 * dist], 1))])
    fs = E.anchor_fold(s['probe']); fc = np.array([E.as_fold(c) for c in cc]); _, ia = np.unique(cc, return_inverse=True); rng = np.random.RandomState(0); W = [np.bincount(rng.randint(len(names), size=len(names)), minlength=len(names)) for _ in range(1000)]
    for label, f in (('held-out sources', fs), ('held-out countries', fc)):
        Q = {k: held_out(X, y, w, f[A], f[B]) for k, X in M.items()}; q = np.isfinite(Q['distance'])
        print('\n%s: %d pairs, %d country pairs; R2 (country pairs equal | every pair equal)' % (label, q.sum(), len({tuple(sorted(x)) for x in zip(ca[q], cb[q])})))
        for k, p in Q.items():
            print('  %-28s %6.3f | %6.3f   typical miss %.3f' % (k, r2(y[q], p[q], w[q]), r2(y[q], p[q], np.ones(q.sum())), (w[q] * np.abs(y[q] - p[q])).sum() / w[q].sum()))
        for p1, p0 in (('+ border', 'distance'), ('+ same network', '+ border'), ('+ location', '+ same network'), ('+ country names (instead)', '+ same network'), ('+ location', '+ country names (instead)'), ('+ location + same upstream', '+ location')):
            dr = []
            for z in W:                                          # resample countries; a pair counts with both of its countries
                zw = w[q] * z[ia[A[q]]] * np.where(border[q], z[ia[B[q]]], 1)
                if (zw > 0).sum() > 20:
                    dr.append(r2(y[q], Q[p1][q], zw) - r2(y[q], Q[p0][q], zw))
            print('    %-28s over %-28s %+.3f [%+.3f, %+.3f]' % (p1, p0, r2(y[q], Q[p1][q], w[q]) - r2(y[q], Q[p0][q], w[q]), *np.percentile(dr, [2.5, 97.5])))


if __name__ == '__main__':
    main()
