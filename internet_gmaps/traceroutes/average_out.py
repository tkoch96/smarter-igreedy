"""Do the model's errors on ordinary (non-detour) pairs average out across probes?

Locate each anchor target from N random source anchors by matching observed RTTs to a
model's predictions for every candidate site (one free offset per target), as in the
noise sweep. Models:
  direct            1.3 x fiber floor
  detours fixed     as direct, but detour pairs use their own observed route
  own route         1.3 x floor along every pair's observed cities
  shuffled          'detours fixed', with its errors shuffled among sources within each
                    candidate: same error sizes, no structure. If errors were independent
                    this is what the real model would achieve.
usage: python average_out.py DATA_DIR
"""
import sys, os, warnings
import numpy as np
from predict_eval import load, SLACK
warnings.filterwarnings('ignore')


def hav(lat1, lon1, lat2, lon2):
    p1, p2 = np.radians(lat1), np.radians(lat2); dl = np.radians(lon2 - lon1)
    h = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
    return 2 * 6371.0 * np.arcsin(np.minimum(1, np.sqrt(h)))


def main():
    L = load(sys.argv[1]); A = L['anchors']
    S = np.unique(L['src']); T = np.unique(L['dst']); si = {p: i for i, p in enumerate(S)}; ti = {p: i for i, p in enumerate(T)}
    i_, j_ = np.array([si[x] for x in L['src']]), np.array([ti[x] for x in L['dst']])
    sh = (len(S), len(T))
    R = np.full(sh, np.nan); Md = np.full(sh, np.nan); Mv = np.full(sh, np.nan); Mf = np.full(sh, np.nan)
    R[i_, j_] = L['rtt']; Md[i_, j_] = SLACK * L['direct']; Mv[i_, j_] = SLACK * L['via']
    Mf[i_, j_] = SLACK * np.where(L['hub'] >= 0, L['via'], L['direct'])
    tl = np.array([[A[p]['geometry']['coordinates'][1], A[p]['geometry']['coordinates'][0]] for p in T])
    sl = np.array([[A[p]['geometry']['coordinates'][1], A[p]['geometry']['coordinates'][0]] for p in S])
    DD = hav(tl[:, None, 0], tl[:, None, 1], tl[None, :, 0], tl[None, :, 1])
    rng = np.random.default_rng(31415)
    E = R - Mf; Msh = np.full(sh, np.nan)
    for c in range(sh[1]):
        ok = np.flatnonzero(np.isfinite(E[:, c])); Msh[ok, c] = R[ok, c] - E[rng.permutation(ok), c]
    res = R - Mf; res = res - np.nanmedian(res, axis=0, keepdims=True)
    sig = 1.4826 * np.nanmedian(np.abs(res)); Miid = R + sig * rng.standard_normal(sh)
    print('sources %d, targets %d, density %.2f; error spread of detours-fixed model after a per-target offset: %.1f ms' % (
        sh[0], sh[1], np.isfinite(R).mean(), sig))
    NS = [10, 30, 100, 300]
    models = [('direct', Md), ('detours fixed', Mf), ('own route everywhere', Mv), ('shuffled (same errors, no structure)', Msh),
              ('truth + Gaussian noise of same spread', Miid)]
    print('%-40s' % 'median location error (km), N sources =', ' '.join('%7d' % N for N in NS))
    idxs = {}
    for N in NS:
        for t in range(sh[1]):
            ok = np.flatnonzero(np.isfinite(R[:, t]) & (S != T[t]))
            idxs[(t, N)] = np.random.default_rng(7919 * t + N).choice(ok, size=min(N, len(ok)), replace=False)
    for name, M in models:
        out = []
        for N in NS:
            errs = np.empty(sh[1])
            for t in range(sh[1]):
                idx = idxs[(t, N)]
                r = R[idx, t][:, None] - M[idx]
                cnt = np.isfinite(r).sum(0); b = np.nanmedian(r, axis=0); sc = np.nanmean(np.abs(r - b), axis=0)
                sc[cnt < max(2, 0.5 * len(idx))] = np.inf
                errs[t] = DD[int(np.argmin(sc)), t]
            out.append(np.median(errs))
        print('%-40s' % name, ' '.join('%7.0f' % x for x in out), flush=True)
    out = []
    for N in NS:
        errs = np.empty(sh[1])
        for t in range(sh[1]):
            idx = idxs[(t, N)]; v = idx[int(np.argmin(R[idx, t]))]
            errs[t] = hav(sl[v, 0], sl[v, 1], tl[t, 0], tl[t, 1])
        out.append(np.median(errs))
    print('%-40s' % 'nearest anchor (no model)', ' '.join('%7.0f' % x for x in out))
    # structure: correlation of residual profiles (over targets) between two sources, by separation
    Z = res.copy(); Z[L_det(L, i_, j_, sh)] = np.nan
    Z = Z - np.nanmedian(Z, axis=1, keepdims=True)
    Zc = np.clip(Z, -60, 60); ok = np.isfinite(Zc); Z0 = np.where(ok, Zc, 0.0)
    num = Z0 @ Z0.T; cnt = ok.astype(float) @ ok.astype(float).T; sq = (Z0 ** 2) @ ok.astype(float).T
    cor = num / np.sqrt(sq * sq.T + 1e-12)
    dS = hav(sl[:, None, 0], sl[:, None, 1], sl[None, :, 0], sl[None, :, 1]); iu = np.triu_indices(sh[0], 1)
    c, d, k = cor[iu], dS[iu], cnt[iu]
    asn = np.array([A[p]['as_v4'] for p in S]); same = (asn[:, None] == asn[None, :])[iu]
    print('\ncorrelation between two sources\' error profiles on NON-detour pairs (0 = independent):')
    for lo, hi in ((0, 50), (50, 300), (300, 1000), (1000, 3000), (3000, 1e9)):
        m = (d >= lo) & (d < hi) & (k >= 100)
        print('  %5g-%-6s km: %.2f (pairs %d)   same network: %s' % (lo, '%g' % hi if hi < 1e8 else '+', np.median(c[m]), m.sum(),
              ('%.2f (n=%d)' % (np.median(c[m & same]), (m & same).sum())) if (m & same).sum() else '-'))


def L_det(L, i_, j_, sh):
    D = np.zeros(sh, bool); D[i_, j_] = L['hub'] >= 0
    return D


if __name__ == '__main__':
    main()
