"""
Figure: the v2 PRODUCT likelihood is robust to learned offsets; the v1
mean-anchored wall is not.

Real RIPE Atlas measurements (pinned small world, 300 targets, geodesic
base, uniform variances).  Each row's `mean_off` is inflated by a
HETEROGENEOUS per-source amount in [0, 2*DELTA] ms — emulating what the
EM's learned per-node offsets plus the atlas's per-path floor
over-predictions do to the model mean (the measured Bekasi/Tokyo
failure mechanism of run _asym_small_v1: some rows' means end up far
above reality, others stay honest).  Estimators:

  gaussian      — symmetric loss (the historical baseline)
  asym v1       — Laplace detours + wall anchored at the MODEL MEAN
                  (the first wiring): where the mean over-predicts,
                  honest readings get walled AT THE TRUTH.  NOTE it is
                  genuinely strong at low, HOMOGENEOUS inflation (it
                  acts as a well-calibrated tight cap) — its failure is
                  specifically heterogeneous over-prediction at scale.
  asym v2 (5ms) — the product with a 5 ms disk edge: robust anchor,
                  but ~30 accumulated Laplace pulls can bend the soft
                  edge by up to ~20 ms (violations without collapse)
  asym v2 (2ms) — the production default: same product, stiffer edge —
                  matches v1's best-case error with ZERO >5 ms
                  violations at every inflation level

  (left)  median error vs offset inflation
  (right) fraction of estimates violating the target's TIGHTEST
          reading's physics disk by > 5 ms

Run directly:
    cd ~/Documents/smarter-igreedy
    python tests/plot_asymmetric_offset_sweep.py

Saves:  tests/asymmetric_offset_sweep.pdf (+ .png)
"""

import os
import pickle
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from scipy.optimize import minimize

from probabilistic_helpers import (
    additive_map_location, KM_PER_MS, ASYMMETRIC_NOISE,
    ADDITIVE_WALL_SIGMA_MS,
)
from utils import get_distance, _normalize_latlon

WORLD = os.path.join(os.path.dirname(__file__), '..', 'cache',
                     'world_100src_300dst_div4.pkl')
DEFAULT_OUTPUT = os.path.join(os.path.dirname(__file__),
                              'asymmetric_offset_sweep.pdf')
DELTAS = [0.0, 10.0, 20.0, 40.0, 80.0]
BASE_OFF, VAR = 5.0, 1400.0


def inflation_factor(src):
    """Deterministic per-source factor in [0, 2] (mean 1): the
    heterogeneity is the point — see module docstring."""
    return (hash(src) % 1000) / 500.0


def v1_map_location(rows, starts):
    """The retired mean-anchored variant, kept here ONLY to draw its
    failure curve: Laplace detours + 5 ms wall at base+offsets."""
    wall_2s2 = 2.0 * ADDITIVE_WALL_SIGMA_MS ** 2

    def nll(x):
        t = 0.0
        for vp_loc, rtt, mo, var in rows:
            r = rtt - get_distance((x[0], x[1]), vp_loc) / KM_PER_MS - mo
            t += r / np.sqrt(var) if r >= 0 else r * r / wall_2s2
        return t

    best, bv = None, np.inf
    for s in starts:
        res = minimize(nll, np.array(s), method='Nelder-Mead',
                       tol=1e-4, options={'maxiter': 500})
        if res.fun < bv:
            best, bv = res.x, res.fun
    return _normalize_latlon(float(best[0]), float(best[1]))


def main(output=DEFAULT_OUTPUT):
    w = pickle.load(open(WORLD, 'rb'))['target_data']
    a2l = w['address_to_loc']
    per_tgt = {}
    for src, d in w['loc_loc_meas'].items():
        for tgt, rtts in d.items():
            per_tgt.setdefault(tgt, []).append((src, a2l[src],
                                                float(min(rtts))))

    fitters = {
        'gaussian (symmetric)':
            lambda rows, starts: additive_map_location(rows, starts),
        'asym v1: wall at model mean':
            v1_map_location,
        'asym v2, 5 ms disk edge':
            lambda rows, starts: additive_map_location(
                rows, starts, noise_model=ASYMMETRIC_NOISE,
                wall_sigma_ms=5.0),
        'asym v2, 2 ms disk edge (default)':
            lambda rows, starts: additive_map_location(
                rows, starts, noise_model=ASYMMETRIC_NOISE),
        'STRICT product: 5 ms ring stiffness × hard disk':
            lambda rows, starts: additive_map_location(
                rows, starts, noise_model=ASYMMETRIC_NOISE,
                below_sigma_ms=5.0, hard_cap_slope=1.0),
    }
    med = {k: [] for k in fitters}
    vio = {k: [] for k in fitters}
    for delta in DELTAS:
        errs = {k: [] for k in fitters}
        viols = {k: 0 for k in fitters}
        for tgt, obs in sorted(per_tgt.items()):
            truth = a2l[tgt]
            obs = sorted(obs, key=lambda o: o[2])
            rows = [(vloc, rtt,
                     BASE_OFF + delta * inflation_factor(src), VAR)
                    for src, vloc, rtt in obs]
            starts = [o[1] for o in obs[:2]]
            _src, best_vp, best_rtt = obs[0]
            for name, fit in fitters.items():
                est = fit(rows, starts)
                errs[name].append(get_distance(est, truth))
                v_ms = get_distance(est, best_vp) / KM_PER_MS - best_rtt
                if v_ms > 5.0:
                    viols[name] += 1
        n = len(per_tgt)
        for name in fitters:
            med[name].append(float(np.median(errs[name])))
            vio[name].append(viols[name] / n)
        print(f'delta={delta:5.1f}  ' + '  '.join(
            f'{name.split(":")[0]}: {med[name][-1]:5.0f} km '
            f'({vio[name][-1]:4.0%} viol)' for name in fitters), flush=True)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.6))
    colors = {'gaussian (symmetric)': '#c44',
              'asym v1: wall at model mean': '#e90',
              'asym v2, 5 ms disk edge': '#7ac',
              'asym v2, 2 ms disk edge (default)': '#26a',
              'STRICT product: 5 ms ring stiffness × hard disk': '#161'}
    for name in fitters:
        ax1.plot(DELTAS, med[name], 'o-', color=colors[name], label=name)
        ax2.plot(DELTAS, vio[name], 'o-', color=colors[name], label=name)
    ax1.set_xlabel('mean per-row offset inflation (ms; heterogeneous '
                   'in [0, 2Δ] per source)\n(emulates learned offsets '
                   '+ atlas floor over-prediction)')
    ax1.set_ylabel('median error over 300 real targets (km)')
    ax1.set_title('estimate quality vs learned-offset inflation')
    ax1.grid(alpha=0.3)
    ax1.legend(fontsize=8)
    ax2.set_xlabel('offset inflation added to the model mean (ms)')
    ax2.set_ylabel("fraction violating the tightest reading's\n"
                   'physics disk by > 5 ms')
    ax2.set_title('physical consistency of the estimates')
    ax2.set_ylim(-0.02, 1.0)
    ax2.grid(alpha=0.3)
    fig.suptitle('Product likelihood (v2): the physics anchor does not '
                 'move with learned offsets — real RIPE measurements',
                 y=1.0)
    fig.tight_layout()
    fig.savefig(output, bbox_inches='tight')
    fig.savefig(output.replace('.pdf', '.png'), dpi=150,
                bbox_inches='tight')
    print(f'wrote {output} (+ .png)')


if __name__ == '__main__':
    main()
