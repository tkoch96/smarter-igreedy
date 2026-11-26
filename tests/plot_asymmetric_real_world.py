"""
World-map figure: gaussian vs one-sided (asymmetric) residual loss on
REAL RIPE Atlas measurements from the pinned diverse small world
(cache/world_100src_300dst_div4.pkl).

For every one of the 300 targets, the target's actual min-RTTs from its
measuring VPs are fit twice with `additive_map_location` — identical
rows, identical starts, UNIFORM variance/offset priors (no EM, no fiber
model, no node search): the comparison isolates the residual LOSS SHAPE
alone on real data.

  (top)     the real Kazakhstan case (target 81.211.203.0, the measured
            inversion pinned in test_hard_cap.py): 38 real VPs colored
            by their measured min-RTT on a world map (backdrop = the
            fiber-atlas graph nodes).  The symmetric gaussian drags the
            estimate ~14,000 km into the mid-Atlantic detour-ring
            intersection; the asymmetric loss lands ~1,200 km from
            truth, inside the 16.8 ms reading's physics disk.

  (bottom)  left: zoom on Central Asia.  right: per-target error
            scatter over ALL 300 real targets, gaussian vs asymmetric.

Run directly:
    cd ~/Documents/smarter-igreedy
    python tests/plot_asymmetric_real_world.py

Saves:  tests/asymmetric_real_world.pdf (+ .png)
"""

import sys, os, pickle
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from probabilistic_helpers import (
    additive_map_location, KM_PER_MS, ASYMMETRIC_NOISE,
)
from utils import get_distance

ROOT = os.path.join(os.path.dirname(__file__), '..')
WORLD = os.path.join(ROOT, 'cache', 'world_100src_300dst_div4.pkl')
GRAPH = os.path.join(ROOT, 'internet_gmaps', 'data', 'graph_2026-07-04.npz')
DEFAULT_OUTPUT = os.path.join(os.path.dirname(__file__),
                              'asymmetric_real_world.pdf')

SHOWCASE = '81.211.203.0'         # the measured Kazakhstan inversion
OFF, VAR = 5.0, 1400.0            # uniform priors — no EM in this demo


def load_per_target():
    w = pickle.load(open(WORLD, 'rb'))
    td = w['target_data']
    a2l = td['address_to_loc']
    per_tgt = {}
    for src, d in td['loc_loc_meas'].items():
        sloc = a2l[src]
        for tgt, rtts in d.items():
            per_tgt.setdefault(tgt, []).append((sloc, float(min(rtts))))
    return per_tgt, a2l


def fit_both(obs):
    obs = sorted(obs, key=lambda o: o[1])
    rows = [(vp, rtt, OFF, VAR) for vp, rtt in obs]
    starts = [o[0] for o in obs[:2]]
    eg = additive_map_location(rows, starts)
    ea = additive_map_location(rows, starts, noise_model=ASYMMETRIC_NOISE)
    return eg, ea


def geodesic_circle(center, radius_km, n=240):
    lat0, lon0 = np.radians(center)
    d = radius_km / 6371.0
    b = np.linspace(0, 2 * np.pi, n)
    lat = np.arcsin(np.sin(lat0) * np.cos(d)
                    + np.cos(lat0) * np.sin(d) * np.cos(b))
    lon = lon0 + np.arctan2(np.sin(b) * np.sin(d) * np.cos(lat0),
                            np.cos(d) - np.sin(lat0) * np.sin(lat))
    lat, lon = np.degrees(lat), (np.degrees(lon) + 540) % 360 - 180
    lon = np.where(np.abs(np.diff(lon, prepend=lon[0])) > 90, np.nan, lon)
    return lat, lon


def draw_backdrop(ax):
    z = np.load(GRAPH)
    ax.scatter(z['node_lon'], z['node_lat'], s=0.35, c='0.68',
               marker='.', linewidths=0, rasterized=True, zorder=0)
    ax.set_facecolor('#f4f7fb')


def main(output=DEFAULT_OUTPUT):
    per_tgt, a2l = load_per_target()

    errs_g, errs_a, showcase = [], [], None
    for tgt, obs in sorted(per_tgt.items()):
        truth = a2l[tgt]
        eg, ea = fit_both(obs)
        errs_g.append(get_distance(eg, truth))
        errs_a.append(get_distance(ea, truth))
        if tgt == SHOWCASE:
            showcase = (obs, truth, eg, ea)
    errs_g, errs_a = np.array(errs_g), np.array(errs_a)
    obs, truth, eg, ea = showcase
    obs = sorted(obs, key=lambda o: o[1])
    err_g, err_a = get_distance(eg, truth), get_distance(ea, truth)

    fig = plt.figure(figsize=(12.5, 10))
    gs = fig.add_gridspec(2, 2, height_ratios=[1.55, 1.0], hspace=0.22,
                          wspace=0.16)

    # ---- top: world map, showcase target ---------------------------------
    ax = fig.add_subplot(gs[0, :])
    draw_backdrop(ax)
    vlon = [vp[1] for vp, _ in obs]
    vlat = [vp[0] for vp, _ in obs]
    rtts = [r for _, r in obs]
    sc = ax.scatter(vlon, vlat, c=rtts, cmap='plasma_r', s=48, zorder=3,
                    edgecolors='k', linewidths=0.4,
                    norm=matplotlib.colors.LogNorm(vmin=min(rtts),
                                                   vmax=max(rtts)))
    fig.colorbar(sc, ax=ax, shrink=0.75, pad=0.01,
                 label='measured min-RTT (ms, real RIPE Atlas)')
    # physics disk of the best reading
    best_vp, best_rtt = obs[0]
    clat, clon = geodesic_circle(best_vp, best_rtt * KM_PER_MS)
    ax.plot(clon, clat, ls='--', lw=1.8, color='#c0f',
            label=f'physics disk of best reading ({best_rtt:.1f} ms '
                  f'→ ≤{best_rtt * KM_PER_MS:,.0f} km)', zorder=4)
    ax.scatter(truth[1], truth[0], marker='o', s=130, facecolors='none',
               edgecolors='#0a0', linewidths=2.6, zorder=5,
               label=f'truth ({SHOWCASE}, Kazakhstan)')
    ax.scatter(eg[1], eg[0], marker='X', s=170, c='#d22', edgecolors='w',
               linewidths=0.8, zorder=5,
               label=f'gaussian MAP — {err_g:,.0f} km off')
    ax.scatter(ea[1], ea[0], marker='P', s=170, c='#15c', edgecolors='w',
               linewidths=0.8, zorder=5,
               label=f'asymmetric MAP — {err_a:,.0f} km off')
    ax.set_xlim(-180, 180)
    ax.set_ylim(-62, 84)
    ax.set_xticks([]), ax.set_yticks([])
    ax.legend(loc='upper left', fontsize=9, framealpha=0.95)
    ax.set_title(f'real target {SHOWCASE}: {len(obs)} real min-RTTs, '
                 'same measurements, two losses '
                 '(gray backdrop: fiber-atlas nodes)')

    # ---- bottom left: Central Asia zoom ----------------------------------
    axz = fig.add_subplot(gs[1, 0])
    draw_backdrop(axz)
    axz.scatter(vlon, vlat, c=rtts, cmap='plasma_r', s=60, zorder=3,
                edgecolors='k', linewidths=0.4,
                norm=matplotlib.colors.LogNorm(vmin=min(rtts),
                                               vmax=max(rtts)))
    axz.plot(clon, clat, ls='--', lw=1.8, color='#c0f', zorder=4)
    axz.scatter(truth[1], truth[0], marker='o', s=150, facecolors='none',
                edgecolors='#0a0', linewidths=2.6, zorder=5)
    axz.scatter(ea[1], ea[0], marker='P', s=190, c='#15c', edgecolors='w',
                linewidths=0.8, zorder=5)
    axz.annotate(f'{best_rtt:.1f} ms VP', best_vp[::-1],
                 xytext=(best_vp[1] - 14, best_vp[0] + 4.5), fontsize=9,
                 arrowprops=dict(arrowstyle='-', lw=0.8))
    axz.set_xlim(35, 105)
    axz.set_ylim(30, 62)
    axz.set_xticks([]), axz.set_yticks([])
    axz.set_title('zoom: truth vs asymmetric estimate '
                  f'({err_a:,.0f} km)')

    # ---- bottom right: all-targets error scatter -------------------------
    axs = fig.add_subplot(gs[1, 1])
    lo = 8.0
    g = np.maximum(errs_g, lo)
    a = np.maximum(errs_a, lo)
    axs.scatter(g, a, s=14, alpha=0.5, c='#26a', linewidths=0)
    i_show = sorted(per_tgt).index(SHOWCASE)
    axs.scatter(g[i_show], a[i_show], s=90, c='#d22', zorder=5,
                edgecolors='k', linewidths=0.6, label=SHOWCASE)
    lim = (lo, 2.2e4)
    axs.plot(lim, lim, color='0.5', lw=1, ls=':')
    axs.set_xscale('log'), axs.set_yscale('log')
    axs.set_xlim(lim), axs.set_ylim(lim)
    axs.set_xlabel('gaussian error (km)')
    axs.set_ylabel('asymmetric error (km)')
    n_better = int((errs_a < errs_g).sum())
    axs.set_title(f'all {len(errs_g)} real targets — asymmetric better on '
                  f'{n_better}/{len(errs_g)}')
    axs.text(0.03, 0.97,
             f'median: {np.median(errs_g):,.0f} → '
             f'{np.median(errs_a):,.0f} km\n'
             f'mean:   {errs_g.mean():,.0f} → {errs_a.mean():,.0f} km',
             transform=axs.transAxes, va='top', fontsize=9,
             family='monospace',
             bbox=dict(fc='w', ec='0.7', alpha=0.9))
    axs.legend(loc='lower right', fontsize=8)

    fig.suptitle('One-sided residual loss on real RIPE Atlas measurements '
                 '(pinned world, uniform priors, no EM — loss shape only)',
                 y=0.965)
    fig.savefig(output, bbox_inches='tight')
    fig.savefig(output.replace('.pdf', '.png'), dpi=140, bbox_inches='tight')
    print(f'wrote {output} (+ .png)')
    print(f'showcase gauss={err_g:.0f} km asym={err_a:.0f} km | '
          f'medians {np.median(errs_g):.0f} -> {np.median(errs_a):.0f} km, '
          f'better on {n_better}/{len(errs_g)}')


if __name__ == '__main__':
    main()
