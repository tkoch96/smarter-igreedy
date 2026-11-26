"""
Figure: why the one-sided (asymmetric) residual loss fixes the
high-latency-pile vs one-clean-reading inversion (Kazakhstan miniature,
shared with test_asymmetric_additive.py / test_hard_cap.py).

Scenario: truth in Kazakhstan.  ONE clean nearby reading (16.8 ms from
~470 km => the target physically CANNOT be farther than ~1,680 km from
that VP) vs EIGHT detoured long-haul readings whose symmetric-gaussian
rings all intersect near Newfoundland, ~8,800 km away.

  (top)    per-residual loss shapes.  Gaussian prices "17 ms reading
           from 7,300 km away" (impossible, r = -65 ms) as CHEAP because
           the reading's fitted variance is inflated; the asymmetric
           loss walls off r < 0 with a FIXED physical width and makes
           the detour side linear (bounded influence).

  (bottom) the NLL landscape over the map for both losses, same
           measurements, with each MAP estimate.  Gaussian lands in the
           detour-ring intersection (Newfoundland); asymmetric lands
           inside the clean reading's physics disk (Kazakhstan).

Run directly:
    cd ~/Documents/smarter-igreedy
    python tests/plot_asymmetric_additive.py

Saves:  tests/asymmetric_additive.pdf (+ .png)
"""

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from probabilistic_helpers import (
    additive_map_location, haversine_grid, KM_PER_MS,
    ASYMMETRIC_NOISE, ADDITIVE_WALL_SIGMA_MS,
)
from utils import get_distance

DEFAULT_OUTPUT = os.path.join(os.path.dirname(__file__),
                              'asymmetric_additive.pdf')

# --- Scenario (identical to test_asymmetric_additive.kazakh_rows) ----------
TRUTH = (50.0, 80.0)
NEAR_VP = (52.0, 77.0)
WRONG = (49.0, -55.0)
FAR_VPS = [(50.0, 10.0), (45.0, 5.0), (55.0, 15.0), (40.0, -3.0),
           (35.0, 139.0), (1.3, 103.8), (-33.0, 151.0), (-26.0, 28.0)]
OFF = 8.9
FAR_VAR, NEAR_VAR = 1400.0, 5000.0
STARTS = [WRONG, NEAR_VP]


def kazakh_rows():
    rows = [(vp, get_distance(vp, WRONG) / KM_PER_MS + OFF, OFF, FAR_VAR)
            for vp in FAR_VPS]
    rows.append((NEAR_VP, 16.8, OFF, NEAR_VAR))
    return rows


def geodesic_circle(center, radius_km, n=200):
    """lat/lon points at fixed geodesic distance from center."""
    lat0, lon0 = np.radians(center)
    d = radius_km / 6371.0
    bearings = np.linspace(0, 2 * np.pi, n)
    lat = np.arcsin(np.sin(lat0) * np.cos(d)
                    + np.cos(lat0) * np.sin(d) * np.cos(bearings))
    lon = lon0 + np.arctan2(np.sin(bearings) * np.sin(d) * np.cos(lat0),
                            np.cos(d) - np.sin(lat0) * np.sin(lat))
    return np.degrees(lat), (np.degrees(lon) + 540) % 360 - 180


def nll_grids(rows, glat, glon):
    """Per-point NLL for both losses over flattened grid arrays."""
    g_gauss = np.zeros_like(glat)
    g_asym = np.zeros_like(glat)
    wall = 2.0 * ADDITIVE_WALL_SIGMA_MS ** 2
    for vp, rtt, mo, var in rows:
        r = rtt - haversine_grid(vp[0], vp[1], glat, glon) / KM_PER_MS - mo
        g_gauss += r * r / (2.0 * var)
        g_asym += np.where(r >= 0.0, r / np.sqrt(var), r * r / wall)
    return g_gauss, g_asym


def main(output=DEFAULT_OUTPUT):
    rows = kazakh_rows()
    est_gauss = additive_map_location(rows, STARTS)
    est_asym = additive_map_location(rows, STARTS,
                                     noise_model=ASYMMETRIC_NOISE)

    fig = plt.figure(figsize=(11, 8))
    gs = fig.add_gridspec(2, 2, height_ratios=[1.0, 1.35], hspace=0.35,
                          wspace=0.18)

    # ---- top: loss shapes -------------------------------------------------
    ax = fig.add_subplot(gs[0, :])
    r = np.linspace(-80, 120, 800)
    sig_far = np.sqrt(FAR_VAR)
    ax.plot(r, r * r / (2 * FAR_VAR), color='#c44', lw=2,
            label=f'gaussian, fitted $\\sigma$={sig_far:.0f} ms')
    asym = np.where(r >= 0, r / sig_far,
                    r * r / (2 * ADDITIVE_WALL_SIGMA_MS ** 2))
    ax.plot(r, asym, color='#26a', lw=2,
            label=('asymmetric: linear detour / '
                   f'$\\sigma_{{wall}}$={ADDITIVE_WALL_SIGMA_MS:.0f} ms'))
    ax.axvspan(-80, 0, color='0.85', zorder=0)
    ax.text(-40, 8.3, 'faster than physics\n(impossible)', ha='center',
            fontsize=9, color='0.35')
    ax.text(55, 5.5, 'detour\n(near-certain in practice)', ha='center',
            fontsize=9, color='0.35')
    # the actual clean-reading residual at the WRONG placement
    r_near_wrong = 16.8 - get_distance(WRONG, NEAR_VP) / KM_PER_MS - OFF
    ax.axvline(r_near_wrong, color='k', ls=':', lw=1)
    ax.annotate('the 16.8 ms reading\nif target were in\nNewfoundland '
                f'(r={r_near_wrong:.0f} ms)',
                xy=(r_near_wrong, 6.5), xytext=(-77, 4.2), fontsize=8,
                arrowprops=dict(arrowstyle='-', lw=0.8))
    ax.set_ylim(0, 10)
    ax.set_xlim(-80, 120)
    ax.set_xlabel('residual  r = rtt − floor − offsets  (ms)')
    ax.set_ylabel('per-residual cost (NLL)')
    ax.set_title('per-residual loss: symmetric gaussian vs one-sided physics')
    ax.legend(loc='upper right', fontsize=9)

    # ---- bottom: NLL landscapes ------------------------------------------
    lat = np.linspace(-58, 84, 240)
    lon = np.linspace(-140, 180, 420)
    LON, LAT = np.meshgrid(lon, lat)
    g_gauss, g_asym = nll_grids(rows, LAT.ravel(), LON.ravel())
    g_gauss = g_gauss.reshape(LAT.shape)
    g_asym = g_asym.reshape(LAT.shape)

    for col, (grid, est, name) in enumerate((
            (g_gauss, est_gauss, 'gaussian'),
            (g_asym, est_asym, 'asymmetric'))):
        ax = fig.add_subplot(gs[1, col])
        z = np.log10(grid + 1e-3)
        im = ax.pcolormesh(LON, LAT, z, cmap='viridis_r', shading='auto',
                           vmin=z.min(), vmax=np.percentile(z, 97))
        ax.contour(LON, LAT, z, levels=8, colors='w', linewidths=0.3,
                   alpha=0.5)
        clat, clon = geodesic_circle(NEAR_VP, 16.8 * KM_PER_MS)
        keep = np.abs(np.diff(clon, prepend=clon[0])) < 90
        ax.plot(np.where(keep, clon, np.nan), clat, color='#e6f',
                lw=1.6, ls='--', label='16.8 ms physics disk')
        fx = [vp[1] for vp in FAR_VPS]
        fy = [vp[0] for vp in FAR_VPS]
        ax.scatter(fx, fy, marker='^', s=40, c='0.2', label='far VPs (detoured)')
        ax.scatter(*NEAR_VP[::-1], marker='*', s=180, c='#fb0',
                   edgecolors='k', lw=0.6, label='near VP (16.8 ms)')
        ax.scatter(*TRUTH[::-1], marker='o', s=70, facecolors='none',
                   edgecolors='#0c0', lw=2.2, label='truth')
        err = get_distance(est, TRUTH)
        ax.scatter(est[1], est[0], marker='X', s=110, c='r',
                   edgecolors='w', lw=0.8, label=f'MAP estimate')
        ax.set_title(f'{name}: estimate {err:,.0f} km from truth')
        ax.set_xlim(lon.min(), lon.max())
        ax.set_ylim(lat.min(), lat.max())
        ax.set_xlabel('longitude')
        if col == 0:
            ax.set_ylabel('latitude')
            ax.legend(loc='lower left', fontsize=7.5, framealpha=0.9)
        fig.colorbar(im, ax=ax, shrink=0.8, label='log10 NLL')

    fig.suptitle('Same 9 measurements, two residual losses: '
                 '8 detoured long-haul readings vs 1 clean 16.8 ms reading',
                 y=0.98)
    fig.savefig(output, bbox_inches='tight')
    fig.savefig(output.replace('.pdf', '.png'), dpi=150,
                bbox_inches='tight')
    print(f'wrote {output} (+ .png)')
    print(f'gaussian est {est_gauss} err {get_distance(est_gauss, TRUTH):.0f} km')
    print(f'asym     est {est_asym} err {get_distance(est_asym, TRUTH):.0f} km')


if __name__ == '__main__':
    main()
