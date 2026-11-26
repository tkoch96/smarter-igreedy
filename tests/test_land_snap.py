"""Land constraint on graph snapping (user spec 2026-07-20): hosts live
on land — a submarine-cable node (e.g. mid-ocean under the Gulf of
Alaska) must not win the node search or the candidate arbitration, even
when the RTT objective slightly prefers it.  Admissible = on land or
within ~50 km of it (global_land_mask; loud degrade if absent).

The real-data pin (TestRealWorldPin) covers the 2026-07-21 stranded-VP
bug: one VP with no finite open floor to ANY graph node summed inf into
every node's scan cost, emptying the candidate list and silently
disabling both snapping and the land arbitration (target
103.142.152.109 on the div3 world landed 794 km off in open Pacific).
node_bases now applies the same geodesic fallback base_ms_rows always
had.

Tests that end in _figure also write proof plots to
figures/land_snap/ — assertions first, the figure is a byproduct."""
import sys, os
import pickle
import numpy as np
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import probabilistic_helpers as ph
from probabilistic_helpers import (
    additive_map_location, near_land, _near_land_mask, KM_PER_MS,
    ASYMMETRIC_NOISE,
)
from utils import get_distance

FIG_DIR = os.path.join(os.path.dirname(__file__), '..', 'figures',
                       'land_snap')


def _land_background(ax, lat_lo, lat_hi, lon_lo, lon_hi, n=400):
    """Shade land cells from the same global_land_mask dataset the
    feature uses — the figure shows the actual admissibility source."""
    from global_land_mask import globe
    lats = np.linspace(lat_lo, lat_hi, n)
    lons = np.linspace(lon_lo, lon_hi, n)
    lo, la = np.meshgrid(lons, lats)
    ax.contourf(lo, la, globe.is_land(np.clip(la, -89.99, 89.99), lo),
                levels=[0.5, 1.5], colors=['#c8b98a'], alpha=0.85)
    ax.set_facecolor('#d5e5f0')
    ax.set_xlabel('longitude')
    ax.set_ylabel('latitude')


def _save(fig, name):
    os.makedirs(FIG_DIR, exist_ok=True)
    path = os.path.join(FIG_DIR, name)
    fig.savefig(path, dpi=150, bbox_inches='tight')
    print(f"figure written: {path}")

OCEAN_NODE = (45.0, -155.0)    # mid-Pacific, on a hypothetical cable span
LAND_NODE = (61.2, -149.9)     # Anchorage
VP = (58.3, -134.4)            # Juneau


class MockCableModel:
    """Minimal fiber-model stand-in: two graph nodes, one on a submarine
    span, one on land; geodesic floors; everywhere 'on infrastructure'."""
    supports_node_search = True

    def node_grid(self):
        return (np.array([OCEAN_NODE[0], LAND_NODE[0]]),
                np.array([OCEAN_NODE[1], LAND_NODE[1]]))

    def node_bases(self, vp_locs):
        return np.array([[get_distance(vp, n) / KM_PER_MS
                          for n in (OCEAN_NODE, LAND_NODE)]
                         for vp in vp_locs])

    def base_ms(self, vp, x):
        return get_distance(vp, x) / KM_PER_MS

    def base_ms_rows(self, vps, x):
        return [self.base_ms(vp, x) for vp in vps]

    def on_infrastructure(self, p):
        return True


class TestNearLand:
    def test_mask_classifies_known_points(self):
        assert near_land(*LAND_NODE)
        assert near_land(48.9, 2.3)            # Paris
        assert not near_land(*OCEAN_NODE)      # mid-Pacific
        assert not near_land(52.0, -35.0)      # mid-Atlantic
        # coastal water just off land is admissible (~50 km slack)
        assert near_land(37.7, -123.0)         # off San Francisco

    def test_grid_mask(self):
        m = _near_land_mask(np.array([OCEAN_NODE[0], LAND_NODE[0]]),
                            np.array([OCEAN_NODE[1], LAND_NODE[1]]))
        assert m is not None and list(m) == [False, True]


class TestSnapExcludesSubmarine:
    def test_ocean_node_cannot_win(self):
        # a reading that the OCEAN node explains perfectly (zero
        # residual) and the land node explains only with ~+13 ms of
        # detour: without the land filter the ocean node wins the scan
        rtt = get_distance(VP, OCEAN_NODE) / KM_PER_MS
        rows = [(VP, rtt, 0.0, 100.0)]
        est = additive_map_location(rows, [OCEAN_NODE, LAND_NODE],
                                    rtt_model=MockCableModel())
        assert near_land(est[0], est[1]), (
            f"estimate {est} sits on a submarine span")

    def test_land_estimates_unaffected(self):
        # when the best answer IS on land, the filter must not move it
        rtt = get_distance(VP, LAND_NODE) / KM_PER_MS
        rows = [(VP, rtt, 0.0, 100.0)]
        est = additive_map_location(rows, [LAND_NODE],
                                    rtt_model=MockCableModel())
        assert get_distance(est, LAND_NODE) < 300

    def test_flag_ab_figure(self, monkeypatch):
        # counterfactual A/B on the mock: with GEOLOC_LAND_SNAP off the
        # ocean node (which explains the reading perfectly) wins; with
        # it on, the estimate must come ashore.  Figure is the proof.
        matplotlib = pytest.importorskip('matplotlib')
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt

        rtt = get_distance(VP, OCEAN_NODE) / KM_PER_MS
        rows = [(VP, rtt, 0.0, 100.0)]
        starts = [OCEAN_NODE, LAND_NODE]

        monkeypatch.setattr(ph, 'LAND_SNAP', False)
        est_off = additive_map_location(rows, starts,
                                        rtt_model=MockCableModel())
        monkeypatch.setattr(ph, 'LAND_SNAP', True)
        est_on = additive_map_location(rows, starts,
                                       rtt_model=MockCableModel())
        assert not near_land(*est_off), (
            f"flag off should let the submarine node win, got {est_off}")
        assert near_land(*est_on), f"flag on left the water: {est_on}"

        fig, ax = plt.subplots(figsize=(8, 6))
        _land_background(ax, 38, 66, -178, -122)
        ax.scatter(*VP[::-1], marker='^', s=120, color='k', zorder=5,
                   label='VP (Juneau)')
        ax.scatter(*OCEAN_NODE[::-1], marker='s', s=90, color='#666',
                   zorder=5, label='graph node on submarine span')
        ax.scatter(*LAND_NODE[::-1], marker='s', s=90, color='#2a7',
                   zorder=5, label='graph node on land (Anchorage)')
        ax.scatter(est_off[1], est_off[0], marker='x', s=160, color='r',
                   linewidths=3, zorder=6, label='estimate, land snap OFF')
        ax.scatter(est_on[1], est_on[0], marker='*', s=260,
                   color='#062', edgecolor='w', zorder=6,
                   label='estimate, land snap ON')
        theta = np.linspace(0, 2 * np.pi, 200)
        r_deg = rtt * KM_PER_MS / 111.0
        ax.plot(VP[1] + r_deg * np.cos(theta) /
                np.cos(np.radians(VP[0])),
                VP[0] + r_deg * np.sin(theta), ':', color='k', lw=1,
                label=f'geodesic disk of the {rtt:.1f} ms reading')
        ax.set_xlim(-178, -122); ax.set_ylim(38, 66)
        ax.legend(loc='lower left', fontsize=8)
        ax.set_title('Land snap, mock cable: identical reading, '
                     'flag OFF picks the mid-ocean node, flag ON comes '
                     'ashore')
        _save(fig, 'mock_flag_ab.png')
        plt.close(fig)


DIV3_WORLD = os.path.join(os.path.dirname(__file__), '..', 'cache',
                          'world_100src_300dst_div3.pkl')


@pytest.mark.slow
@pytest.mark.skipif(not os.path.exists(DIV3_WORLD),
                    reason='div3 world pickle not present')
class TestRealWorldPin:
    """The 2026-07-21 stranded-VP regression, pinned on REAL data: div3
    world, real measurements, the real fiber atlas — not the mock."""
    TGT = '103.142.152.109'          # Guam host

    @classmethod
    def setup_class(cls):
        from assess_geolocators import make_fiber_model
        w = pickle.load(open(DIV3_WORLD, 'rb'))['target_data']
        a2l = w['address_to_loc']
        cls.truth = a2l[cls.TGT]
        obs = sorted(((min(d[cls.TGT]), s2)
                      for s2, d in w['loc_loc_meas'].items()
                      if cls.TGT in d))
        cls.rows = [(a2l[s2], r, 5.0, 1400.0) for r, s2 in obs]
        cls.starts = [a2l[obs[0][1]], a2l[obs[1][1]]]
        cls.fm = make_fiber_model(w, tag='_landsnap_pin')

    def _estimate(self):
        return additive_map_location(
            self.rows, self.starts, rtt_model=self.fm,
            noise_model=ASYMMETRIC_NOISE, below_sigma_ms=5.0,
            hard_cap_slope=1.0)

    def test_node_bases_all_finite(self):
        # the root cause: a stranded VP must fall back to geodesic, not
        # poison the whole scan with inf
        B = self.fm.node_bases([r[0] for r in self.rows])
        assert np.isfinite(B).all(), (
            f"{(~np.isfinite(B)).sum()} non-finite node bases survive")

    def test_real_target_lands_near_land_figure(self, monkeypatch):
        matplotlib = pytest.importorskip('matplotlib')
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt

        # (1) the historical bug, reproduced live: restore the pre-fix
        # node_bases (no geodesic fallback) — candidates empty, land
        # arbitration starved, estimate ends in open Pacific
        fm = self.fm

        def broken_node_bases(vp_locs):
            rows = np.vstack([fm._node_floor_row(fm._vp_row(vp))
                              for vp in vp_locs])
            return fm.slope * rows + fm.offset_ms
        monkeypatch.setattr(fm, 'node_bases', broken_node_bases)
        est_broken = self._estimate()
        monkeypatch.undo()

        # (2) fixed path, flag ON — THE PIN: a near-land estimate
        est_on = self._estimate()

        # (3) fixed path, flag OFF (for the figure: what the land
        # constraint itself contributes on this target)
        monkeypatch.setattr(ph, 'LAND_SNAP', False)
        est_off = self._estimate()
        monkeypatch.undo()

        err_broken = get_distance(est_broken, self.truth)
        err_on = get_distance(est_on, self.truth)
        assert not near_land(*est_broken), (
            "expected the pre-fix path to land in open water; the "
            f"repro has drifted: {est_broken}")
        assert near_land(*est_on), (
            f"REAL-DATA PIN FAILED: flag-on estimate {est_on} is not "
            f"near land (err {err_on:.0f} km)")
        assert err_on < 400, (
            f"flag-on error regressed: {err_on:.0f} km (was 134)")
        assert err_on < err_broken, "fix must not be worse than the bug"

        fig, ax = plt.subplots(figsize=(8, 6.5))
        _land_background(ax, 8, 22, 138, 154)
        nlat, nlon = fm.node_grid()
        sel = (nlat > 8) & (nlat < 22) & (nlon > 138) & (nlon < 154)
        lm = _near_land_mask(nlat, nlon)
        ax.scatter(nlon[sel & ~lm], nlat[sel & ~lm], s=4, color='#99b',
                   label='graph nodes: submarine (inadmissible)')
        ax.scatter(nlon[sel & lm], nlat[sel & lm], s=4, color='#4a4',
                   label='graph nodes: near land (admissible)')
        ax.scatter(self.truth[1], self.truth[0], marker='o', s=140,
                   facecolor='none', edgecolor='k', lw=2, zorder=6,
                   label='truth (Guam)')
        ax.scatter(self.rows[0][0][1], self.rows[0][0][0], marker='^',
                   s=100, color='k', zorder=5,
                   label=f'nearest VP (Saipan, {self.rows[0][1]:.1f} ms)')
        ax.scatter(est_broken[1], est_broken[0], marker='x', s=170,
                   color='r', linewidths=3, zorder=6,
                   label=f'pre-fix estimate, open ocean '
                         f'({err_broken:.0f} km off)')
        ax.scatter(est_off[1], est_off[0], marker='P', s=110,
                   color='#d80', edgecolor='w', zorder=6,
                   label=f'fixed, land snap OFF '
                         f'({get_distance(est_off, self.truth):.0f} km)')
        ax.scatter(est_on[1], est_on[0], marker='*', s=300, color='#062',
                   edgecolor='w', zorder=7,
                   label=f'fixed, land snap ON ({err_on:.0f} km, '
                         f'near land)')
        ax.set_xlim(138, 154); ax.set_ylim(8, 22)
        ax.legend(loc='upper left', fontsize=8)
        ax.set_title(f'Real-data pin, target {self.TGT} (div3 world): '
                     'stranded-VP fix + land snap')
        _save(fig, 'real_pin_guam.png')
        plt.close(fig)

    def test_admissibility_mask_figure(self):
        # the dataset view: which fraction of the real graph the land
        # mask admits, and that it is neither empty nor everything
        matplotlib = pytest.importorskip('matplotlib')
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt

        nlat, nlon = self.fm.node_grid()
        lm = _near_land_mask(nlat, nlon)
        assert lm is not None
        frac = lm.mean()
        assert 0.5 < frac < 0.98, (
            f"near-land fraction {frac:.2f} implausible — mask broken?")

        fig, ax = plt.subplots(figsize=(11, 5.5))
        _land_background(ax, -60, 75, -180, 180, n=500)
        ax.scatter(nlon[~lm], nlat[~lm], s=1.0, color='#c33',
                   label=f'submarine-span nodes, inadmissible '
                         f'({(~lm).sum():,})')
        ax.scatter(nlon[lm], nlat[lm], s=1.0, color='#173',
                   label=f'near-land nodes, admissible ({lm.sum():,})')
        ax.set_xlim(-180, 180); ax.set_ylim(-60, 75)
        ax.legend(loc='lower left', fontsize=9, markerscale=8)
        ax.set_title('Fiber-graph nodes under the land admissibility '
                     'mask (global_land_mask, ~50 km coastal slack)')
        _save(fig, 'node_admissibility_world.png')
        plt.close(fig)
