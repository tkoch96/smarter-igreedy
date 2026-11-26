"""One-sided (asymmetric) PRODUCT likelihood in the additive MAP.

Per measurement (user spec 2026-07-19):
  (a) ranking vs the MODEL MEAN: detours (r >= 0) cost linear Laplace
      at the fitted scale; faster-than-mean costs nothing;
  (b) a near-uniform disk anchored at RAW GEODESIC physics — zero
      inside d <= rtt*100 km, quadratic wall of fixed physical width
      (5 ms) outside.  "Definitely within this circle, maybe closer."

Pinned design findings:
  1. The wall must NOT be scaled by the fitted variance (the Kazakhstan
     inversion inflates the clean reading's variance, diluting its own
     wall) — test_fitted_scale_wall_is_insufficient.
  2. The wall must NOT be anchored at the model mean (base + learned
     offsets): the atlas over-predicts some floors and learned offsets
     inflate the reference, so a mean-anchored wall fires on honest
     readings AT THE TRUTH (the measured Bekasi/Tokyo failures of run
     _asym_small_v1) — TestOffsetRobustness pins that the geodesic-
     anchored wall keeps the estimate inside the tightest reading's
     physics disk no matter what offsets the EM has learned.
"""
import sys, os
import numpy as np
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from probabilistic_helpers import (
    additive_map_location, KM_PER_MS, ASYMMETRIC_NOISE, GAUSSIAN_NOISE,
)
from utils import get_distance

# --- Kazakhstan miniature, identical to test_hard_cap.py -------------------
TRUTH = (50.0, 80.0)
NEAR_VP = (52.0, 77.0)        # ~470 km from truth, reads 16.8 ms
WRONG = (49.0, -55.0)         # where the detour rings intersect
FAR_VPS = [(50.0, 10.0), (45.0, 5.0), (55.0, 15.0), (40.0, -3.0),
           (35.0, 139.0), (1.3, 103.8), (-33.0, 151.0), (-26.0, 28.0)]
OFF = 8.9


def ring_rtt(vp):
    """A detoured reading whose gaussian ring passes through WRONG —
    floored at the TRUE position's physics (real readings from a target
    at TRUTH can never beat light from there; the raw ring construction
    violated that for two VPs, which is a fixture bug, not a scenario)."""
    return max(get_distance(vp, WRONG) / KM_PER_MS + OFF,
               get_distance(vp, TRUTH) / KM_PER_MS + 0.5)


def kazakh_rows():
    rows = [(vp, ring_rtt(vp), OFF, 1400.0) for vp in FAR_VPS]
    rows.append((NEAR_VP, 16.8, OFF, 5000.0))
    return rows


STARTS = [WRONG, NEAR_VP]


class TestCleanFit:
    """The asymmetric loss must still FIT: on clean floor+offset
    measurements it recovers the target like the gaussian does."""

    TARGET = (48.9, 2.3)                       # Paris
    VPS = [(51.5, -0.1), (52.5, 13.4), (40.4, -3.7), (41.9, 12.5)]

    def rows(self):
        return [(vp, get_distance(vp, self.TARGET) / KM_PER_MS + OFF,
                 OFF, 100.0) for vp in self.VPS]

    @pytest.mark.parametrize('noise', [GAUSSIAN_NOISE, ASYMMETRIC_NOISE])
    def test_recovers_target(self, noise):
        est = additive_map_location(self.rows(), [(50.0, 10.0), (45.0, 0.0)],
                                    noise_model=noise)
        assert get_distance(est, self.TARGET) < 100

    def test_asymmetric_tolerates_one_detour(self):
        # one VP reads +40 ms of detour among EIGHT clean readings: the
        # linear tail must shrug it off.  (With very few clean readings
        # the v2 product is deliberately softer than the old
        # mean-anchored wall — offset robustness costs some lone-detour
        # stiffness; realistic measurement counts dilute the pull.)
        vps = self.VPS + [(38.7, -9.1), (48.2, 16.4), (52.2, 21.0),
                          (47.4, 8.5)]
        rows = [(vp, get_distance(vp, self.TARGET) / KM_PER_MS + OFF,
                 OFF, 100.0) for vp in vps]
        vp, rtt, mo, var = rows[0]
        rows[0] = (vp, rtt + 40.0, mo, var)
        est = additive_map_location(rows, [(50.0, 10.0), (45.0, 0.0)],
                                    noise_model=ASYMMETRIC_NOISE)
        assert get_distance(est, self.TARGET) < 400


class TestKazakhInversion:
    def test_asymmetric_fixes_inversion_without_cap(self):
        est = additive_map_location(kazakh_rows(), STARTS,
                                    noise_model=ASYMMETRIC_NOISE)
        assert get_distance(est, TRUTH) < 2300, (
            f"asymmetric MAP at {est} is "
            f"{get_distance(est, TRUTH):.0f} km from truth")
        # and the placement respects the clean reading's physics disk up
        # to the softened edge (~1 wall-sigma of jitter slack)
        cap_km = (16.8 + 5.0) * KM_PER_MS
        assert get_distance(est, NEAR_VP) <= cap_km

    def test_fitted_scale_wall_is_insufficient(self):
        # wall width sqrt(5000)/3 ~ 23.6 ms is what scaling by the
        # (pathologically inflated) fitted sigma would give — the wall
        # becomes too dilute to hold the estimate inside the clean
        # reading's disk.  This pins WHY wall_sigma_ms is fixed.
        est = additive_map_location(kazakh_rows(), STARTS,
                                    noise_model=ASYMMETRIC_NOISE,
                                    wall_sigma_ms=np.sqrt(5000.0) / 3.0)
        assert get_distance(est, NEAR_VP) > 16.8 * KM_PER_MS, (
            "expected the diluted wall to let the estimate escape the "
            "16.8 ms disk; if this fails the insufficiency story needs "
            "re-checking")

    def test_combines_with_hard_cap(self):
        est = additive_map_location(kazakh_rows(), STARTS,
                                    noise_model=ASYMMETRIC_NOISE,
                                    hard_cap_slope=1.1)
        assert np.isfinite(est[0]) and np.isfinite(est[1])
        assert get_distance(est, TRUTH) < 2000
        assert get_distance(est, NEAR_VP) <= 16.8 * KM_PER_MS / 1.1 * 1.05

    def test_gaussian_default_still_inverts(self):
        # guard: if the pathology itself disappears, the tests above
        # are vacuous (mirrors test_hard_cap's guard)
        est = additive_map_location(kazakh_rows(), STARTS)
        assert get_distance(est, TRUTH) > 4000

    def test_conflicting_measurements_degrade_gracefully(self):
        # two mutually impossible readings (bad clock): finite result
        rows = [((0.0, 0.0), 5.0, 0.0, 1400.0),
                ((0.0, 90.0), 5.0, 0.0, 1400.0)]
        est = additive_map_location(rows, [(0.0, 45.0)],
                                    noise_model=ASYMMETRIC_NOISE)
        assert np.isfinite(est[0]) and np.isfinite(est[1])
        assert -90 <= est[0] <= 90


class TestOffsetRobustness:
    """The heart of the v2 design: whatever offsets the EM has learned,
    the geodesic wall's anchor must not move — the estimate stays
    inside the tightest reading's physics disk, and the TRUTH is never
    walled."""

    @pytest.mark.parametrize('mu', [0.0, 8.9, 20.0, 50.0, 100.0])
    def test_estimate_stays_at_disk_for_any_learned_offset(self, mu):
        # The estimate may hug the 16.8 ms disk from just outside (the
        # edge is softened by the 5 ms jitter width — that is the
        # "definitely within this circle, maybe closer" contract), but
        # its physics violation must stay bounded by ~1 wall-sigma no
        # matter what offsets the EM has learned.  The mean-anchored v1
        # wall drifted THOUSANDS of km with mu (the measured Bekasi
        # failure); this pins the v2 anchor.
        rows = [(vp, rtt, mu, var) for vp, rtt, _off, var in kazakh_rows()]
        est = additive_map_location(rows, STARTS,
                                    noise_model=ASYMMETRIC_NOISE)
        violation_ms = (get_distance(est, NEAR_VP) / KM_PER_MS) - 16.8
        assert violation_ms <= 5.0, (
            f"mu={mu}: estimate {est} violates the 16.8 ms reading by "
            f"{violation_ms:.1f} ms — the wall anchor moved with the "
            f"learned offsets")
        assert get_distance(est, TRUTH) < 2500

    @pytest.mark.parametrize('mu', [0.0, 8.9, 20.0, 50.0, 100.0])
    def test_strict_product_stays_inside_disk_for_any_offset(self, mu):
        # the STRICT variant (steep 5 ms below-mean x hard slope-1.0
        # disk — the sweep's dominant configuration): the ring stiffness
        # must never override the disk, whatever the offsets
        rows = [(vp, rtt, mu, var) for vp, rtt, _off, var in kazakh_rows()]
        est = additive_map_location(rows, STARTS,
                                    noise_model=ASYMMETRIC_NOISE,
                                    below_sigma_ms=5.0,
                                    hard_cap_slope=1.0)
        violation_ms = (get_distance(est, NEAR_VP) / KM_PER_MS) - 16.8
        assert violation_ms <= 2.0, (
            f"mu={mu}: strict-product estimate violates the 16.8 ms "
            f"disk by {violation_ms:.1f} ms")
        assert get_distance(est, TRUTH) < 2500

    def test_truth_is_essentially_never_walled(self):
        # the geodesic wall at the true location must be negligible
        # regardless of offsets (the synthetic scenario has one reading
        # ~0.8 ms tight — cost 0.01, nothing): real readings cannot
        # meaningfully violate physics at the truth, offsets or not
        from probabilistic_helpers import ADDITIVE_WALL_SIGMA_MS
        wall_w = 1.0 / (2.0 * ADDITIVE_WALL_SIGMA_MS ** 2)
        total = sum(wall_w * max(0.0,
                    get_distance(TRUTH, vp) / KM_PER_MS - rtt) ** 2
                    for vp, rtt, _o, _v in kazakh_rows())
        assert total < 0.1, total


class TestWiring:
    """noise_model must thread from the greedy's constructor through the
    regions (MAP + support scoring), both polish paths and the
    hypothesis-benefit window — and NOWHERE else (defaults bit-exact)."""

    def test_greedy_constructor_threads_to_regions(self):
        from iterative_greedy_geolocator import Iterative_Greedy_Geolocator
        from feasible_region_maintainer import ADDITIVE
        vps = {'a': (10.0, 0.0), 'b': (10.0, 10.0), 'c': (0.0, 5.0)}
        truth = {'t1': (5.0, 5.0), 't2': (8.0, 2.0)}
        data = {
            'address_to_loc': {**vps, **truth},
            'loc_loc_meas': {
                s: {t: [get_distance(vps[s], truth[t]) / KM_PER_MS + OFF]
                    for t in truth}
                for s in vps},
        }
        g = Iterative_Greedy_Geolocator(region_mode=ADDITIVE,
                                        selection='phased',
                                        utility_dispatch='inline',
                                        noise_model=ASYMMETRIC_NOISE,
                                        max_workers=1)
        g.set_data(data)
        g.solve()
        g.measurements(4)   # smoke: the full asymmetric path must run
        assert g.noise_model == ASYMMETRIC_NOISE
        r = g.target_regions['t1']
        assert r.noise_model == ASYMMETRIC_NOISE
        # clone (utility-evaluation path) must carry it too
        assert r.clone().noise_model == ASYMMETRIC_NOISE

    def test_greedy_rejects_unknown_noise_model(self):
        from iterative_greedy_geolocator import Iterative_Greedy_Geolocator
        from feasible_region_maintainer import ADDITIVE
        with pytest.raises(ValueError):
            Iterative_Greedy_Geolocator(region_mode=ADDITIVE,
                                        noise_model='student_t')

    def test_batch_em_accepts_noise_model(self):
        from probabilistic_helpers import additive_batch_em
        vp_locs = {f'v{i}': vp for i, vp in enumerate(FAR_VPS)}
        vp_locs['near'] = NEAR_VP
        rtts = {(f'v{i}', 'tgt'): [ring_rtt(vp)]
                for i, vp in enumerate(FAR_VPS)}
        rtts[('near', 'tgt')] = [16.8]
        est_g, *_ = additive_batch_em(rtts, vp_locs)
        est_a, *_ = additive_batch_em(rtts, vp_locs,
                                      noise_model=ASYMMETRIC_NOISE)
        # gaussian batch fit stays in the wrong basin, >1,000 km outside
        # the 16.8 ms physics disk; the asymmetric fit hugs the disk
        # (edge slack = the softened wall's jitter width)
        cap_km = 16.8 * KM_PER_MS
        assert get_distance(est_g['tgt'], NEAR_VP) > cap_km + 1000
        assert get_distance(est_a['tgt'], NEAR_VP) <= cap_km + 500
        assert get_distance(est_a['tgt'], TRUTH) < 2500

    def test_profiled_nll_asymmetric_prefers_physical_candidate(self):
        from feasible_region_maintainer import FeasibleRegion, ADDITIVE
        from probabilistic_helpers import AdditiveLatencyModel
        model = AdditiveLatencyModel()
        reg = FeasibleRegion('tgt', mode=ADDITIVE, model=model,
                             noise_model=ASYMMETRIC_NOISE)
        for i, vp in enumerate(FAR_VPS):
            rtt = get_distance(vp, WRONG) / KM_PER_MS + OFF
            reg.add_measurement(vp, rtt, src=f'v{i}')
        reg.add_measurement(NEAR_VP, 16.8, src='near')
        # candidate at WRONG breaks the 16.8 ms floor -> walled off;
        # candidate at TRUTH only needs detours -> cheap
        assert reg._profiled_nll(WRONG) > reg._profiled_nll(TRUTH)

    def test_asym_arm_config_builds_expected_arms(self):
        import assess_geolocators as ag
        s = ag.parse_settings(['--noise-model', 'asymmetric',
                               '--sample-only'])
        assert s['noise_model'] == 'asymmetric'
        s = ag.parse_settings(['--sample-only'])
        assert s['noise_model'] == 'gaussian'
