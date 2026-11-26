"""Heteroscedastic per-measurement sigma (user spec 2026-07-20):
sigma_i = HETERO_SIGMA_FLOOR_MS + rel_sigma * rtt_i.

A 30 ms reading carries TONS more information than a 150 ms one; the
per-node fitted variances cannot express that (they depend on WHO
measured, not on WHAT was measured).  Equivalent to an uncertain
routing-overhead multiplier: rtt = m*floor with m ~ (1.3, sigma_m^2)
gives spread proportional to path length.

The headline demonstration (user spec): the model must update far more
for one close measurement in the face of many noisy large measurements.
"""
import sys, os
import numpy as np
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from probabilistic_helpers import (
    additive_map_location, hetero_var, KM_PER_MS, ASYMMETRIC_NOISE,
    HETERO_SIGMA_FLOOR_MS, AdditiveLatencyModel,
)
from utils import get_distance

TRUTH = (50.0, 80.0)          # Kazakhstan-ish
NEAR_VP = (52.0, 77.0)        # ~470 km from truth
WRONG = (49.0, -55.0)         # where the noisy large readings vote
FAR_VPS = [(50.0, 10.0), (45.0, 5.0), (55.0, 15.0), (40.0, -3.0),
           (35.0, 139.0), (1.3, 103.8), (-33.0, 151.0), (-26.0, 28.0)]
OFF = 8.9
REL = 0.15


def noisy_far_rows(var):
    """Large (100-300 ms) readings whose ring consensus sits near WRONG
    but individually carry +/-40 ms of detour scatter — floored at the
    true position's physics so the fixture stays physically real."""
    rows = []
    for i, vp in enumerate(FAR_VPS):
        scatter = (-1) ** i * 40.0 * (0.5 + 0.5 * (i / len(FAR_VPS)))
        rtt = max(get_distance(vp, WRONG) / KM_PER_MS + OFF + scatter,
                  get_distance(vp, TRUTH) / KM_PER_MS + 0.5)
        rows.append((vp, rtt, OFF, var))
    return rows


def hetero_rows(rows):
    return [(vp, rtt, mo, hetero_var(rtt, REL)) for vp, rtt, mo, _ in rows]


class TestSigmaShape:
    def test_small_readings_get_tight_sigma(self):
        assert hetero_var(5.0, REL) < hetero_var(30.0, REL) < \
            hetero_var(150.0, REL)
        # 30 ms -> ~6.5 ms sigma; 150 ms -> ~24.5 ms sigma
        assert 5.0 < np.sqrt(hetero_var(30.0, REL)) < 8.0
        assert 20.0 < np.sqrt(hetero_var(150.0, REL)) < 30.0

    def test_floor_keeps_sub_ms_finite(self):
        assert hetero_var(0.0, REL) == HETERO_SIGMA_FLOOR_MS ** 2


class TestCloseMeasurementDominates:
    """The user-spec demonstration: one close 8 ms reading vs eight
    noisy 100-300 ms readings whose rings vote elsewhere."""

    def test_model_updates_more_for_close_measurement(self):
        starts = [WRONG, NEAR_VP]
        close = (NEAR_VP, 8.0, OFF, 1400.0)

        # HOMOSCEDASTIC (all rows var 1400): before vs after adding the
        # close reading — the estimate barely moves toward it
        before_h = additive_map_location(noisy_far_rows(1400.0), starts,
                                         noise_model=ASYMMETRIC_NOISE)
        after_h = additive_map_location(noisy_far_rows(1400.0) + [close],
                                        starts,
                                        noise_model=ASYMMETRIC_NOISE)
        # HETEROSCEDASTIC: same measurements, per-measurement sigma
        rows_het = hetero_rows(noisy_far_rows(1400.0))
        close_het = (NEAR_VP, 8.0, OFF, hetero_var(8.0, REL))
        after_het = additive_map_location(rows_het + [close_het], starts,
                                          noise_model=ASYMMETRIC_NOISE)

        move_h = get_distance(before_h, after_h)
        err_h = get_distance(after_h, TRUTH)
        err_het = get_distance(after_het, TRUTH)
        # the hetero fit lands essentially ON the close reading's ring
        assert err_het < 900, f"hetero err {err_het:.0f}"
        assert err_het < err_h, (
            f"hetero {err_het:.0f} km should beat homo {err_h:.0f} km")
        # and the close reading moved the hetero estimate further than
        # the homo one moved (the 'updates more' clause)
        move_het = get_distance(before_h, after_het)
        assert move_het > move_h, (move_het, move_h)

    def test_large_readings_still_carry_some_information(self):
        # ONLY noisy large readings, hetero: down-weighted rings can no
        # longer drag the fit to the false ring consensus (WRONG); the
        # readings' aggregate physics envelope still localizes coarsely
        # near the truth — "some information, never equal, never zero"
        est = additive_map_location(hetero_rows(noisy_far_rows(1400.0)),
                                    [WRONG, NEAR_VP],
                                    noise_model=ASYMMETRIC_NOISE)
        assert get_distance(est, TRUTH) < 2000
        assert get_distance(est, WRONG) > 4000


class TestBidWindows:
    """Near candidates get razor elimination windows -> real bids where
    the per-node window was too fat to eliminate anything."""

    def test_near_candidate_eliminates_hetero_only(self):
        from iterative_greedy_geolocator import _hypothesis_benefits
        from feasible_region_maintainer import FeasibleRegion, ADDITIVE
        model = AdditiveLatencyModel()
        # inflate the target's fitted variance the way detours do
        model.var_t['tgt'] = 1600.0

        def region(rel):
            # gaussian noise model isolates the WINDOW change (the asym
            # product's physics wall already razors the far side)
            r = FeasibleRegion('tgt', mode=ADDITIVE, model=model,
                               rel_sigma=rel)
            # a 3-lobe hypothesis spread ~2,600 km apart
            r.hypotheses = [(50.0, 80.0), (50.0, 44.0), (50.0, 116.0)]
            r.constraints = [((50.0, 80.0), 'seed', 30.0)]
            return r

        vp_loc = (51.0, 81.0)   # ~150 km from one lobe: preds ~1.5/24/24 ms
        b_homo = _hypothesis_benefits(region(None), 'vp', 'tgt', vp_loc)
        b_het = _hypothesis_benefits(region(REL), 'vp', 'tgt', vp_loc)
        # per-node window: 2*sqrt(225+1600) ~ 85 ms >> pred spread ->
        # nothing eliminated -> zero benefit everywhere
        assert max(b_homo) <= 1e-9, b_homo
        # hetero window at the near lobe: 2*(2+0.15*1.5) ~ 4.5 ms ->
        # the far lobes die -> real benefit
        assert max(b_het) > 1000, b_het
