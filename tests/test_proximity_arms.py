"""Proximity options on Iterative_Greedy_Geolocator (2026-11-24, motivated
by `--report oraclegap`):

  trust_rtt_ms    — a target whose lowest observed RTT is below the
                    threshold reports that VP's location.
  explore_bias='nearest' (+ explore_always) — exploration pings the
                    unpinged VP nearest the target's current estimate,
                    least-pinged unresolved target first.

Defaults (None / 'uniform' / False) must leave behaviour untouched.
"""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import pytest
from iterative_greedy_geolocator import Iterative_Greedy_Geolocator
from feasible_region_maintainer import ADDITIVE
from utils import get_distance

from tests.test_iterative_greedy_init import make_synthetic_data

CITIES = [
    (51.5, -0.1), (48.9, 2.3), (52.5, 13.4), (41.9, 12.5), (40.4, -3.7),
    (59.9, 10.7), (50.1, 8.7), (52.4, 4.9), (45.5, 9.2), (47.4, 8.5),
]


def make(**kw):
    data = make_synthetic_data(n_nodes=len(CITIES), locations=CITIES)
    ig = Iterative_Greedy_Geolocator(
        region_mode=ADDITIVE, selection='phased', max_workers=1,
        utility_dispatch='inline', model_refit_every=5, **kw)
    ig.set_data(data)
    ig.solve()
    return ig, data


def n_pairs(data):
    return sum(len(v) for v in data['loc_loc_meas'].values())


class TestTrust:
    def test_low_rtt_vp_location_is_reported(self):
        ig, data = make(trust_rtt_ms=40.0)
        ig.measurements(n_pairs(data))
        est = ig.get_current_estimates()
        locs = data['address_to_loc']
        hits = 0
        for dst, (rtt, src) in ig._best_seen.items():
            if rtt < 40.0:
                assert est[dst] == tuple(locs[src])
                hits += 1
            # the tracked minimum is the true minimum over pinged VPs
            assert rtt == min(min(data['loc_loc_meas'][s][dst])
                              for s in ig.measurements_used[dst])
        assert hits > 0
        ig.cleanup()

    def test_threshold_zero_never_overrides(self):
        ig, data = make(trust_rtt_ms=0.0)
        ig.measurements(30)
        est = ig.get_current_estimates()
        for dst, region in ig.target_regions.items():
            if region.constraints:
                assert est[dst] == region.get_location()
        ig.cleanup()

    def test_default_is_model_estimate(self):
        ig, data = make()
        ig.measurements(30)
        est = ig.get_current_estimates()
        for dst, region in ig.target_regions.items():
            if region.constraints:
                assert est[dst] == region.get_location()
        ig.cleanup()


class TestNearestExplore:
    def test_bad_bias_rejected(self):
        with pytest.raises(ValueError):
            Iterative_Greedy_Geolocator(explore_bias='nope')

    def test_every_ping_is_exploration_and_round_robin(self):
        ig, data = make(explore_bias='nearest', explore_always=True,
                        trust_rtt_ms=0.0)   # nothing ever "resolved"
        n_t = len(ig.targets)
        ig.measurements(2 * n_t)
        assert ig.explore_pings == 2 * n_t
        assert all(len(v) == 2 for v in ig.measurements_used.values())
        assert len(set(ig.measurement_history)) == 2 * n_t
        ig.cleanup()

    def test_second_ping_is_nearest_unpinged_to_estimate(self):
        ig, data = make(explore_bias='nearest', explore_always=True,
                        trust_rtt_ms=0.0)
        n_t = len(ig.targets)
        ig.measurements(n_t)                      # one ping per target
        first = {d: s for s, d in ig.measurement_history}
        # a single-VP region anchors at that VP, so the second ping must
        # be the unpinged VP nearest the first one
        expect = {}
        locs = data['address_to_loc']
        for d, s0 in first.items():
            cands = [s for s in ig.available_measurements[d] if s != s0]
            expect[d] = min(sorted(cands),
                            key=lambda s: get_distance(
                                ig.target_regions[d].get_location(), locs[s]))
        ig.measurements(n_t + 1)
        s, d = ig.measurement_history[n_t]
        assert s == expect[d]
        ig.cleanup()

    def test_resolved_targets_wait(self):
        """With a generous threshold every target resolves on its first
        low reading; unresolved ones keep getting the pings."""
        ig, data = make(explore_bias='nearest', explore_always=True,
                        trust_rtt_ms=8.0)
        ig.measurements(40)
        used = ig.measurements_used
        open_ = [d for d in ig.targets
                 if ig._best_seen.get(d, (1e9, None))[0] >= 8.0]
        done = [d for d in ig.targets if d not in open_]
        if open_ and done:
            assert min(len(used[d]) for d in open_) >= \
                max(len(used[d]) for d in done) - 1 or \
                all(len(used[d]) == len(ig.available_measurements[d])
                    for d in open_)
        ig.cleanup()

    def test_exhausts_all_pairs(self):
        ig, data = make(explore_bias='nearest', explore_always=True,
                        trust_rtt_ms=40.0)
        ig.measurements(10 ** 6)
        assert len(ig.measurement_history) == n_pairs(data)
        ig.cleanup()
