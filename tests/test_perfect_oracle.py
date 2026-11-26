"""Perfect_Geolocator must be actually perfect against its scorer.

Regression suite for the 2026-07-15 oracle bug: selection greedily
minimized a hard-circle-simulated estimate over only the 50 lowest-RTT
candidates, while the harness scored it through the nearest-neighbor
converter.  Symptoms on the 300x2204 mesh: the oracle's error curve
ROSE with budget (1,784 km mean at b=2617 -> 2,161 at b=32000) and
finished ABOVE an honest strategy — impossible for perfect play.

What perfect play means under NN scoring (and what these tests pin):
  - per target, ping the geographically closest VP; that achieves the
    mesh floor min_v dist(v, target) exactly,
  - never emit a ping that can override a better estimate (lower RTT,
    farther location),
  - examine EVERY candidate pair (no n_srcs_to_consider cap),
  - error is monotone non-increasing in budget, and full coverage
    achieves the floor exactly.
"""
import math
import numpy as np
import pytest

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from perfect_geolocator import Perfect_Geolocator
from assess_geolocators import convert_measurements
from utils import get_distance

MISSING_PENALTY_KM = 10000.0


def _score(geolocator, target_data, budget):
    """Mean NN-converted error over all targets at the given budget —
    the same phase-(b) scoring the harness applies."""
    meas = geolocator.measurements(budget)
    est = convert_measurements(meas, target_data, 'nearest_neighbor')
    errs = []
    for dst, true_loc in target_data['address_to_loc'].items():
        if dst.startswith('vp'):
            continue
        if dst in est:
            errs.append(get_distance(est[dst], true_loc))
        else:
            errs.append(MISSING_PENALTY_KM)
    return float(np.mean(errs)), est


def _make_world(n_vps=60, n_targets=20, seed=7):
    """Random world with physics-plausible RTTs (1.3x fiber slope +
    detour noise) PLUS engineered pathologies per target:
      - a 'trap' VP: RTT strictly below every other candidate's, but
        geographically far — under NN it overrides anything pinged
        after^Wbefore it, so perfect play must never emit it;
      - the closest VP is given a mid-pack RTT so nothing about RTT
        ranking finds it (and with n_vps > 50 it can fall outside the
        old 50-lowest-RTT candidate cap).
    """
    rng = np.random.default_rng(seed)
    address_to_loc = {}
    for i in range(n_vps):
        address_to_loc[f'vp{i}'] = (float(rng.uniform(-60, 60)),
                                    float(rng.uniform(-170, 170)))
    for j in range(n_targets):
        address_to_loc[f'tgt{j}'] = (float(rng.uniform(-60, 60)),
                                     float(rng.uniform(-170, 170)))

    loc_loc_meas = {f'vp{i}': {} for i in range(n_vps)}
    floors = {}
    for j in range(n_targets):
        dst = f'tgt{j}'
        tloc = address_to_loc[dst]
        dists = {f'vp{i}': get_distance(address_to_loc[f'vp{i}'], tloc)
                 for i in range(n_vps)}
        closest = min(dists, key=dists.get)
        floors[dst] = dists[closest]
        far_vps = sorted(dists, key=dists.get)[n_vps // 2:]
        trap = far_vps[int(rng.integers(len(far_vps)))]
        for i in range(n_vps):
            src = f'vp{i}'
            d = dists[src]
            base = 1.3 * d / 100.0
            rtt = base + float(rng.exponential(15.0))
            loc_loc_meas[src][dst] = [rtt]
        # closest VP: honest but mid-pack RTT (a local detour) — RTT
        # ranking must not be what finds it
        loc_loc_meas[closest][dst] = [1.3 * dists[closest] / 100.0 + 25.0]
        # trap VP: strictly the lowest RTT for this target, at its
        # physics floor (plausible: a great-circle fiber shortcut)
        min_other = min(min(loc_loc_meas[f'vp{i}'][dst])
                        for i in range(n_vps) if f'vp{i}' != trap)
        loc_loc_meas[trap][dst] = [min(dists[trap] / 100.0,
                                       min_other - 1.0)]
    return ({'address_to_loc': address_to_loc,
             'loc_loc_meas': loc_loc_meas}, floors)


@pytest.fixture(scope='module')
def world():
    return _make_world()


@pytest.fixture(scope='module')
def oracle(world):
    target_data, _ = world
    g = Perfect_Geolocator(converter_mode='nearest_neighbor')
    g.set_data(target_data)
    g.solve()
    return g


class TestPerfectOracle:
    def test_achieves_mesh_floor_at_full_coverage(self, world, oracle):
        """With at least one ping per target, the oracle's mean error is
        EXACTLY the mesh floor (mean closest-VP distance)."""
        target_data, floors = world
        err, est = _score(oracle, target_data, budget=len(floors))
        assert len(est) == len(floors)
        assert err == pytest.approx(float(np.mean(list(floors.values()))),
                                    rel=1e-9)

    def test_error_monotone_in_budget(self, world, oracle):
        """Perfect play never gets worse with more budget — the exact
        property the old oracle violated (curve rose 1784 -> 2161 km)."""
        target_data, _ = world
        n_pairs = sum(len(d) for d in
                      target_data['loc_loc_meas'].values())
        budgets = [1, 5, 10, 20, 50, 100, 300, 600, n_pairs]
        errs = [_score(oracle, target_data, b)[0] for b in budgets]
        for e_prev, e_next in zip(errs, errs[1:]):
            assert e_next <= e_prev + 1e-9

    def test_traps_never_emitted(self, world, oracle):
        """No emitted pair may be able to override a target's chosen
        estimate: every extra pair must have strictly higher RTT than
        the target's first (closest-VP) ping."""
        target_data, floors = world
        m = target_data['loc_loc_meas']
        first = {}
        for src, dst in oracle.measurement_order:
            if dst not in first:
                first[dst] = src
                continue
            assert min(m[src][dst]) > min(m[first[dst]][dst]), (
                f"{src}->{dst} (rtt {min(m[src][dst]):.1f}) can override "
                f"the chosen ping {first[dst]} "
                f"(rtt {min(m[first[dst]][dst]):.1f})")

    def test_first_pings_are_closest_vps(self, world, oracle):
        """Each target's first emitted ping is its geographically
        closest VP — regardless of RTT rank (no candidate cap, no
        RTT-sorted shortlist)."""
        target_data, floors = world
        addr = target_data['address_to_loc']
        first = {}
        for src, dst in oracle.measurement_order:
            first.setdefault(dst, src)
        assert set(first) == set(floors)
        for dst, src in first.items():
            assert get_distance(addr[src], addr[dst]) == \
                pytest.approx(floors[dst], rel=1e-9)

    def test_full_budget_estimate_is_floor_not_trap(self, world, oracle):
        """At FULL budget every estimate still sits on the closest VP:
        the trap VPs (lowest RTT, far away) never take over."""
        target_data, floors = world
        n_pairs = sum(len(d) for d in
                      target_data['loc_loc_meas'].values())
        err, est = _score(oracle, target_data, n_pairs)
        assert err == pytest.approx(float(np.mean(list(floors.values()))),
                                    rel=1e-9)

    def test_coverage_order_biggest_reduction_first(self, world, oracle):
        """Uncovered targets cost the 10,000 km penalty, so exact greedy
        covers targets in ascending-floor order (largest reduction
        first)."""
        target_data, floors = world
        addr = target_data['address_to_loc']
        seen = set()
        prev = -1.0
        for src, dst in oracle.measurement_order:
            if dst in seen:
                continue
            seen.add(dst)
            d = get_distance(addr[src], addr[dst])
            assert d >= prev - 1e-9
            prev = d
            if len(seen) == len(floors):
                break
