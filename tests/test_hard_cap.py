"""Hard geodesic cap in the additive MAP (user spec 2026-07-18).

Reproduces the measured Kazakhstan inversion (gm_small, target
81.211.203.0): ONE clean nearby reading (16.8 ms from 472 km — a
physical <=1,700 km cap) was outvoted by a pile of detoured long-haul
readings whose symmetric-gaussian rings mutually intersected 8,000 km
away, BECAUSE the clean reading carried 1/4 the weight and sub-floor
residuals cost ordinary quadratic.  With hard_cap_slope the wall makes
sub-cap placements impossible and the MAP must live inside the disk.
"""
import sys, os
import numpy as np
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from probabilistic_helpers import additive_map_location, KM_PER_MS
from utils import get_distance

TRUTH = (50.0, 80.0)          # Kazakhstan-ish
NEAR_VP = (52.0, 77.0)        # ~470 km from truth
WRONG = (49.0, -55.0)         # Newfoundland-ish, ~8,800 km away
# every far VP is closer to TRUTH than to WRONG, so a ring-through-WRONG
# reading is automatically a truth-consistent detour (like the real
# case: Tokyo 333 ms fit Newfoundland at +171 ms over the Kazakhstan
# floor).  A VP closer to WRONG (e.g. Miami) would make the scenario
# physically impossible and the caps would rightly reject the truth.
FAR_VPS = [(50.0, 10.0), (45.0, 5.0), (55.0, 15.0), (40.0, -3.0),
           (35.0, 139.0), (1.3, 103.8), (-33.0, 151.0), (-26.0, 28.0)]
OFF = 8.9


def make_rows():
    """The measured pathology: detoured far readings whose gaussian
    rings pass exactly through WRONG (weight 0.0007 each); one clean
    near reading (rtt 16.8 ms => hard cap ~1,527 km at slope 1.1)
    down-weighted to 0.0002 — exactly the fitted weights from the run."""
    rows = []
    for vp in FAR_VPS:
        rtt = get_distance(vp, WRONG) / KM_PER_MS + OFF
        rows.append((vp, rtt, OFF, 1400.0))
    rows.append((NEAR_VP, 16.8, OFF, 5000.0))
    return rows


STARTS = [WRONG, NEAR_VP]


class TestHardCap:
    def test_without_cap_reproduces_inversion(self):
        est = additive_map_location(make_rows(), STARTS)
        assert get_distance(est, TRUTH) > 4000, (
            "expected the gaussian-only MAP to prefer the detour-ring "
            f"intersection; got {est} ({get_distance(est, TRUTH):.0f} km "
            "from truth) — if this now fails the pathology itself is "
            "gone and the cap test below is vacuous")

    def test_with_cap_lands_inside_disk(self):
        est = additive_map_location(make_rows(), STARTS, hard_cap_slope=1.1)
        cap_km = 16.8 * KM_PER_MS / 1.1
        d_near = get_distance(est, NEAR_VP)
        assert d_near <= cap_km * 1.05, (
            f"MAP at {est} is {d_near:.0f} km from the 16.8 ms VP; the "
            f"hard cap allows at most ~{cap_km:.0f} km")
        assert get_distance(est, TRUTH) < 2000

    def test_far_readings_still_soft(self):
        # far detoured readings must NOT gain hard power: a placement
        # far above their cap line is fine (their caps are huge disks)
        rows = make_rows()
        est = additive_map_location(rows, STARTS, hard_cap_slope=1.1)
        for vp, rtt, *_ in rows[:-1]:
            assert get_distance(est, vp) <= rtt * KM_PER_MS / 1.1 + 1

    def test_conflicting_caps_degrade_gracefully(self):
        # two mutually impossible caps (bad clock): optimizer must return
        # a finite least-violating point, not crash or NaN
        rows = [((0.0, 0.0), 5.0, 0.0, 1400.0),
                ((0.0, 90.0), 5.0, 0.0, 1400.0)]   # ~10,000 km apart
        est = additive_map_location(rows, [(0.0, 45.0)], hard_cap_slope=1.1)
        assert np.isfinite(est[0]) and np.isfinite(est[1])
        assert -90 <= est[0] <= 90
