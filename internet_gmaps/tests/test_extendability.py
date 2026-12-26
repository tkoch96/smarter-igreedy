"""How alike two sources' routes are, and the held-out score."""
import os
import sys

import numpy as np

sys.path[:0] = [os.path.join(os.path.dirname(__file__), '..', 'traceroutes'), os.path.join(os.path.dirname(__file__), '..')]
from extendability import r2, transfer  # noqa: E402

N, D = -2, -1       # not measured, direct


def test_transfer_counts_shared_destinations_and_the_same_detour_country_only():
    H = np.array([[7, 7, D, 7, 7, D], [7, 8, D, D, N, 7]])
    same, det = transfer(H, np.array([0]), np.array([1]))       # shared: columns 0-3 and 5; the fifth was not measured from both
    assert (same[0], det[0]) == (1, 3 + 3)                       # detours: 7 7 7 on one side, 7 8 7 on the other


def test_r2_weights_and_a_perfect_and_a_constant_guess():
    y = np.array([0., 1., 0., 1.]); w = np.ones(4)
    assert r2(y, y, w) == 1 and r2(y, np.full(4, .5), w) == 0
    assert abs(r2(y, np.array([0., 1., 0., 0.]), np.array([1., 1., 1., 0.])) - 1) < 1e-12
