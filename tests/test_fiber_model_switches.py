"""The canonical fiber model's switches (2026-11-27).

One latency model (FiberFloorRtt).  Traceroute corrections live INSIDE it and
shared-path collapsing lives in the VM prior loader; both are on by default.
These tests pin the guarantees the design promised:
  1. no table / an all-zero table  -> bit-identical to the uncorrected model
  2. base = max(slope x floor + delta, floor): never below the physical floor
  3. the snapping scan (node_bases) uses the same corrected base as base_ms
  4. shared-path groups collapse to their fastest VM; untraced VMs are not
     admitted as separate readings; the lowest-RTT VM always stays
"""
import json
import os
import sys

import numpy as np
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
from probabilistic_helpers import FiberFloorRtt, PlaceCorrections, KM_PER_MS   # noqa: E402
from utils import get_distance                                                   # noqa: E402

VPS = [(48.85, 2.35), (51.5, -0.12), (40.4, -3.7), (25.2, 55.3)]            # Paris, London, Madrid, Dubai
PLACES = [(48.85, 2.35), (24.7, 46.7), (25.2, 55.3)]                          # Paris, Riyadh, Dubai


class _GeoFloor:
    """floor = straight-line fiber time; exposes a tiny node grid for the scan"""
    def __init__(self, vp_locs):
        self.vp_locs = list(vp_locs)
        self.vp_lat = np.array([v[0] for v in vp_locs]); self.vp_lon = np.array([v[1] for v in vp_locs])
        self.lastmile_km_max = 300.0
        nodes = PLACES + [(52.5, 13.4), (30.0, 31.2), (24.9, 46.5)]
        self.graph = type('G', (), {'node_lat': np.array([n[0] for n in nodes]), 'node_lon': np.array([n[1] for n in nodes])})()
        self._fields = {v: np.array([get_distance(vp, n) / KM_PER_MS for n in nodes]) for v, vp in enumerate(vp_locs)}

    def floor_ms(self, lat, lon):
        return np.array([get_distance(vp, (lat, lon)) / KM_PER_MS for vp in self.vp_locs])


def _table(tmp_path, delta, name='t.npz'):
    fn = str(tmp_path / name)
    np.savez(fn, lat=np.array([p[0] for p in PLACES]), lon=np.array([p[1] for p in PLACES]), delta=np.asarray(delta, dtype=np.float32))
    return fn


def _model(corr=None):
    return FiberFloorRtt(estimator=_GeoFloor(VPS), vp_locs=VPS, slope=1.3, corrections=corr)


PTS = [(24.75, 46.65), (25.25, 55.28), (48.9, 2.3), (10.0, 10.0), (24.9, 46.5)]


def test_zero_table_is_bit_identical(tmp_path):
    plain, zero = _model(), _model(_table(tmp_path, np.zeros((3, 3))))
    assert plain.features['traceroute'] is False and zero.features['traceroute'] is True
    for vp in VPS:
        for x in PTS:
            assert plain.base_ms(vp, x) == zero.base_ms(vp, x)
    for x in PTS:
        assert plain.base_ms_rows(VPS, x) == zero.base_ms_rows(VPS, x)
    assert np.array_equal(plain.node_bases(VPS), zero.node_bases(VPS))


def test_correction_adds_and_clamps_at_the_physical_floor(tmp_path):
    d = np.zeros((3, 3)); d[0, 1] = 40.0; d[2, 1] = -1000.0        # Paris->Riyadh slower; Dubai->Riyadh "faster than light"
    m, plain = _model(_table(tmp_path, d)), _model()
    riyadh = PTS[0]
    f_par = get_distance(VPS[0], riyadh) / KM_PER_MS
    assert m.base_ms(VPS[0], riyadh) == pytest.approx(1.3 * f_par + 40.0)
    f_dxb = get_distance(VPS[3], riyadh) / KM_PER_MS
    assert m.base_ms(VPS[3], riyadh) == pytest.approx(f_dxb)             # clamped: never below the floor
    assert m.base_ms(VPS[1], riyadh) == plain.base_ms(VPS[1], riyadh)     # London is no place: untouched
    assert m.base_ms(VPS[0], PTS[3]) == plain.base_ms(VPS[0], PTS[3])     # point near no place: untouched
    assert m.base_ms_rows(VPS, riyadh) == [m.base_ms(vp, riyadh) for vp in VPS]


def test_snapping_scan_uses_the_same_corrected_base(tmp_path):
    d = np.zeros((3, 3)); d[0, 1] = 40.0; d[2, 1] = -1000.0; d[0, 2] = -7.0
    m = _model(_table(tmp_path, d))
    g = m.estimator.graph
    B = m.node_bases(VPS)
    for i, vp in enumerate(VPS):
        for j in range(len(g.node_lat)):
            assert B[i, j] == pytest.approx(m.base_ms(vp, (float(g.node_lat[j]), float(g.node_lon[j]))), abs=1e-4)
    assert m.supports_node_search


def test_place_lookup_radius(tmp_path):
    t = PlaceCorrections(_table(tmp_path, np.zeros((3, 3))), radius_km=100.0)
    assert t.place_of((24.75, 46.65)) == 1 and t.place_of((10.0, 10.0)) == -1
    assert t.places_of([48.85, 0.0], [2.35, 0.0]).tolist() == [0, -1]


def test_shared_path_groups_collapse_to_their_fastest_vm(tmp_path, monkeypatch):
    import vm_prior
    pm = {'a': {'T': 80.0, 'U': 5.0}, 'b': {'T': 85.0, 'U': 6.0}, 'c': {'T': 90.0, 'U': 7.0},
          'd': {'T': 95.0}, 'e': {'T': 99.0}}
    pj = tmp_path / 'ping.json'; pj.write_text(json.dumps(pm))
    sites = tmp_path / 'sites.json'; sites.write_text(json.dumps({k: [0.0, float(i)] for i, k in enumerate(pm)}))
    monkeypatch.setattr(vm_prior, 'SITES_JSON', str(sites))
    sp = {'T': {'traced': ['a', 'b', 'c', 'e'], 'groups': [['a', 'b', 'c']]}}       # d untraced, e a separate path
    plain, _ = vm_prior.load_vm_prior(str(pj), 3)
    coll, _ = vm_prior.load_vm_prior(str(pj), 3, shared_paths=sp)
    got = lambda P, t: sorted(vm for vm, d in P.items() if t in d)
    assert got(plain, 'T') == ['vm:a', 'vm:b', 'vm:c']
    assert got(coll, 'T') == ['vm:a', 'vm:e']                  # group -> a; d not admitted; e is independent
    assert got(coll, 'U') == got(plain, 'U')                   # a target with no traceroutes keeps the plain top_k
    assert coll['vm:a']['T'] == [80.0]                         # the lowest-RTT VM always stays
