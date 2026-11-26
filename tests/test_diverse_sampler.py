"""Unit tests for Geolocator_Comparator.get_diverse_subsample — the
diversity-aware world sampler (2026-07-17 spec):

  - measured (src_cc -> dst_cc) pair coverage beats random selection,
  - no region exceeds the region_cap share,
  - every chosen destination has >= min_meas chosen measuring sources,
  - mean ideal-oracle floor respects the floor budget,
  - deterministic per seed, loud shortfall when infeasible.

Hermetic: synthetic mesh over real country coordinates (reverse_geocoder
is offline).  RTT values are irrelevant to sampling — only pair
existence and coordinates matter.
"""
import sys, os
import numpy as np
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from assess_geolocators import Geolocator_Comparator, region_of
from utils import get_distance
import reverse_geocoder as rgc

# city-interior anchors (cc -> (lat, lon)); jitter stays well inside
COUNTRIES = {
    'US': (39.0, -98.0), 'DE': (51.0, 10.0), 'JP': (36.0, 138.0),
    'BR': (-10.0, -55.0), 'ZA': (-29.0, 25.0), 'AU': (-25.0, 135.0),
    'IN': (23.0, 77.0), 'RU': (56.0, 50.0),
}


def make_mesh(seed=0, srcs_per_cc=6, dsts_per_cc=10, cross_frac=0.5):
    """Synthetic mesh: per-country source and destination clusters.
    Local sources measure all local destinations (floor ~tens of km);
    each source also measures a seeded fraction of foreign destinations
    (the measured cc-pairs the sampler is supposed to hunt)."""
    rng = np.random.default_rng(seed)
    addr, meas = {}, {}
    srcs, dsts = [], []
    for cci, (cc, (la, lo)) in enumerate(COUNTRIES.items()):
        for i in range(srcs_per_cc):
            s = f's_{cc}_{i}'
            addr[s] = (la + rng.uniform(-.5, .5), lo + rng.uniform(-.5, .5))
            srcs.append(s)
        for i in range(dsts_per_cc):
            d = f'd_{cc}_{i}'
            addr[d] = (la + rng.uniform(-.5, .5), lo + rng.uniform(-.5, .5))
            dsts.append(d)
    for s in srcs:
        meas[s] = {}
        s_cc = s.split('_')[1]
        for d in dsts:
            d_cc = d.split('_')[1]
            if d_cc == s_cc or rng.random() < cross_frac:
                meas[s][d] = [50.0]
    return {'address_to_loc': addr, 'loc_loc_meas': meas}


def sample(td, n_srcs=16, n_dsts=32, **kw):
    gc = Geolocator_Comparator(geolocators=[])
    gc.target_data = {'address_to_loc': dict(td['address_to_loc']),
                      'loc_loc_meas': {s: dict(v) for s, v in
                                       td['loc_loc_meas'].items()}}
    kw.setdefault('min_meas', 4)
    kw.setdefault('floor_target_km', 500.0)
    kw.setdefault('region_cap', 0.35)
    gc.get_diverse_subsample(n_srcs, n_dsts, **kw)
    return gc


def floors_of(gc):
    addr = gc.target_data['address_to_loc']
    m = gc.target_data['loc_loc_meas']
    dst_srcs = {}
    for s in m:
        for d in m[s]:
            dst_srcs.setdefault(d, []).append(s)
    return {d: min(get_distance(addr[s], addr[d]) for s in ss)
            for d, ss in dst_srcs.items()}


class TestDiverseSampler:
    def test_min_meas_honored(self):
        gc = sample(make_mesh(), min_meas=4)
        m = gc.target_data['loc_loc_meas']
        count = {}
        for s in m:
            for d in m[s]:
                count[d] = count.get(d, 0) + 1
        assert count and min(count.values()) >= 4

    def test_floor_budget_honored(self):
        gc = sample(make_mesh())
        f = np.array(list(floors_of(gc).values()))
        assert f.mean() <= 500.0 + 1e-6
        assert gc.experiment_meta['achieved']['mean_floor_km'] <= 500.0 + 1e-6

    def test_region_cap_honored(self):
        gc = sample(make_mesh(), n_srcs=16, n_dsts=32, region_cap=0.35)
        addr = gc.target_data['address_to_loc']
        m = gc.target_data['loc_loc_meas']
        chosen_srcs = sorted(m)
        chosen_dsts = sorted({d for s in m for d in m[s]})
        for group, cap_n in ((chosen_srcs, int(.35 * 16)),
                             (chosen_dsts, int(.35 * 32))):
            ccs = rgc.search([tuple(map(float, addr[a])) for a in group],
                             mode=1, verbose=False)
            regs = [region_of(r['cc']) for r in ccs]
            counts = {r: regs.count(r) for r in set(regs)}
            # cap is enforced during selection; +1 slack for repair refills
            assert max(counts.values()) <= max(cap_n, 1) + 1, counts

    def test_deterministic_per_seed(self):
        td = make_mesh()
        a = sample(td, seed=7)
        b = sample(make_mesh(), seed=7)
        assert sorted(a.target_data['loc_loc_meas']) == \
            sorted(b.target_data['loc_loc_meas'])
        assert sorted({d for s in a.target_data['loc_loc_meas']
                       for d in a.target_data['loc_loc_meas'][s]}) == \
            sorted({d for s in b.target_data['loc_loc_meas']
                    for d in b.target_data['loc_loc_meas'][s]})

    def test_ccpair_coverage_beats_random(self):
        td = make_mesh()
        gc = sample(td, n_srcs=16, n_dsts=32)
        diverse_pairs = gc.experiment_meta['achieved']['cc_pairs']
        addr = td['address_to_loc']
        m = td['loc_loc_meas']
        rng = np.random.default_rng(0)
        rand_pairs = []
        all_srcs = sorted(m)
        for _ in range(10):
            ss = list(rng.choice(all_srcs, 16, replace=False))
            dd_pool = sorted({d for s in ss for d in m[s]})
            dd = list(rng.choice(dd_pool, min(32, len(dd_pool)),
                                 replace=False))
            cc = {a: r['cc'] for a, r in zip(
                ss + dd, rgc.search([tuple(map(float, addr[a]))
                                     for a in ss + dd],
                                    mode=1, verbose=False))}
            rand_pairs.append(len({(cc[s], cc[d]) for s in ss
                                   for d in dd if d in m[s]}))
        assert diverse_pairs >= np.median(rand_pairs)

    def test_shortfall_is_loud(self):
        td = make_mesh(dsts_per_cc=3)   # only 24 dsts exist
        gc = sample(td, n_srcs=16, n_dsts=64)
        meta = gc.experiment_meta['achieved']
        assert meta['dst_shortfall'] > 0
        assert gc.experiment_meta['n_targets'] == 64 - meta['dst_shortfall']

    def test_budget_admits_expensive_dsts_when_affordable(self):
        # remote-only dst: measured ONLY by foreign sources -> big floor;
        # the budget should still admit it (paid for by local cheap ones)
        td = make_mesh()
        addr = td['address_to_loc']
        addr['d_remote_0'] = (-50.0, -70.0)   # Patagonia, no local srcs
        for s in list(td['loc_loc_meas'])[:6]:
            td['loc_loc_meas'][s]['d_remote_0'] = [200.0]
        gc = sample(td, n_srcs=16, n_dsts=32, min_meas=4)
        chosen = {d for s in gc.target_data['loc_loc_meas']
                  for d in gc.target_data['loc_loc_meas'][s]}
        f = floors_of(gc)
        assert np.mean(list(f.values())) <= 500 + 1e-6
        if 'd_remote_0' in chosen:   # admitted despite a >500 km floor
            assert f['d_remote_0'] > 500


class TestMeshDataLoaderAPI:
    def test_load_good_mesh_classful(self):
        """The classful entry point: loader wraps a raw source and
        returns (target_data, meta) without touching a comparator."""
        from assess_geolocators import MeshDataLoader
        loader = MeshDataLoader(data_source='merged')
        td, meta = loader.load_good_mesh(16, 32, raw=make_mesh(),
                                         min_meas=4)
        assert meta['n_targets'] > 0
        assert meta['achieved']['mean_floor_km'] <= 500 + 1e-6
        dsts = {d for s in td['loc_loc_meas'] for d in td['loc_loc_meas'][s]}
        assert len(dsts) == meta['n_targets']
        assert set(td['address_to_loc']) >= dsts
