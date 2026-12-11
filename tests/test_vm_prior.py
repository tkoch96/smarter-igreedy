"""Cloud-VM prior: free measurements every strategy can start from (vm_prior.py)."""
import numpy as np
import pytest

from utils import get_distance
from vm_prior import attach_prior, merge_prior, prior_best, drop_sol_sources
from assess_geolocators import evaluate_geolocator
from random_geolocator import Random_Geolocator
from perfect_geolocator import Perfect_Geolocator
from landmark_walk_geolocator import LandmarkWalk_Geolocator
from iterative_greedy_geolocator import Iterative_Greedy_Geolocator
from feasible_region_maintainer import ADDITIVE
from probabilistic_helpers import GeodesicRtt


def make_world(seed=0, n_src=40, n_tgt=10, n_vm=5):
	rng = np.random.default_rng(seed)
	pt = lambda: (float(rng.uniform(-55, 65)), float(rng.uniform(-170, 170)))
	addr = {f's{i}': pt() for i in range(n_src)}
	addr.update({f't{i}': pt() for i in range(n_tgt)})
	vms = {f'vm:v{i}': pt() for i in range(n_vm)}
	rtt = lambda a, b: 1.3 * get_distance(a, b) / 100.0 + float(rng.uniform(0.5, 4.0))
	meas = {f's{i}': {f't{j}': [rtt(addr[f's{i}'], addr[f't{j}'])] for j in range(n_tgt)}
	        for i in range(n_src)}
	prior = {v: {f't{j}': [rtt(loc, addr[f't{j}'])] for j in range(n_tgt)} for v, loc in vms.items()}
	td = {'address_to_loc': addr, 'loc_loc_meas': meas}
	return attach_prior(td, prior, vms)


BUDGETS = [0, 5, 10, 40, 200]


def run(geo, td=None):
	td = td or make_world()
	return td, evaluate_geolocator(geo, td, 'nearest_neighbor', BUDGETS)


def test_merge_and_best():
	td = make_world()
	best = prior_best(td['prior_meas'])
	assert set(best) == {f't{j}' for j in range(10)}
	merged = merge_prior(td['prior_meas'], {'s0': {'t0': [1.0]}})
	assert 's0' in merged and all(v in merged for v in td['prior_meas'])
	assert 's0' not in td['prior_meas']


def test_prior_alone_is_scored_at_budget_zero():
	td, pd = run(Random_Geolocator(name='random_prior', order_seed=1, use_prior=True))
	assert max(pd['per_target'][0].values()) < 10000.0          # every target has an estimate
	_, pd0 = run(Random_Geolocator(name='random', order_seed=1), td)
	assert all(v == 10000.0 for v in pd0['per_target'][0].values())   # no prior, no pings: nothing


def test_oracle_with_prior_never_gets_worse_and_beats_prior():
	td, pd = run(Perfect_Geolocator(name='smart_perfect_prior', use_prior=True))
	errs = [np.mean(list(pd['per_target'][b].values())) for b in BUDGETS]
	assert all(b <= a + 1e-9 for a, b in zip(errs, errs[1:]))
	assert errs[-1] < errs[0]
	# never worse than the no-prior oracle once that one has covered every target
	_, pn = run(Perfect_Geolocator(), td)
	for t, e in pd['per_target'][200].items():
		assert e <= max(pn['per_target'][200][t], pd['per_target'][0][t]) + 1e-9


@pytest.mark.parametrize('choice', ['uncertain', 'random'])
def test_landmark_walk_spends_exact_budget_on_probes_only(choice):
	td = make_world()
	g = LandmarkWalk_Geolocator(target_choice=choice)
	g.set_data(td); g.solve()
	for b in (0, 7, 55):
		m = g.measurements(b)
		assert sum(len(d) for d in m.values()) == b
		assert not any(s.startswith('vm:') for s in m)
	# exhausts cleanly
	assert sum(len(d) for d in g.measurements(10 ** 6).values()) == 40 * 10


def test_landmark_walk_first_ping_is_nearest_probe_to_best_vm():
	td = make_world()
	g = LandmarkWalk_Geolocator(batch=1)
	g.set_data(td); g.solve()
	best = prior_best(td['prior_meas'])
	t = max(best, key=lambda d: best[d][0])                     # most uncertain target goes first
	(s, d), = [(s, d) for s, row in g.measurements(1).items() for d in row]
	assert d == t
	anchor = td['address_to_loc'][best[t][1]]
	nearest = min((x for x in td['loc_loc_meas']), key=lambda x: get_distance(td['address_to_loc'][x], anchor))
	assert s == nearest


def test_landmark_walk_improves_on_prior():
	td, pd = run(LandmarkWalk_Geolocator())
	assert np.mean(list(pd['per_target'][200].values())) < np.mean(list(pd['per_target'][0].values()))


def test_greedy_seeds_prior_without_spending_budget():
	td = make_world()
	g = Iterative_Greedy_Geolocator(region_mode=ADDITIVE, model_refit_every=5, selection='phased',
	                                utility_dispatch='inline', rtt_model=GeodesicRtt(slope=1.3),
	                                use_prior=True, name='g_prior', max_workers=1)
	try:
		pd = evaluate_geolocator(g, td, 'nearest_neighbor', [0, 10])
		assert g.prior_seeded == 10
		assert max(pd['per_target'][0].values()) < 10000.0       # estimates from the prior alone
		assert len(g.measurement_history) == 10
		assert not any(s.startswith('vm:') for s, _ in g.measurement_history)
	finally:
		g.cleanup()


def test_drop_sol_sources():
	td = make_world()
	td['address_to_loc']['s0'] = (-80.0, 0.0)                    # wrong location, real RTTs
	for t in td['loc_loc_meas']['s0']:
		td['loc_loc_meas']['s0'][t] = [0.5]
	out, n = drop_sol_sources(td)
	assert n == 1 and 's0' not in out['loc_loc_meas']


def test_prior_twins_copy_the_arm_exactly_and_flag_missing_disc(capsys):
	from assess_geolocators import prior_twins
	kw = dict(region_mode=ADDITIVE, selection='phased', max_workers=1)
	plain = Iterative_Greedy_Geolocator(name='plain', **kw)
	strict = Iterative_Greedy_Geolocator(name='strict', noise_model='asymmetric', below_sigma_ms=5.0,
	                                     hard_cap_slope=1.0, rel_sigma=0.15, trust_rtt_ms=40.0, **kw)
	twins = prior_twins([plain, strict, Random_Geolocator()])
	try:
		assert [t.name for t in twins] == ['plain_prior', 'strict_prior']
		for arm, twin in zip((plain, strict), twins):
			assert twin.use_prior and not arm.use_prior
			for k in ('noise_model', 'hard_cap_slope', 'below_sigma_ms', 'rel_sigma', 'trust_rtt_ms',
			          'region_mode', 'selection', 'prior_strength', 'model_refit_every'):
				assert getattr(twin, k) == getattr(arm, k), k
		out = capsys.readouterr().out
		assert 'plain_prior' in out and 'NO geodesic disc' in out and 'strict_prior' not in out
	finally:
		for g in (plain, strict, *twins):
			g.cleanup()


def test_disc_holds_a_small_prior_reading_against_many_far_ones():
	"""The 2026-11-26 failure: a target with a 0.4 ms VM reading, then many
	slow readings from far probes.  With the product likelihood the estimate
	stays inside the 0.4 ms disc."""
	from probabilistic_helpers import additive_map_location, GeodesicRtt
	vm = (-31.95, 115.86)
	rows = [(vm, 0.4, 5.0, 50.0)]
	rng = np.random.default_rng(3)
	for _ in range(15):                                         # far probes, RTT inflated well above 1.3 x distance
		p = (float(rng.uniform(30, 60)), float(rng.uniform(-120, 30)))
		rows.append((p, 1.3 * get_distance(p, vm) / 100.0 + 60.0, 5.0, 2500.0))
	est = additive_map_location(rows, [(10.0, 60.0), vm], rtt_model=GeodesicRtt(slope=1.3),
	                            noise_model='asymmetric', below_sigma_ms=5.0, hard_cap_slope=1.0)
	assert get_distance(est, vm) <= 0.4 * 100 + 50


def test_model_twins_differ_from_the_reference_arm_only_in_the_latency_model():
	"""2026-11-27: base-model variants (straight-line, traceroute) must be
	copies of the reference arm, never retyped constructor calls, and must
	not exist when the reference arm is not built (fiber off)."""
	from assess_geolocators import model_twins, MODEL_TWIN_BASE, REFERENCE_ARMS
	from probabilistic_helpers import GeodesicRtt
	assert MODEL_TWIN_BASE in REFERENCE_ARMS
	fib = GeodesicRtt(slope=1.3)                      # stands in for the fiber model object
	ref = Iterative_Greedy_Geolocator(name=MODEL_TWIN_BASE, region_mode=ADDITIVE, selection='phased',
	                                  max_workers=1, rtt_model=fib, noise_model='asymmetric',
	                                  below_sigma_ms=5.0, hard_cap_slope=1.0, prior_strength=25.0,
	                                  rel_sigma=0.15, trust_rtt_ms=40.0)
	alt = GeodesicRtt(slope=1.1)
	twins = model_twins([Random_Geolocator(), ref], {'geo': alt})
	try:
		assert [t.name for t in twins] == [MODEL_TWIN_BASE + '_geo']
		t = twins[0]
		assert t.rtt_model is alt and ref.rtt_model is fib
		same = {k for k in vars(ref) if k not in ('name', 'rtt_model')
		        and isinstance(vars(ref)[k], (int, float, str, bool, tuple, type(None)))}
		assert len(same) > 10
		for k in same:
			assert getattr(t, k) == getattr(ref, k), k
		assert model_twins([Random_Geolocator()], {'geo': alt}) == []
	finally:
		for g in (ref, *twins):
			g.cleanup()
