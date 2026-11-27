import multiprocessing
import sys
import traceback
import numpy as np, pickle, os
from scipy.optimize import minimize
from utils import *
from perfect_geolocator import Perfect_Geolocator
from pull_ripe_atlas_measurement_data import RipeAtlasPipeline
from random_geolocator import Random_Geolocator
from landmark_walk_geolocator import LandmarkWalk_Geolocator
from vm_prior import (load_vm_prior, restrict_to_targets, drop_sol_sources,
                      attach_prior, merge_prior)
from iterative_greedy_geolocator import Iterative_Greedy_Geolocator
from feasible_region_maintainer import FeasibleRegion, HARD_CIRCLE, GAUSSIAN, EM_GAUSSIAN, ADDITIVE
from probabilistic_helpers import (
	GLOBAL_SIGMA_MS, GAUSSIAN_NOISE, ASYMMETRIC_NOISE, additive_batch_em,
	FiberFloorRtt, GeodesicRtt,
)

from plot_results import *

# internet_gmaps (the fiber atlas) lives inside this repo; its modules
# assume their own directory on sys.path (see its conftest.py)
IGM_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'internet_gmaps')
if IGM_DIR not in sys.path:
	sys.path.append(IGM_DIR)

FIBER_FIELD_CACHE = os.path.join(IGM_DIR, 'data', 'cache', 'policy_fields')


def convert_measurements(measurements, target_data, mode, rtt_model=None):
	"""Module-level (picklable, comparator-free) estimation of measured
	targets — see Geolocator_Comparator.convert_measurements_to_locations
	for the semantics of each mode.  `rtt_model` (additive_em mode only)
	swaps the geodesic d/100 base term for an injected model (fiber floor)."""
	address_to_loc = target_data.get('address_to_loc', {})

	if mode == 'additive_em':
		pairs = {}
		for src, dsts in measurements.items():
			for dst, rtts in dsts.items():
				if rtts:
					pairs[(src, dst)] = [float(r) for r in rtts]
		estimates, _, _, _, _ = additive_batch_em(pairs, address_to_loc,
		                                          rtt_model=rtt_model)
		return estimates

	estimated_locations = {}
	dst_to_src_rtts = {}
	for src, dsts in measurements.items():
		for dst, rtts in dsts.items():
			if not rtts:
				continue
			dst_to_src_rtts.setdefault(dst, {})[src] = min(rtts)

	for dst, src_rtts in dst_to_src_rtts.items():
		if mode == 'nearest_neighbor':
			closest_src = min(src_rtts, key=src_rtts.get)
			if closest_src in address_to_loc:
				estimated_locations[dst] = address_to_loc[closest_src]

		elif mode in ('hard_circle', 'great_circle_overlap_centroid'):
			region = FeasibleRegion(target_id=dst, mode=HARD_CIRCLE)
			for src, rtt in src_rtts.items():
				if src in address_to_loc:
					region.add_measurement(address_to_loc[src], max(0.0, rtt))
			if region.constraints:
				estimated_locations[dst] = region.get_location()

		elif mode == 'gaussian':
			region = FeasibleRegion(target_id=dst, mode=GAUSSIAN)
			for src, rtt in src_rtts.items():
				if src in address_to_loc:
					region.add_measurement(address_to_loc[src], rtt, sigma_ms=GLOBAL_SIGMA_MS)
			if region.constraints:
				estimated_locations[dst] = region.get_location()

		elif mode in ('em_gaussian', 'em_asymmetric'):
			noise = (ASYMMETRIC_NOISE if mode == 'em_asymmetric'
			         else GAUSSIAN_NOISE)
			region = FeasibleRegion(target_id=dst, mode=EM_GAUSSIAN,
			                        noise_model=noise)
			batch = [(address_to_loc[src], rtt)
			         for src, rtt in src_rtts.items() if src in address_to_loc]
			if batch:
				region.add_measurements_batch(batch)
				estimated_locations[dst] = region.get_location()

		else:
			raise ValueError(f"measurement_converter_mode {mode} not understood")

	return estimated_locations


class PhysicsViolationError(RuntimeError):
	"""A geolocator reported an estimate that violates the geodesic bound
	of a measurement it holds (estimate farther from a measuring VP than
	rtt allows).  Raised immediately (GEOLOC_VALIDATE=error, the default
	for strategies that own their estimates): the algorithm/model needs
	rethinking, not averaging-over."""


# Validity gate (user spec 2026-07-18): a 17 ms reading physically caps
# its target at ~1,700 km great-circle from the VP — an estimate outside
# ANY held measurement's cap is invalid, full stop.  VALIDATE_SLACK_KM
# absorbs node/clock granularity (sub-ms readings).  Strategies that own
# their estimates (get_current_estimates — the models under study) can be
# hard-raised with GEOLOC_VALIDATE=error (the tripwire mode used for the
# 2026-07-19 audit: it caught geodesic/fiber arms inventing locations
# 4,700-10,800 km outside caps, and the capped arm's one 0.7 ms
# granularity case); the DEFAULT is 'warn' (user decision 2026-07-19) —
# violations are loudly counted and itemized but never kill an arm.
# Converter baselines (e.g. NN, whose estimate sits AT one VP and can
# structurally sit outside another VP's cap) always warn.
# GEOLOC_VALIDATE=error|warn|off.
VALIDATE_MODE = os.environ.get('GEOLOC_VALIDATE', 'warn')
VALIDATE_SLACK_KM = 50.0


def _validate_estimates(name, estimates, measurements, address_to_loc,
                        budget, hard):
	if VALIDATE_MODE == 'off' or not estimates:
		return
	from probabilistic_helpers import KM_PER_MS
	viol = []
	for src, dsts in measurements.items():
		if src not in address_to_loc:
			continue
		vp = address_to_loc[src]
		for dst, rtts in dsts.items():
			est = estimates.get(dst)
			if est is None or not rtts:
				continue
			cap = min(rtts) * KM_PER_MS + VALIDATE_SLACK_KM
			d = get_distance(est, vp)
			if d > cap:
				viol.append((d - cap, dst, src, min(rtts), d))
	if not viol:
		return
	viol.sort(reverse=True)
	lines = "\n".join(
		f"  {dst} estimated {d:.0f} km from {src} whose {rtt:.1f} ms "
		f"reading allows at most {rtt * 100:.0f} km"
		for _, dst, src, rtt, d in viol[:5])
	msg = (f"[{name}] b={budget}: {len(viol)} estimates violate the "
		f"geodesic bound of a held measurement — the model produced "
		f"physically impossible locations; rethink the algorithm/model.\n"
		+ lines)
	if hard and VALIDATE_MODE == 'error':
		raise PhysicsViolationError(msg)
	print(f"PHYSICS-VALIDITY WARNING {msg}", flush=True)


def evaluate_geolocator(geolocator, target_data, converter_mode, budgets,
                        rtt_model=None, progress_fn=None):
	"""Run one geolocator over the budget grid; returns its plot_data
	('budgets'/'errors' for plotting + 'per_target' {budget: {dst: err}}
	for post-hoc slicing).  Module-level and self-contained so the
	parallel path can run each (independent) geolocator in its own
	process.  `progress_fn`: checkpoint the full plot_data (including
	the per-ping telemetry so far) to this file after EVERY budget — a
	crash mid-run then loses at most one budget segment, never the
	telemetry."""
	address_to_loc = target_data.get('address_to_loc', {})
	all_targets = set()
	for dsts in target_data.get('loc_loc_meas', {}).values():
		all_targets.update(dsts.keys())

	geolocator.set_data(target_data)
	geolocator.solve()
	prior = (target_data.get('prior_meas')
	         if getattr(geolocator, 'use_prior', False) else None)

	plot_data = {'budgets': [], 'errors': [], 'per_target': {}}
	for budget in budgets:
		budgeted_measurements = geolocator.measurements(budget)
		if prior:
			# the free VM prior is part of what this arm holds: it enters
			# the converter and the validity gate, never the budget
			budgeted_measurements = merge_prior(prior, budgeted_measurements)
		if hasattr(geolocator, 'get_current_estimates'):
			estimated_locations = geolocator.get_current_estimates()
		else:
			estimated_locations = convert_measurements(
				budgeted_measurements, target_data, converter_mode,
				rtt_model=rtt_model)

		_validate_estimates(geolocator.name, estimated_locations,
		                    budgeted_measurements, address_to_loc, budget,
		                    hard=hasattr(geolocator, 'get_current_estimates'))

		per_target = {}
		for dst in all_targets:
			if dst not in address_to_loc:
				continue
			if dst in estimated_locations:
				per_target[dst] = get_distance(estimated_locations[dst], address_to_loc[dst])
			else:
				per_target[dst] = 10000.0

		if per_target:
			errors = list(per_target.values())
			avg_error = np.mean(errors)
			print(f"[{geolocator.name}] Budget: {budget:4d} | "
			      f"Targets Estimated: {len(estimated_locations):4d}/{len(all_targets)} | "
			      f"Avg Error: {avg_error:.2f} km | Median: {np.median(errors):.2f} km", flush=True)
			plot_data['budgets'].append(budget)
			plot_data['errors'].append(avg_error)
			plot_data['per_target'][budget] = per_target
			# Believed POSITIONS per checkpoint (2026-07-19): errors alone
			# can't place the estimate on a map — the narrative reporter's
			# case figures need where the arm THOUGHT the target was.
			plot_data.setdefault('estimates', {})[budget] = {
				dst: tuple(loc) for dst, loc in estimated_locations.items()}
		if progress_fn:
			_attach_debug_state(plot_data, geolocator)
			_dump_atomic(plot_data, progress_fn)
		if os.environ.get('GEOLOC_AUDIT_SNAPSHOTS'):
			# Parallel arms each run in their own process but share the
			# env var — writing ONE sidecar raced (os.replace collisions)
			# and silently dropped other arms' audits.  Per-arm sidecars:
			# <base>.<arm>.pkl; the analysis loaders glob and merge.
			base = os.environ['GEOLOC_AUDIT_SNAPSHOTS']
			root, ext = os.path.splitext(base)
			_audit_snapshot(geolocator, target_data, per_target, budget,
			                f"{root}.{geolocator.name}{ext}")

	_attach_debug_state(plot_data, geolocator)
	return plot_data


_AUDIT_STORE: dict = {}


def _audit_snapshot(geolocator, target_data, per_target, budget, out_fn):
	"""OBSERVATIONAL checkpoint snapshot of a greedy's decision state —
	reads live state and audits clones; never mutates the run.  Enabled
	by GEOLOC_AUDIT_SNAPSHOTS=<sidecar.pkl>.

	Per checkpoint: every live target's board row (cached bid, believed
	size, hypothesis support, estimate, TRUE error), plus, for the
	GEOLOC_AUDIT_TOPK targets by believed size and by true error, every
	remaining candidate scored two ways — the auction's own utility
	function (fresh) and the ground-truth gain of actually taking the
	ping (clone + real rtt + reoptimize).  This is the raw material for
	'a measurement that should be highly rated but isn't'."""
	if not hasattr(geolocator, 'best_vp_cache'):
		return
	import time as _time
	from iterative_greedy_geolocator import _evaluate_vp_chunk_worker
	addr = target_data['address_to_loc']
	m = target_data['loc_loc_meas']
	t0 = _time.time()

	board = {}
	for dst in geolocator.targets:
		region = geolocator.target_regions.get(dst)
		if region is None or not region.constraints:
			continue
		src, bid = geolocator.best_vp_cache.get(dst, (None, float('nan')))
		board[dst] = {
			'bid_src': src, 'bid': float(bid),
			'size': geolocator.current_region_sizes.get(dst),
			'n_hyp': len(region.hypotheses),
			'spread': region.hypothesis_spread_km(),
			'rel': region.gain_reliability,
			'n_constraints': len(region.constraints),
			'est': tuple(region.get_location()),
			'true_err': per_target.get(dst),
			'n_unused': sum(1 for s in geolocator.available_measurements[dst]
			                if s not in geolocator.measurements_used[dst]),
		}

	k = int(os.environ.get('GEOLOC_AUDIT_TOPK', '30'))
	by_size = sorted(board, key=lambda d: -(board[d]['size'] or 0.0))[:k]
	by_err = sorted(board, key=lambda d: -(board[d]['true_err'] or 0.0))[:k]
	audits = {}
	for dst in dict.fromkeys(list(by_size) + list(by_err)):
		avail = [s for s in geolocator.available_measurements[dst]
		         if s not in geolocator.measurements_used[dst]]
		if not avail:
			continue
		region = geolocator.target_regions[dst]
		cur_size = region.get_region_size()
		scored = dict(_evaluate_vp_chunk_worker(
			avail, dst, region, [geolocator.vp_locations[s] for s in avail],
			cur_size, geolocator.utility_func, geolocator.rtt_func,
			[False] * len(avail)))
		err_before = board[dst]['true_err']
		rows = []
		for s in avail:
			clone = region.clone()
			clone.add_measurement(geolocator.vp_locations[s],
			                      min(m[s][dst]), src=s,
			                      update_estimate=False)
			clone.reoptimize()
			true_gain = err_before - get_distance(clone.get_location(),
			                                      addr[dst])
			rows.append((s, float(scored[s]), float(true_gain)))
		audits[dst] = rows

	store = _AUDIT_STORE.setdefault(geolocator.name, {})
	store[budget] = {'board': board, 'audits': audits,
	                 'snapshot_seconds': _time.time() - t0}
	_dump_atomic(_AUDIT_STORE, out_fn)
	print(f"[audit] b={budget}: {len(board)} board rows, "
	      f"{len(audits)} audited targets in {store[budget]['snapshot_seconds']:.0f}s",
	      flush=True)


def _attach_debug_state(plot_data, geolocator):
	"""Per-ping decision telemetry (greedys only): expected vs realized
	utility, explore/exploit flag, model beliefs at selection time — the
	"why did gains slow down" record.  Persisted in the returned
	plot_data (arm pickles + run records); it used to die with the
	worker process."""
	telemetry = getattr(geolocator, 'utility_tracking', None)
	if telemetry:
		plot_data['utility_tracking'] = list(telemetry)
	# Every arm: the pings in the order they were spent (the dashboard's
	# "which probes, when" record), capped at the largest budget run.
	# Arms that can say WHY a ping was chosen expose `ping_log` rows.
	cap = max(plot_data.get('budgets') or [0])
	order = (getattr(geolocator, 'measurement_history', None)
	         or getattr(geolocator, 'history', None)
	         or getattr(geolocator, 'measurement_order', None) or [])
	plot_data['ping_order'] = [(str(s), str(t)) for s, t in order[:cap]]
	plot_data['use_prior'] = bool(getattr(geolocator, 'use_prior', False))
	_rm = getattr(geolocator, 'rtt_model', None)
	if isinstance(geolocator, Iterative_Greedy_Geolocator):
		plot_data['rtt_model'] = type(_rm).__name__ if _rm is not None else 'GeodesicRtt'
		plot_data['model_features'] = dict(getattr(_rm, 'features', None)
		                                   or {'fiber': False, 'snap': False, 'traceroute': False})
	log = getattr(geolocator, 'ping_log', None)
	if log:
		plot_data['ping_log'] = list(log[:cap])
	model = getattr(geolocator, 'latency_model', None)
	if model is not None:
		plot_data['model_params'] = {
			'mu_s': dict(model.mu_s), 'var_s': dict(model.var_s),
			'mu_t': dict(model.mu_t), 'var_t': dict(model.var_t),
			'learn': tuple(getattr(model, 'learn', ())),
		}


def _dump_atomic(obj, fn):
	"""Crash-safe pickle: a reader never sees a half-written file."""
	tmp = fn + '.tmp'
	with open(tmp, 'wb') as fh:
		pickle.dump(obj, fh)
	os.replace(tmp, fn)


def _parallel_worker(geolocator, target_data, converter_mode, budgets, rtt_model, q,
                     progress_fn=None):
	try:
		pd = evaluate_geolocator(geolocator, target_data, converter_mode, budgets,
		                         rtt_model=rtt_model, progress_fn=progress_fn)
		if progress_fn:
			_dump_atomic(pd, progress_fn)
		q.put((geolocator.name, pd, None))
	except Exception:
		q.put((geolocator.name, None, traceback.format_exc()))
	finally:
		if hasattr(geolocator, 'cleanup'):
			geolocator.cleanup()


def _grid_arm_worker(geolocator, target_data, budgets, out_fn, q):
	"""One knob-grid arm in its own process: evaluate, write its own
	pickle (so a crashed grid resumes arm-by-arm), report via queue."""
	try:
		pd = evaluate_geolocator(geolocator, target_data, 'nearest_neighbor',
		                         budgets,
		                         rtt_model=getattr(geolocator, 'rtt_model', None),
		                         progress_fn=out_fn + '.progress')
		_dump_atomic(pd, out_fn)
		os.remove(out_fn + '.progress')
		q.put((geolocator.name, None))
	except Exception:
		q.put((geolocator.name, traceback.format_exc()))
	finally:
		if hasattr(geolocator, 'cleanup'):
			geolocator.cleanup()


def build_policy_estimator(vp_npz):
	"""Rebuild the policy-aware floor estimator on the latest built graph;
	module-level (picklable via functools.partial) so greedy workers can
	reconstruct it after unpickling a FiberFloorRtt."""
	from glob import glob
	from fiber_graph import FiberGraph
	from floor_query import PolicyFloorEstimator

	vs = np.load(vp_npz)
	# GEOLOC_FIBER_POLICY pins the transit policy to a named constant in
	# transit_policy (e.g. 'V32_POLICY') instead of DEFAULT_POLICY — the
	# physics A/B knob (disk fields are keyed by policy name, so pinned
	# and default runs never share fields).
	policy = None
	policy_attr = os.environ.get('GEOLOC_FIBER_POLICY')
	if policy_attr:
		import transit_policy
		policy = getattr(transit_policy, policy_attr)
	npz = np.load(sorted(glob(os.path.join(IGM_DIR, 'data', 'graph_*.npz')))[-1])
	graph = FiberGraph(
		npz['node_lat'], npz['node_lon'], npz['edge_src'], npz['edge_dst'],
		npz['edge_rtt_ms'],
		edge_feature=npz['edge_feature'] if 'edge_feature' in npz else None,
		feature_names=tuple(npz['feature_names']) if 'feature_names' in npz else (),
	)
	return PolicyFloorEstimator(
		graph, vs['vp_lat'], vs['vp_lon'],
		policy=policy,
		# RAM cap per estimator instance.  Every greedy worker process
		# holds one of these, so large values multiply: 3 concurrent grid
		# arms × 3 processes OOM-killed a 16 GB machine at 1024 × float64.
		# float32 fields (~125 KB each — precision is µs-scale, plenty for
		# geolocation) let 512 fit in the RAM 256 float64 fields used;
		# the disk cache absorbs the misses.
		cache_dir=FIBER_FIELD_CACHE,
		max_cached_fields=int(os.environ.get('GEOLOC_FIELD_LRU', 512)),
		field_dtype=np.float32,
		# Geolocation queries arbitrary points — the (0,0) cold-start
		# prior and Nelder-Mead excursions routinely hit policy-stranded
		# locations, which is expected here, not a policy bug: take the
		# OPEN floor there (the pre-no_route="raise" contract).  Strict
		# raising stays the default for atlas validation code.
		no_route="open",
	)


def make_fiber_model(target_data, tag, slope=1.3, offset_ms=0.0, traceroute=True):
	"""FiberFloorRtt whose estimator VP rows are the current mesh's
	sources.  VP coordinates go into an npz sidecar so pickled models
	carry only (factory, token).

	The sidecar name and the process-global estimator-registry token both
	embed a hash of the VP coordinates: two worlds run under the same tag
	can never serve each other's floors (a tag-only token let a cached
	estimator built from an OLDER overwritten sidecar answer for the
	wrong probe set)."""
	import functools
	import hashlib

	addr = target_data['address_to_loc']
	vp_addrs = sorted(set(target_data['loc_loc_meas'])
	                  | set(target_data.get('prior_meas', {})))
	locs = [addr[a] for a in vp_addrs]
	vp_lat = np.array([l[0] for l in locs], dtype=np.float64)
	vp_lon = np.array([l[1] for l in locs], dtype=np.float64)
	vp_sig = hashlib.sha1(vp_lat.tobytes() + vp_lon.tobytes()).hexdigest()[:12]
	os.makedirs(FIBER_FIELD_CACHE, exist_ok=True)
	vp_npz = os.path.join(FIBER_FIELD_CACHE,
	                      f'vps{tag or "_default"}_{vp_sig}.npz')
	np.savez(vp_npz, vp_lat=vp_lat, vp_lon=vp_lon)
	factory = functools.partial(build_policy_estimator, vp_npz=vp_npz)
	# Traceroute corrections are part of the canonical model: ON whenever
	# the table exists (python sink_tree_rtt.py); --no-traceroute or a
	# model_twins '_notr' copy turns them off.
	from sink_tree_rtt import MATRIX_NPZ
	corr = MATRIX_NPZ if (traceroute and os.path.exists(MATRIX_NPZ)) else None
	if traceroute and corr is None:
		print(f"!!! traceroute corrections are ON but {MATRIX_NPZ} is missing "
		      f"— the fiber model runs WITHOUT them (python sink_tree_rtt.py)",
		      flush=True)
	return FiberFloorRtt(estimator_factory=factory,
	                     cache_token=f'fiber{tag or "_default"}_{vp_sig}',
	                     corrections=corr,
	                     slope=slope, offset_ms=offset_ms,
	                     # Per-model additive prior mean.  prior 0 ("the
	                     # atlas needs no correction") was measured WORSE on
	                     # the real mesh — the x1.3 floor is a bound, not a
	                     # mean; real paths carry ~5 ms genuine overhead
	                     # above it, and a zero prior forces that overhead
	                     # into position error for sparse targets (100x300
	                     # fiber arm: 2457/1215 vs 2134-2251/1137-1196 km at
	                     # prior 5; S=15 worse still, 2745/1742).  None =
	                     # global default (5 ms; GEOLOC_PRIOR_MU_MS to
	                     # experiment).
	                     prior_mu_ms=None)


def facility_select_sources(m, addr, targets, n):
	"""Greedy facility location: pick up to n sources minimizing the
	targets' distance to their nearest selected measuring source (lazy
	greedy; facility-location gains are submodular so stale heap entries
	re-evaluated at the top are exact).  Once no pick can reduce any
	distance, remaining slots are filled by raw coverage count — those
	sources add measurement diversity but cannot move the floor.

	NOTE: reads target ground-truth locations — this CONSTRUCTS an
	oracle-placed-VP benchmark world (matching the floor sweep); it is not
	an inference-time choice and must never be used inside a strategy."""
	import heapq

	t_index = {t: i for i, t in enumerate(targets)}
	cur = np.full(len(targets), 10000.0)
	pairs = {}
	for src, dsts in m.items():
		if src not in addr:
			continue
		sloc = addr[src]
		ti, dd = [], []
		for t in dsts:
			i = t_index.get(t)
			if i is not None and t != src:
				ti.append(i)
				dd.append(get_distance(sloc, addr[t]))
		if ti:
			pairs[src] = (np.array(ti), np.array(dd))

	def gain(src):
		ti, dd = pairs[src]
		return float(np.sum(np.maximum(0.0, cur[ti] - dd)))

	heap = [(-gain(src), src) for src in pairs]
	heapq.heapify(heap)
	chosen = []
	while heap and len(chosen) < n:
		neg_g, src = heapq.heappop(heap)
		g = gain(src)
		if g <= 0.0:
			continue
		if g != -neg_g:
			heapq.heappush(heap, (-g, src))
			continue
		ti, dd = pairs[src]
		np.minimum.at(cur, ti, dd)
		chosen.append(src)
	if len(chosen) < n:
		spare = sorted(set(pairs) - set(chosen),
		               key=lambda s: (-len(pairs[s][0]), s))
		chosen += spare[: n - len(chosen)]
	return chosen


class MeshDataLoader:
	"""Owns acquisition and sampling of measurement meshes — the single
	data-access class the harness (and anything else) goes through.

	Wraps a raw data source ('merged' = internet_gmaps mesh_data daily
	mesh + live campaign; 'legacy' = the symmetric daily-dump cache) and
	exposes samplers.  load_good_mesh() is the diversity-aware sampler
	(2026-07-17 spec: measured cc-pair coverage, region caps, per-dst
	measurement depth, mean ideal-oracle floor budget).  Instances are
	cheap; raw data is loaded lazily and cached per instance."""

	def __init__(self, data_source='merged', max_rtt_ms=None):
		self.data_source = data_source
		self.max_rtt_ms = max_rtt_ms
		self._raw = None

	def load_raw(self):
		if self._raw is not None:
			return self._raw
		if self.data_source == 'merged':
			from mesh_data import load_target_data
			d = load_target_data()
			td = {
				'address_to_loc': dict(d['address_to_loc']),
				'loc_loc_meas': {s: {t: [float(r)] for t, r in dsts.items()}
				                 for s, dsts in d['loc_loc_meas'].items()},
			}
		else:
			cache_fn = os.path.join(CACHE_DIR, 'cached_target_data.pkl')
			if not os.path.exists(cache_fn):
				rap = RipeAtlasPipeline(start_date="2026-02-24",
				                        end_date="2026-02-24")
				rap.execute()
				td = rap.load_parsed_target_data()
				pickle.dump(td, open(cache_fn, 'wb'))
			else:
				td = pickle.load(open(cache_fn, 'rb'))
				for src in td['loc_loc_meas']:
					for dst in td['loc_loc_meas'][src]:
						td['loc_loc_meas'][src][dst] = [td['loc_loc_meas'][src][dst]]
		self._raw = td
		return td

	def load_good_mesh(self, n_src, n_dst, raw=None, seed=31415,
	                   min_meas=8, floor_target_km=500.0,
	                   region_cap=0.35, cover_frac=0.6):
		"""Diversity-aware world sampler (2026-07-17 spec):

		- maximize MEASURED (src_country -> dst_country) pair coverage —
		  not just country counts: a pair only scores if a chosen source
		  actually measured a chosen destination;
		- geographic spread with no single-region fixation (no region may
		  exceed region_cap of either side's budget, unless every region
		  still offering candidates is capped);
		- every chosen destination has >= min_meas chosen sources that
		  measured it;
		- the ideal-oracle floor (mean over destinations of the distance to
		  the closest chosen measuring source) stays <= floor_target_km,
		  enforced as a running budget so diverse-but-far destinations are
		  paid for by well-covered ones.

		Sources in two tranches: cover_frac of the budget does lazy
		set-cover of candidate destinations within floor_target_km (drives
		the floor); the remainder maximizes new measured cc-pairs.  Both
		region-capped, seeded-jitter tie-breaks (lexicographic ties cluster
		geographically — the 2026-07-10 sampler collapse).  A repair pass
		replaces sources that measure no chosen destination.  Falls short
		LOUDLY (meta achieved.dst_shortfall) instead of silently relaxing."""
		import heapq
		import reverse_geocoder as rgc
		from collections import Counter
		if raw is None:
			raw = self.load_raw()
		addr = raw['address_to_loc']
		m = raw['loc_loc_meas']
		rng = np.random.default_rng(seed)

		all_srcs = [s for s in m if s in addr]
		dst_srcs: dict = {}
		for s in all_srcs:
			for d in m[s]:
				if d in addr:
					dst_srcs.setdefault(d, []).append(s)
		cand_dsts = {d for d, ss in dst_srcs.items() if len(ss) >= min_meas}

		nodes = list(dict.fromkeys(all_srcs + sorted(cand_dsts)))
		ccs = rgc.search([tuple(map(float, addr[a])) for a in nodes],
		                 mode=1, verbose=False)
		cc = {a: r['cc'] for a, r in zip(nodes, ccs)}
		reg = {a: region_of(cc[a]) for a in nodes}

		src_dsts = {s: [d for d in m[s] if d in cand_dsts] for s in all_srcs}
		src_cover = {s: {d for d in ds
		                 if get_distance(addr[s], addr[d]) <= floor_target_km}
		             for s, ds in src_dsts.items()}
		src_pairs = {s: {(cc[s], cc[d]) for d in ds}
		             for s, ds in src_dsts.items()}

		cap_s = max(1, int(region_cap * n_src))
		region_n: Counter = Counter()
		chosen_src: list = []
		chosen_set: set = set()

		def src_region_ok(s):
			if region_n[reg[s]] < cap_s:
				return True
			return all(region_n[reg[x]] >= cap_s
			           for x in all_srcs if x not in chosen_set)

		def lazy_greedy(pool, gain_fn, commit_fn, n_stop, region_fn):
			"""Standard lazy greedy for monotone-diminishing gains."""
			heap = [(-gain_fn(x) - rng.random() * 1e-6, x) for x in pool]
			heapq.heapify(heap)
			while heap and len(chosen_src) < n_stop:
				neg, x = heapq.heappop(heap)
				if x in chosen_set or not region_fn(x):
					continue
				g = gain_fn(x)
				if g <= 0:
					continue
				if heap and -heap[0][0] > g + 1e-9:
					heapq.heappush(heap, (-g - rng.random() * 1e-6, x))
					continue
				chosen_src.append(x)
				chosen_set.add(x)
				region_n[reg[x]] += 1
				commit_fn(x)

		covered: set = set()
		lazy_greedy(all_srcs,
		            lambda s: len(src_cover[s] - covered),
		            lambda s: covered.update(src_cover[s]),
		            int(cover_frac * n_src), src_region_ok)
		seen_pairs: set = set()
		for s in chosen_src:
			seen_pairs.update(src_pairs[s])
		lazy_greedy(all_srcs,
		            lambda s: len(src_pairs[s] - seen_pairs),
		            lambda s: seen_pairs.update(src_pairs[s]),
		            n_src, src_region_ok)

		# ---- destination selection under the floor budget ----
		src_of: dict = {}
		floor_d: dict = {}
		pairs_d: dict = {}
		for d in sorted(cand_dsts):
			meas = [s for s in dst_srcs[d] if s in chosen_set]
			if len(meas) >= min_meas:
				src_of[d] = meas
				floor_d[d] = min(get_distance(addr[s], addr[d]) for s in meas)
				pairs_d[d] = {(cc[s], cc[d]) for s in meas}
		elig = sorted(src_of)
		# Complete-ability must be judged against what EXISTS: when fewer
		# destinations are eligible than requested, budgeting for n_dst
		# makes every candidate look unaffordable (measured: 350x3000 chose
		# zero targets).  The shortfall is still reported loudly.
		n_eff = min(n_dst, len(elig))
		spent = 0.0
		# cap against what will actually be chosen: under shortfall a cap
		# computed from the REQUEST lets one region dominate the smaller
		# realized set (measured: 350x3000 -> 1,932 chosen, Europe 54%)
		cap_d = max(1, int(region_cap * n_eff))
		dregion_n: Counter = Counter()
		dst_pairs: set = set()
		chosen_dst: list = []
		chosen_dset: set = set()

		# Affordability-frontier greedy (O(n log n); the deferred-recycle
		# version re-sorted the pool per admission — 14 CPU-min at 3k dsts):
		# destinations enter the score heap once the running-mean slack
		# covers their floor (slack grows with every cheap pick, shrinks
		# after an expensive one), and the final trim below still guarantees
		# mean <= target no matter where the loop stops.
		order = sorted(elig, key=lambda d: floor_d[d])
		ptr = 0
		heap: list = []
		costly: list = []   # (floor, d) popped when slack had shrunk
		elig_region: Counter = Counter(reg[d] for d in elig)

		def dst_region_ok(d):
			if dregion_n[reg[d]] < cap_d:
				return True
			return all(dregion_n[r] >= cap_d
			           for r, nr in elig_region.items() if nr > 0)

		while len(chosen_dst) < n_eff:
			slack = floor_target_km * (len(chosen_dst) + 1) - spent
			while ptr < len(order) and floor_d[order[ptr]] <= slack:
				d = order[ptr]; ptr += 1
				heapq.heappush(heap, (-len(pairs_d[d]) - 2.0
				                     - rng.random() * 1e-6, d))
			while costly and costly[0][0] <= slack:
				_, d = heapq.heappop(costly)
				heapq.heappush(heap, (-len(pairs_d[d]) - 2.0
				                     - rng.random() * 1e-6, d))
			if not heap:
				break
			neg, d = heapq.heappop(heap)
			if d in chosen_dset:
				continue
			if not dst_region_ok(d):
				elig_region[reg[d]] -= 1
				continue
			if floor_d[d] > slack:
				heapq.heappush(costly, (floor_d[d], d))
				continue
			bonus = 2.0 * (1.0 - dregion_n[reg[d]] / max(len(chosen_dst), 1))
			g = len(pairs_d[d] - dst_pairs) + bonus
			if heap and -heap[0][0] > g + 1e-9:
				heapq.heappush(heap, (-g - rng.random() * 1e-6, d))
				continue
			chosen_dst.append(d)
			chosen_dset.add(d)
			elig_region[reg[d]] -= 1
			dregion_n[reg[d]] += 1
			spent += floor_d[d]
			dst_pairs.update(pairs_d[d])

		# ---- trim: the greedy may stop short of n_eff (caps/affordability),
		# leaving the mean floor above target even though every admission was
		# individually justified (measured: 200x1000 stopped at 856 with mean
		# 561).  Drop the most expensive picks until the invariant holds.
		while chosen_dst and spent / len(chosen_dst) > floor_target_km:
			worst = max(chosen_dst, key=lambda d: floor_d[d])
			chosen_dst.remove(worst)
			chosen_dset.discard(worst)
			dregion_n[reg[worst]] -= 1
			spent -= floor_d[worst]
		# recompute the measured cc-pair set over the FINAL destination set
		dst_pairs = set()
		for d in chosen_dst:
			dst_pairs.update(pairs_d[d])

		# ---- repair: drop sources measuring no chosen destination ----
		useful = {s for d in chosen_dst for s in src_of[d]}
		dead = [s for s in chosen_src if s not in useful]
		if dead:
			for s in dead:
				chosen_set.discard(s)
				region_n[reg[s]] -= 1
			chosen_src = [s for s in chosen_src if s in useful]
			lazy_greedy(all_srcs,
			            lambda s: (len({(cc[s], cc[d]) for d in src_dsts[s]
			                            if d in chosen_dset} - dst_pairs)
			                       + (0.1 if any(d in chosen_dset
			                                     for d in src_dsts[s]) else 0)),
			            lambda s: dst_pairs.update(
			                {(cc[s], cc[d]) for d in src_dsts[s]
			                 if d in chosen_dset}),
			            n_src, src_region_ok)

		# ---- materialize ----
		new_meas = {}
		for s in chosen_src:
			row = {d: m[s][d] for d in m[s] if d in chosen_dset}
			if row:
				new_meas[s] = row
		out_td = {
			'address_to_loc': {a: addr[a] for a in set(new_meas) | chosen_dset},
			'loc_loc_meas': new_meas,
		}
		n_pairs = sum(len(v) for v in new_meas.values())
		mean_floor = (spent / len(chosen_dst)) if chosen_dst else float('nan')
		meta = {
			'n_sources': len(new_meas), 'n_targets': len(chosen_dst),
			'targets_dropped_uncovered': 0, 'n_pairs': n_pairs,
			'k_vps_per_target': None, 'seed': seed,
			'source_selection': 'diverse',
			'sampler': {'min_meas': min_meas,
			            'floor_target_km': floor_target_km,
			            'region_cap': region_cap, 'cover_frac': cover_frac},
			'achieved': {'mean_floor_km': mean_floor,
			             'cc_pairs': len(dst_pairs),
			             'dst_shortfall': n_dst - len(chosen_dst),
			             'dead_sources_replaced': len(dead)},
		}
		print(f"diverse subsample: {len(chosen_dst)}/{n_dst} targets, "
		      f"{len(new_meas)} sources, {n_pairs} pairs, "
		      f"mean floor {mean_floor:.0f} km, "
		      f"{len(dst_pairs)} measured cc-pairs, "
		      f"{len(dead)} dead sources replaced", flush=True)
		return out_td, meta


class Geolocator_Comparator:
	def __init__(self, geolocators=None, data_source='legacy'):
		# Greedy variants carry their own estimates (get_current_estimates);
		# random and the selection-oracle are scored through the converter.
		# Per-geolocator `converter_mode` / `rtt_model` attributes override
		# the comparator defaults, so estimation variants are settings on
		# instances rather than separate harnesses.
		self.geolocators = geolocators if geolocators is not None else [
			Iterative_Greedy_Geolocator(region_mode=GAUSSIAN, region_slope=1.3,
			                            name='greedy_gaussian_1.3'),
			Iterative_Greedy_Geolocator(region_mode=GAUSSIAN, region_slope=1.05,
			                            name='greedy_gaussian_1.05'),
			Iterative_Greedy_Geolocator(region_mode=EM_GAUSSIAN,
			                            name='greedy_em'),
			# Shared-src/dst additive model; per-ping refits are O(pairs),
			# so throttle at real-mesh scale (selection reads slightly stale
			# params between refits; estimates come from the batch polish).
			Iterative_Greedy_Geolocator(region_mode=ADDITIVE,
			                            model_refit_every=25,
			                            name='greedy_additive'),
			Iterative_Greedy_Geolocator(region_mode=ADDITIVE,
			                            model_refit_every=25,
			                            selection='info_gain',
			                            name='greedy_additive_info'),
			Perfect_Geolocator(),
			Random_Geolocator(),
		]
		self.measurement_converter_mode = 'nearest_neighbor'
		# 'legacy' = the symmetric daily-dump cache (cached_target_data.pkl);
		# 'merged' = internet_gmaps mesh_data.load_target_data(): daily mesh
		# + live campaign, min-RTT wins, SOL-suspects excluded.  The merged
		# mesh is ASYMMETRIC (campaign targets are dst-only with thin,
		# disjoint source sets), so use the n_targets sampling path with it.
		self.data_source = data_source
		self.data_loader = MeshDataLoader(data_source)
		self.target_data = None
		self.experiment_meta = {}
		self._subsampled = False
		self.errors = {}

	def load_target_measurement_data(self):
		## loads all measurements from ripe atlas probes, and information about those probes
		self._load_target_measurement_data()
		if getattr(self, 'max_rtt_ms', None):
			# Sanitize: a pair whose BEST rtt exceeds the cap carries almost
			# no distance information (paths that long are detour/queueing
			# dominated; the antipodal fiber floor itself is ~400ms), so it
			# enters the model as pure noise.  Measured on the 300x2209
			# world: 9.3% of pairs exceed 300ms, median pair is 172ms.
			m = self.target_data['loc_loc_meas']
			kept = {s: {t: r for t, r in d.items() if min(r) <= self.max_rtt_ms}
			        for s, d in m.items()}
			n0 = sum(len(d) for d in m.values())
			self.target_data['loc_loc_meas'] = {s: d for s, d in kept.items() if d}
			n1 = sum(len(d) for d in self.target_data['loc_loc_meas'].values())
			print(f"rtt sanitization (<= {self.max_rtt_ms:.0f}ms): "
			      f"dropped {n0 - n1}/{n0} pairs", flush=True)

	def _load_target_measurement_data(self):
		self.target_data = self.data_loader.load_raw()

	def convert_measurements_to_locations(self, measurements):
		"""
		Phase (b) estimation: turn a strategy's chosen measurements into
		location estimates (see run() for the two-phase design).

		The converter mode is the *estimation half* of a strategy, not a
		shared harness component. 'nearest_neighbor' (report the lowest-RTT
		VP's location) is the deliberately dumb estimator paired with the
		baselines; 'hard_circle'/'gaussian' are the overlap-computation
		methodology under development. Geolocators that carry their own
		estimator (Iterative_Greedy via get_current_estimates) never enter
		this function.
		"""
		return convert_measurements(measurements, self.target_data,
		                            self.measurement_converter_mode)

	def get_random_subsample(self, n=100, n_targets=None, k_vps_per_target=None,
	                         min_target_coverage=15, coverage_depth=None,
	                         seed=31415, source_selection='coverage'):
		"""Subsample the mesh.  Two modes:

		n_targets=None (legacy): symmetric — n sources, which are also the
		targets (the dense daily-dump mesh shape).  Unchanged behavior.

		n_targets set: asymmetric — sample n_targets from eligible dsts
		(>= min_target_coverage sources anywhere in the mesh), then choose
		n sources by lazy-greedy coverage: each pick maximizes the number
		of sampled targets still below `coverage_depth` VPs that it
		measures.  Needed for the merged mesh, where campaign targets have
		thin, disjoint source sets (no shared core exists — measured:
		median 6 targets per campaign source, zero overlap with the 909
		daily probes).  `source_selection='facility'` swaps the coverage
		greedy for best-k facility location (floor-matched worlds; see
		facility_select_sources).  `k_vps_per_target` caps each target's
		VP count (runtime knob for large-n runs).  Targets left with zero
		chosen sources are dropped (counted in experiment_meta).
		"""
		self._subsampled = True
		if n_targets is None:
			print("Grabbing random subsample of {} sources".format(n))
			all_srcs = list(self.target_data['loc_loc_meas'])
			np.random.shuffle(all_srcs)
			all_srcs_subsample = all_srcs[0:n]
			new_target_data = {s:{} for s in all_srcs_subsample}
			for src in all_srcs_subsample:
				for dst in self.target_data['loc_loc_meas'][src]:
					if src == dst: continue
					try:
						new_target_data[dst]
						new_target_data[src][dst] = self.target_data['loc_loc_meas'][src][dst]
					except KeyError:
						pass
			self.target_data['loc_loc_meas'] = new_target_data
			return

		import heapq
		rng = np.random.default_rng(seed)
		coverage_depth = coverage_depth or k_vps_per_target or 10
		addr = self.target_data['address_to_loc']
		m = self.target_data['loc_loc_meas']

		srcs_of = {}
		for s, dsts in m.items():
			if s not in addr:
				continue
			for t in dsts:
				if t != s and t in addr:
					srcs_of.setdefault(t, []).append(s)
		eligible = sorted(t for t, ss in srcs_of.items()
		                  if len(ss) >= min_target_coverage)
		n_t = min(n_targets, len(eligible))
		targets = sorted(rng.choice(eligible, n_t, replace=False))
		tset = set(targets)

		src_targets = {}
		for s, dsts in m.items():
			if s in addr:
				ts = [t for t in dsts if t in tset and t != s]
				if ts:
					src_targets[s] = ts

		if source_selection == 'facility':
			chosen = facility_select_sources(m, addr, targets, n)
		else:
			# lazy-greedy coverage selection (gains only shrink, so a stale
			# heap top re-evaluated is exact); leftovers fill remaining
			# slots by raw target count once every target hit coverage_depth
			#
			# Equal-gain ties are the COMMON case, not the corner case:
			# every daily-mesh probe covers every dense target, so the
			# first coverage_depth picks are an ~909-way tie.  A bare
			# (gain, addr) heap breaks that tie lexicographically, which
			# clusters the winners in low IP space (AFRINIC 102.x /
			# APNIC 103.x = Africa/Asia) — every dense target then gets
			# measured ONLY from one far-away regional cluster and no
			# strategy can triangulate it (the 2026-07-10 dense collapse).
			# A seeded jitter key makes tie-breaks geography-blind.
			cov = {t: 0 for t in targets}
			jitter = {s: rng.random() for s in sorted(src_targets)}
			heap = [(-len(ts), jitter[s], s) for s, ts in src_targets.items()]
			heapq.heapify(heap)
			chosen, leftovers = [], []
			while heap and len(chosen) < n:
				neg_g, j, s = heapq.heappop(heap)
				gain = sum(1 for t in src_targets[s] if cov[t] < coverage_depth)
				if gain != -neg_g:
					if gain > 0:
						heapq.heappush(heap, (-gain, j, s))
					else:
						leftovers.append((-gain, j, s))
					continue
				chosen.append(s)
				for t in src_targets[s]:
					cov[t] += 1
			if len(chosen) < n:
				leftovers.sort(key=lambda kv: (-len(src_targets[kv[2]]), kv[1]))
				chosen += [s for *_, s in leftovers[: n - len(chosen)]]

		chosen_set = set(chosen)
		new_meas = {}
		dropped = 0
		for t in targets:
			ss = sorted(s for s in srcs_of[t] if s in chosen_set)
			if not ss:
				dropped += 1
				continue
			if k_vps_per_target and len(ss) > k_vps_per_target:
				ss = list(rng.choice(ss, k_vps_per_target, replace=False))
			for s in ss:
				new_meas.setdefault(s, {})[t] = list(m[s][t])

		involved = set(new_meas) | {t for d in new_meas.values() for t in d}
		self.target_data = {
			'address_to_loc': {a: tuple(map(float, addr[a])) for a in involved},
			'loc_loc_meas': new_meas,
		}
		n_pairs = sum(len(v) for v in new_meas.values())
		self.experiment_meta = {
			'n_sources': len(new_meas), 'n_targets': n_t - dropped,
			'targets_dropped_uncovered': dropped, 'n_pairs': n_pairs,
			'k_vps_per_target': k_vps_per_target, 'seed': seed,
			'source_selection': source_selection,
		}
		print(f"asymmetric subsample: {n_t - dropped} targets "
		      f"({dropped} dropped uncovered), {len(new_meas)} sources, "
		      f"{n_pairs} measured pairs", flush=True)

	def get_diverse_subsample(self, n_srcs, n_dsts, **kw):
		"""Delegates to MeshDataLoader.load_good_mesh (the classful API);
		pre-loaded/injected self.target_data is passed through as the raw
		mesh, preserving the historical call sites and tests."""
		self._subsampled = True
		self.target_data, self.experiment_meta = \
			self.data_loader.load_good_mesh(n_srcs, n_dsts,
			                                raw=self.target_data, **kw)

	def do_cache(self, geolocator):
		return {'smart_perfect': True, 'random': True}.get(geolocator.name, False)

	def _converter_mode_for(self, geolocator):
		return getattr(geolocator, 'converter_mode', None) or self.measurement_converter_mode

	def _progress_fn(self, geolocator, shape, tag):
		"""Per-strategy checkpoint file: refreshed after every budget with
		the full plot_data + telemetry so far (atomic replace), so results
		survive a crash of the strategy, the run, or the machine."""
		d = os.path.join(CACHE_DIR, 'progress')
		os.makedirs(d, exist_ok=True)
		return os.path.join(d, f"{geolocator.name}_{shape}{tag}.pkl")

	def run(self, min_budget=100, max_budget=2500, step=100, n_subsample=100,
	        parallel=True, budgets=None, n_targets=None, k_vps_per_target=None,
	        tag='', fig_name=None, arm_concurrency=3):
		## Two-phase comparison, analogous to a train/test split:
		##   (a) selection  - geolocator.measurements(budget) decides which pings
		##       to spend, under realistic information limits (no ground truth;
		##       the oracle deliberately cheats here, that is its job as an
		##       upper bound).
		##   (b) evaluation - the chosen measurements become location estimates
		##       and are scored against ground-truth probe locations (perfect
		##       information, unrealistic by design; ground truth is never fed
		##       back into selection or estimation).
		## Each strategy is a complete system of selection + estimation, so the
		## baselines are *supposed* to lack the overlap computation: random+NN
		## is the dumb whole-system baseline, greedy+overlap is ours.
		if self.target_data is None:
			self.load_target_measurement_data()
		if not self._subsampled:
			self.get_random_subsample(n=n_subsample, n_targets=n_targets,
			                          k_vps_per_target=k_vps_per_target)

		budgets = list(budgets) if budgets else list(range(min_budget, max_budget + 1, step))
		self.plot_data = {}
		# Experiment shape (<sources>src_<targets>dst) keys every artifact:
		# results from different subsample shapes are not interchangeable.
		shape = _shape_name(self.experiment_meta, n_subsample)

		def cache_fn(geolocator):
			mode = self._converter_mode_for(geolocator)
			return os.path.join(CACHE_DIR, f"cached_results_{geolocator.name}_{mode}_{shape}{tag}.pkl")

		to_run = []
		for geolocator in self.geolocators:
			if os.path.exists(cache_fn(geolocator)) and self.do_cache(geolocator):
				self.plot_data[geolocator.name] = pickle.load(open(cache_fn(geolocator), 'rb'))
			else:
				to_run.append(geolocator)

		if parallel:
			# DEFAULT (user spec 2026-07-19): arms are single-core-bound
			# (phased utilities dispatch inline — IPC costs more than the
			# per-candidate work), so serial runs left ~9 of 10 cores idle.
			# Geolocators are independent objects — one child process each.
			# Plain (non-daemonic) Processes, not a Pool: the greedys spawn
			# their own inner worker pools, which daemonic pool workers are
			# not allowed to do. Watch CPU oversubscription: each greedy's
			# inner pool defaults to cpu_count workers — pass max_workers
			# to the greedy constructors when running many in parallel.
			# arm_concurrency caps how many arms run at once (small
			# machines: each arm is single-core-bound but 10+ at once
			# oversubscribes a 4-core laptop) — a rolling batch: as one
			# arm finishes, the next launches.
			q = multiprocessing.get_context('spawn').Queue()
			procs = []
			pending = list(to_run)

			def launch_next():
				geolocator = pending.pop(0)
				print(f"\n--- Launching {geolocator.name} (parallel) ---",
				      flush=True)
				p = multiprocessing.get_context('spawn').Process(
					target=_parallel_worker,
					args=(geolocator, self.target_data,
					      self._converter_mode_for(geolocator), budgets,
					      getattr(geolocator, 'rtt_model', None), q,
					      self._progress_fn(geolocator, shape, tag)))
				p.start()
				procs.append(p)

			cap = max(1, int(arm_concurrency or len(to_run)))
			for _ in range(min(cap, len(pending))):
				launch_next()
			# One strategy failing must not lose the others' results: the
			# survivors still land in the run record; failures are loud.
			failures = {}
			for _ in range(len(to_run)):
				name, pd, err = q.get()
				if err is not None:
					failures[name] = err
					print(f"!!! {name} FAILED (continuing with the rest):\n{err}",
					      flush=True)
				else:
					self.plot_data[name] = pd
				if pending:
					launch_next()
			for p in procs:
				p.join()
		else:
			failures = {}
			for geolocator in to_run:
				print(f"\n--- Running {geolocator.name} ---")
				try:
					self.plot_data[geolocator.name] = evaluate_geolocator(
						geolocator, self.target_data,
						self._converter_mode_for(geolocator), budgets,
						rtt_model=getattr(geolocator, 'rtt_model', None),
						progress_fn=self._progress_fn(geolocator, shape, tag))
				except PhysicsViolationError as e:
					# invalid arms die loudly and individually; the rest of
					# the comparison still lands (parallel-path semantics)
					print(f"!!! {geolocator.name} INVALIDATED by the physics "
					      f"gate (continuing with the rest):\n{e}", flush=True)
				finally:
					if hasattr(geolocator, 'cleanup'):
						geolocator.cleanup()

		for geolocator in to_run:
			if self.do_cache(geolocator) and geolocator.name in self.plot_data:
				pickle.dump(self.plot_data[geolocator.name],
				            open(cache_fn(geolocator), 'wb'))

		# Full results (incl. per-target errors) for post-hoc slicing.
		run_record = {'plot_data': self.plot_data, 'budgets': budgets,
		              'meta': self.experiment_meta,
		              'address_to_loc': self.target_data['address_to_loc']}
		run_fn = os.path.join(CACHE_DIR, f"geolocator_run_{shape}{tag}.pkl")
		pickle.dump(run_record, open(run_fn, 'wb'))
		print(f"wrote {run_fn}", flush=True)
		if failures:
			print(f"!!! {len(failures)} strategies failed: {sorted(failures)} — "
			      f"their last checkpoints (incl. telemetry) survive under "
			      f"{os.path.join(CACHE_DIR, 'progress')}/", flush=True)

		# Call the plotting function after all geolocators have run (or loaded)
		fig_name = fig_name or f"geolocator_results_{shape}{tag}.pdf"
		plot_error_over_budget(self.plot_data, os.path.join(FIG_DIR, fig_name))

		# Automatic end-of-run debugging reports (default on;
		# --no-post-report / GEOLOC_POST_REPORT=0 to skip), under
		# logs/<uid>/ so every run carries its own diagnosis:
		#   plateau.txt + plateau_<arm>.png  (decomposition/calibration)
		#   decisions.txt + decisions/*.png  (waste / left-on-the-table
		#                                     world-map case studies)
		if getattr(self, 'post_report', True):
			uid = (tag or '_untagged').lstrip('_')
			out_dir = os.path.join(
				os.path.dirname(os.path.abspath(__file__)), 'logs', uid)
			audit_env = os.environ.get('GEOLOC_AUDIT_SNAPSHOTS')
			try:
				from geoloc_analysis import post_run_report
				post_run_report(run_fn, self.target_data, out_dir,
				                audit_env)
			except (Exception, SystemExit) as e:
				print(f"!!! post-run plateau report failed ({e!r}) — run "
				      f"results are safe on disk; rerun via --report "
				      f"plateau", flush=True)
			try:
				import contextlib
				from report_decisions import run_report
				dec_dir = os.path.join(out_dir, 'decisions')
				os.makedirs(dec_dir, exist_ok=True)
				dec_txt = os.path.join(out_dir, 'decisions.txt')
				with open(dec_txt, 'w') as fh, \
						contextlib.redirect_stdout(fh):
					run_report(run_fn, self.target_data, audit_env,
					           n=4, fig_dir=dec_dir)
				print(f"post-run report: {dec_txt} + case figures in "
				      f"{dec_dir}/", flush=True)
			except (Exception, SystemExit) as e:
				print(f"!!! post-run decisions report failed ({e!r}) — "
				      f"rerun via report_decisions.py --uid {uid}",
				      flush=True)


REGIONS = {
	'Europe': set('AL AD AT BA BE BG BY CH CY CZ DE DK EE ES FI FO FR GB GG GI GR '
	              'HR HU IE IM IS IT JE LI LT LU LV MC MD ME MK MT NL NO PL PT RO '
	              'RS RU SE SI SJ SK SM UA VA XK'.split()),
	'N.America': set('US CA MX GL PM BM'.split()),
	'C.America/Carib': set('AG AI AW BB BL BQ BS BZ CR CU CW DM DO GD GP GT HN HT '
	                       'JM KN KY LC MF MQ MS NI PA PR SV SX TC TT VC VG VI'.split()),
	'S.America': set('AR BO BR CL CO EC FK GF GY PE PY SR UY VE'.split()),
	'East Asia': set('CN HK JP KP KR MO TW'.split()),
	'SE Asia': set('BN ID KH LA MM MY PH SG TH TL VN'.split()),
	'South Asia': set('AF BD BT IN LK MV NP PK'.split()),
	'Oceania/Pacific': set('AS AU CK FJ FM GU KI MH MP NC NF NR NU NZ PF PG PW SB '
	                       'TK TO TV VU WF WS'.split()),
	'MidEast/Gulf': set('AE BH IL IQ IR JO KW LB OM PS QA SA SY TR YE'.split()),
	'Central Asia': set('AM AZ GE KG KZ MN TJ TM UZ'.split()),
}


def region_of(cc):
	for name, ccs in REGIONS.items():
		if cc in ccs:
			return name
	return 'Africa'   # remaining ccs are African (incl. islands)


def print_region_breakdown(plot_data, address_to_loc, budget):
	"""Per-region mean errors at one budget, from the recorded per-target
	errors (strategies without per_target data are skipped)."""
	import reverse_geocoder as rgc
	names = [n for n in sorted(plot_data)
	         if plot_data[n].get('per_target', {}).get(budget)]
	if not names:
		return
	targets = sorted(plot_data[names[0]]['per_target'][budget])
	ccs = [r['cc'] for r in rgc.search(
		[tuple(map(float, address_to_loc[t])) for t in targets],
		mode=1, verbose=False)]
	by_region = {}
	for t, cc in zip(targets, ccs):
		by_region.setdefault(region_of(cc), []).append(t)
	print(f"\n=== per-region mean error at b={budget} (n targets in parens) ===")
	print(f"{'region':>18s}       " + "".join(f"{n:>24s}" for n in names))
	for region in sorted(by_region, key=lambda r: -len(by_region[r])):
		ts = by_region[region]
		cells = ""
		for n in names:
			errs = plot_data[n]['per_target'][budget]
			v = [errs[t] for t in ts if t in errs]
			cells += f"{np.mean(v):18.0f} km   " if v else f"{'-':>24s}"
		print(f"{region:>18s} ({len(ts):4d}) {cells}")


# ---------------------------------------------------------------------------
# CLI / config-file settings (see README.md "Running experiments").
# Precedence per setting: command line > --config JSON > GEOLOC_* env var
# (the legacy interface) > built-in default.  With no settings at all, the
# historical default comparison runs unchanged.
# ---------------------------------------------------------------------------

_SETTINGS = {
	# name              (env var,                 default,             cast)
	'data':             ('GEOLOC_DATA',           'legacy',            str),
	'n_sources':        ('GEOLOC_NSRC',           100,                 int),
	'n_targets':        ('GEOLOC_NTGT',           None,                int),
	'vps_per_target':   ('GEOLOC_VPS_PER_TARGET', None,                int),
	'budgets':          ('GEOLOC_BUDGETS',        None,                str),
	'min_budget':       ('GEOLOC_MIN_BUDGET',     100,                 int),
	'max_budget':       ('GEOLOC_MAX_BUDGET',     2500,                int),
	'budget_step':      ('GEOLOC_BUDGET_STEP',    100,                 int),
	'budget_spacing':   ('GEOLOC_BUDGET_SPACING', 'linear',            str),
	'budget_points':    ('GEOLOC_BUDGET_POINTS',  10,                  int),
	'fiber':            ('GEOLOC_FIBER',          True,                lambda v: v == '1'),
	'phys_uncertainty': ('GEOLOC_PHYS_UNC_ARM',   'off',               str),
	'hard_cap_slope':   ('GEOLOC_HARD_CAP_ARM',   None,                float),
	'noise_model':      ('GEOLOC_NOISE_ARM',      'gaussian',          str),
	'prior_grid':       ('GEOLOC_PRIOR_GRID',     None,                str),
	'fiber_slope':      ('GEOLOC_FIBER_SLOPE',    1.3,                 float),
	'fiber_offset_ms':  ('GEOLOC_FIBER_OFFSET',   0.0,                 float),
	'strategies':       ('GEOLOC_STRATEGIES',     None,                str),
	'converter_mode':   ('GEOLOC_CONVERTER',      'nearest_neighbor',  str),
	'workers':          ('GEOLOC_WORKERS',        6,                   int),
	'arm_concurrency':  ('GEOLOC_ARM_CONCURRENCY', 3,                  int),
	'oracle_candidates':('GEOLOC_ORACLE_CANDS',   50,                  int),
	'oracle_converter': ('GEOLOC_ORACLE_CONVERTER', 'nearest_neighbor', str),
	'tag':              ('GEOLOC_TAG',            '',                  str),
	'fig_name':         ('GEOLOC_FIG_NAME',       None,                str),
	'seed':             ('GEOLOC_SEED',           31415,               int),
	'parallel':         ('GEOLOC_PARALLEL',       True,                lambda v: v == '1'),
	'breakdown':        ('GEOLOC_BREAKDOWN',      True,                lambda v: v != '0'),
	'post_report':      ('GEOLOC_POST_REPORT',    True,                lambda v: v != '0'),
	'max_rtt_ms':       ('GEOLOC_MAX_RTT',        None,                float),
	'knob_grid':        ('GEOLOC_KNOB_GRID',       False,               lambda v: v == '1'),
	'grid_concurrency': ('GEOLOC_GRID_CONCURRENCY', 3,                  int),
	'floor_sweep_targets': ('GEOLOC_FLOOR_TARGETS', None,              str),
	'floor_sweep_sources': ('GEOLOC_FLOOR_SOURCES', '200,1000,0',      str),
	'floor_sweep_seeds':   ('GEOLOC_FLOOR_SEEDS',   3,                 int),
	'source_selection':    ('GEOLOC_SOURCE_SELECTION', 'coverage',     str),
	'sampler':             ('GEOLOC_SAMPLER',        'legacy',            str),
	'min_meas':            ('GEOLOC_MIN_MEAS',       8,                   int),
	'floor_target_km':     ('GEOLOC_FLOOR_TARGET',   500.0,               float),
	'region_cap':          ('GEOLOC_REGION_CAP',     0.35,                float),
	'sample_only':         ('GEOLOC_SAMPLE_ONLY',    False,               lambda v: v == '1'),
	'vm_prior':            ('GEOLOC_VM_PRIOR',       None,                str),
	'max_best_rtt_ms':     ('GEOLOC_MAX_BEST_RTT',   None,                float),
	'prior_vms':           ('GEOLOC_PRIOR_VMS',      3,                   int),
	'vm_prior_exclude':    ('GEOLOC_VM_PRIOR_EXCLUDE', None,              str),
	'shared_path':         ('GEOLOC_SHARED_PATH',    True,                lambda v: v == '1'),
	'traceroute':          ('GEOLOC_TRACEROUTE',     True,                lambda v: v == '1'),
}


def parse_settings(argv=None):
	"""Merge CLI > config JSON > env > defaults into a settings dict, plus
	`configured`: whether anything departs from the legacy default run."""
	import argparse
	import json

	p = argparse.ArgumentParser(
		description="Geolocation strategy comparison harness. "
		            "Settings, not scripts: exploration (selection) and "
		            "estimation variants are all flags here.",
		epilog="Every flag can also come from a --config JSON (same names) "
		       "or a GEOLOC_* env var; command line wins. See README.md.")
	p.add_argument('--config', help='JSON file of settings (keys = flag names)')
	p.add_argument('--replot', metavar='RUN_PKL',
	               help='regenerate figures + breakdown from an existing '
	                    'cache/geolocator_run_*.pkl without running anything')
	p.add_argument('--report', choices=('calibration', 'dormancy', 'cases', 'world', 'plateau', 'oraclegap',
	                                    'compare', 'diagnosis', 'dashboard'),
	               help='post-hoc analysis of existing run pickles '
	                    '(geoloc_analysis.py — the ONE analysis path); '
	                    'needs --run and GEOLOC_WORLD')
	p.add_argument('--run', action='append', metavar='LABEL=PKL[:STRATEGY]',
	               help='run pickle for --report (repeatable)')
	p.add_argument('--audit', metavar='AUDIT_PKL',
	               help='GEOLOC_AUDIT_SNAPSHOTS sidecar for --report diagnosis')
	p.add_argument('--data', choices=('legacy', 'merged'),
	               help='legacy = symmetric daily-dump cache; merged = daily '
	                    'mesh + live campaign (asymmetric; use --n-targets)')
	p.add_argument('--n-sources', type=int, help='number of probes/VPs (default 100)')
	p.add_argument('--n-targets', type=int,
	               help='independent target count — enables asymmetric sampling '
	                    'with coverage-greedy source selection')
	p.add_argument('--vps-per-target', type=int, help='cap VPs per target (runtime knob)')
	p.add_argument('--source-selection', choices=('coverage', 'facility'),
	               help='asymmetric-sampling source choice: coverage (honest '
	                    'count-based greedy, default) or facility (best-k by '
	                    'greedy facility location — matches the oracle floor '
	                    'sweep; uses target ground truth to CONSTRUCT the '
	                    'benchmark world, so floors are as low as the source '
	                    'budget allows)')
	p.add_argument('--sampler', choices=('legacy', 'diverse'),
	               help='world sampler: legacy (get_random_subsample) or '
	                    'diverse (measured cc-pair coverage + region caps + '
	                    'mean-floor budget; see get_diverse_subsample)')
	p.add_argument('--min-meas', type=int, dest='min_meas',
	               help='diverse sampler: min chosen sources measuring each '
	                    'chosen destination (default 8)')
	p.add_argument('--floor-target-km', type=float, dest='floor_target_km',
	               help='diverse sampler: mean ideal-oracle floor budget '
	                    '(default 500 km)')
	p.add_argument('--region-cap', type=float, dest='region_cap',
	               help='diverse sampler: max fraction of either budget in '
	                    'one region (default 0.35)')
	p.add_argument('--sample-only', action='store_true', default=None,
	               dest='sample_only',
	               help='sample + snapshot the world, print its meta, and '
	                    'exit without running any strategies')
	p.add_argument('--vm-prior', dest='vm_prior', metavar='PING_MIN_JSON',
	               help='cloud-VM prior: {vm: {target: min_rtt}} json '
	                    '(internet_gmaps/vm_campaign/run3/ping_min_all.json). '
	                    'Restricts the world to targets the VMs measured, '
	                    'drops faster-than-light sources, and adds the '
	                    '*_prior arms (random, landmark walk, oracle, greedy), '
	                    'each next to its no-prior twin. VM pings are free; '
	                    'budgets count RIPE pings only (0 is a valid budget)')
	p.add_argument('--max-best-rtt-ms', dest='max_best_rtt_ms', type=float,
	               help='keep only targets whose LOWEST rtt from any vantage '
	                    'point in the sampled world (probe, or prior VM) is '
	                    'below this — the regime where a nearby vantage point '
	                    'exists and low error is achievable (e.g. 20)')
	p.add_argument('--prior-vms', dest='prior_vms', type=int,
	               help='lowest-RTT VMs kept per target in the prior (default 3)')
	p.add_argument('--no-shared-path', dest='shared_path', action='store_false', default=None,
	               help='VM prior: keep VMs that reach a target over the same '
	                    'long link as separate readings (default: collapse them '
	                    'to the fastest one, using shared_paths.json next to the '
	                    'prior file — vm_campaign/shared_paths.py)')
	p.add_argument('--no-traceroute', dest='traceroute', action='store_false', default=None,
	               help='fiber model: leave out the traceroute-learned '
	                    'corrections (default: on when the correction table '
	                    'exists — python sink_tree_rtt.py)')
	p.add_argument('--vm-prior-exclude', dest='vm_prior_exclude', metavar='JSON',
	               help='json list of target addresses to leave out (anycast)')
	p.add_argument('--budgets', help='explicit comma list, e.g. 1500,3000,6000')
	p.add_argument('--min-budget', type=int)
	p.add_argument('--max-budget', type=int)
	p.add_argument('--budget-step', type=int)
	p.add_argument('--budget-spacing', choices=('linear', 'log'),
	               help='checkpoint spacing: linear (min..max by step) or '
	                    'log (--budget-points geometrically spaced — dense '
	                    'early where curves move, sparse late; each '
	                    'checkpoint pays a batch polish, so fewer late '
	                    'checkpoints is nearly free accuracy-wise)')
	p.add_argument('--budget-points', type=int,
	               help='number of log-spaced checkpoints (default 10)')
	p.add_argument('--fiber', action='store_true', default=None,
	               help='add fiber-floor variants (greedy_fiber, '
	                    'greedy_phased_fiber); ON by default — the standard '
	                    'figure carries greedy_phased_fiber')
	p.add_argument('--no-fiber', dest='fiber', action='store_false',
	               default=None,
	               help='skip building the fiber model/variants')
	p.add_argument('--hard-cap-slope', type=float, dest='hard_cap_slope',
	               help='add the greedy_phased_fiber_cap arm: fiber greedy '
	                    'whose estimation layer enforces the per-measurement '
	                    'hard geodesic cap d <= rtt*100/SLOPE (try 1.1)')
	p.add_argument('--prior-grid', dest='prior_grid',
	               metavar='S1,S2,..:V1,V2,..',
	               help='replace the experiment arms with a regularization '
	                    'grid over the STRICT product base: prior strengths '
	                    'before the colon, variance treatments after '
	                    '(numbers = var cap in ms^2, "learn" = uncapped, '
	                    '"frozen" = variance families not learned).  '
	                    'Marginal sweep — S values run at var=learn, var '
	                    'values at S=2 — unless "x" prefixes the spec '
	                    '(full cross product).  random+smart_perfect ride.')
	p.add_argument('--noise-model', choices=('gaussian', 'asymmetric'),
	               dest='noise_model',
	               help='add the greedy_phased_fiber_asym arm: the fiber '
	                    'greedy whose additive estimation AND utility layers '
	                    'price residuals one-sidedly (linear Laplace detours, '
	                    'fixed physical wall below the floor) instead of the '
	                    'symmetric gaussian. gaussian (default) = no extra arm')
	p.add_argument('--phys-uncertainty', choices=('off', 'explore'),
	               dest='phys_uncertainty',
	               help="add the greedy_phased_fiber_unc arm: the fiber "
	                    "greedy with model-free physics-feasibility "
	                    "uncertainty in the given mode ('explore' = "
	                    "phased exploration weighted by feasible-node "
	                    "volume). off (default) = no extra arm")
	p.add_argument('--fiber-slope', type=float, help='inflation over the raw floor (default 1.3)')
	p.add_argument('--fiber-offset-ms', type=float)
	p.add_argument('--strategies', help='comma filter of strategy names to run '
	               '(random + smart_perfect are always included — every run '
	               'carries its floor and ceiling)')
	p.add_argument('--converter-mode', help='default estimation mode for '
	               'strategies without their own (default nearest_neighbor)')
	p.add_argument('--workers', type=int, help='greedy inner-pool size')
	p.add_argument('--arm-concurrency', type=int, dest='arm_concurrency',
	               help='max arms running at once in parallel mode '
	                    '(default 3 — a rolling batch sized for small '
	                    'machines; arms beyond it queue)')
	p.add_argument('--oracle-candidates', type=int,
	               help='Perfect_Geolocator sources considered per target')
	p.add_argument('--oracle-converter',
	               help='estimation mode scoring the oracle (default '
	                    'nearest_neighbor — measured best on the real mesh; '
	                    'hard_circle/gaussian/em_gaussian/additive_em to '
	                    'experiment)')
	p.add_argument('--tag', help='suffix for cache/figure filenames')
	p.add_argument('--fig-name', help='output figure filename '
	               '(default geolocator_results<tag>.pdf)')
	p.add_argument('--seed', type=int)
	p.add_argument('--parallel', action='store_true', default=None,
	               help='run arms in parallel child processes (the default; '
	                    'each arm is single-core-bound so this uses the idle '
	                    'cores). --serial restores one-arm-at-a-time')
	p.add_argument('--serial', dest='parallel', action='store_false',
	               default=None,
	               help='run arms one at a time in this process (the '
	                    'historical path; interleaves no output and halves '
	                    'peak memory)')
	p.add_argument('--no-breakdown', dest='breakdown', action='store_false',
	               default=None, help='skip the per-region error table')
	p.add_argument('--no-post-report', dest='post_report',
	               action='store_false', default=None,
	               help='skip the automatic end-of-run plateau report '
	                    '(text + debugging figures under logs/<uid>/)')
	p.add_argument('--report-dir', dest='report_dir',
	               help='with --report: write figures (and any report '
	                    'output files) under this directory instead of '
	                    'figures/')
	p.add_argument('--max-rtt-ms', type=float,
	               help='drop (src,dst) pairs whose best rtt exceeds this '
	                    'cap before sampling — paths that long are '
	                    'detour-dominated noise, not distance (300 trims '
	                    'the junk tail; the antipodal fiber floor is ~400)')
	p.add_argument('--knob-grid', action='store_true', default=None,
	               help='run the 2^6 additive-greedy ablation grid: '
	                    '{mu_src,var_src,mu_dst,var_dst} learned vs frozen × '
	                    '{1.3×geodesic, fiber floor} × {risk_gain, phased}; '
	                    'resumable per-arm under cache/knob_grid_<shape>/')
	p.add_argument('--grid-concurrency', type=int,
	               help='concurrent grid arms (default 3; each uses --workers '
	                    'inner workers)')
	p.add_argument('--floor-sweep-targets', metavar='N1,N2,...',
	               help='instead of a comparison run, compute the full-'
	                    'coverage "perfect" floor (NN over the lowest-RTT '
	                    'measured VP, = smart_perfect at generous budget) '
	                    'per target count, for each --floor-sweep-sources')
	p.add_argument('--floor-sweep-sources', metavar='S1,S2,...',
	               help='source budgets for the floor sweep; 0 = all sources '
	                    '(default 200,1000,0)')
	p.add_argument('--floor-sweep-seeds', type=int,
	               help='sampling seeds per point (default 3)')
	args = vars(p.parse_args(argv))

	replot = args.pop('replot')
	report = args.pop('report')
	report_runs = args.pop('run')
	report_audit = args.pop('audit')
	report_dir = args.pop('report_dir')
	config_path = args.pop('config')
	config = {}
	if config_path:
		with open(config_path) as fh:
			config = json.load(fh)

	settings = {}
	explicit = set()
	for name, (env, default, cast) in _SETTINGS.items():
		if args.get(name) is not None:
			settings[name] = args[name]
			explicit.add(name)
		elif name in config:
			settings[name] = config[name]
			explicit.add(name)
		elif os.environ.get(env) not in (None, ''):
			settings[name] = cast(os.environ[env])
			explicit.add(name)
		else:
			settings[name] = default
	if isinstance(settings['budgets'], str):
		settings['budgets'] = [int(b) for b in settings['budgets'].split(',')]
	settings['configured'] = bool(explicit - {'seed', 'workers',
	                                          'post_report'})
	settings['replot'] = replot
	settings['report'] = report
	settings['report_runs'] = report_runs
	settings['report_audit'] = report_audit
	settings['report_dir'] = report_dir
	return settings


def budget_grid(s):
	"""The budget checkpoint list from a settings dict: explicit list >
	log spacing > linear range."""
	if s['budgets']:
		return list(s['budgets'])
	if s['budget_spacing'] == 'log':
		pts = np.geomspace(s['min_budget'], s['max_budget'], s['budget_points'])
		return sorted({int(round(p)) for p in pts})
	return list(range(s['min_budget'], s['max_budget'] + 1, s['budget_step']))


def run_floor_sweep(s):
	"""The 'perfect' floor as a function of target count, per source budget.

	At generous budget, smart_perfect scored through the NN converter
	converges to the location of the target's lowest-RTT measured VP — no
	oracle ordering needed, so the floor is computed exactly.  Two floors:
	  nn floor  — distance to the lowest-RTT measured VP (what
	              smart_perfect/NN actually achieve at full coverage)
	  geo floor — distance to the NEAREST measured VP (the bound for ANY
	              estimator that reports a VP location; the gap between the
	              two is pure RTT-vs-distance mismatch)

	This is a floor, so the SOURCE choice cheats too: for each budget k the
	sources are picked by greedy facility location (each pick maximally
	reduces total distance-to-nearest-selected-source over the targets) —
	the best k sources an oracle could have requested, not the experiment
	sampler's coverage heuristic.  A k-budget selection is the first k
	picks of the larger budget's greedy, and targets are NESTED prefixes
	of one shuffle per seed, so curves are consistent along both axes.
	Targets with no selected measuring source count at the 10,000 km
	missing penalty (matching the harness).
	"""
	import heapq

	targets_grid = sorted(int(x) for x in str(s['floor_sweep_targets']).split(','))
	sources_grid = [int(x) for x in str(s['floor_sweep_sources']).split(',')]
	src_checkpoints = sorted(k for k in sources_grid if k)
	gc = Geolocator_Comparator(geolocators=[], data_source=s['data'])
	gc.load_target_measurement_data()
	addr = gc.target_data['address_to_loc']
	m = gc.target_data['loc_loc_meas']
	PENALTY = 10000.0

	# eligible targets (same rule as the experiment sampler) + per-source
	# (target_index, distance, min_rtt) arrays over all measured pairs
	cov = {}
	for src, dsts in m.items():
		if src not in addr:
			continue
		for t in dsts:
			if t != src and t in addr:
				cov[t] = cov.get(t, 0) + 1
	eligible = sorted(t for t, c in cov.items() if c >= 15)
	t_index = {t: i for i, t in enumerate(eligible)}
	src_pairs = {}
	for src, dsts in m.items():
		if src not in addr:
			continue
		sloc = addr[src]
		ti, dd, rr = [], [], []
		for t, rtts in dsts.items():
			i = t_index.get(t)
			if i is not None and t != src:
				ti.append(i)
				dd.append(get_distance(sloc, addr[t]))
				rr.append(min(rtts))
		if ti:
			src_pairs[src] = (np.array(ti), np.array(dd), np.array(rr))

	def floors_for(prefix_idx):
		"""One facility-location greedy over the target prefix; yields
		(k, nn_errs, geo_errs) at each source-budget checkpoint plus
		(0, ...) for the all-sources floor."""
		n = len(eligible)
		cur = np.zeros(n)          # 0 outside the prefix -> zero gain there
		cur[prefix_idx] = PENALTY
		best_rtt = np.full(n, np.inf)
		nn_err = np.full(n, PENALTY)

		def apply(src):
			ti, dd, rr = src_pairs[src]
			np.minimum.at(cur, ti, dd)
			better = rr < best_rtt[ti]
			ii = ti[better]
			best_rtt[ii] = rr[better]
			nn_err[ii] = dd[better]

		def gain(src):
			ti, dd, _ = src_pairs[src]
			return float(np.sum(np.maximum(0.0, cur[ti] - dd)))

		heap = [(-gain(src), src) for src in src_pairs]
		heapq.heapify(heap)
		chosen = 0
		out = []
		for k in src_checkpoints:
			while chosen < k and heap:
				neg_g, src = heapq.heappop(heap)
				g = gain(src)
				if g <= 0.0:
					continue          # adds nothing; never will (submodular)
				if g != -neg_g:
					heapq.heappush(heap, (-g, src))
					continue
				apply(src)
				chosen += 1
			out.append((k, nn_err[prefix_idx].copy(), cur[prefix_idx].copy()))
		if 0 in sources_grid:
			for src in src_pairs:
				apply(src)
			out.append((0, nn_err[prefix_idx].copy(), cur[prefix_idx].copy()))
		return out

	results = {}
	for k_seed in range(s['floor_sweep_seeds']):
		rng = np.random.default_rng(s['seed'] + k_seed)
		perm = rng.permutation(len(eligible))
		for n_t in targets_grid:
			prefix_idx = np.sort(perm[:min(n_t, len(eligible))])
			for k, nn, ge in floors_for(prefix_idx):
				cell = results.setdefault((k, n_t), {
					'nn_mean': [], 'nn_med': [], 'geo_mean': [], 'geo_med': []})
				cell['nn_mean'].append(float(nn.mean()))
				cell['nn_med'].append(float(np.median(nn)))
				cell['geo_mean'].append(float(ge.mean()))
				cell['geo_med'].append(float(np.median(ge)))

	for n_src in sources_grid:
		for n_t in targets_grid:
			cell = results[(n_src, n_t)]
			print(f"n_src={n_src or 'all':>5} n_targets={n_t:5d}: "
			      f"nn floor {np.mean(cell['nn_mean']):6.0f}/"
			      f"{np.mean(cell['nn_med']):6.0f}  "
			      f"geo floor {np.mean(cell['geo_mean']):6.0f}/"
			      f"{np.mean(cell['geo_med']):6.0f} km (mean/median, "
			      f"{s['floor_sweep_seeds']} seeds)", flush=True)

	fig_name = s['fig_name'] or f"oracle_floor_sweep{s['tag']}.pdf"
	plot_floor_sweep(results, targets_grid, sources_grid,
	                 os.path.join(FIG_DIR, fig_name))
	out = os.path.join(CACHE_DIR, f"floor_sweep{s['tag']}.pkl")
	pickle.dump({'results': results, 'targets_grid': targets_grid,
	             'sources_grid': sources_grid, 'settings': dict(s)},
	            open(out, 'wb'))
	print(f"wrote {out}", flush=True)


GRID_KNOBS = ('mu_src', 'var_src', 'mu_dst', 'var_dst', 'fiber', 'phased')


def _grid_arm_name(mask, base, sel):
	return (f"ms{int(mask[0])}vs{int(mask[1])}mt{int(mask[2])}vt{int(mask[3])}"
	        f"_{base}_{sel}")


def _arm_stats(pd, b):
	e = list(pd['per_target'][b].values())
	return float(np.mean(e)), float(np.median(e))


def knob_marginals(arms, budget):
	"""Each knob's PAIRED marginal effect (arms differing only in that
	knob, ON minus OFF) at `budget`.  Returns
	{knob: (d_mean_km, d_median_km, on_wins, n_pairs)}."""
	def knob_state(k, mask, base, sel):
		if k < 4:
			return mask[k]
		return base == 'fib' if k == 4 else sel == 'phased'

	by_key = {(mask, base, sel): pd for mask, base, sel, pd in arms}
	out = {}
	for k, kname in enumerate(GRID_KNOBS):
		d_mean, d_med, wins = [], [], 0
		for (mask, base, sel), pd_on in by_key.items():
			if not knob_state(k, mask, base, sel):
				continue
			if k < 4:
				off = (tuple(m if i != k else False for i, m in enumerate(mask)),
				       base, sel)
			elif k == 4:
				off = (mask, 'geo', sel)
			else:
				off = (mask, base, 'risk_gain')
			pd_off = by_key.get(off)
			if pd_off is None:
				continue
			(m1, md1), (m0, md0) = _arm_stats(pd_on, budget), _arm_stats(pd_off, budget)
			d_mean.append(m1 - m0)
			d_med.append(md1 - md0)
			wins += m1 < m0
		if d_mean:
			out[kname] = (float(np.mean(d_mean)), float(np.mean(d_med)),
			              wins, len(d_mean))
	return out


def print_knob_grid_summary(arms, budgets):
	"""arms: list of (mask, base, sel, plot_data).  Prints the full table
	sorted by final-budget mean, then each knob's PAIRED marginal effect
	(same 5 other knobs, on minus off) — single-seed greedy jitter is
	~5-10%, so read the knobs from the 32-pair aggregates, not from
	individual arm rankings."""
	b_last = budgets[-1]
	b_mid = min(budgets, key=lambda b: abs(b - budgets[-1] / 2))

	print(f"\n=== knob grid: mean/median km at b={b_last} (and b={b_mid}) ===")
	for mask, base, sel, pd in sorted(arms, key=lambda a: _arm_stats(a[3], b_last)[0]):
		m, md = _arm_stats(pd, b_last)
		m2, md2 = _arm_stats(pd, b_mid)
		print(f"{_grid_arm_name(mask, base, sel):>28s}  "
		      f"{m:7.0f} / {md:7.0f}   (b={b_mid}: {m2:7.0f} / {md2:7.0f})")

	print(f"\n=== paired marginal knob effects at b={b_last} "
	      f"(negative = knob ON helps; n pairs, ON-wins) ===")
	for kname, (dm, dd, wins, n) in knob_marginals(arms, b_last).items():
		print(f"{kname:>8s}: mean {dm:+7.0f} km   median {dd:+7.0f} km   "
		      f"({n} pairs, ON better in {wins})")


def write_knob_grid_figure(arms, budgets, shape, tag=''):
	"""Two figures.  knob_grid_<shape>.pdf is the grid-native overview:
	every arm ranked by final-budget error over a knob on/off indicator
	matrix, plus the paired marginal effects — the view that scales with
	knob count.  knob_grid_curves_<shape>.pdf shows budget dynamics for
	a readable subset (full-learning / all-frozen / best arms) against
	the cached random/smart_perfect anchors for the same shape."""
	b_last = budgets[-1]

	anchors = {}
	for anchor in ('random', 'smart_perfect'):
		fn_a = os.path.join(CACHE_DIR,
		                    f"cached_results_{anchor}_nearest_neighbor_{shape}{tag}.pkl")
		if os.path.exists(fn_a):
			pd_a = pickle.load(open(fn_a, 'rb'))
			if b_last in pd_a.get('per_target', {}):
				anchors[anchor] = _arm_stats(pd_a, b_last)

	ranked = sorted(arms, key=lambda a: _arm_stats(a[3], b_last)[0])
	arm_rows = []
	for mask, base, sel, pd in ranked:
		m, md = _arm_stats(pd, b_last)
		flags = list(mask) + [base == 'fib', sel == 'phased']
		arm_rows.append((_grid_arm_name(mask, base, sel), flags, m, md))
	plot_knob_grid_overview(arm_rows, list(GRID_KNOBS),
	                        knob_marginals(arms, b_last), anchors,
	                        os.path.join(FIG_DIR, f"knob_grid_{shape}{tag}.pdf"))

	def curve(pd, style=None):
		bs = pd['budgets']
		return {'budgets': bs, 'mean': pd['errors'],
		        'median': [float(np.median(list(pd['per_target'][b].values())))
		                   for b in bs],
		        'style': style or {}}

	by_key = {(mask, base, sel): pd for mask, base, sel, pd in arms}
	curves = {}
	for base, color in (('geo', 'tab:blue'), ('fib', 'tab:red')):
		key_full = ((True,) * 4, base, 'risk_gain')
		key_frozen = ((False,) * 4, base, 'risk_gain')
		if key_full in by_key:
			curves[f'full learning ({base})'] = curve(
				by_key[key_full], {'color': color})
			if key_frozen in by_key:
				curves[f'all frozen ({base})'] = curve(
					by_key[key_frozen], {'color': color, 'linestyle': ':'})
	ranked_med = sorted(arms, key=lambda a: _arm_stats(a[3], b_last)[1])
	for label, (mask, base, sel, pd) in (('best mean', ranked[0]),
	                                     ('best median', ranked_med[0])):
		curves[f'{label}: {_grid_arm_name(mask, base, sel)}'] = curve(
			pd, {'linestyle': '--'})

	for anchor in ('random', 'smart_perfect'):
		fn = os.path.join(CACHE_DIR,
		                  f"cached_results_{anchor}_nearest_neighbor_{shape}{tag}.pkl")
		if os.path.exists(fn):
			pd = pickle.load(open(fn, 'rb'))
			curves[anchor] = curve(pd, {'color': 'k' if anchor == 'random' else 'gray',
			                            'linestyle': '-.', 'linewidth': 1.5})

	plot_knob_grid(curves, knob_marginals(arms, b_last),
	               os.path.join(FIG_DIR, f"knob_grid_curves_{shape}{tag}.pdf"))


def run_knob_grid(s):
	"""The 2^6 additive-greedy ablation: every combination of the four
	learned-parameter families (per-source/-destination means and
	variances), the base RTT model (1.3×geodesic vs fiber floor — both
	INJECTED so the geodesic arm carries the same validated slope), and
	the phased exploration switch (OFF = risk_gain, the same selection
	without the marginal-returns switch to random exploration).

	One process per arm, `grid_concurrency` at a time, each greedy with
	`workers` inner workers.  Every arm writes its own pickle under
	cache/knob_grid_<shape><tag>/ and is skipped when present, so the
	grid is resumable; the combined record + summary write at the end."""
	import itertools
	import queue as queue_mod

	# The sampled world must stay IDENTICAL across resumes, but the live
	# merged mesh drifts while the campaign runs (measured: a supervisor
	# relaunch re-sampled 997 -> 999 targets overnight and started a
	# fresh grid in a new dir).  So the world is a snapshot: the first
	# launch writes world.pkl into the grid dir and every later launch
	# loads it — same-shape resumes via the dir, cross-drift resumes via
	# GEOLOC_GRID_WORLD=<grid_dir>/world.pkl.
	gc = Geolocator_Comparator(geolocators=[], data_source=s['data'])
	gc.max_rtt_ms = s['max_rtt_ms']
	world_fn = os.environ.get('GEOLOC_GRID_WORLD')
	if world_fn:
		w = pickle.load(open(world_fn, 'rb'))
		gc.target_data, gc.experiment_meta = w['target_data'], w['meta']
		gc._subsampled = True
	else:
		gc.load_target_measurement_data()
		gc.get_random_subsample(n=s['n_sources'], n_targets=s['n_targets'],
		                        k_vps_per_target=s['vps_per_target'],
		                        seed=s['seed'],
		                        source_selection=s['source_selection'])
	shape = _shape_name(gc.experiment_meta, s['n_sources'])
	budgets = budget_grid(s)

	out_dir = os.path.join(CACHE_DIR, f"knob_grid_{shape}{s['tag']}")
	os.makedirs(out_dir, exist_ok=True)
	world_fn = os.path.join(out_dir, 'world.pkl')
	if os.path.exists(world_fn):
		w = pickle.load(open(world_fn, 'rb'))
		gc.target_data, gc.experiment_meta = w['target_data'], w['meta']
	else:
		pickle.dump({'target_data': gc.target_data, 'meta': gc.experiment_meta},
		            open(world_fn, 'wb'))

	fiber_model = make_fiber_model(gc.target_data, s['tag'],
	                               slope=s['fiber_slope'],
	                               offset_ms=s['fiber_offset_ms'])
	geo_model = GeodesicRtt(slope=s['fiber_slope'])

	configs = [(mask, base, sel)
	           for mask in itertools.product((False, True), repeat=4)
	           for base in ('geo', 'fib')
	           for sel in ('risk_gain', 'phased')]

	def out_fn(cfg):
		return os.path.join(out_dir, _grid_arm_name(*cfg) + '.pkl')

	pending = [c for c in configs if not os.path.exists(out_fn(c))]
	print(f"knob grid {shape}: {len(configs)} arms, "
	      f"{len(configs) - len(pending)} cached, {len(pending)} to run "
	      f"({s['grid_concurrency']} concurrent × {s['workers']} workers)",
	      flush=True)

	ctx = multiprocessing.get_context('spawn')
	q = ctx.Queue()
	running = {}
	failures = {}
	while pending or running:
		while pending and len(running) < s['grid_concurrency']:
			mask, base, sel = cfg = pending.pop(0)
			g = Iterative_Greedy_Geolocator(
				region_mode=ADDITIVE, model_refit_every=25, selection=sel,
				utility_dispatch='auto', polish_mode='incremental',
				max_workers=s['workers'],
				rtt_model=fiber_model if base == 'fib' else geo_model,
				additive_learn=mask, name=_grid_arm_name(*cfg))
			p = ctx.Process(target=_grid_arm_worker,
			                args=(g, gc.target_data, budgets, out_fn(cfg), q))
			p.start()
			running[g.name] = p
			print(f"--- launched {g.name} ({len(pending)} queued) ---", flush=True)
		try:
			name, err = q.get(timeout=60)
		except queue_mod.Empty:
			for name, p in list(running.items()):
				if not p.is_alive():   # died without reporting (e.g. OOM kill)
					p.join()
					running.pop(name)
					failures[name] = f"exited without result (exitcode {p.exitcode})"
					print(f"!!! {name} died (exitcode {p.exitcode})", flush=True)
			continue
		p = running.pop(name)
		p.join()
		if err:
			failures[name] = err
			print(f"!!! {name} FAILED:\n{err}", flush=True)
		else:
			print(f"=== {name} done ===", flush=True)

	arms = [(mask, base, sel, pickle.load(open(out_fn(cfg), 'rb')))
	        for cfg in configs if os.path.exists(out_fn(cfg))
	        for mask, base, sel in [cfg]]
	record = {'plot_data': {_grid_arm_name(m, b, sl): pd for m, b, sl, pd in arms},
	          'budgets': budgets, 'meta': gc.experiment_meta,
	          'address_to_loc': gc.target_data['address_to_loc'],
	          'failures': failures}
	out = os.path.join(CACHE_DIR, f"geolocator_knob_grid_{shape}{s['tag']}.pkl")
	pickle.dump(record, open(out, 'wb'))
	print(f"wrote {out}", flush=True)
	if failures:
		print(f"{len(failures)} arms failed: {sorted(failures)}", flush=True)
	print_knob_grid_summary(arms, budgets)
	write_knob_grid_figure(arms, budgets, shape, s['tag'])


def _shape_name(meta, n_subsample):
	"""<sources>src_<targets>dst — the human-readable experiment shape used
	in figure/cache filenames (legacy symmetric runs: n on both sides)."""
	meta = meta or {}
	return (f"{meta.get('n_sources', n_subsample)}src_"
	        f"{meta.get('n_targets', n_subsample)}dst")


def replot_run(run_pkl, settings):
	"""Regenerate the error-vs-budget figure + region breakdown from a
	recorded run."""
	run = pickle.load(open(run_pkl, 'rb'))
	shape = _shape_name(run.get('meta'), '')
	fig_name = settings['fig_name'] or f"geolocator_results_{shape}.pdf"
	plot_error_over_budget(run['plot_data'], os.path.join(FIG_DIR, fig_name))
	if settings['breakdown']:
		print_region_breakdown(run['plot_data'], run['address_to_loc'],
		                       run['budgets'][-1])


# "Our method" in any reported number: the fiber-model product-likelihood
# greedy with fiber snapping.  `--strategies reference` expands to these, and
# a run without any of them gets a loud banner (CLAUDE.md, "The reference
# method").  2026-11-27: a week of VM-prior runs used --no-fiber stand-ins.
# ONE arm is the method (Tom, 2026-11-27: "there is just 1 arm").  Everything
# else in the lineup is a baseline, the oracle, or a switch-off copy of this
# arm that is only built when asked for by name.
METHOD_ARM = 'heteroscedasticity'
REFERENCE_ARMS = (METHOD_ARM,)
MODEL_TWIN_BASE = METHOD_ARM


def model_twins(geolocators, models, base_name=MODEL_TWIN_BASE):
	"""Copies of reference arm `base_name` whose ONLY difference is the base
	latency model: `<base_name>_<suffix>` for each {suffix: RttModel}.
	Copied through pickle, like prior_twins, so nothing but rtt_model (and
	with it fiber snapping, which only the fiber model supports) can differ.
	Returns [] when the base arm is not built (fiber off or gaussian noise)."""
	base = next((g for g in geolocators if g.name == base_name), None)
	if base is None:
		return []
	out = []
	for suffix, model in models.items():
		t = pickle.loads(pickle.dumps(base))
		t.name = f"{base_name}_{suffix}"
		t.rtt_model = model
		out.append(t)
	return out


def prior_twins(geolocators):
	"""For every greedy arm, an exact copy that starts from the world's VM
	prior (`<name>_prior`, use_prior=True).  Copied through pickle — the
	same path that ships arms to their worker processes — so a twin can
	never differ from its arm in anything but the prior.  Warns loudly
	about any arm whose estimator has no geodesic disc (gaussian noise
	model and no hard cap): with a prior, such an arm holds sub-millisecond
	VM readings and may still place the target thousands of km away."""
	twins = []
	for g in geolocators:
		if not isinstance(g, Iterative_Greedy_Geolocator) or g.use_prior:
			continue
		t = pickle.loads(pickle.dumps(g))
		t.name = f"{g.name}_prior"
		t.use_prior = True
		twins.append(t)
		if g.noise_model == 'gaussian' and not g.hard_cap_slope:
			print(f"!!! {t.name}: this arm has NO geodesic disc (noise_model="
			      f"gaussian, no hard cap) — small VM readings will not "
			      f"bound its estimates. Run the product-likelihood arms "
			      f"(--noise-model asymmetric) for the prior comparison.",
			      flush=True)
	return twins


def build_configured_comparator(s):
	"""Build the comparator + strategy set from a settings dict.

	The sampled world is SNAPSHOTTED (cache/world_<shape><tag>.pkl) and
	reloaded on same-shape reruns, mirroring the knob grid: the live
	merged mesh drifts while the campaign runs, so without the snapshot
	a rerun/restart silently lands in a different world (measured twice:
	997→999 targets overnight, 2166→2209 within a day).
	GEOLOC_WORLD=<world.pkl> forces a specific snapshot."""
	gc = Geolocator_Comparator(geolocators=[], data_source=s['data'])
	gc.measurement_converter_mode = s['converter_mode']
	gc.post_report = s['post_report']
	gc.max_rtt_ms = s['max_rtt_ms']
	def _load_prior():
		import json as _json
		excl = (_json.load(open(s['vm_prior_exclude']))
		        if s['vm_prior_exclude'] else ())
		sp = os.path.join(os.path.dirname(s['vm_prior']), 'shared_paths.json')
		sp = sp if (s['shared_path'] and os.path.exists(sp)) else None
		if s['shared_path'] and sp is None:
			print("!!! shared-path collapsing is ON but no shared_paths.json sits "
			      f"next to {s['vm_prior']} — VM readings are NOT collapsed "
			      "(run internet_gmaps/vm_campaign/shared_paths.py)", flush=True)
		pr, locs = load_vm_prior(s['vm_prior'], s['prior_vms'], excl, shared_paths=sp)
		return pr, locs, bool(sp)

	world_fn = os.environ.get('GEOLOC_WORLD')
	if world_fn:
		w = pickle.load(open(world_fn, 'rb'))
		gc.target_data, gc.experiment_meta = w['target_data'], dict(w['meta'])
		gc._subsampled = True
		if s['vm_prior']:
			# a pinned world keeps its probes, targets and RIPE pings; the
			# free VM prior is re-derived under the current prior settings
			vm_prior, vm_locs, shared = _load_prior()
			attach_prior(gc.target_data, vm_prior, vm_locs)
			vp = dict(gc.experiment_meta.get('vm_prior') or {})
			vp.update(file=s['vm_prior'], vms_per_target=s['prior_vms'],
			          n_vms=len(gc.target_data['prior_meas']), shared_path=shared)
			gc.experiment_meta['vm_prior'] = vp
			print(f"vm prior re-attached to pinned world: {vp['n_vms']} VMs, "
			      f"shared-path collapsing {'on' if shared else 'OFF'}", flush=True)
			# the re-priored world is this run's world: snapshot it under the
			# run's own name so post-hoc tools (dashboard) find the right prior
			wfn = os.path.join(CACHE_DIR, f"world_{_shape_name(gc.experiment_meta, s['n_sources'])}{s['tag']}.pkl")
			if os.path.abspath(wfn) != os.path.abspath(world_fn):
				_dump_atomic({'target_data': gc.target_data,
				              'meta': gc.experiment_meta}, wfn)
	else:
		gc.load_target_measurement_data()
		if s['vm_prior']:
			vm_prior, vm_locs, shared = _load_prior()
			have = {t for d in vm_prior.values() for t in d}
			gc.target_data = restrict_to_targets(gc.target_data, have)
			gc.target_data, n_bad = drop_sol_sources(gc.target_data)
			n_t = len({t for d in gc.target_data['loc_loc_meas'].values() for t in d})
			print(f"vm prior: {n_t} targets with VM measurements; dropped "
			      f"{n_bad} sources with repeated faster-than-light pairs",
			      flush=True)
		if s['sampler'] == 'diverse':
			gc.get_diverse_subsample(
				n_srcs=s['n_sources'], n_dsts=s['n_targets'] or 300,
				seed=s['seed'], min_meas=s['min_meas'],
				floor_target_km=s['floor_target_km'],
				region_cap=s['region_cap'])
		else:
			gc.get_random_subsample(n=s['n_sources'], n_targets=s['n_targets'],
			                        k_vps_per_target=s['vps_per_target'],
			                        seed=s['seed'],
			                        source_selection=s['source_selection'])
		if s['vm_prior']:
			attach_prior(gc.target_data, vm_prior, vm_locs)
			gc.experiment_meta['vm_prior'] = {
				'file': s['vm_prior'], 'vms_per_target': s['prior_vms'],
				'n_vms': len(gc.target_data['prior_meas']),
				'sol_sources_dropped': n_bad, 'shared_path': shared}
		if s['max_best_rtt_ms']:
			td = gc.target_data
			best = {}
			for rows in (td['loc_loc_meas'], td.get('prior_meas', {})):
				for dsts in rows.values():
					for t, r in dsts.items():
						best[t] = min(best.get(t, float('inf')), min(r))
			keep_t = {t for t, b in best.items() if b < s['max_best_rtt_ms']}
			n0 = len({t for d in td['loc_loc_meas'].values() for t in d})
			gc.target_data = restrict_to_targets(td, keep_t)
			if 'prior_meas' in td:
				gc.target_data['prior_meas'] = {
					vm: row for vm, row in
					((vm, {t: r for t, r in d.items() if t in keep_t})
					 for vm, d in td['prior_meas'].items()) if row}
			m = gc.target_data['loc_loc_meas']
			gc.experiment_meta.update(
				n_targets=len({t for d in m.values() for t in d}),
				n_sources=len(m), n_pairs=sum(len(d) for d in m.values()),
				max_best_rtt_ms=s['max_best_rtt_ms'])
			print(f"best-rtt filter (< {s['max_best_rtt_ms']:g} ms from some "
			      f"vantage point): kept {gc.experiment_meta['n_targets']} of "
			      f"{n0} targets, {len(m)} sources", flush=True)
		shape = _shape_name(gc.experiment_meta, s['n_sources'])
		wfn = os.path.join(CACHE_DIR, f"world_{shape}{s['tag']}.pkl")
		if os.path.exists(wfn):
			w = pickle.load(open(wfn, 'rb'))
			gc.target_data, gc.experiment_meta = w['target_data'], w['meta']
			print(f"world snapshot reloaded: {wfn}", flush=True)
		else:
			_dump_atomic({'target_data': gc.target_data,
			              'meta': gc.experiment_meta}, wfn)

	# GEOLOC_FAST=0 flips every greedy here back to the historical code
	# paths (per_vp dispatch + full polish) — the run-level A/B for the
	# fast paths on real (non-mock) fiber fields.
	fast = os.environ.get('GEOLOC_FAST', '1') == '1'
	dispatch = 'auto' if fast else 'per_vp'
	polish = 'incremental' if fast else 'full'
	fiber_model = (make_fiber_model(gc.target_data, s['tag'],
	                                slope=s['fiber_slope'],
	                                offset_ms=s['fiber_offset_ms'],
	                                traceroute=s['traceroute'])
	               if s['fiber'] else None)
	oracle = Perfect_Geolocator(converter_mode=s['oracle_converter'])
	oracle.n_srcs_to_consider = s['oracle_candidates']
	# `random` is the one random baseline by design: completely random
	# measurement order + nearest-neighbor estimation, nothing else.
	geolocators = [
		Random_Geolocator(name='random', order_seed=s['seed']),
		Iterative_Greedy_Geolocator(region_mode=ADDITIVE, model_refit_every=25,
		                            selection='phased', max_workers=s['workers'],
		                            utility_dispatch=dispatch,
		                            polish_mode=polish,
		                            name='greedy_phased'),
		# The knob grid's geo twin of greedy_phased_fiber: same full
		# learning + phased selection over an injected 1.3×geodesic base
		# (greedy_phased above keeps the historical bare-d/100 base).
		Iterative_Greedy_Geolocator(region_mode=ADDITIVE, model_refit_every=25,
		                            selection='phased', max_workers=s['workers'],
		                            utility_dispatch=dispatch,
		                            polish_mode=polish,
		                            rtt_model=GeodesicRtt(slope=s['fiber_slope']),
		                            name='greedy_phased_geo'),
		oracle,
	]
	if s['fiber']:
		geolocators += [
			# greedy_fiber: plain greedy region-reduction under the fixed
			# fiber-floor model (gaussian regions, simulate selection) — no
			# phased exploration switch, no learned additive offsets.
			# region_slope=1.0: FiberFloorRtt.base_ms already applies the
			# fiber slope; gaussian_nll multiplies by the region slope on top.
			Iterative_Greedy_Geolocator(region_mode=GAUSSIAN, region_slope=1.0,
			                            utility_dispatch=dispatch,
			                            max_workers=s['workers'],
			                            rtt_model=fiber_model,
			                            name='greedy_fiber'),
			Iterative_Greedy_Geolocator(region_mode=ADDITIVE, model_refit_every=25,
			                            selection='phased', max_workers=s['workers'],
			                            utility_dispatch=dispatch,
			                            polish_mode=polish,
			                            rtt_model=fiber_model,
			                            name='greedy_phased_fiber'),
		]
		if s['hard_cap_slope']:
			geolocators.append(Iterative_Greedy_Geolocator(
				region_mode=ADDITIVE, model_refit_every=25,
				selection='phased', max_workers=s['workers'],
				utility_dispatch=dispatch, polish_mode=polish,
				rtt_model=fiber_model,
				hard_cap_slope=s['hard_cap_slope'],
				name='greedy_phased_fiber_cap'))
		if s['noise_model'] != 'gaussian':
			# The one-sided-loss A/B arm: identical to greedy_phased_fiber
			# except the constructor param (noise_model threads through
			# regions' MAP + support scoring, both polish paths, and the
			# hypothesis-benefit window).
			geolocators.append(Iterative_Greedy_Geolocator(
				region_mode=ADDITIVE, model_refit_every=25,
				selection='phased', max_workers=s['workers'],
				utility_dispatch=dispatch, polish_mode=polish,
				rtt_model=fiber_model,
				noise_model=s['noise_model'],
				prior_strength=25.0,
				name='greedy_phased_fiber_asym'))
			if s['hard_cap_slope']:
				# Composed reference: product likelihood + the legacy
				# near-infinite cap at 1.1 on top (zero-violation check)
				geolocators.append(Iterative_Greedy_Geolocator(
					region_mode=ADDITIVE, model_refit_every=25,
					selection='phased', max_workers=s['workers'],
					utility_dispatch=dispatch, polish_mode=polish,
					rtt_model=fiber_model,
					noise_model=s['noise_model'],
					hard_cap_slope=s['hard_cap_slope'],
					name='greedy_phased_fiber_asym_cap'))
			# STRICT product (user spec): steep 5 ms faster-than-mean
			# side (ring localization) x a HARD uniform geodesic disk
			# (slope-1.0 cap) — the sweep's dominant variant.
			# prior_strength=25: the 2026-07-20 regularization grid
			# (23 arms, 2 waves, logs/priorgrid_w*) showed a broad
			# optimum at S 20-30 with learned variances (~-150 km mean
			# vs the S=2 legacy shrinkage); variance caps only matter
			# when as tight as the prior itself and don't beat this.
			geolocators.append(Iterative_Greedy_Geolocator(
				region_mode=ADDITIVE, model_refit_every=25,
				selection='phased', max_workers=s['workers'],
				utility_dispatch=dispatch, polish_mode=polish,
				rtt_model=fiber_model,
				noise_model=s['noise_model'],
				below_sigma_ms=5.0,
				hard_cap_slope=1.0,
				prior_strength=25.0,
				name='greedy_phased_fiber_asym_strict'))
			# HETEROSCEDASTICITY (user spec 2026-07-20): the strict
			# product + per-MEASUREMENT sigma (2 ms + 0.15*rtt) in the
			# estimation rows and the bid windows — small readings
			# carry proportionally more information; near candidates
			# get razor elimination windows.
			geolocators.append(Iterative_Greedy_Geolocator(
				region_mode=ADDITIVE, model_refit_every=25,
				selection='phased', max_workers=s['workers'],
				utility_dispatch=dispatch, polish_mode=polish,
				rtt_model=fiber_model,
				noise_model=s['noise_model'],
				below_sigma_ms=5.0,
				hard_cap_slope=1.0,
				prior_strength=25.0,
				rel_sigma=0.15,
				name='heteroscedasticity'))
			# PROXIMITY arms (2026-11-24, --report oraclegap): all three
			# are the heteroscedasticity arm plus constructor params.
			#   hetero_trust   — same selection; a target whose lowest
			#                    observed RTT is < 40 ms reports that
			#                    VP's location (estimation fix only).
			#   hetero_near    — + phased exploration pings the unpinged
			#                    VP nearest the target's estimate
			#                    instead of a uniform random pair.
			#   hetero_descend — no auction at all: every ping is that
			#                    nearest-to-estimate draw.
			for nm, kw in (('hetero_trust', {}),
			               ('hetero_near', {'explore_bias': 'nearest'}),
			               ('hetero_descend', {'explore_bias': 'nearest',
			                                   'explore_always': True})):
				geolocators.append(Iterative_Greedy_Geolocator(
					region_mode=ADDITIVE, model_refit_every=25,
					selection='phased', max_workers=s['workers'],
					utility_dispatch=dispatch, polish_mode=polish,
					rtt_model=fiber_model,
					noise_model=s['noise_model'],
					below_sigma_ms=5.0,
					hard_cap_slope=1.0,
					prior_strength=25.0,
					rel_sigma=0.15,
					trust_rtt_ms=40.0,
					name=nm, **kw))
		if s['phys_uncertainty'] != 'off':
			# The physics-uncertainty A/B arm: identical to
			# greedy_phased_fiber except the constructor param — arms
			# differ via this list only, never via process globals.
			geolocators.append(Iterative_Greedy_Geolocator(
				region_mode=ADDITIVE, model_refit_every=25,
				selection='phased', max_workers=s['workers'],
				utility_dispatch=dispatch, polish_mode=polish,
				rtt_model=fiber_model,
				phys_uncertainty=s['phys_uncertainty'],
				name='greedy_phased_fiber_unc'))
	has_prior = bool(gc.target_data.get('prior_meas'))
	if has_prior:
		# VM-prior comparison (2026-11-26): every strategy next to a twin
		# that starts from the free cloud-VM measurements.
		#   landmark_walk*  — the model-free "sensible state of the art"
		#   smart_perfect_prior — perfect play from the prior
		#   <greedy>_prior  — made BELOW, after the lineup filter, as exact
		#                     copies of whichever greedy arms run (never a
		#                     hand-built configuration: on 2026-11-26 a
		#                     hand-built prior arm silently ran the gaussian
		#                     objective, i.e. with the geodesic disc off)
		geolocators += [
			Random_Geolocator(name='random_prior', order_seed=s['seed'],
			                  use_prior=True),
			LandmarkWalk_Geolocator(name='landmark_walk', use_prior=True,
			                        seed=s['seed']),
			LandmarkWalk_Geolocator(name='landmark_walk_random', use_prior=True,
			                        target_choice='random', seed=s['seed']),
			LandmarkWalk_Geolocator(name='landmark_walk_noprior',
			                        use_prior=False, seed=s['seed']),
			Perfect_Geolocator(converter_mode=s['oracle_converter'],
			                   name='smart_perfect_prior', use_prior=True),
		]
	# Switch-off copies of the reference arm (model_twins: pickle copies of
	# the method arm whose ONLY difference is the latency model object):
	#   heteroscedasticity_notr     the fiber model without traceroute corrections
	#   heteroscedasticity_nofiber  ABLATION: straight-line distance, no fiber
	#                         floor, no fiber snapping
	# There is one latency model (FiberFloorRtt); these exist to measure
	# what each switch buys, and only when the reference arm is built.
	_alt = {'nofiber': GeodesicRtt(slope=s['fiber_slope'])}
	if fiber_model is not None and getattr(fiber_model, 'corrections', None):
		_plain = pickle.loads(pickle.dumps(fiber_model))
		_plain.corrections = None
		_alt['notr'] = _plain
	geolocators += model_twins(geolocators, _alt)
	if s['prior_grid']:
		# Regularization grid over the STRICT product base (all arms
		# identical except prior_strength / variance treatment).  Names
		# are self-describing: strictS<σ>_v{learn,frozen,cap<ms2>}.
		spec = s['prior_grid']
		cross = spec.startswith('x')
		spec = spec.lstrip('x')
		s_part, _, v_part = spec.partition(':')
		s_vals = [float(v) for v in s_part.split(',') if v]
		v_vals = [v.strip() for v in v_part.split(',') if v.strip()]

		def grid_arm(S, vt):
			kw = dict(region_mode=ADDITIVE, model_refit_every=25,
			          selection='phased', max_workers=1,
			          utility_dispatch=dispatch, polish_mode=polish,
			          rtt_model=fiber_model, noise_model='asymmetric',
			          below_sigma_ms=5.0, hard_cap_slope=1.0,
			          prior_strength=S)
			tag_ = f'strictS{S:g}_'
			if vt == 'learn':
				tag_ += 'vlearn'
			elif vt == 'frozen':
				kw['additive_learn'] = (True, False, True, False)
				tag_ += 'vfrozen'
			else:
				kw['var_cap_ms2'] = float(vt)
				tag_ += f'vcap{float(vt):g}'
			return Iterative_Greedy_Geolocator(name=tag_, **kw)

		combos = ([(S, vt) for S in s_vals for vt in v_vals] if cross
		          else [(S, 'learn') for S in s_vals]
		          + [(2.0, vt) for vt in v_vals if vt != 'learn'])
		seen_names = set()
		grid = []
		for S, vt in combos:
			a = grid_arm(S, vt)
			if a.name not in seen_names:
				seen_names.add(a.name)
				grid.append(a)
		gc.geolocators = [Random_Geolocator(name='random',
		                                    order_seed=s['seed']),
		                  oracle] + grid
		print(f"prior-grid: {len(grid)} arms — "
		      f"{sorted(a.name for a in grid)}", flush=True)
		return gc

	if s['strategies']:
		# The random floor and the oracle ceiling are ALWAYS in the set:
		# a strategy curve without both on the same axes is
		# uninterpretable (a --strategies filter narrows the experiment
		# arms, never the baselines).
		keep = set(s['strategies'].split(',')) | {'random', 'smart_perfect'}
		if 'reference' in keep:
			keep.discard('reference')
			keep |= set(REFERENCE_ARMS)
		gone = sorted(k for k in keep if k.startswith('greedy_strict_')
		              or '_geo' in k and k.startswith('hetero')
		              or '_sink' in k)
		if gone:
			raise SystemExit(
				f"{gone}: removed 2026-11-27. There is one latency model now: "
				f"the fiber model, with traceroute corrections on by default. "
				f"Use --strategies reference, plus heteroscedasticity_notr (corrections "
				f"off) or heteroscedasticity_nofiber (straight-line ablation) to "
				f"measure a switch.")
	else:
		# The standard figure is exactly four lines: the full-featured
		# fiber greedy, its geodesic twin (identical learner/selection,
		# 1.3x geodesic base instead of the atlas floor), and the random
		# floor / oracle ceiling.  --phys-uncertainty adds its A/B arm
		# as a fifth line.  The historical bare-d/100 greedy
		# (greedy_phased) and the non-phased gaussian fiber greedy
		# (greedy_fiber) remain available via --strategies.
		# Standard lineup (user spec 2026-07-20): floor, ceiling, the
		# geodesic twin, fiber product without / with the hard cap
		# (both S=25), and the heteroscedastic arm.
		keep = {'random', 'smart_perfect', 'greedy_phased_geo',
		        'greedy_phased_fiber_asym',
		        'greedy_phased_fiber_asym_strict',
		        'heteroscedasticity'}
	if has_prior:
		keep |= {'random_prior', 'smart_perfect_prior', 'landmark_walk',
		         'landmark_walk_random', 'landmark_walk_noprior'}
	# `--strategies X_prior` alone runs just the prior twin of greedy arm X
	base = [g for g in geolocators
	        if g.name in keep or f"{g.name}_prior" in keep]
	twins = prior_twins(base) if has_prior else []
	gc.geolocators = ([g for g in base if g.name in keep]
	                  + [t for t in twins
	                     if t.name in keep or t.name[:-len('_prior')] in keep])
	names = {g.name for g in gc.geolocators}
	unknown = sorted(k for k in keep if k not in names
	                 and k not in ('random', 'smart_perfect'))
	if unknown and s['strategies']:
		print(f"!!! requested arms not built in this configuration: {unknown} "
		      f"(fiber={'on' if s['fiber'] else 'OFF'}, noise_model="
		      f"{s['noise_model']})", flush=True)
	ref = {f"{r}{sfx}" for r in REFERENCE_ARMS for sfx in ('', '_prior')}
	if not (names & ref):
		why = ('--no-fiber removes the fiber model and fiber snapping'
		       if not s['fiber'] else
		       'the reference arms need --noise-model asymmetric'
		       if s['noise_model'] == 'gaussian' else
		       'add --strategies reference (or name one of them)')
		print("!!! NO REFERENCE ARM in this run: none of "
		      f"{sorted(ref)} is in the lineup ({why}). Numbers from this run "
		      "are NOT the method's — do not report them as ours.", flush=True)
	return gc


if __name__ == "__main__":
	settings = parse_settings()
	np.random.seed(settings['seed'])
	if settings['report']:
		from geoloc_analysis import main_report
		main_report(settings['report'], settings['report_runs'] or [],
		            os.environ.get('GEOLOC_WORLD'),
		            settings['report_audit'],
		            fig_dir=settings['report_dir'])
	elif settings['replot']:
		replot_run(settings['replot'], settings)
	elif settings['knob_grid']:
		import random as _random
		_random.seed(settings['seed'])
		run_knob_grid(settings)
	elif settings['floor_sweep_targets']:
		run_floor_sweep(settings)
	elif settings['configured']:
		import random as _random
		_random.seed(settings['seed'])
		gc = build_configured_comparator(settings)
		if settings['sample_only']:
			print('sample-only: world snapshotted; meta:')
			for k, v in gc.experiment_meta.items():
				print(f'  {k}: {v}')
			sys.exit(0)
		gc.run(n_subsample=settings['n_sources'],
		       min_budget=settings['min_budget'],
		       max_budget=settings['max_budget'],
		       step=settings['budget_step'],
		       budgets=budget_grid(settings),
		       parallel=settings['parallel'],
		       arm_concurrency=settings['arm_concurrency'],
		       tag=settings['tag'],
		       fig_name=settings['fig_name'])
		if settings['breakdown'] and gc.plot_data:
			last_b = (settings['budgets'] or [settings['max_budget']])[-1]
			print_region_breakdown(gc.plot_data,
			                       gc.target_data['address_to_loc'], last_b)
	else:
		gc = Geolocator_Comparator()

		# 1. Load the data into gc.target_data
		gc.load_target_measurement_data()
		plot_ping_count_cdf(gc.target_data)

		# # 2. Call the diagnostic plot to see what your dataset actually looks like
		# print("Generating Latency vs. Distance diagnostic plot...")
		# plot_latency_vs_distance(gc.target_data, os.path.join(FIG_DIR, "latency_vs_distance.pdf"))

		# 3. Run your geolocator simulation as normal
		gc.run()
