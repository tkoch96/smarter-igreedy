# ============================================================================
# EXPERIMENT & ANALYSIS POLICY (2026-07-17): every experiment runs through
# assess_geolocators.py — arms differ ONLY via the self.geolocators list
# (plus CLI settings when genuinely new); every post-hoc analysis runs
# through `assess_geolocators.py --report ...` (geoloc_analysis.py).
# Do NOT write standalone drivers or one-off analysis scripts: duplicated
# loaders/metrics branch and drift outside unit-test coverage.
# ============================================================================
import copy, tqdm
from typing import Any, Optional

from utils import LatLon, get_distance
from feasible_region_maintainer import FeasibleRegion

TargetData = dict[str, Any]
MeasData = dict[str, dict[str, list[float]]]


class Perfect_Geolocator:
	"""An oracle that prioritizes measurements based on RTT and spatial diversity to maximally reduce the feasible region."""

	def __init__(self, converter_mode: str = 'nearest_neighbor',
	             name: str = "smart_perfect", use_prior: bool = False) -> None:
		self.name = name
		# use_prior: perfect play starts from the world's free VM prior
		# (the harness merges it in before the nearest-neighbor scorer).
		self.use_prior = use_prior
		self.data: Optional[TargetData] = None
		self.measurement_order: list[tuple[str, str]] = []
		# number of things to consider per target as a measurement to. Limits complexity to O(N)
		self.n_srcs_to_consider = 50
		# Estimation half (read by the harness's _converter_mode_for).
		# nearest_neighbor is the measured default: on the real merged mesh
		# (100x300 healthy world, b=2500, oracle selection) it beat every
		# model-based converter — NN 2382/1208 km < additive_em 2604/1518
		# < hard_circle 2906/1540 < em_gaussian 4222/3036 < gaussian
		# 4619/3586.  Fixed-slope circle models (hard OR soft) are
		# misspecified on real paths (median rtt ~2.3x geodesic time);
		# hard_circle additionally DEGRADES as measurements accumulate
		# (1147 -> 1540 median from b=1000 to 2500): each rtt that beats
		# the slope-implied distance is a circle excluding the truth.
		self.converter_mode = converter_mode

	def set_data(self, data: TargetData) -> None:
		self.data = data
		self.measurement_order = []

		loc_loc_meas: MeasData = self.data.get('loc_loc_meas', {})
		address_to_loc: dict[str, LatLon] = self.data.get('address_to_loc', {})
		dst_to_src_rtts: dict[str, list[tuple[str, float]]] = {}

		for src, dsts in loc_loc_meas.items():
			for dst, rtts in dsts.items():
				if rtts:
					if dst not in dst_to_src_rtts:
						dst_to_src_rtts[dst] = []
					dst_to_src_rtts[dst].append((src, min(rtts)))

		if self.converter_mode == 'nearest_neighbor':
			self._order_nn_perfect(dst_to_src_rtts, address_to_loc)
			return

		ranked_dst_to_srcs: dict[str, list[tuple[str, float]]] = {}

		for dst, srcs in tqdm.tqdm(dst_to_src_rtts.items(), desc="Picking best oracle measurements..."):
			actual_target_loc = address_to_loc.get(dst)
			if not actual_target_loc or not srcs:
				continue

			current_region = FeasibleRegion(target_id=dst)
			selected_srcs: list[tuple[str, float]] = []
			remaining_srcs: list[tuple[str, float]] = sorted(srcs, key=lambda x: x[1])[:self.n_srcs_to_consider]

			while remaining_srcs:
				best_idx = -1
				best_error = float('inf')

				for i, (cand_src, cand_rtt) in enumerate(remaining_srcs):
					cand_loc = address_to_loc.get(cand_src)
					if not cand_loc:
						continue

					old_guess = current_region.best_guess.copy()
					# Simulate with the SAME radius add_measurement would
					# commit (implied distance at the model slope × safety
					# multiplier) — a bare rtt×100 radius scored candidates
					# against ~27% looser circles than the ones kept.
					max_radius_km = (current_region.implied_distance_km(cand_rtt)
					                 * current_region.radius_multiplier)
					current_region.constraints.append((cand_loc, max_radius_km))
					current_region._update_estimate()

					simulated_error = get_distance(current_region.get_location(), actual_target_loc)

					current_region.constraints.pop()
					current_region.best_guess = old_guess

					if simulated_error < best_error:
						best_error = simulated_error
						best_idx = i

				if best_idx != -1:
					best_src, best_rtt = remaining_srcs.pop(best_idx)
					current_region.add_measurement(address_to_loc[best_src], best_rtt)
					selected_srcs.append((best_src, best_rtt))
				else:
					break

			ranked_dst_to_srcs[dst] = selected_srcs

		max_srcs_for_a_dst = max((len(srcs) for srcs in ranked_dst_to_srcs.values()), default=0)

		for rank in range(max_srcs_for_a_dst):
			for dst, srcs in ranked_dst_to_srcs.items():
				if rank < len(srcs):
					self.measurement_order.append((srcs[rank][0], dst))

	def _order_nn_perfect(self, dst_to_src_rtts, address_to_loc) -> None:
		"""EXACT perfect play against the nearest-neighbor scorer.

		NN estimates a target at the location of its lowest-RTT measured
		VP, so for one target the set of reachable estimates is exactly
		{loc(v) : v measured last-lowest}; pinging ONLY the geographically
		closest VP v* achieves the per-target floor min_v dist(v, target),
		and no further ping can improve it (nothing is closer) while any
		lower-RTT farther ping strictly worsens it (it overrides the
		estimate).  Greedy = optimal here, per target and hence globally.

		This replaces the previous heuristic (greedy hard-circle-simulated
		error over the n_srcs_to_consider=50 lowest-RTT candidates, up to
		50 pings per target).  That version optimized a different
		estimator than the one scoring it and kept adding pings whose
		lower RTTs override good estimates — measured on the 300x2204
		mesh: its curve ROSE from 1,784 km (b=2617) to 2,161 (b=32000).
		Every candidate pair is now examined; there is no candidate cap.

		Order emitted:
		1. per target, the single closest-VP ping, targets sorted by
		   ascending floor distance (max error reduction first — each
		   uncovered target scores the 10,000 km missing-estimate
		   penalty, so reduction is 10,000 - floor);
		2. every harmless pair (strictly higher RTT than the chosen
		   ping's — can never override the estimate), arbitrary order.
		Harmful pairs (RTT <= chosen ping's, farther location) are NEVER
		emitted: perfect play spends leftover budget re-measuring
		existing pairs, which the MeasData format already represents
		(measurements() returning fewer than `budget` unique pairs).
		The candidate-cap knob n_srcs_to_consider is ignored in this
		mode (kept for the legacy converter paths)."""
		primary: list[tuple[float, str, str, float]] = []
		harmless: list[tuple[str, str]] = []
		prior = {}
		if self.use_prior:
			from vm_prior import prior_best
			prior = {d: v for d, v in prior_best(self.data.get('prior_meas')).items()
			         if v[1] in address_to_loc}
		for dst, srcs in dst_to_src_rtts.items():
			tgt = address_to_loc.get(dst)
			cands = [(s, r) for s, r in srcs if s in address_to_loc]
			if tgt is None or not cands:
				continue
			if dst in prior:
				# Starting point: the prior's lowest-RTT VM already fixes an
				# estimate (error e0).  A ping only moves the estimate if its
				# RTT beats the prior's, so the best move is the closest
				# source among those — taken only when it beats e0.
				r0, vm = prior[dst]
				e0 = get_distance(address_to_loc[vm], tgt)
				movers = [(s, r) for s, r in cands if r < r0]
				keep_rtt = r0
				if movers:
					best_src, best_rtt = min(
						movers, key=lambda sr: get_distance(address_to_loc[sr[0]], tgt))
					floor_km = get_distance(address_to_loc[best_src], tgt)
					if floor_km < e0:
						# sort key = error AFTER the ping minus error before
						# (most negative = biggest improvement first)
						primary.append((floor_km - e0, best_src, dst, best_rtt))
						keep_rtt = best_rtt
				for s, r in cands:
					if r > keep_rtt:
						harmless.append((s, dst))
				continue
			best_src, best_rtt = min(
				cands, key=lambda sr: get_distance(address_to_loc[sr[0]], tgt))
			floor_km = get_distance(address_to_loc[best_src], tgt)
			primary.append((floor_km - 10000.0 if prior else floor_km, best_src, dst, best_rtt))
			for s, r in cands:
				if s != best_src and r > best_rtt:
					harmless.append((s, dst))
		primary.sort(key=lambda x: x[0])
		self.measurement_order = [(src, dst) for _, src, dst, _ in primary]
		self.measurement_order.extend(harmless)

	def solve(self) -> None:
		pass

	def measurements(self, budget: int) -> MeasData:
		selected = self.measurement_order[:budget]

		meas_dict: MeasData = {}
		loc_loc_meas: MeasData = self.data.get('loc_loc_meas', {})
		for src, dst in selected:
			if src not in meas_dict:
				meas_dict[src] = {}
			meas_dict[src][dst] = loc_loc_meas[src][dst]

		return meas_dict
