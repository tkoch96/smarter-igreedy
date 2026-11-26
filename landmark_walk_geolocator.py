# ============================================================================
# EXPERIMENT & ANALYSIS POLICY (2026-07-17): every experiment runs through
# assess_geolocators.py — arms differ ONLY via the self.geolocators list.
# ============================================================================
import numpy as np
from typing import Any, Optional

from vm_prior import prior_best

TargetData = dict[str, Any]
MeasData = dict[str, dict[str, list[float]]]


def _unit(lat, lon):
	la, lo = np.radians(lat), np.radians(lon)
	return np.stack([np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo), np.sin(la)], axis=-1)


class LandmarkWalk_Geolocator:
	"""The "sensible state of the art" baseline: no latency model, walk
	toward the closest landmark found so far.

	Every ping: pick a target, take the vantage point (cloud VM from the
	prior, or probe pinged earlier) with the lowest RTT to it so far, and
	ping from the unused probe nearest that vantage point's location.  The
	estimate is the location of the lowest-RTT vantage point (the harness's
	nearest_neighbor converter).

	target_choice:
	  'uncertain' — each batch of `batch` pings goes to the `batch` targets
	                with the largest lowest-RTT-so-far (the radius of what
	                is known about them), one ping each.  A target whose
	                last `patience` pings all failed to lower its best RTT
	                is parked until every other target is parked too, so a
	                few genuinely remote targets cannot absorb the budget.
	  'random'    — a uniformly random target each ping.
	Targets with nothing measured yet (no prior) are the most uncertain and
	start from a random probe."""

	def __init__(self, name: str = 'landmark_walk', use_prior: bool = True,
	             target_choice: str = 'uncertain', batch: int = 10,
	             patience: int = 3, seed: int = 31415) -> None:
		self.name = name
		self.use_prior = use_prior
		self.target_choice = target_choice
		self.batch = batch
		self.patience = patience
		self.seed = seed
		self.data: Optional[TargetData] = None

	def set_data(self, data: TargetData) -> None:
		self.data = data

	def solve(self) -> None:
		addr = self.data['address_to_loc']
		m = self.data['loc_loc_meas']
		self.rng = np.random.default_rng(self.seed)
		srcs_of: dict[str, list[str]] = {}
		for s, dsts in m.items():
			if s not in addr:
				continue
			for t, r in dsts.items():
				if r:
					srcs_of.setdefault(t, []).append(s)
		self.targets = sorted(srcs_of)
		self.srcs = {t: sorted(ss) for t, ss in srcs_of.items()}
		self.src_xyz = {t: _unit(np.array([addr[s][0] for s in ss]),
		                         np.array([addr[s][1] for s in ss]))
		                for t, ss in self.srcs.items()}
		self.unused = {t: np.ones(len(ss), bool) for t, ss in self.srcs.items()}
		# best[t] = (lowest rtt so far, location of the vantage point that saw it)
		self.best: dict[str, tuple[float, tuple]] = {}
		self.best_key: dict[str, str] = {}
		# one row per ping: why this probe (which landmark it walked from)
		self.ping_log: list[dict] = []
		if self.use_prior:
			for t, (r, vm) in prior_best(self.data.get('prior_meas')).items():
				if t in srcs_of and vm in addr:
					self.best[t] = (r, addr[vm])
					self.best_key[t] = vm
		self.stale = {t: 0 for t in self.targets}
		self.history: list[tuple[str, str]] = []

	def _ping(self, t: str) -> bool:
		free = np.flatnonzero(self.unused[t])
		if free.size == 0:
			return False
		if t in self.best:
			anchor = _unit(np.array(self.best[t][1][0]), np.array(self.best[t][1][1]))
			i = free[int(np.argmax(self.src_xyz[t][free] @ anchor))]   # nearest = largest dot product
		else:
			i = free[int(self.rng.integers(free.size))]
		self.unused[t][i] = False
		s = self.srcs[t][i]
		r = min(self.data['loc_loc_meas'][s][t])
		self.ping_log.append({'anchor': self.best_key.get(t),
		                      'best_rtt_before': self.best[t][0] if t in self.best else None,
		                      'moved': t not in self.best or r < self.best[t][0]})
		if t not in self.best or r < self.best[t][0]:
			self.best[t] = (r, self.data['address_to_loc'][s])
			self.best_key[t] = s
			self.stale[t] = 0
		else:
			self.stale[t] += 1
		self.history.append((s, t))
		return True

	def _live(self) -> list[str]:
		return [t for t in self.targets if self.unused[t].any()]

	def measurements(self, budget: int) -> MeasData:
		while len(self.history) < budget:
			live = self._live()
			if not live:
				break
			if self.target_choice == 'random':
				self._ping(live[int(self.rng.integers(len(live)))])
				continue
			active = [t for t in live if self.stale[t] < self.patience]
			if not active:                       # everyone parked: un-park and go again
				for t in live:
					self.stale[t] = 0
				active = live
			active.sort(key=lambda t: -self.best[t][0] if t in self.best else -float('inf'))
			for t in active[:min(self.batch, budget - len(self.history))]:
				self._ping(t)

		out: MeasData = {}
		m = self.data['loc_loc_meas']
		for s, t in self.history[:budget]:
			out.setdefault(s, {})[t] = m[s][t]
		return out
