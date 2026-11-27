"""The traceroute-learned sink-tree model (internet_gmaps/sink_tree.py) as an
injectable RttModel — the drop-in for the geodesic / fiber base term.

What base_ms(vp_loc, loc) returns:

    slope x access(vp -> nearest known place)
  + M[place of vp, place of loc]
  + slope x access(nearest known place -> loc)

M is a place-by-place table built once from the fitted SinkTreeModel:
  - where traceroutes showed a route from a node at the first place into the
    tree of a node at the second, M is the learned cost of that route (slack x
    floor along the observed hops + per-node delays + per-edge terms), averaged
    over the (network, network) pairs seen;
  - everywhere else M is the model's prior, slack x fiber floor between the two
    places (geodesic at fiber speed if the atlas has no route).
M is floored at the straight-line travel time between the two places.
The model's per-path constant and per-host terms are left out: the additive
latency model on top learns per-source and per-target offsets itself.

A "place" is one of the ~1,700 located cities of the anchor-mesh traceroutes.
Points far from every place get most of their value from the access legs,
which is the geodesic model.

Build (once, ~1 min):  python sink_tree_rtt.py
"""
import os
import sys

import numpy as np

from probabilistic_helpers import RttModel, KM_PER_MS

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(HERE, 'internet_gmaps', 'traceroutes', 'data')
MATRIX_NPZ = os.path.join(DATA_DIR, 'sink_place_matrix.npz')
_TABLES: dict = {}        # per-process cache: npz path -> (xyz, lat, lon, M)


def _unit(lat, lon):
	la, lo = np.radians(lat), np.radians(lon)
	return np.stack([np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo), np.sin(la)], axis=-1)


def _gc_km(a, b):
	"""great-circle km between unit vectors (broadcast)."""
	return 6371.0 * np.arccos(np.clip(np.sum(a * b, axis=-1), -1.0, 1.0))


def build_place_matrix(data_dir=DATA_DIR, out=MATRIX_NPZ):
	sys.path.insert(0, os.path.join(HERE, 'internet_gmaps'))
	from sink_tree import SinkTreeModel, load_anchor_mesh
	P = load_anchor_mesh(data_dir)
	m = SinkTreeModel().fit(P)
	pts = np.array(P.meta['places'], dtype=float)
	n_pl, nn = len(pts), m.n_nodes
	xyz = _unit(pts[:, 0], pts[:, 1])
	F = np.asarray(P.F, dtype=float)[:n_pl, :n_pl]
	geo = _gc_km(xyz[:, None, :], xyz[None, :, :]) / KM_PER_MS
	prior = m.slack * np.where(np.isfinite(F), F, geo)
	ok = np.isfinite(m.tree_cost)
	pu = P.node_place[m.tree_key[ok] // nn]
	pd = P.node_place[m.tree_key[ok] % nn]
	tot = np.zeros((n_pl, n_pl)); cnt = np.zeros((n_pl, n_pl))
	np.add.at(tot, (pu, pd), m.tree_cost[ok]); np.add.at(cnt, (pu, pd), 1.0)
	learned = cnt > 0
	M = np.where(learned, tot / np.maximum(cnt, 1.0), prior)
	M = np.maximum(M, geo)            # never faster than light in fibre between the two places
	np.fill_diagonal(M, np.minimum(np.diag(M), np.where(np.diag(learned), np.diag(M), 0.0)))
	np.savez_compressed(out, lat=pts[:, 0], lon=pts[:, 1], M=M.astype(np.float32), learned=learned)
	d = M[learned] - prior[learned]
	print(f"sink place matrix: {n_pl} places, {int(learned.sum())} of {n_pl * n_pl} place pairs learned from "
	      f"traceroutes ({learned.mean():.1%}); learned minus prior, ms p10/50/90 "
	      f"{np.percentile(d, [10, 50, 90]).round(1)} -> {out}", flush=True)
	return out


class SinkTreeRtt(RttModel):
	"""See module docstring.  Pickles as (npz path, slope); each process
	loads the table once."""

	def __init__(self, npz=MATRIX_NPZ, slope: float = 1.3, prior_mu_ms: float = None) -> None:
		self.npz = npz
		self.slope = slope
		self.prior_mu_ms = prior_mu_ms
		self._vp: dict = {}

	def __getstate__(self):
		s = self.__dict__.copy(); s['_vp'] = {}
		return s

	@property
	def table(self):
		t = _TABLES.get(self.npz)
		if t is None:
			z = np.load(self.npz)
			t = _TABLES[self.npz] = (_unit(z['lat'], z['lon']), z['lat'], z['lon'], z['M'])
		return t

	def _snap(self, lat, lon):
		"""-> (place index, access leg ms) for points (arrays ok)."""
		xyz = self.table[0]
		u = _unit(np.asarray(lat, dtype=float), np.asarray(lon, dtype=float))
		dots = u @ xyz.T
		i = np.argmax(dots, axis=-1)
		km = 6371.0 * np.arccos(np.clip(np.take_along_axis(dots, np.expand_dims(i, -1), -1)[..., 0], -1.0, 1.0))
		return i, self.slope * km / KM_PER_MS

	def _vp_place(self, vp_loc):
		k = (float(vp_loc[0]), float(vp_loc[1]))
		v = self._vp.get(k)
		if v is None:
			i, a = self._snap(k[0], k[1])
			v = self._vp[k] = (int(i), float(a))
		return v

	def base_ms(self, vp_loc, loc) -> float:
		ps, a_s = self._vp_place(vp_loc)
		pd, a_d = self._snap(loc[0], loc[1])
		return float(a_s + self.table[3][ps, int(pd)] + a_d)

	def base_ms_rows(self, vp_locs, loc) -> list[float]:
		pd, a_d = self._snap(loc[0], loc[1]); pd = int(pd); M = self.table[3]
		return [a_s + float(M[ps, pd]) + float(a_d) for ps, a_s in map(self._vp_place, vp_locs)]

	def base_ms_many(self, vp_loc, locs) -> list[float]:
		if not len(locs):
			return []
		ps, a_s = self._vp_place(vp_loc)
		L = np.asarray(locs, dtype=float)
		pd, a_d = self._snap(L[:, 0], L[:, 1])
		return list(a_s + self.table[3][ps, pd] + a_d)

	def base_ms_grid(self, vp_loc, lats, lons):
		ps, a_s = self._vp_place(vp_loc)
		pd, a_d = self._snap(np.ravel(lats), np.ravel(lons))
		return (a_s + self.table[3][ps, pd] + a_d).reshape(np.shape(lats))


if __name__ == '__main__':
	build_place_matrix()
