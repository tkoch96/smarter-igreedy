"""Traceroute corrections for the fiber model, from the sink-tree model.

There is ONE latency model (probabilistic_helpers.FiberFloorRtt: fiber floor,
fiber snapping).  This module only builds the table of what traceroutes add
to it; FiberFloorRtt(corrections=MATRIX_NPZ) applies it:

    base(vp, x) = max(slope x floor(vp, x) + delta[place(vp), place(x)], floor(vp, x))

delta[p, q] = the cost the fitted SinkTreeModel (internet_gmaps/sink_tree.py)
learned for routes from a node at place p into the tree of a node at place q
(slack x floor along the observed hops + per-node delays + per-edge terms,
averaged over the (network, network) pairs seen), MINUS the model's own prior
for that pair (slack x fiber floor between the two places).  Zero where no
route was observed.  The model's per-path constant and per-host terms are left
out: the additive latency model on top learns per-source and per-target
offsets itself.

A "place" is one of the ~1,700 located cities of the anchor-mesh traceroutes.

Until 2026-11-27 this file held SinkTreeRtt, a standalone RttModel with
straight-line access legs and no fiber snapping.  It is gone on purpose: a
second latency model is how runs ended up without the fiber method.

Build (once, ~1 min):  python sink_tree_rtt.py
"""
import os
import sys

import numpy as np

from probabilistic_helpers import KM_PER_MS

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(HERE, 'internet_gmaps', 'traceroutes', 'data')
MATRIX_NPZ = os.path.join(DATA_DIR, 'sink_place_matrix.npz')


def build_place_matrix(data_dir=DATA_DIR, out=MATRIX_NPZ):
	sys.path.insert(0, os.path.join(HERE, 'internet_gmaps'))
	from sink_tree import SinkTreeModel, load_anchor_mesh
	P = load_anchor_mesh(data_dir)
	m = SinkTreeModel().fit(P)
	pts = np.array(P.meta['places'], dtype=float)
	n_pl, nn = len(pts), m.n_nodes
	la, lo = np.radians(pts[:, 0]), np.radians(pts[:, 1])
	xyz = np.stack([np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo), np.sin(la)], axis=-1)
	F = np.asarray(P.F, dtype=float)[:n_pl, :n_pl]
	geo = 6371.0 * np.arccos(np.clip(xyz @ xyz.T, -1.0, 1.0)) / KM_PER_MS
	prior = m.slack * np.where(np.isfinite(F), F, geo)
	ok = np.isfinite(m.tree_cost)
	pu = P.node_place[m.tree_key[ok] // nn]
	pd = P.node_place[m.tree_key[ok] % nn]
	tot = np.zeros((n_pl, n_pl)); cnt = np.zeros((n_pl, n_pl))
	np.add.at(tot, (pu, pd), m.tree_cost[ok]); np.add.at(cnt, (pu, pd), 1.0)
	learned = cnt > 0
	delta = np.where(learned, tot / np.maximum(cnt, 1.0) - prior, 0.0)
	np.savez_compressed(out, lat=pts[:, 0], lon=pts[:, 1], delta=delta.astype(np.float32),
	                    learned=learned, slack=m.slack)
	d = delta[learned]
	print(f"traceroute corrections: {n_pl} places, {int(learned.sum())} of {n_pl * n_pl} place pairs learned "
	      f"({learned.mean():.1%}); correction ms p10/50/90 {np.percentile(d, [10, 50, 90]).round(1)}, "
	      f"|correction| > 5 ms for {np.mean(np.abs(d) > 5):.0%} of learned pairs -> {out}", flush=True)
	return out


if __name__ == '__main__':
	build_place_matrix()
