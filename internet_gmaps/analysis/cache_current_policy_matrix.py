"""Ensure the CURRENT policy's floor matrix is cached for TODAY's mesh.

Guard for the mesh-drift gotcha (HANDOFF_atlas_policy_v38 GOTCHA 2): the
campaign export fetches the live RIPE inventory, so the mesh can drift
even DURING the ~70-min policy suite — leaving the suite's cached
DEFAULT_POLICY matrix keyed to a mesh the later analysis scripts no
longer see. This recomputes only the current-policy matrix under the
fresh key (~6 min) instead of rerunning the whole suite. No-op when the
cache is already current.

How to run (from internet_gmaps/):
    ~/Documents/venv312/bin/python analysis/cache_current_policy_matrix.py
"""
import hashlib
import os
import sys
from pathlib import Path


def main():
    sys.path.insert(0, os.getcwd())
    sys.path.insert(0, os.path.join(os.getcwd(), "tests"))
    import numpy as np
    from test_mesh_validation import MeshEval
    from test_transit_analysis import TransitAnalysis
    from transit_policy import (
        DEFAULT_POLICY,
        OPEN_POLICY,
        policy_floor_matrix_parallel,
    )

    ev = MeshEval()
    key = f"{DEFAULT_POLICY.name}|{len(ev.locs)}|{len(ev.meas)}|{ev.graph.n_edges}"
    h = hashlib.md5(key.encode()).hexdigest()[:12]
    path = Path("data/cache") / f"floors_{DEFAULT_POLICY.name}_{h}.npy"
    if path.exists():
        print(f"already cached for today's mesh: {path}")
        return
    ana = TransitAnalysis(ev, policy=OPEN_POLICY)
    mat = policy_floor_matrix_parallel(
        ev.graph, ana.node_cc, ev.lat, ev.lon, ana.loc_cc, DEFAULT_POLICY
    )
    np.save(path, mat)
    print(f"saved {path}  (key {key})")


if __name__ == "__main__":  # required: parallel routing spawns re-import main
    main()
