#!/usr/bin/env bash
# Full model + figure refresh after new mesh measurements.
#
# Reruns every validation suite against the current mesh (daily dumps +
# campaign db, merged by mesh_data.py) and regenerates all 13 regenerable
# figures in figures/. The policy suite recomputes ~10 stage floor
# matrices whenever the mesh has changed (cache keys include mesh size),
# so a fresh-measurement run takes ~1.5-2 h wall clock; a same-mesh rerun
# is minutes. Output tees to data/update_model_<timestamp>.log.
#
#   ./update_model_with_new_measurements.sh
#
# Python override: PY=/path/to/python ./update_model_with_new_measurements.sh
# (mesh_campaign_day1_cdf.pdf is a historical one-off with no generator.)

set -euo pipefail
cd "$(dirname "$0")"
PY="${PY:-$HOME/Documents/venv312/bin/python}"
LOG="data/update_model_$(date +%Y%m%d_%H%M%S).log"
mkdir -p data
exec > >(tee "$LOG") 2>&1
T0=$(date +%s)

stage() { echo; echo "=== [$(date +%H:%M:%S)] $* ==="; }

stage "mesh state (campaign db)"
sqlite3 mesh_campaign/data/state.sqlite \
  "SELECT status, COUNT(*) FROM pairs GROUP BY status;"

stage "fast unit tests"
"$PY" -m pytest tests/test_transit_policy.py tests/test_policy_floor_estimator.py \
  tests/test_floor_query.py tests/test_geo.py tests/test_fiber_graph.py -q

stage "mesh validation suite (figures: mesh_validation_cdfs, _per_probe, mesh_case_studies)"
"$PY" -m pytest tests/test_mesh_validation.py -s -q

stage "policy validation suite (figure: policy_validation) — recomputes stage floor matrices; ~1-1.5 h on a changed mesh"
"$PY" -m pytest tests/test_policy_validation.py -s -q

stage "transit analysis suite (figures: transit_country_residuals, cable_residual_offenders, cable_usage_map, cable_fix_impact, transit_residual_map)"
"$PY" -m pytest tests/test_transit_analysis.py -s -q

stage "drift guard: current-policy matrix for the live mesh (GOTCHA 2)"
"$PY" analysis/cache_current_policy_matrix.py

stage "figure: noise_audit"
"$PY" analysis/noisy_probe_figure.py

stage "figure: mesh_validation_cdfs_per_probe_policy"
"$PY" analysis/per_probe_policy_figure.py

stage "figure: cable_penalty_vs_deletion (~10 min: one extra floor matrix)"
"$PY" analysis/penalty_vs_deletion.py

stage "figure: mesh_campaign_coverage"
"$PY" -c "from mesh_campaign.report import simulate_coverage; simulate_coverage()"

stage "done — figures/"
ls -lt figures/
echo "total elapsed: $(( ($(date +%s) - T0) / 60 )) min (log: $LOG)"
