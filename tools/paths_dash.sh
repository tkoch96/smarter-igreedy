#!/bin/bash
# Latency-model dashboards: the path inspector and the latency inspector, built from the anchor-mesh traceroutes.
#
#   tools/paths_dash.sh build            held-out predictions (cached in the data dir) + both pages -> figures/dashboards/
#   tools/paths_dash.sh fresh            delete the cached model predictions, then build (use after changing the model)
#   tools/paths_dash.sh rebuild-data     raw traceroutes -> paths.jsonl.gz -> hop locations -> fibre floors, then build
#   tools/paths_dash.sh serve [PORT]     serve figures/dashboards/ on 127.0.0.1:PORT (default 8091)
#
# Viewing a page served on a remote machine:  ssh -L 8091:127.0.0.1:8091 <host>   then  http://localhost:8091/paths.html
#
# Data that is not in git lives in internet_gmaps/traceroutes/data/ (paths.jsonl.gz, samples/, latest/, asdata/,
# ipinfo/*.mmdb, anchors.json, vm_sources.json, floor_*.npy ...) and internet_gmaps/vm_campaign/run*/ (VM pings and
# traceroutes); see internet_gmaps/traceroutes/TAIL_FINDINGS.md and internet_gmaps/vm_campaign/PILOT.md.
# Model outputs are cached in the data dir (latency_heldout_*, path_cands_*, latency_known_*, tail_cands_*, tail_hops_*):
# after a change to the model (internet_gmaps/sink_tree.py) run `fresh`, not `build`, or the pages show old predictions.
# sink_paths_v4.pkl (paths as (AS, city) nodes) is also removed by `fresh`, in case the node definition changed.
# Python packages: numpy scipy geopy reverse_geocoder maxminddb global_land_mask (pip install them into the venv PY uses).
# Timing on a laptop: build ~25 min the first time (three route guessers), ~3 min with the cache; rebuild-data ~15 min.
set -e
cd "$(dirname "$0")/.."
PY=${PY:-python3}
T=internet_gmaps/traceroutes
V=internet_gmaps/vm_campaign
case "${1:-build}" in
  rebuild-data)
    # VM pings of every hop address: runs 4-8.  VM traceroutes used as training paths: run7 (every VM to every anchor).
    PINGS=${PINGS:-run4,run5,run6,run7,run8}; VM_TRACES=${VM_TRACES:-run7}
    pings=$(echo $PINGS | sed 's#\([^,]*\)#../vm_campaign/\1/ping_min.json#g')
    traces=$(echo $VM_TRACES | sed 's#\([^,]*\)#../vm_campaign/\1#g')
    (cd $T && $PY map_hops.py data --vm-traces "$traces" \
      && cp data/paths.jsonl.gz data/paths_ipmap_only.jsonl.gz \
      && $PY relocate_hops.py data --vm-pings "$pings" \
      && $PY explain_paths.py data)
    "$0" fresh ;;
  fresh)
    rm -f $T/data/sink_paths_v4.pkl $T/data/latency_heldout_*.pkl $T/data/path_cands_*.pkl $T/data/latency_known_*.npy $T/data/tail_*.pkl
    "$0" build ;;
  build)
    (cd $T && $PY latency_dashboard.py data && $PY path_dashboard.py data && $PY tail_report.py data)
    ls -la figures/dashboards/ ;;
  serve)
    exec $PY -m http.server "${2:-8091}" --bind 127.0.0.1 --directory figures/dashboards ;;
  *) sed -n '2,22p' "$0"; exit 1 ;;
esac
