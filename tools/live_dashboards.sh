#!/bin/sh
# Run ON the dashboard host (the workstation), from the repo: rebuild the run inspector pages and the index
# every $1 seconds (default 120) straight into the served folder, so a run can be inspected while it is going
# (pages for live runs are assembled from cache/progress/). Pages only rebuild when their inputs changed.
#   tmux new-session -d -s geo_dash 'cd ~/smarter-igreedy && tools/live_dashboards.sh'
cd "$(dirname "$0")/.."
OUT=${GEODASH_PAGES:-$HOME/geodash/pages}
while :; do
  ${PYTHON:-$HOME/venv312/bin/python} geoloc_dashboard.py "$OUT" >> logs/live_dashboards.log 2>&1
  sleep "${1:-120}"
done
