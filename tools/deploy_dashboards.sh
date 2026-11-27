#!/bin/sh
# Rebuild the run inspector pages + the all-runs index on the dashboard host, now.
# The host (tools/dash_host.txt, gitignored, one line:  user@host /path/to/ssh_key) holds the run records in its
# repo cache and serves ~/geodash/pages/ with internet_gmaps/vm_campaign/serve_dash.py; it also rebuilds on its
# own every two minutes (tools/live_dashboards.sh), so this is only for "right now".
set -e
cd "$(dirname "$0")/.."
read HOST KEY < tools/dash_host.txt
ssh -i "$KEY" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR "$HOST" \
  'cd ~/smarter-igreedy && ~/venv312/bin/python geoloc_dashboard.py ~/geodash/pages 2>&1 | tail -3'
