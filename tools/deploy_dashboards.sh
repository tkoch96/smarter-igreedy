#!/bin/sh
# Rebuild the run inspector pages + the all-runs index (figures/dashboards/) and publish them to the dashboard host.
# Host and key come from tools/dash_host.txt (gitignored), one line:  user@host /path/to/ssh_key
# The host serves ~/geodash/pages/ with internet_gmaps/vm_campaign/serve_dash.py (login + unguessable path).
set -e
cd "$(dirname "$0")/.."
${PYTHON:-$HOME/Documents/venv312/bin/python} geoloc_dashboard.py
read HOST KEY < tools/dash_host.txt
rsync -az --delete -e "ssh -i $KEY -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR" figures/dashboards/ "$HOST:geodash/pages/"
echo "published $(ls figures/dashboards/*.html | wc -l | tr -d ' ') pages to $HOST"
