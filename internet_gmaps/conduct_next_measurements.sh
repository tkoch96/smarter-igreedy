#!/usr/bin/env bash
#
# One campaign day, end to end: pick candidates -> submit -> wait -> pull
# -> report. Safe to run from cron or by hand; refuses to run twice at once.
#
#   ./conduct_next_measurements.sh
#   DRY_RUN=1 ./conduct_next_measurements.sh          # plan only, no submits
#   PULL_WAIT_S=1800 ./conduct_next_measurements.sh   # shorter results wait
#   RESWEEP=1 ./conduct_next_measurements.sh          # + recover late results
#
# Knobs (all optional):
#   BUDGET_CREDITS   credit ceiling for the day        (default 300000)
#   REMEASURE_PAIRS  pair budget for re-measures, 0=off (default 15000)
#   PULL_WAIT_S      seconds to wait before pulling    (default 2700 = 45m)
#   RESWEEP          1 = re-fetch old measurements with failed pairs (slow)
#   DRY_RUN          1 = plan only; skips wait, pull and report
#   MIN_INTERVAL_H   skip if a run submitted less than N hours ago (0=off)
#   FORCE            1 = ignore MIN_INTERVAL_H
#   PY               python interpreter to use
#
# Cadences longer than a day: cron has no expression for "every 36h", so
# tick hourly and let MIN_INTERVAL_H decide, e.g.
#   0 * * * * MIN_INTERVAL_H=36 /path/conduct_next_measurements.sh >> log 2>&1
#
# The binding constraint is RIPE's 100k results per ROLLING 24h window;
# daily.py computes the remaining headroom itself and simply schedules
# less when the window is partly spent, so running this too early is
# harmless. Probe inventory (24h) and the anycast census (weekly) refresh
# themselves on age inside daily.py — nothing to do here.

set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")" || exit 1
REPO=$PWD
DATA=$REPO/mesh_campaign/data
DB=$DATA/state.sqlite

BUDGET_CREDITS=${BUDGET_CREDITS:-300000}
REMEASURE_PAIRS=${REMEASURE_PAIRS:-15000}
PULL_WAIT_S=${PULL_WAIT_S:-2700}
RESWEEP=${RESWEEP:-0}
DRY_RUN=${DRY_RUN:-0}
MIN_INTERVAL_H=${MIN_INTERVAL_H:-0}
FORCE=${FORCE:-0}

# interpreter: explicit override, then the project venv, then whatever python3 is
if [ -z "${PY:-}" ]; then
    if [ -x "$HOME/Documents/venv312/bin/python" ]; then
        PY=$HOME/Documents/venv312/bin/python
    else
        PY=$(command -v python3)
    fi
fi

LOG=$DATA/daily_$(date +%Y%m%d).log
LOCK=$DATA/.campaign.lock

log() { printf '%s  %s\n' "$(date '+%H:%M:%S')" "$*" | tee -a "$LOG"; }
die() { log "ABORT: $*"; exit 1; }

mkdir -p "$DATA" || die "cannot write $DATA"

# --- single-instance guard: two submit loops would race the results limit
if ! mkdir "$LOCK" 2>/dev/null; then
    holder=$(cat "$LOCK/pid" 2>/dev/null || echo "?")
    if [ "$holder" != "?" ] && kill -0 "$holder" 2>/dev/null; then
        die "another run is active (pid $holder). Wait, or kill it first."
    fi
    log "clearing stale lock from pid $holder"
    rm -rf "$LOCK" && mkdir "$LOCK" || die "cannot claim lock $LOCK"
fi
echo $$ > "$LOCK/pid"

CAFFEINATE_PID=""
cleanup() {
    [ -n "$CAFFEINATE_PID" ] && kill "$CAFFEINATE_PID" 2>/dev/null
    rm -rf "$LOCK"
}
trap cleanup EXIT INT TERM

# --- preflight
[ -x "$PY" ] || die "no python interpreter (set PY=/path/to/python)"
"$PY" -c "import requests" 2>/dev/null || die "$PY lacks 'requests'"
[ -n "${RIPE_ATLAS_KEY:-}" ] || [ -f "$HOME/.ripe_atlas_key" ] \
    || die "no Atlas API key (\$RIPE_ATLAS_KEY or ~/.ripe_atlas_key)"

avail_kb=$(df -k "$DATA" | awk 'NR==2 {print $4}')
if [ "${avail_kb:-0}" -lt 2097152 ]; then
    log "WARNING: only $((avail_kb / 1024)) MB free on the data volume"
fi

# --- cadence guard. cron cannot express intervals that aren't whole days,
# so a >24h cadence is done by ticking often and returning early here.
# Measured from the last SUBMISSION, so a run that failed before
# submitting anything retries at the next tick instead of waiting it out.
if [ "$MIN_INTERVAL_H" != "0" ] && [ "$FORCE" != "1" ]; then
    since_h=$("$PY" - "$DB" <<'EOF' 2>/dev/null || echo 9999
import sqlite3, sys, time
try:
    db = sqlite3.connect(sys.argv[1])
    last = db.execute("SELECT MAX(created) FROM measurements").fetchone()[0]
    print(f"{(time.time() - last) / 3600:.1f}" if last else "9999")
except Exception:
    print("9999")
EOF
)
    if awk -v a="$since_h" -v b="$MIN_INTERVAL_H" 'BEGIN {exit !(a < b)}'; then
        log "last submission ${since_h}h ago (< ${MIN_INTERVAL_H}h cadence) — nothing to do"
        exit 0
    fi
    log "last submission ${since_h}h ago (>= ${MIN_INTERVAL_H}h cadence) — proceeding"
fi

# Keep the Mac awake for the submit+wait+pull cycle (no-op elsewhere).
# -s as well as -i: two runs were lost when the machine slept during the
# 45-minute wait, stranding a whole window's measurements unpulled. -s
# only binds on AC power and a lid close still sleeps, so this narrows
# the window rather than closing it — the real fix is a cron entry, which
# re-runs on the next tick and pulls whatever was stranded.
if command -v caffeinate >/dev/null 2>&1; then
    caffeinate -is -w $$ & CAFFEINATE_PID=$!
fi

open_measurements() {
    "$PY" - "$DB" <<'EOF' 2>/dev/null || echo 0
import sqlite3, sys
try:
    db = sqlite3.connect(sys.argv[1])
    print(db.execute("SELECT COUNT(*) FROM measurements WHERE done=0").fetchone()[0])
except Exception:
    print(0)
EOF
}

log "=== campaign day starting (budget ${BUDGET_CREDITS} credits, "\
"remeasure ${REMEASURE_PAIRS} pairs, python $PY)"

# --- phase 1: pull anything outstanding, then pick candidates and submit.
# daily.py does both: it drains open measurements first, so a previous
# day that died before pulling is recovered here automatically.
SUBMIT_ARGS=(--budget-credits "$BUDGET_CREDITS" --remeasure-pairs "$REMEASURE_PAIRS")
[ "$DRY_RUN" = "1" ] && SUBMIT_ARGS+=(--dry-run)

log "--- submit phase"
"$PY" -m mesh_campaign.daily "${SUBMIT_ARGS[@]}" 2>&1 | tee -a "$LOG"
submit_rc=${PIPESTATUS[0]}
[ "$submit_rc" -ne 0 ] && log "WARNING: submit phase exited $submit_rc"

if [ "$DRY_RUN" = "1" ]; then
    log "dry run: stopping before wait/pull"
    exit 0
fi

# --- phase 2: wait for one-off pings to finish, unless nothing is in flight
inflight=$(open_measurements)
if [ "${inflight:-0}" -eq 0 ]; then
    log "nothing in flight (no headroom, or all results already in) — skipping wait"
else
    log "--- waiting ${PULL_WAIT_S}s for $inflight measurements to complete"
    sleep "$PULL_WAIT_S"

    log "--- pull phase"
    "$PY" -m mesh_campaign.daily --budget-credits 0 2>&1 | tee -a "$LOG"
    pull_rc=${PIPESTATUS[0]}
    [ "$pull_rc" -ne 0 ] && log "WARNING: pull phase exited $pull_rc"

    still=$(open_measurements)
    [ "${still:-0}" -gt 0 ] && log "note: $still measurements still open; the next "\
"run pulls them (slow probes upload late)"
fi

# --- phase 3: optional recovery of late results on OLD measurements
if [ "$RESWEEP" = "1" ]; then
    log "--- resweep (re-fetching closed measurements with failed pairs)"
    "$PY" - <<'EOF' 2>&1 | tee -a "$LOG"
from mesh_campaign.inventory import fetch_inventory
from mesh_campaign.results import resweep_closed_measurements
from mesh_campaign.state import CampaignState
by_id = {p["id"]: p for p in fetch_inventory(verbose=False)}
resweep_closed_measurements(CampaignState(), by_id)
EOF
fi

# --- phase 4: what the day bought
log "--- report"
"$PY" -m mesh_campaign.day_report --hours 12 2>&1 | tee -a "$LOG"

log "=== campaign day complete (log: $LOG)"
