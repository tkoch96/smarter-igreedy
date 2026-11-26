"""Post-run report: what a campaign day actually bought.

    python -m mesh_campaign.day_report            # last 12h of measurements
    python -m mesh_campaign.day_report --hours 24

Four questions, in the order they matter:
  1. did the pings land (ok/failed, per tier)
  2. did the re-measured pairs corroborate (the floor-quality objective)
  3. how much (country,ASN) coverage did the day add
  4. how dense are the per-destination columns (the full-mesh objective)
"""

import argparse
import statistics
import time
from collections import defaultdict

from .inventory import fetch_inventory
from .state import REMEASURE_GAP_MS, CampaignState


def _pct(x, base):
    return f"{x:,} ({100 * x / base:.1f}%)" if base else f"{x:,} (n/a)"


def run_summary(state, cutoff):
    rows = dict(
        state.db.execute(
            "SELECT kind, COUNT(*) FROM measurements WHERE created > ? GROUP BY kind",
            (cutoff,),
        )
    )
    pairs = dict(
        state.db.execute(
            "SELECT kind, COALESCE(SUM(n_src), 0) FROM measurements "
            "WHERE created > ? GROUP BY kind",
            (cutoff,),
        )
    )
    print("== measurements submitted")
    for kind in sorted(rows):
        print(f"   {kind}: {rows[kind]} measurements, {pairs.get(kind, 0):,} pairs")
    if not rows:
        print("   none in window")
    open_n = state.db.execute(
        "SELECT COUNT(*) FROM measurements WHERE done=0"
    ).fetchone()[0]
    if open_n:
        print(f"   {open_n} still open (results not yet pulled)")


def coverage_outcome(state, cutoff):
    print("== pair outcomes (coverage tier)")
    counts = dict(
        state.db.execute(
            "SELECT p.status, COUNT(*) FROM pairs p JOIN measurements m "
            "ON p.msm_id = m.msm_id WHERE m.created > ? AND m.kind='coverage' "
            "GROUP BY p.status",
            (cutoff,),
        )
    )
    ok, failed = counts.get("ok", 0), counts.get("failed", 0)
    print(f"   {_pct(ok, ok + failed)} ok, {failed:,} failed")
    cum = dict(state.db.execute("SELECT status, COUNT(*) FROM pairs GROUP BY status"))
    print(f"   cumulative: {cum.get('ok', 0):,} ok, {cum.get('failed', 0):,} failed")


def remeasure_outcome(state, cutoff):
    """Compare each re-measured pair's newest observation against its
    previous one: did the extra packets corroborate the floor, and did the
    floor move?"""
    print("== re-measure tier")
    re_msms = {
        m
        for (m,) in state.db.execute(
            "SELECT msm_id FROM measurements WHERE kind='remeasure' AND created > ?",
            (cutoff,),
        )
    }
    scheduled = state.db.execute(
        "SELECT COALESCE(SUM(n_src), 0) FROM measurements "
        "WHERE kind='remeasure' AND created > ?",
        (cutoff,),
    ).fetchone()[0]
    if not re_msms:
        print("   none in window")
        return

    hist = defaultdict(list)
    for s, d, mn, r2, m, ts in state.db.execute(
        "SELECT src, dst, min_rtt, rtt2, msm_id, ts FROM pair_history"
    ):
        hist[(s, d)].append((ts, mn, r2, m))

    answered = corroborated = up = down = 0
    deltas = []
    for rows in hist.values():
        rows.sort()
        ts, mn, r2, msm = rows[-1]
        if msm not in re_msms or len(rows) < 2:
            continue
        answered += 1
        if r2 is not None and r2 - mn <= REMEASURE_GAP_MS:
            corroborated += 1
        delta = mn - rows[-2][1]
        deltas.append(delta)
        if delta > 5:
            up += 1
        elif delta < -5:
            down += 1

    print(f"   answered: {_pct(answered, scheduled)} of {scheduled:,} scheduled")
    print(f"   corroborated now: {_pct(corroborated, answered)}")
    if deltas:
        deltas.sort()
        q = lambda p: deltas[int(p * (len(deltas) - 1))]
        print(f"   floor delta vs previous: p25={q(.25):.2f} p50={q(.5):.2f} "
              f"p75={q(.75):.2f} ms")
        print(f"   floor improved >5ms: {_pct(down, answered)}; "
              f"rose >5ms (old low suspect): {_pct(up, answered)}")
    print(f"   queue remaining: {len(state.remeasure_candidates()):,} pairs")


def floor_health(state):
    """Share of campaign-measured ok pairs whose latest observation has a
    corroborated floor — the re-measure feature's cumulative scoreboard."""
    latest = {}
    for s, d, mn, r2, _m, ts in state.db.execute(
        "SELECT src, dst, min_rtt, rtt2, msm_id, ts FROM pair_history"
    ):
        cur = latest.get((s, d))
        if cur is None or ts > cur[0]:
            latest[(s, d)] = (ts, mn, r2)
    ok = {(s, d) for s, d, _ in state.results("ok")}
    good = total = 0
    for key, (_ts, mn, r2) in latest.items():
        if key not in ok:
            continue
        total += 1
        if r2 is not None and r2 - mn <= REMEASURE_GAP_MS:
            good += 1
    print("== floor quality (campaign-measured pairs)")
    print(f"   corroborated: {_pct(good, total)} of {total:,} with packet history")


def group_coverage(state, probes):
    grp = {p["id"]: (p["cc"], p["asn"]) for p in probes}
    n = len({g for g in grp.values()})
    total = n * (n + 1) // 2
    covered = set()
    for src, dst in state.db.execute("SELECT src, dst FROM pairs WHERE status='ok'"):
        gs, gd = grp.get(src), grp.get(dst)
        if gs and gd:
            covered.add(frozenset((gs, gd)) if gs != gd else frozenset((gs,)))
    print("== (country, ASN) group-pair coverage")
    print(f"   {len(covered):,} / {total:,} ({100 * len(covered) / max(total, 1):.2f}%) "
          f"over {n:,} groups")


def column_density(state):
    """Per-destination column sizes: a 'full mesh' destination is one
    reachable from every source, so column growth is the direct measure."""
    cols = [c for (c,) in state.db.execute(
        "SELECT COUNT(*) FROM pairs WHERE status='ok' GROUP BY dst"
    )]
    if not cols:
        return
    cols.sort(reverse=True)
    print("== destination column density (full-mesh objective)")
    print(f"   {len(cols):,} destinations measured; median {statistics.median(cols):.0f} "
          f"sources, max {cols[0]:,}")
    for t in (500, 1000, 2000, 5000):
        print(f"   columns >= {t:,} sources: {sum(1 for c in cols if c >= t):,}")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--hours", type=float, default=12.0,
                    help="window of measurements to report on (default 12)")
    args = ap.parse_args()
    cutoff = time.time() - args.hours * 3600

    state = CampaignState()
    probes = fetch_inventory(verbose=False)
    print(f"=== mesh campaign report — last {args.hours:g}h "
          f"({time.strftime('%Y-%m-%d %H:%M %Z')})\n")
    run_summary(state, cutoff)
    coverage_outcome(state, cutoff)
    remeasure_outcome(state, cutoff)
    floor_health(state)
    group_coverage(state, probes)
    column_density(state)


if __name__ == "__main__":
    main()
