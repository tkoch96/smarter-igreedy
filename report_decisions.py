# ============================================================================
# EXPERIMENT & ANALYSIS POLICY (2026-07-17): every experiment runs through
# assess_geolocators.py; analysis goes through geoloc_analysis.  This script
# is the sanctioned NARRATIVE reporter (user spec 2026-07-18): a thin CLI
# shell over geoloc_analysis's shared loaders — it must not reimplement
# loading or metric definitions.
# ============================================================================
"""Narrative decision report for one simulation: where budget was WASTED
and what VALUE was left on the table — the Kansas City / Cork / Wellington
style stories, generated on demand.

Usage:
  python report_decisions.py --uid gm_small [--strategy S] [-n 3]
  python report_decisions.py --run cache/geolocator_run_X.pkl \
      --world cache/world_Y.pkl [--audit cache/audit_Z.pkl]

--uid U resolves run=cache/geolocator_run_*U.pkl and audit=cache/audit_U.pkl
when they exist; the world snapshot is taken from --world or $GEOLOC_WORLD
(it cannot be derived from the run record — worlds are tagged separately).

Sections:
  1. run summary (final errors per arm, oracle floor context)
  2. WASTED BUDGET — targets that soaked exploit pings on big promises
     with ~zero true movement: full measurement story, places, promises
  3. LEFT ON THE TABLE — top ignored-golden candidates (audit sidecar):
     the specific available ping that would have moved a target by
     thousands of km while the auction scored it ~0
  4. WASTE-WHILE-VALUE-WAITS — per audited checkpoint, the juxtaposition
"""
import argparse
import glob
import os
import pickle
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from geoloc_analysis import (load_run, true_gain_rows, quadrants,
                             SILENT_EXP_KM, SILENT_GAIN_KM,
                             EMPTY_EXP_KM, EMPTY_GAIN_KM)
from utils import get_distance


def place(addr, a):
    import reverse_geocoder as rgc
    r = rgc.search([tuple(map(float, addr[a] if isinstance(a, str)
                              else a))], mode=1, verbose=False)[0]
    return f"{r['name']}, {r['cc']}"


def resolve(args):
    run_fn, audit_fn = args.run, args.audit
    if args.uid:
        if not run_fn:
            hits = sorted(glob.glob(f'cache/geolocator_run_*{args.uid}*.pkl'))
            if len(hits) != 1:
                raise SystemExit(f"--uid {args.uid}: expected exactly one "
                                 f"run pickle, found {hits}")
            run_fn = hits[0]
        if not audit_fn:
            cand = f'cache/audit_{args.uid}.pkl'
            # serial runs write the base file; parallel-arm runs write
            # per-arm sidecars <base>.<arm>.pkl (merged by load_audit)
            audit_fn = cand if (os.path.exists(cand) or
                                glob.glob(f'cache/audit_{args.uid}.*.pkl')
                                ) else None
    world_fn = args.world or os.environ.get('GEOLOC_WORLD')
    if not run_fn or not world_fn:
        raise SystemExit("need --run/--uid and --world (or $GEOLOC_WORLD)")
    return run_fn, world_fn, audit_fn


def target_story(addr, rows, upto=None, mark=None):
    """One line per measurement of a target: place, distance, ms, model
    prediction."""
    out = []
    for h in rows:
        if upto is not None and h['ping_num'] > upto:
            break
        vp = h['src']
        pred = (f", model predicted {h['model_pred_rtt']:.1f} ms"
                if h.get('model_pred_rtt') is not None else '')
        tag = '  <== THIS PING' if mark is not None \
            and h['ping_num'] == mark else ''
        out.append(f"    #{h['ping_num']:6d} from {vp} ({place(addr, vp)}, "
                   f"{get_distance(addr[vp], addr[h['target']]):6.0f} km "
                   f"from truth): {h['actual_rtt']:6.1f} ms{pred}{tag}")
    return out


# ---------------------------------------------------------------------------
# Case-study map figures (user spec 2026-07-19): one world-map PNG per top
# waste / left-on-the-table case — target truth, believed location (or
# final-error ring when the run record carries only errors), every
# measurement VP colored by how far the reading overshot the model's
# prediction, and the ignored golden ping where applicable.  Written to a
# per-run directory: logs/<uid>/decisions/.
# ---------------------------------------------------------------------------

_BACKDROP = None
_COAST = None


def _coastlines():
    """(LAT, LON, land-bool) grids for continent fill + coastline contour
    (global_land_mask, 0.15 deg).  Returns None if the package is absent —
    the figures then fall back to the fiber-network backdrop alone."""
    global _COAST
    if _COAST is None:
        try:
            from global_land_mask import globe
            lat = np.arange(-60, 84.01, 0.15)
            lon = np.arange(-180, 180.0, 0.15)
            LO, LA = np.meshgrid(lon, lat)
            _COAST = (LA, LO, globe.is_land(LA, LO))
        except ImportError:
            _COAST = False
    return _COAST


def _backdrop():
    """Fiber-atlas graph nodes + edge segments — the world outline.  The
    edges trace continents and coastlines far more solidly than the node
    dust alone.  Returns (node_lat, node_lon, segments) where segments is
    a list of ((lon1, lat1), (lon2, lat2)) pairs."""
    global _BACKDROP
    if _BACKDROP is None:
        here = os.path.dirname(os.path.abspath(__file__))
        hits = sorted(glob.glob(os.path.join(here, 'internet_gmaps', 'data',
                                             'graph_*.npz')))
        if hits:
            z = np.load(hits[-1])
            la, lo = z['node_lat'], z['node_lon']
            segs = []
            if 'edge_src' in z:
                s, d = z['edge_src'], z['edge_dst']
                keep = np.abs(lo[s] - lo[d]) < 90   # skip wrap streaks
                segs = np.stack(
                    [np.stack([lo[s][keep], la[s][keep]], axis=1),
                     np.stack([lo[d][keep], la[d][keep]], axis=1)], axis=1)
            _BACKDROP = (la, lo, segs)
        else:
            _BACKDROP = (np.array([]), np.array([]), [])
    return _BACKDROP


def _geodesic_circle(center, radius_km, n=240):
    lat0, lon0 = np.radians(center)
    d = radius_km / 6371.0
    b = np.linspace(0, 2 * np.pi, n)
    lat = np.arcsin(np.sin(lat0) * np.cos(d)
                    + np.cos(lat0) * np.sin(d) * np.cos(b))
    lon = lon0 + np.arctan2(np.sin(b) * np.sin(d) * np.cos(lat0),
                            np.cos(d) - np.sin(lat0) * np.sin(lat))
    lat, lon = np.degrees(lat), (np.degrees(lon) + 540) % 360 - 180
    lon = np.where(np.abs(np.diff(lon, prepend=lon[0])) > 90, np.nan, lon)
    return lat, lon


def _case_map(title):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(11.5, 5.8))
    coast = _coastlines()
    if coast:
        LA, LO, land = coast
        ax.contourf(LO, LA, land, levels=[0.5, 1.5], colors=['#eae8e0'],
                    zorder=0)
        ax.contour(LO, LA, land, levels=[0.5], colors='0.45',
                   linewidths=0.7, zorder=1)
    blat, blon, segs = _backdrop()
    if len(blat):
        from matplotlib.collections import LineCollection
        if len(segs):
            ax.add_collection(LineCollection(segs, colors='0.65',
                                             linewidths=0.25, alpha=0.35,
                                             rasterized=True, zorder=1))
        ax.scatter(blon, blat, s=0.5, c='0.60', marker='.', linewidths=0,
                   rasterized=True, zorder=1)
    ax.set_facecolor('#f4f7fb')
    ax.set_xlim(-180, 180)
    ax.set_ylim(-60, 84)
    ax.set_xticks([]), ax.set_yticks([])
    ax.set_title(title, fontsize=9.5, loc='left', wrap=True)
    return fig, ax


def _draw_measurements(fig, ax, addr, t, rows_t, upto=None):
    """Measurement VPs colored by measured − predicted ms (how badly the
    model was surprised).  Annotates the 3 biggest surprises."""
    import matplotlib
    pts = []
    for h in rows_t:
        if upto is not None and h['ping_num'] > upto:
            continue
        vp_loc = addr[h['src']]
        over = (h['actual_rtt'] - h['model_pred_rtt']
                if h.get('model_pred_rtt') is not None else None)
        pts.append((vp_loc, h['actual_rtt'], h.get('model_pred_rtt'), over))
    if not pts:
        return
    overs = [p[3] for p in pts if p[3] is not None]
    vmax = max(100.0, max((abs(o) for o in overs), default=100.0))
    norm = matplotlib.colors.Normalize(vmin=-vmax, vmax=vmax)
    sc = ax.scatter([p[0][1] for p in pts], [p[0][0] for p in pts],
                    c=[p[3] if p[3] is not None else 0.0 for p in pts],
                    cmap='coolwarm', norm=norm, s=42, zorder=3,
                    edgecolors='k', linewidths=0.4,
                    label='VPs that pinged this target')
    fig.colorbar(sc, ax=ax, shrink=0.8, pad=0.01,
                 label='reading vs model prediction (ms):\n'
                       'red = slower than expected (detour), '
                       'blue = faster')
    for p in sorted(pts, key=lambda p: -(abs(p[3]) if p[3] is not None
                                         else 0))[:3]:
        (la, lo), act, pred, _ = p
        ax.annotate(f'measured {act:.0f} ms\nmodel expected {pred:.0f}',
                    (lo, la), fontsize=7, ha='center',
                    xytext=(lo, la + 6), zorder=6,
                    bbox=dict(fc='w', ec='0.6', alpha=0.85, pad=1.2),
                    arrowprops=dict(arrowstyle='-', lw=0.6))
    # speed-of-light bound of the tightest reading
    best = min(pts, key=lambda p: p[1])
    clat, clon = _geodesic_circle(best[0], best[1] * 100.0)
    ax.plot(clon, clat, ls='--', lw=1.4, color='#c0f', zorder=4,
            label=f'lowest reading = {best[1]:.1f} ms → target CANNOT be '
                  f'outside this circle ({best[1] * 100.0:,.0f} km)')


def render_waste_case(out_fn, addr, t, rows_t, promised, n_e, moved,
                      final_err, est=None):
    truth = addr[t]
    fig, ax = _case_map(
        f"WASTED BUDGET — target {t}, truly {place(addr, t)}.  "
        f"{n_e} exploit pings bought on {promised:,.0f} km of promises; "
        f"net true movement {moved:+.0f} km; final error {final_err:,.0f} km.\n"
        f"VP color = how far the reading overshot the model "
        f"(these targets sit behind detours the fiber floor doesn't know).")
    _draw_measurements(fig, ax, addr, t, rows_t)
    ax.scatter(truth[1], truth[0], marker='o', s=150, facecolors='none',
               edgecolors='#0a0', linewidths=2.6, zorder=5,
               label='where the target REALLY is')
    if est is not None:
        ax.scatter(est[1], est[0], marker='X', s=150, c='#d22',
                   edgecolors='w', linewidths=0.8, zorder=5,
                   label=f'where the arm placed it ({final_err:,.0f} km off)')
        ax.plot([truth[1], est[1]], [truth[0], est[0]], ls=':', lw=1.0,
                color='#d22', zorder=4)
    elif np.isfinite(final_err) and final_err > 1:
        # older run records carry only the error distance, not the
        # position — draw the circle of possible estimate locations
        clat, clon = _geodesic_circle(truth, final_err)
        ax.plot(clon, clat, ls=':', lw=1.6, color='#d22', zorder=4,
                label=f'arm\'s estimate is somewhere on this ring — run '
                      f'recorded only its error ({final_err:,.0f} km)')
    ax.legend(loc='lower left', fontsize=7.5, framealpha=0.9)
    fig.savefig(out_fn, dpi=140, bbox_inches='tight')
    import matplotlib.pyplot as plt
    plt.close(fig)


def render_golden_case(out_fn, addr, dst, rows_t, b, brd, s_, score, gain,
                       crtt):
    truth = addr[dst]
    est = tuple(brd['est'])
    fig, ax = _case_map(
        f"LEFT ON THE TABLE — target {dst}, truly {place(addr, dst)}.  "
        f"At b={b} believed {place(addr, est)} ({brd['true_err']:,.0f} km "
        f"wrong, {brd['n_constraints']} measurements).\n"
        f"The gold-star VP was available ({crtt:.1f} ms away in the "
        f"dataset) but the auction scored it {score:.2f}; taking it was "
        f"worth {gain:+,.0f} km.")
    _draw_measurements(fig, ax, addr, dst, rows_t, upto=b)
    ax.scatter(truth[1], truth[0], marker='o', s=150, facecolors='none',
               edgecolors='#0a0', linewidths=2.6, zorder=5,
               label='where the target REALLY is')
    ax.scatter(est[1], est[0], marker='X', s=150, c='#d22', edgecolors='w',
               linewidths=0.8, zorder=5,
               label=f'where the arm placed it at b={b} '
                     f'({brd["true_err"]:,.0f} km off)')
    ax.plot([truth[1], est[1]], [truth[0], est[0]], ls=':', lw=1.0,
            color='#d22', zorder=4)
    g_loc = addr[s_]
    ax.scatter(g_loc[1], g_loc[0], marker='*', s=320, c='#fb0',
               edgecolors='k', linewidths=0.8, zorder=6,
               label=f'the ping the auction REFUSED (scored {score:.2f}): '
                     f'this VP\'s reading is {crtt:.1f} ms')
    clat, clon = _geodesic_circle(g_loc, crtt * 100.0)
    ax.plot(clon, clat, ls='--', lw=1.6, color='#fb0', zorder=4,
            label=f'taking it would confine the target to this circle '
                  f'(+{gain:,.0f} km of error fixed)')
    ax.legend(loc='lower left', fontsize=7.5, framealpha=0.9)
    fig.savefig(out_fn, dpi=140, bbox_inches='tight')
    import matplotlib.pyplot as plt
    plt.close(fig)


def main():
    p = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    p.add_argument('--uid', help='simulation UID (matches run/audit names)')
    p.add_argument('--run', help='run pickle (overrides --uid resolution)')
    p.add_argument('--world', help='world snapshot (or $GEOLOC_WORLD)')
    p.add_argument('--audit', help='audit sidecar (or resolved from --uid)')
    p.add_argument('--strategy', help='arm to analyze (default: every '
                                      'tracked greedy)')
    p.add_argument('-n', type=int, default=3, help='cases per section')
    p.add_argument('--from-budget', type=int, default=0,
                   help='only consider decisions AFTER this many pings: '
                        'waste sections count exploit pings past it, '
                        'left-on-the-table uses audited checkpoints at or '
                        'past it — the deep-plateau view (try ~5000)')
    p.add_argument('--no-figures', dest='figures', action='store_false',
                   default=True,
                   help='skip the per-case world-map PNGs (default: write '
                        'them to logs/<uid>/decisions/)')
    p.add_argument('--figdir', help='override the figure output directory')
    args = p.parse_args()
    run_fn, world_fn, audit_fn = resolve(args)
    fig_dir = None
    if args.figures:
        uid = args.uid or os.path.basename(run_fn).replace(
            'geolocator_run_', '').replace('.pkl', '')
        fig_dir = args.figdir or os.path.join('logs', uid, 'decisions')
        os.makedirs(fig_dir, exist_ok=True)
    run_report(run_fn, world_fn, audit_fn, strategy=args.strategy,
               n=args.n, from_budget=args.from_budget, fig_dir=fig_dir)


def run_report(run_fn, world_fn, audit_fn=None, strategy=None, n=3,
               from_budget=0, fig_dir=None):
    """The report body, callable in-process (the end-of-run hook in
    assess_geolocators uses it).  `world_fn` may be a snapshot path or
    an already-loaded target_data dict."""
    world = (world_fn if isinstance(world_fn, dict)
             else pickle.load(open(world_fn, 'rb'))['target_data'])
    addr = world['address_to_loc']
    r = pickle.load(open(run_fn, 'rb'))
    pd = r['plot_data'] if 'plot_data' in r else r
    greedys = ([strategy] if strategy else
               [s for s in pd if isinstance(pd[s], dict)
                and pd[s].get('utility_tracking')])
    from geoloc_analysis import load_audit
    audit_all = load_audit(audit_fn) if audit_fn else {}

    # ---- 1. summary ----
    print(f"run: {run_fn}\n"
          f"world: {'(in-memory)' if isinstance(world_fn, dict) else world_fn}"
          f"\naudit: {audit_fn or '(none)'}")
    print("\n[1] final errors (mean/median km):")
    for s in sorted(pd):
        if not isinstance(pd[s], dict) or 'per_target' not in pd[s]:
            continue
        fb = max(pd[s]['per_target'])
        errs = np.array(list(pd[s]['per_target'][fb].values()))
        print(f"  {s:<26s} b={fb:6d}  {np.mean(errs):7.0f}/{np.median(errs):6.0f}")

    for strat in greedys:
        rows = true_gain_rows(pd[strat], addr)
        by_tgt: dict = {}
        for row in rows:
            by_tgt.setdefault(row['target'], []).append(row)
        fb = max(pd[strat]['per_target'])
        final_err = pd[strat]['per_target'][fb]
        print(f"\n{'=' * 74}\n=== {strat} ===\n{'=' * 74}")

        # ---- 2. wasted budget ----
        waste = []
        for t, rs in by_tgt.items():
            exploit = [x for x in rs if not x['explore']
                       and x['ping_num'] > from_budget
                       and EMPTY_EXP_KM < (x['expected_util'] or 0) < 900000]
            if not exploit:
                continue
            promised = sum(x['expected_util'] for x in exploit)
            moved = sum(x['true_gain'] for x in exploit
                        if np.isfinite(x['true_gain']))
            if abs(moved) < EMPTY_GAIN_KM * len(exploit):
                waste.append((promised, len(exploit), moved, t))
        waste.sort(reverse=True)
        print(f"\n[2] WASTED BUDGET — {len(waste)} targets soaked big-promise "
              f"exploit pings and moved nowhere; top {n}:")
        for rank, (promised, n_e, moved, t) in enumerate(waste[:n], 1):
            print(f"\n  target {t}: truly {place(addr, t)}; "
                  f"{n_e} bought pings, {promised:.0f} km promised, "
                  f"net true movement {moved:+.0f} km, "
                  f"final error {final_err.get(t, float('nan')):.0f} km")
            for line in target_story(addr, by_tgt[t]):
                print(line)
            if fig_dir:
                suf = f'_from{from_budget}' if from_budget else ''
                fn = os.path.join(fig_dir,
                                  f'{strat}_waste_{rank}_{t}{suf}.png')
                est = pd[strat].get('estimates', {}).get(fb, {}).get(t)
                render_waste_case(fn, addr, t, by_tgt[t], promised, n_e,
                                  moved, final_err.get(t, float('nan')),
                                  est=est)
                print(f"    figure: {fn}")

        # ---- 3. left on the table ----
        audit = audit_all.get(strat, {})
        golden = []
        for b, snap in audit.items():
            if b < from_budget:
                continue
            for dst, cands in snap['audits'].items():
                for s_, score, gain in cands:
                    if score < SILENT_EXP_KM and gain > SILENT_GAIN_KM:
                        golden.append((gain, b, dst, s_, score,
                                       snap['board'][dst]))
        golden.sort(key=lambda x: -x[0])
        print(f"\n[3] LEFT ON THE TABLE — {len(golden)} ignored golden "
              f"candidates across audited checkpoints; top {n}:")
        seen = set()
        shown = 0
        for gain, b, dst, s_, score, brd in golden:
            if dst in seen or shown >= n:
                continue
            seen.add(dst); shown += 1
            crtt = min(world['loc_loc_meas'][s_][dst])
            print(f"\n  target {dst}: truly {place(addr, dst)}; at b={b} "
                  f"believed {place(addr, tuple(brd['est']))} "
                  f"({brd['true_err']:.0f} km wrong, "
                  f"{brd['n_constraints']} measurements)")
            for line in target_story(addr, by_tgt.get(dst, []), upto=b):
                print(line)
            print(f"    AVAILABLE: {s_} ({place(addr, s_)}, "
                  f"{get_distance(addr[s_], addr[dst]):.0f} km from truth, "
                  f"dataset rtt {crtt:.1f} ms) — auction scored "
                  f"{score:.2f}, true gain {gain:+.0f} km")
            if fig_dir:
                suf = f'_from{from_budget}' if from_budget else ''
                fn = os.path.join(fig_dir,
                                  f'{strat}_golden_{shown}_{dst}{suf}.png')
                render_golden_case(fn, addr, dst, by_tgt.get(dst, []), b,
                                   brd, s_, score, gain, crtt)
                print(f"    figure: {fn}")

        # ---- 4. juxtaposition ----
        if audit:
            print(f"\n[4] WASTE-WHILE-VALUE-WAITS per audited checkpoint:")
            print(f"  {'budget':>8s} {'empty-promise pings in window':>30s} "
                  f"{'golden candidates on board':>27s}")
            bs = sorted(audit)
            for i, b in enumerate(bs):
                lo = bs[i - 1] if i else 0
                window = [x for x in rows if lo < x['ping_num'] <= b]
                s_, e_, ok = quadrants(window)
                g = sum(1 for gain, bb, *_ in golden if bb == b)
                print(f"  {b:8d} {int(e_.sum()):>30d} {g:>27d}")


if __name__ == '__main__':
    main()
