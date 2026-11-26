# ============================================================================
# EXPERIMENT & ANALYSIS POLICY (2026-07-17): every experiment runs through
# assess_geolocators.py — arms differ ONLY via the self.geolocators list
# (plus CLI settings when genuinely new); every post-hoc analysis runs
# through `assess_geolocators.py --report ...` (geoloc_analysis.py).
# Do NOT write standalone drivers or one-off analysis scripts: duplicated
# loaders/metrics branch and drift outside unit-test coverage.
# ============================================================================
"""Post-hoc analysis for assess_geolocators runs — the ONE analysis path.

ALL experiments run through assess_geolocators.py, and ALL post-hoc
analysis of their pickles runs through this module via
`assess_geolocators.py --report <mode>`.  Do not write standalone
analysis scripts: duplicated loaders/metrics branch and drift outside
test coverage (2026-07-17 consolidation of eight ad-hoc scripts).

Modes (all take --run label=RUN.pkl[:strategy], repeatable; ground truth
comes from the GEOLOC_WORLD snapshot):

  calibration  per-decile expected/believed/true utility table +
               mismatch quadrants (silent wins / empty promises) +
               biggest examples, per run
  dormancy     stranded-start population: wait-to-2nd-ping, rescue
               rates, stranded-at-final counts, per run
  compare      side-by-side mean/median curves + quadrant totals
               across runs
  diagnosis    figures: per-ping promise-vs-truth scatter, believed
               size vs true error, auction-score vs true-gain (needs
               --audit), believed-vs-actual maps, ranked poor-decision
               examples

Shared invariants: one loader, one true-gain definition (great-circle
error of est_before minus est_after against the world snapshot), one
quadrant definition (silent: expected<50 & gain>500; empty: expected>500
& |gain|<50).
"""
import os
import pickle
import sys

import numpy as np

from utils import get_distance

FIG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'figures')

SILENT_EXP_KM = 50.0     # a promise below this is "no promise"
SILENT_GAIN_KM = 500.0   # a true move above this is "a big win"
EMPTY_EXP_KM = 500.0
EMPTY_GAIN_KM = 50.0
STRANDED_KM = 5000.0
MISSING_PENALTY_KM = 10000.0


# ---------------------------------------------------------------------------
# Shared loading + per-ping truth
# ---------------------------------------------------------------------------

def load_world(world_fn):
    if not world_fn:
        raise SystemExit("--report needs GEOLOC_WORLD (ground truth)")
    return pickle.load(open(world_fn, 'rb'))['target_data']


def load_audit(audit_fn):
    """Load an audit sidecar, merging per-arm files.  Parallel-arm runs
    write `<root>.<arm>.pkl` (one file per arm process — a single shared
    file raced); serial runs write `<root>.pkl`.  Returns the merged
    {strategy: {budget: snapshot}} dict, or {} if nothing exists."""
    import glob as _glob
    root, ext = os.path.splitext(audit_fn)
    merged = {}
    for fn in sorted(set(_glob.glob(f"{root}.*{ext}")
                         + ([audit_fn] if os.path.exists(audit_fn) else []))):
        try:
            for strat, snaps in pickle.load(open(fn, 'rb')).items():
                merged.setdefault(strat, {}).update(snaps)
        except Exception as e:
            print(f"(audit sidecar {fn} unreadable: {e})")
    return merged


def load_run(spec):
    """'label=RUN.pkl[:strategy]' -> (label, strategy, plot_data-dict)."""
    label, _, rest = spec.partition('=')
    fn, _, strategy = rest.partition(':')
    r = pickle.load(open(fn, 'rb'))
    pd = r['plot_data'] if 'plot_data' in r else r
    if not strategy:
        cands = [s for s in pd if isinstance(pd[s], dict)
                 and pd[s].get('utility_tracking')]
        if not cands:
            raise SystemExit(f"{fn}: no strategy with utility_tracking; "
                             f"pass label=file:strategy")
        strategy = cands[0]
    return label, strategy, pd[strategy]


def true_gain_rows(pdata, addr):
    """The one true-gain definition: per tracked ping, dict with the
    row's telemetry plus true_before/true_after/true_gain (nan when the
    ping had no prior estimate)."""
    out = []
    for row in pdata.get('utility_tracking', []):
        t = row['target']
        eb, ea = row.get('est_before'), row.get('est_after')
        if ea is None or t not in addr:
            continue
        tb = get_distance(tuple(eb), addr[t]) if eb is not None else None
        ta = get_distance(tuple(ea), addr[t])
        out.append(dict(row, true_before=tb, true_after=ta,
                        true_gain=(tb - ta) if tb is not None
                        else float('nan')))
    return out


def quadrants(rows):
    exp = np.array([r['expected_util'] or 0.0 for r in rows])
    tru = np.array([r['true_gain'] for r in rows])
    ok = np.isfinite(tru)
    silent = (exp < SILENT_EXP_KM) & ok & (tru > SILENT_GAIN_KM)
    empty = (exp > EMPTY_EXP_KM) & ok & (np.abs(tru) < EMPTY_GAIN_KM)
    return silent, empty, ok


# ---------------------------------------------------------------------------
# calibration
# ---------------------------------------------------------------------------

def report_calibration(runs, world, audit_fn=None):
    addr = world['address_to_loc']
    for label, strategy, pdata in runs:
        rows = true_gain_rows(pdata, addr)
        n = len(rows)
        print(f"\n=== {label} ({strategy}): {n} scored pings ===")
        have_spread = any(r.get('spread_before') is not None for r in rows)
        hdr = (f"{'decile':>6s} {'explore':>8s} {'exp med':>9s} "
               f"{'act med':>9s} {'true med':>9s} {'q_silent':>9s} "
               f"{'q_empty':>8s}")
        if have_spread:
            hdr += f" {'sprcut med':>10s} {'rel med':>8s}"
        print(hdr)
        for i in range(10):
            seg = rows[i * n // 10:(i + 1) * n // 10]
            if not seg:
                continue
            s, e, ok = quadrants(seg)
            exp = np.array([r['expected_util'] or 0.0 for r in seg])
            act = np.array([r['actual_util'] or 0.0 for r in seg])
            tru = np.array([r['true_gain'] for r in seg])
            line = (f"{i:6d} {np.mean([r['explore'] for r in seg]):8.0%} "
                    f"{np.median(exp):9.1f} {np.median(act):9.1f} "
                    f"{np.nanmedian(tru):9.1f} {s.sum():9d} {e.sum():8d}")
            if have_spread:
                spr = np.array([(r.get('spread_before') or np.nan)
                                - (r.get('spread_after') or np.nan)
                                for r in seg])
                rel = np.array([r.get('gain_reliability') or np.nan
                                for r in seg])
                line += (f" {np.nanmedian(spr):10.1f}"
                         f" {np.nanmedian(rel):8.2f}")
            print(line)
        s, e, ok = quadrants(rows)
        print(f"totals: q_silent={s.sum()} q_empty={e.sum()} of {ok.sum()}")
        wins = sorted((r for r in rows
                       if np.isfinite(r['true_gain'])
                       and r['true_gain'] > SILENT_GAIN_KM
                       and (r['expected_util'] or 0) < SILENT_EXP_KM),
                      key=lambda r: -r['true_gain'])[:8]
        if wins:
            print("biggest SILENT wins:")
            for r in wins:
                print(f"  ping {r['ping_num']:6d} tgt {r['target']:<18s} "
                      f"explore={r['explore']} "
                      f"expected={r['expected_util'] or 0:7.1f} "
                      f"believed={r['actual_util'] or 0:8.1f} "
                      f"TRUE={r['true_gain']:7.0f} km")


# ---------------------------------------------------------------------------
# dormancy
# ---------------------------------------------------------------------------

def dormancy_metrics(pdata, addr):
    rows = true_gain_rows(pdata, addr)
    per_t = pdata['per_target']
    fin = per_t[max(per_t)]
    pings = {}
    for r in rows:
        pings.setdefault(r['target'], []).append(r)
    waits, rescued, bad_start = [], 0, 0
    for t, rs in pings.items():
        if rs[0]['true_after'] is None or rs[0]['true_after'] <= STRANDED_KM:
            continue
        bad_start += 1
        if len(rs) > 1:
            rescued += 1
            waits.append(rs[1]['ping_num'] - rs[0]['ping_num'])
    w = np.array(waits) if waits else np.array([np.nan])
    errs = np.array(list(fin.values()))
    return dict(bad_start=bad_start, got_2nd=rescued,
                wait_med=float(np.nanmedian(w)),
                wait_p90=float(np.nanpercentile(w, 90)),
                stranded_final=int((errs > STRANDED_KM).sum()),
                final_mean=float(np.mean(errs)),
                final_med=float(np.median(errs)))


def report_dormancy(runs, world, audit_fn=None):
    addr = world['address_to_loc']
    cols = ('bad_start', 'got_2nd', 'wait_med', 'wait_p90',
            'stranded_final', 'final_mean', 'final_med')
    print(f"{'':>18s}" + "".join(f"{c:>15s}" for c in cols))
    for label, strategy, pdata in runs:
        m = dormancy_metrics(pdata, addr)
        print(f"{label:>18s}" + "".join(f"{m[c]:15.0f}" for c in cols))


# ---------------------------------------------------------------------------
# compare
# ---------------------------------------------------------------------------

def report_compare(runs, world, audit_fn=None):
    addr = world['address_to_loc']
    budgets = runs[0][2]['budgets']
    print(f"{'budget':>8s}" + "".join(f"{label:>22s}" for label, _, _ in runs))
    for i, b in enumerate(budgets):
        line = f"{b:8d}"
        for label, strategy, p in runs:
            if i < len(p['errors']) and b in p.get('per_target', {}):
                med = np.median(list(p['per_target'][b].values()))
                line += f"{p['errors'][i]:12.0f}/{med:9.0f}"
            else:
                line += f"{'—':>22s}"
        print(line)
    print("\nquadrants (whole run):")
    print(f"{'':>8s}" + "".join(f"{label:>22s}" for label, _, _ in runs))
    for key in ('silent', 'empty', 'explore', 'n'):
        line = f"{key:>8s}"
        for label, strategy, p in runs:
            rows = true_gain_rows(p, addr)
            s, e, ok = quadrants(rows)
            v = {'silent': s.sum(), 'empty': e.sum(),
                 'explore': sum(r['explore'] for r in rows),
                 'n': ok.sum()}[key]
            line += f"{v:22d}"
        print(line)


# ---------------------------------------------------------------------------
# diagnosis (figures + poor decisions)
# ---------------------------------------------------------------------------

def report_diagnosis(runs, world, audit_fn=None):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    addr = world['address_to_loc']
    os.makedirs(FIG_DIR, exist_ok=True)
    label, strategy, pdata = runs[0]
    rows = true_gain_rows(pdata, addr)

    # promise vs truth scatter
    exp = np.array([r['expected_util'] or 0.0 for r in rows])
    tru = np.array([r['true_gain'] for r in rows])
    ex = np.array([bool(r['explore']) for r in rows])
    fin = np.isfinite(tru)
    fig, ax = plt.subplots(figsize=(7.5, 6.5))
    for mask, lab, c in ((~ex & fin, 'exploit', 'tab:blue'),
                         (ex & fin, 'explore', 'tab:orange')):
        ax.scatter(np.maximum(exp[mask], 0) + 1, np.abs(tru[mask]) + 1,
                   s=6, alpha=.35, c=c, linewidths=0,
                   label=f'{lab}, n={mask.sum()}')
    lim = max(exp.max(), np.nanmax(np.abs(tru))) * 1.5
    ax.plot([1, lim], [1, lim], 'k--', lw=1)
    ax.axvline(SILENT_EXP_KM, color='gray', lw=.6)
    ax.axhline(SILENT_GAIN_KM, color='gray', lw=.6)
    ax.set(xscale='log', yscale='log', xlim=(1, lim), ylim=(1, lim),
           xlabel='expected utility (km, +1)',
           ylabel='|true estimate movement| (km, +1)',
           title=f'{label} ({strategy}): promise vs what happened')
    ax.legend(loc='lower right', fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(FIG_DIR, 'diag_expected_vs_true.png'), dpi=150)
    plt.close(fig)
    print("wrote figures/diag_expected_vs_true.png")

    if not audit_fn:
        print("(no --audit: skipping board/auction figures + examples)")
        return
    audit = load_audit(audit_fn).get(strategy, {})
    budgets = sorted(audit)

    from scipy.stats import spearmanr
    for name, xs, ys, extra in (('diag_size_vs_error', 'size', 'true_err',
                                 None),):
        cols = min(4, len(budgets))
        rws = int(np.ceil(len(budgets) / cols))
        fig, axes = plt.subplots(rws, cols, figsize=(4 * cols, 3.6 * rws),
                                 squeeze=False)
        for ax, b in zip(axes.flat, budgets):
            board = audit[b]['board']
            sz = np.array([v['size'] for v in board.values()], dtype=float)
            er = np.array([v['true_err'] for v in board.values()],
                          dtype=float)
            ax.scatter(sz + 1, er + 1, s=5, alpha=.3, linewidths=0)
            hi = max(sz.max(), er.max()) * 1.5
            ax.plot([1, hi], [1, hi], 'k--', lw=.8)
            rho = np.corrcoef(np.log(sz + 1), np.log(er + 1))[0, 1]
            cw = ((sz < 500) & (er > 2000)).sum()
            ax.set(xscale='log', yscale='log',
                   title=f'b={b} ρ={rho:.2f} conf-wrong={cw}',
                   xlabel='believed size (km)', ylabel='true error (km)')
        for ax in axes.flat[len(budgets):]:
            ax.axis('off')
        fig.tight_layout()
        fig.savefig(os.path.join(FIG_DIR, f'{name}.png'), dpi=140)
        plt.close(fig)
        print(f"wrote figures/{name}.png")

    cols = min(4, len(budgets))
    rws = int(np.ceil(len(budgets) / cols))
    fig, axes = plt.subplots(rws, cols, figsize=(4 * cols, 3.6 * rws),
                             squeeze=False)
    for ax, b in zip(axes.flat, budgets):
        cand = [r for a in audit[b]['audits'].values() for r in a]
        sc = np.array([max(r[1], 0.0) for r in cand])
        gn = np.array([r[2] for r in cand])
        ax.scatter(sc + 1, gn, s=6, alpha=.4, linewidths=0)
        golden = (sc < SILENT_EXP_KM) & (gn > 1000)
        ax.scatter(sc[golden] + 1, gn[golden], s=10, c='red', linewidths=0,
                   label=f'golden ignored: {golden.sum()}')
        rho = spearmanr(sc, gn).statistic if len(cand) > 3 else np.nan
        ax.set(xscale='log', title=f'b={b} spearman={rho:.2f}',
               xlabel='auction score (km, +1)', ylabel='TRUE gain (km)')
        ax.axhline(0, color='gray', lw=.6)
        ax.legend(fontsize=7)
    for ax in axes.flat[len(budgets):]:
        ax.axis('off')
    fig.tight_layout()
    fig.savefig(os.path.join(FIG_DIR, 'diag_auction_quality.png'), dpi=140)
    plt.close(fig)
    print("wrote figures/diag_auction_quality.png")

    # poor-decision examples
    print(f"\n==== {label}: biggest ignored candidates ====")
    found = []
    for b in budgets:
        board = audit[b]['board']
        for dst, cands in audit[b]['audits'].items():
            for s_, score, gain in cands:
                if score < SILENT_EXP_KM and gain > SILENT_GAIN_KM:
                    found.append((gain, b, dst, s_, score, board[dst]))
    found.sort(key=lambda r: -r[0])
    print(f"total ignored-golden: {len(found)}")
    seen, shown = set(), 0
    print(f"{'true_gain':>9s} {'b':>6s} {'target':<18s} {'candidate':<16s} "
          f"{'score':>8s} {'bid':>8s} {'size':>7s} {'true_err':>8s} "
          f"{'n_c':>3s}")
    for gain, b, dst, s_, score, brd in found:
        if (dst, s_) in seen or shown >= 12:
            continue
        seen.add((dst, s_)); shown += 1
        print(f"{gain:9.0f} {b:6d} {dst:<18s} {s_:<16s} {score:8.2f} "
              f"{brd['bid']:8.1f} {brd['size']:7.0f} "
              f"{brd['true_err']:8.0f} {brd['n_constraints']:3d}")


# ---------------------------------------------------------------------------
# dispatch
# ---------------------------------------------------------------------------

def report_cases(runs, world, audit_fn=None, n_cases=3):
    """Narrative case studies of the worst expected-vs-actual mismatches
    among EXECUTED pings: for each, the target's full measurement
    history (place names, ms, model predictions), the belief at the
    time, and the promised vs true utility.  Picks the biggest silent
    wins (expected≈0, huge true movement) and the biggest empty
    promises (big expected, no true movement)."""
    import reverse_geocoder as rgc
    addr = world['address_to_loc']
    loc_loc = world['loc_loc_meas']

    def place(loc):
        r = rgc.search([tuple(map(float, loc))], mode=1, verbose=False)[0]
        return f"{r['name']}, {r['cc']}"

    for label, strategy, pdata in runs:
        rows = true_gain_rows(pdata, addr)
        by_tgt: dict = {}
        for r in rows:
            by_tgt.setdefault(r['target'], []).append(r)
        fin = np.isfinite
        silents = sorted((r for r in rows if fin(r['true_gain'])
                          and (r['expected_util'] or 0) < SILENT_EXP_KM
                          and r['true_gain'] > SILENT_GAIN_KM),
                         key=lambda r: -r['true_gain'])
        empties = sorted((r for r in rows if fin(r['true_gain'])
                          and (r['expected_util'] or 0) > EMPTY_EXP_KM
                          and abs(r['true_gain']) < EMPTY_GAIN_KM),
                         key=lambda r: -(r['expected_util'] or 0))
        print(f"\n######## {label} ({strategy}) ########")
        for kind, picks in (('SILENT WIN (no promise, huge true move)',
                             silents[:n_cases]),
                            ('EMPTY PROMISE (big promise, no true move)',
                             empties[:n_cases])):
            seen = set()
            for r in picks:
                t = r['target']
                if t in seen:
                    continue
                seen.add(t)
                print(f"\n--- {kind} ---")
                print(f"target {t}: truly in {place(addr[t])} "
                      f"{tuple(round(x, 1) for x in addr[t])}")
                hist = [h for h in by_tgt[t]
                        if h['ping_num'] <= r['ping_num']]
                print(f"  measurements up to ping #{r['ping_num']}:")
                for h in hist:
                    vp = h['src']
                    mark = '  <== THIS PING' if h is r else ''
                    pred = (f", model predicted {h['model_pred_rtt']:.1f} ms"
                            if h.get('model_pred_rtt') is not None else '')
                    print(f"    #{h['ping_num']:5d} from {vp} "
                          f"({place(addr[vp])}, "
                          f"{get_distance(addr[vp], addr[t]):.0f} km from "
                          f"truth): {h['actual_rtt']:.1f} ms{pred}{mark}")
                eb = r.get('est_before')
                if eb is not None:
                    print(f"  belief before: {place(tuple(eb))} "
                          f"({r['true_before']:.0f} km wrong); "
                          f"size {r.get('size_before', float('nan')):.0f} km, "
                          f"{r.get('n_hyp', '?')} hyps, "
                          f"spread {r.get('spread_before') or float('nan'):.0f} km"
                          + (f", phys feasible {r['phys_nodes']}/{r['phys_total']}"
                             if r.get('phys_nodes') is not None else ''))
                print(f"  promised {r['expected_util'] or 0:.0f} km | "
                      f"believed payout {r['actual_util'] or 0:.0f} km | "
                      f"TRUE movement {r['true_gain']:+.0f} km "
                      f"({'explore' if r['explore'] else 'exploit'} ping)")
                ea = r.get('est_after')
                if ea is not None:
                    print(f"  belief after:  {place(tuple(ea))} "
                          f"({r['true_after']:.0f} km wrong)")


def report_world(runs, world, audit_fn=None):
    """World-quality card for a GEOLOC_WORLD snapshot (no --run needed):
    coverage, diversity and ideal-oracle-floor statistics + figures.
    The oracle floor here = per-destination distance to the closest
    chosen source that MEASURED it (what the exact NN oracle achieves
    at full budget)."""
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import reverse_geocoder as rgc
    from collections import Counter
    from assess_geolocators import region_of

    addr = world['address_to_loc']
    m = world['loc_loc_meas']
    srcs = sorted(m)
    dst_srcs: dict = {}
    for s in srcs:
        for d in m[s]:
            if d in addr:
                dst_srcs.setdefault(d, []).append(s)
    dsts = sorted(dst_srcs)
    nodes = list(dict.fromkeys(srcs + dsts))
    ccs = rgc.search([tuple(map(float, addr[a])) for a in nodes],
                     mode=1, verbose=False)
    cc = {a: r['cc'] for a, r in zip(nodes, ccs)}
    reg = {a: region_of(cc[a]) for a in nodes}

    floors = {d: min(get_distance(addr[s], addr[d]) for s in dst_srcs[d])
              for d in dsts}
    f = np.array([floors[d] for d in dsts])
    cov = np.array([len(dst_srcs[d]) for d in dsts])
    pairs = {(cc[s], cc[d]) for d in dsts for s in dst_srcs[d]}
    sreg = Counter(reg[s] for s in srcs)
    dreg = Counter(reg[d] for d in dsts)

    print(f"world: {len(srcs)} sources / {len(dsts)} destinations / "
          f"{int(cov.sum())} measured pairs")
    print(f"countries: {len({cc[s] for s in srcs})} src / "
          f"{len({cc[d] for d in dsts})} dst; measured cc-pairs: {len(pairs)}")
    print(f"ideal-oracle floor: mean {f.mean():.0f} km, median "
          f"{np.median(f):.0f}, p90 {np.percentile(f, 90):.0f}, "
          f"<=500km: {(f <= 500).mean():.0%} of dsts")
    print(f"per-dst measuring sources: p10/p50/p90 = "
          f"{np.percentile(cov, 10):.0f}/{np.percentile(cov, 50):.0f}/"
          f"{np.percentile(cov, 90):.0f}, min {cov.min()}")
    for name, ctr, tot in (('src', sreg, len(srcs)), ('dst', dreg, len(dsts))):
        shares = ', '.join(f"{r} {n/tot:.0%}" for r, n in ctr.most_common())
        print(f"{name} region shares: {shares}")

    fig, axes = plt.subplots(2, 2, figsize=(14, 9))
    ax = axes[0][0]
    ax.scatter([addr[d][1] for d in dsts], [addr[d][0] for d in dsts],
               s=6, c='tab:red', linewidths=0, label=f'dst ({len(dsts)})')
    ax.scatter([addr[s][1] for s in srcs], [addr[s][0] for s in srcs],
               s=14, c='tab:blue', marker='^', linewidths=0,
               label=f'src ({len(srcs)})')
    ax.set(xlabel='lon', ylabel='lat', title='placement')
    ax.legend(fontsize=8)
    ax = axes[0][1]
    ax.plot(np.sort(f), np.linspace(0, 1, len(f)))
    ax.axvline(500, color='r', ls='--', lw=.8)
    ax.set(xscale='log', xlabel='ideal-oracle floor (km)', ylabel='CDF',
           title=f'floor: mean {f.mean():.0f} / med {np.median(f):.0f} km')
    ax = axes[1][0]
    regions = sorted(set(sreg) | set(dreg))
    x = np.arange(len(regions))
    ax.bar(x - .2, [sreg[r] / len(srcs) for r in regions], .4, label='src')
    ax.bar(x + .2, [dreg[r] / len(dsts) for r in regions], .4, label='dst')
    ax.set_xticks(x, regions, rotation=45, ha='right', fontsize=7)
    ax.set(ylabel='share', title='region shares (cap honesty)')
    ax.legend(fontsize=8)
    ax = axes[1][1]
    rr = sorted(set(reg.values()))
    grid = np.zeros((len(rr), len(rr)))
    for d in dsts:
        for s in dst_srcs[d]:
            grid[rr.index(reg[s])][rr.index(reg[d])] += 1
    im = ax.imshow(np.log10(grid + 1), cmap='viridis')
    ax.set_xticks(range(len(rr)), rr, rotation=45, ha='right', fontsize=7)
    ax.set_yticks(range(len(rr)), rr, fontsize=7)
    ax.set(title='measured pairs: src region × dst region (log10)')
    fig.colorbar(im, ax=ax, shrink=.8)
    fig.tight_layout()
    out = os.path.join(FIG_DIR,
                       f'world_{len(srcs)}src_{len(dsts)}dst.png')
    fig.savefig(out, dpi=140)
    plt.close(fig)
    print(f"wrote {out}")


def report_plateau(runs, world, audit_fn=None):
    """THE batched plateau debugging report (2026-07-18, user spec:
    'so I don't need to explain what I want done every time').

    Point it at ONE run pickle (--run all=RUN.pkl); it discovers every
    tracked greedy arm plus the random/smart_perfect baselines in the
    same pickle and prints, per greedy:

      1. error curves + the crossover budget where random+NN overtakes,
      2. SELECTION vs ESTIMATION decomposition: at each checkpoint the
         greedy's OWN pings are re-scored through plain nearest-neighbor;
         if NN-on-greedy-pings beats the greedy's estimates, the plateau
         is estimation (the model ruins pings it already has); if it
         tracks random's curve, selection was fine all along,
      3. the calibration decile table (promise / believed / true),
      4. dormancy metrics (stranded starts, waits, rescue rates),
      5. auction quality per checkpoint + top ignored-golden candidates
         (needs --audit sidecar),
      6. worked poor-decision case studies.

    Figure: figures/plateau_<strategy>.png (decomposition curves).
    """
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from assess_geolocators import convert_measurements

    label0, _, _ = runs[0]
    # rediscover ALL strategies in the pickle behind the first --run
    import pickle as _pickle
    fn = None
    # load_run lost the filename; require the spec form label=file[:strategy]
    # -> re-parse from the ORIGINAL spec stashed by main_report
    fn = getattr(report_plateau, '_run_file', None)
    r = _pickle.load(open(fn, 'rb'))
    pd = r['plot_data'] if 'plot_data' in r else r
    addr = world['address_to_loc']
    m = world['loc_loc_meas']
    greedys = [s for s in pd if isinstance(pd[s], dict)
               and pd[s].get('utility_tracking')]
    baselines = {s: pd[s] for s in ('random', 'smart_perfect') if s in pd}

    def med(p, b):
        return float(np.median(list(p['per_target'][b].values())))

    for strat in greedys:
        p = pd[strat]
        budgets = p['budgets']
        print(f"\n{'#' * 70}\n# PLATEAU REPORT: {strat}\n{'#' * 70}")

        # ---- 1. curves + crossover ----
        print(f"\n[1] error curves (mean/median km)")
        hdr = f"{'budget':>8s} {strat:>18s}"
        for b_name in baselines:
            hdr += f"{b_name:>18s}"
        hdr += f"{'NN(same pings)':>18s}"
        print(hdr)
        rows_ut = p['utility_tracking']
        nn_same = {}
        for i, b in enumerate(budgets):
            meas: dict = {}
            for row in rows_ut[:b]:
                meas.setdefault(row['src'], {})[row['target']] = \
                    m[row['src']][row['target']]
            est = convert_measurements(meas, world, 'nearest_neighbor')
            errs = [get_distance(est[d], addr[d]) if d in est
                    else MISSING_PENALTY_KM for d in p['per_target'][b]]
            nn_same[b] = (float(np.mean(errs)), float(np.median(errs)))
            line = f"{b:8d} {p['errors'][i]:9.0f}/{med(p, b):7.0f}"
            for b_name, bp in baselines.items():
                j = bp['budgets'].index(b) if b in bp['budgets'] else None
                line += (f"{bp['errors'][j]:10.0f}/{med(bp, b):7.0f}"
                         if j is not None else f"{'—':>18s}")
            line += f"{nn_same[b][0]:10.0f}/{nn_same[b][1]:7.0f}"
            print(line)
        if 'random' in baselines:
            bp = baselines['random']
            cross = next((b for i, b in enumerate(budgets)
                          if b in bp['budgets'] and
                          bp['errors'][bp['budgets'].index(b)]
                          < p['errors'][i]), None)
            print(f"crossover (random mean overtakes {strat}): "
                  f"{'b=' + str(cross) if cross else 'never'}")

        # ---- 2. decomposition verdict ----
        b_last = budgets[-1]
        g_mean = p['errors'][-1]
        nn_mean = nn_same[b_last][0]
        print(f"\n[2] selection-vs-estimation at b={b_last}: "
              f"{strat} estimates {g_mean:.0f} km vs NN on the SAME pings "
              f"{nn_mean:.0f} km -> "
              + ("ESTIMATION destroys value (model worse than NN on its "
                 "own data)" if nn_mean < g_mean * 0.95 else
                 "estimation is not the bottleneck at full budget"))

        # ---- 3-6: reuse the standard sections ----
        one = [(strat, strat, p)]
        print(f"\n[3] calibration deciles")
        report_calibration(one, world)
        print(f"\n[4] dormancy")
        report_dormancy(one, world)
        if audit_fn:
            print(f"\n[5] auction quality + [6] cases")
            report_diagnosis(one, world, audit_fn)
            report_cases(one, world, n_cases=3)

        # ---- figure ----
        fig, ax = plt.subplots(figsize=(8, 5.5))
        ax.plot(budgets, p['errors'], 'o-', label=f'{strat} estimates')
        ax.plot(budgets, [nn_same[b][0] for b in budgets], 's--',
                label='NN on the same pings')
        for b_name, bp in baselines.items():
            ax.plot(bp['budgets'], bp['errors'], ':',
                    label=b_name)
        ax.set(xscale='log', xlabel='budget', ylabel='mean error (km)',
               title=f'{strat}: selection vs estimation decomposition')
        ax.legend(fontsize=8)
        fig.tight_layout()
        out = os.path.join(FIG_DIR, f'plateau_{strat}.png')
        fig.savefig(out, dpi=140)
        plt.close(fig)
        print(f"wrote {out}")


# ---------------------------------------------------------------------------
# oraclegap: why is the oracle so much better?  (2026-11-24)
# ---------------------------------------------------------------------------

def report_oraclegap(runs, world, audit_fn=None):
    """Splits each arm's excess error over the oracle into
      selection  = best pinged VP's distance - oracle floor   (never asked)
      estimation = arm's error - best pinged VP's distance     (asked, not used;
                   negative = the model beat every VP it pinged)
    and asks why the closest VP was not pinged: where it ranks by RTT, by
    distance to the arm's own estimate, and how fast two model-free search
    rules (random; 'ping the unpinged VP closest to the lowest-RTT VP so
    far') find it on the same world."""
    import pickle as _pickle
    import random as _random
    fn = getattr(report_oraclegap, '_run_file', None)
    r = _pickle.load(open(fn, 'rb'))
    pd = r['plot_data'] if 'plot_data' in r else r
    addr = world['address_to_loc']
    m = world['loc_loc_meas']
    cand = {}
    for s, dsts in m.items():
        for d, rtts in dsts.items():
            if rtts and s in addr and d in addr:
                cand.setdefault(d, {})[s] = float(min(rtts))
    targets = sorted(cand)
    dist = {d: {s: get_distance(addr[s], addr[d]) for s in cand[d]}
            for d in targets}
    vstar = {d: min(dist[d], key=dist[d].get) for d in targets}
    floor = {d: dist[d][vstar[d]] for d in targets}
    vrtt = {d: min(cand[d], key=cand[d].get) for d in targets}

    def q(x, p=50):
        return float(np.percentile(np.asarray(x, dtype=float), p))

    def good(d, km):
        return km <= max(1.5 * floor[d], floor[d] + 100.0)

    # ---- A. what the world allows ----
    nc = [len(cand[d]) for d in targets]
    fl = [floor[d] for d in targets]
    nn_all = [dist[d][vrtt[d]] for d in targets]
    rk = [sorted(cand[d], key=cand[d].get).index(vstar[d]) + 1 for d in targets]
    print(f"\n[A] world: {len(targets)} targets, {len(m)} sources, "
          f"{sum(nc)} candidate pairs; candidates/target median "
          f"{q(nc):.0f} (p10 {q(nc, 10):.0f}, p90 {q(nc, 90):.0f})")
    print(f"  oracle floor (closest VP)        mean {np.mean(fl):6.0f}  median {q(fl):6.0f} km")
    print(f"  NN after pinging EVERY candidate mean {np.mean(nn_all):6.0f}  median {q(nn_all):6.0f} km")
    print(f"  lowest-RTT VP is the closest VP: {np.mean([vrtt[d] == vstar[d] for d in targets]):.0%}; "
          f"lowest-RTT VP is 'good' (<=1.5x floor or floor+100km): "
          f"{np.mean([good(d, dist[d][vrtt[d]]) for d in targets]):.0%}")
    print(f"  RTT rank of the closest VP: median {q(rk):.0f}, top-3 "
          f"{np.mean(np.array(rk) <= 3):.0%}, top-5 {np.mean(np.array(rk) <= 5):.0%}")
    ex = [cand[d][vstar[d]] - floor[d] / 100.0 for d in targets]
    print(f"  RTT to the closest VP minus its light-speed time: median "
          f"{q(ex):.1f} ms, p90 {q(ex, 90):.1f} ms; raw RTT median "
          f"{q([cand[d][vstar[d]] for d in targets]):.1f} ms")

    greedys = [s for s in pd if isinstance(pd[s], dict)
               and pd[s].get('utility_tracking')]
    budgets = pd[greedys[0]]['budgets'] if greedys else r['budgets']

    # ---- B. per-arm decomposition ----
    for strat in greedys:
        p = pd[strat]
        rows = p['utility_tracking']
        print(f"\n[B] {strat}: excess over the oracle, split (means over "
              f"targets, km; unpinged target = {MISSING_PENALTY_KM:.0f})")
        print(f"{'budget':>7s} {'pings/t':>7s} {'explore':>7s} {'err mean/med':>14s} "
              f"{'selection':>9s} {'estimation':>10s} {'NN-ident':>8s} "
              f"{'v* pinged':>9s} {'good pinged':>11s} {'good&used':>9s} "
              f"{'beats best':>10s}")
        for b in budgets:
            pinged = {}
            for row in rows[:b]:
                pinged.setdefault(row['target'], set()).add(row['src'])
            est = p['estimates'].get(b, {})
            sel, es, nni, errs = [], [], [], []
            f_star = f_good = f_used = beats = 0
            for d in targets:
                ps = [s for s in pinged.get(d, ()) if s in dist[d]]
                e = get_distance(tuple(est[d]), addr[d]) if d in est \
                    else MISSING_PENALTY_KM
                errs.append(e)
                if not ps:
                    sel.append(MISSING_PENALTY_KM - floor[d]); es.append(0.0)
                    nni.append(0.0)
                    continue
                best = min(dist[d][s] for s in ps)
                nn = dist[d][min(ps, key=lambda s: cand[d][s])]
                sel.append(best - floor[d]); es.append(e - best)
                nni.append(nn - best)
                f_star += vstar[d] in ps
                g = good(d, best)
                f_good += g
                f_used += g and good(d, e)
                beats += e < best - 1.0
            n = len(targets)
            expl = np.mean([bool(x['explore']) for x in rows[:b]]) if rows[:b] else 0
            print(f"{b:7d} {b / n:7.1f} {expl:7.0%} {np.mean(errs):7.0f}/{q(errs):6.0f} "
                  f"{np.mean(sel):9.0f} {np.mean(es):10.0f} {np.mean(nni):8.0f} "
                  f"{f_star / n:9.0%} {f_good / n:11.0%} {f_used / n:9.0%} "
                  f"{beats / n:10.0%}")

        # ---- C. why was the closest VP not pinged? ----
        for b in (budgets[len(budgets) // 2], budgets[-1]):
            pinged = {}
            for row in rows[:b]:
                pinged.setdefault(row['target'], set()).add(row['src'])
            est = p['estimates'].get(b, {})
            r_est, r_nn, r_rtt, n_left, miss = [], [], [], [], 0
            for d in targets:
                ps = pinged.get(d, set())
                if vstar[d] in ps or not ps or d not in est:
                    continue
                best = min(dist[d][s] for s in ps if s in dist[d])
                if good(d, best):
                    continue
                miss += 1
                left = [s for s in cand[d] if s not in ps]
                n_left.append(len(left))
                e = tuple(est[d])
                r_est.append(sorted(left, key=lambda s: get_distance(addr[s], e)).index(vstar[d]) + 1)
                a = addr[min((s for s in ps if s in cand[d]), key=lambda s: cand[d][s])]
                r_nn.append(sorted(left, key=lambda s: get_distance(addr[s], a)).index(vstar[d]) + 1)
                r_rtt.append(sorted(left, key=lambda s: cand[d][s]).index(vstar[d]) + 1)
            if not miss:
                print(f"[C] b={b}: no target is missing a good VP"); continue
            print(f"[C] b={b}: {miss} targets have no good VP pinged yet "
                  f"(median {q(n_left):.0f} candidates left). Rank of the closest VP "
                  f"among the unpinged, if sorted by ...")
            for nm, x in (("distance to the arm's own estimate", r_est),
                          ("distance to its lowest-RTT pinged VP", r_nn),
                          ("true RTT (unknowable)", r_rtt)):
                x = np.array(x)
                print(f"     {nm:<38s} median {q(x):3.0f}  first {np.mean(x == 1):4.0%}  "
                      f"top-3 {np.mean(x <= 3):4.0%}")

    # ---- E. hybrid estimate: lowest-RTT VP if its RTT < T, else the arm ----
    print(f"\n[E] hybrid estimate on each arm's own pings: lowest-RTT pinged VP's "
          f"location when its RTT < T ms, else the arm's estimate (mean/median km)")
    TS = (0, 5, 10, 20, 40, 1e9)
    for strat in greedys:
        p = pd[strat]
        rows = p['utility_tracking']
        print(f"  {strat}\n  {'budget':>7s}" + "".join(
            f"{('arm only' if t == 0 else 'NN only' if t > 1e8 else 'T=%d' % t):>14s}"
            for t in TS) + f"{'NN used@T=10':>14s}")
        for b in budgets:
            pinged = {}
            for row in rows[:b]:
                pinged.setdefault(row['target'], set()).add(row['src'])
            est = p['estimates'].get(b, {})
            line = f"  {b:7d}"
            share = 0.0
            for t in TS:
                errs, used = [], 0
                for d in targets:
                    ps = [s for s in pinged.get(d, ()) if s in cand[d]]
                    if not ps:
                        errs.append(MISSING_PENALTY_KM); continue
                    s0 = min(ps, key=lambda s: cand[d][s])
                    if cand[d][s0] < t or d not in est:
                        errs.append(dist[d][s0]); used += 1
                    else:
                        errs.append(get_distance(tuple(est[d]), addr[d]))
                if t == 10:
                    share = used / len(targets)
                line += f"{np.mean(errs):7.0f}/{q(errs):6.0f}"
            print(line + f"{share:14.0%}")

    # ---- D. model-free search rules on the same world ----
    def simulate(rule, seed=0, k0=3):
        rng = _random.Random(seed)
        order = {d: rng.sample(sorted(cand[d]), len(cand[d])) for d in targets}
        ps = {d: [] for d in targets}
        out, total = {}, 0
        bset = set(budgets)
        rnd = 0
        while total < budgets[-1]:
            progressed = False
            for d in targets:
                left = [s for s in order[d] if s not in ps[d]]
                if not left:
                    continue
                if rule == 'random' or len(ps[d]) < k0:
                    pick = left[0]
                else:
                    a = addr[min(ps[d], key=lambda s: cand[d][s])]
                    pick = min(left, key=lambda s: get_distance(addr[s], a))
                ps[d].append(pick); total += 1; progressed = True
                if total in bset:
                    errs = [dist[t][min(ps[t], key=lambda s: cand[t][s])]
                            if ps[t] else MISSING_PENALTY_KM for t in targets]
                    fs = np.mean([vstar[t] in ps[t] for t in targets])
                    fg = np.mean([bool(ps[t]) and good(t, min(dist[t][s] for s in ps[t]))
                                  for t in targets])
                    out[total] = (np.mean(errs), q(errs), fs, fg)
                if total >= budgets[-1]:
                    break
            if not progressed:
                break
        return out

    print(f"\n[D] model-free rules, round-robin over targets, NN estimate "
          f"(mean/median km | closest VP pinged | good VP pinged)")
    sims = {'random': simulate('random'),
            'descend (3 random, then VP nearest the lowest-RTT VP)': simulate('descend')}
    for nm, o in sims.items():
        print(f"  {nm}")
        for b in budgets:
            if b in o:
                print(f"    b={b:5d} ({b / len(targets):4.1f}/target) {o[b][0]:6.0f}/{o[b][1]:6.0f} "
                      f"| {o[b][2]:4.0%} | {o[b][3]:4.0%}")
    for b_name in ('random', 'smart_perfect'):
        if b_name in pd:
            bp = pd[b_name]
            print(f"  harness {b_name}: " + "  ".join(
                f"b={b}: {bp['errors'][i]:.0f}/"
                f"{np.median(list(bp['per_target'][b].values())):.0f}"
                for i, b in enumerate(bp['budgets'])))


MODES = {'calibration': report_calibration, 'dormancy': report_dormancy,
         'compare': report_compare, 'diagnosis': report_diagnosis,
         'cases': report_cases, 'world': report_world,
         'plateau': report_plateau,
         'oraclegap': report_oraclegap}


def main_report(mode, run_specs, world_fn, audit_fn=None, fig_dir=None):
    global FIG_DIR
    world = load_world(world_fn)
    old_fig = FIG_DIR
    if fig_dir:
        os.makedirs(fig_dir, exist_ok=True)
        FIG_DIR = fig_dir
    try:
        if mode == 'world':
            MODES[mode]([], world, audit_fn)
            return
        if mode == 'dashboard':
            # interactive per-target page for a whole run (geoloc_dashboard.py)
            from geoloc_dashboard import write_dashboard
            for spec in run_specs:
                fn = spec.split('=', 1)[-1].split(':')[0]
                name = os.path.basename(fn).replace('geolocator_run_', '').replace('.pkl', '')
                write_dashboard(fn, world, os.path.join(FIG_DIR, f'dashboard_{name}.html'))
            return
        runs = [load_run(s) for s in run_specs]
        if mode == 'plateau':
            # plateau rediscovers all arms itself; stash the pickle path
            report_plateau._run_file = \
                run_specs[0].split('=', 1)[1].split(':')[0]
        if mode == 'oraclegap':
            report_oraclegap._run_file = \
                run_specs[0].split('=', 1)[1].split(':')[0]
        MODES[mode](runs, world, audit_fn)
    finally:
        FIG_DIR = old_fig


def post_run_report(run_fn, world, out_dir, audit_fn=None):
    """End-of-pipeline debugging report (2026-07-21 user spec): after a
    comparison run lands, write the plateau report — text to
    <out_dir>/plateau.txt plus the per-arm plateau_<strategy>.png
    decomposition figures — into logs/<uid>/ automatically, so every
    run carries its own diagnosis.  `world` is the in-memory
    target_data (works for freshly sampled worlds that have no
    GEOLOC_WORLD pickle to reload).  report_plateau rediscovers every
    tracked arm from the run pickle itself; a run with no tracked
    greedy arm just writes an empty report."""
    global FIG_DIR
    os.makedirs(out_dir, exist_ok=True)
    report_plateau._run_file = run_fn
    txt = os.path.join(out_dir, 'plateau.txt')
    old_fig, old_stdout = FIG_DIR, sys.stdout
    FIG_DIR = out_dir
    try:
        with open(txt, 'w') as fh:
            sys.stdout = fh
            report_plateau([('all', None, None)], world, audit_fn)
    finally:
        sys.stdout = old_stdout
        FIG_DIR = old_fig
    print(f"post-run report: {txt} + plateau_*.png in {out_dir}/",
          flush=True)
