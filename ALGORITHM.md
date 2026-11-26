# SCULPTOR-igreedy: the complete geolocation algorithm

The system as of 2026-07-19, end to end: given a ping budget over a
measured (source, target) mesh, adaptively choose which pings to take
and turn them into location estimates.  Code map at the bottom.  What
is DEFAULT vs OPT-IN is stated explicitly per component — the "current
best known" invocation is at the end.

---

## 0. Problem shape and evaluation contract

- World: `n_src` vantage points (VPs, known locations) × `n_dst`
  targets (unknown), with a fixed set of MEASURED pairs and their
  min-RTTs (RIPE Atlas daily mesh + live campaign; worlds are sampled
  by `MeshDataLoader.load_good_mesh` — measured country-pair diversity,
  region caps ≤35%, ≥`min_meas` sources per target, mean ideal-oracle
  floor ≤500 km — and pinned as `cache/world_*.pkl` snapshots).
- Two phases (SIMULATION_ENVIRONMENT.md): SELECTION runs under honest
  information limits (no ground truth, no VP-to-VP distance tricks);
  EVALUATION scores great-circle error against truth at budget
  checkpoints.  Missing estimate = 10,000 km penalty.
- Every experiment runs through `assess_geolocators.py`; baselines
  `random` (random order + nearest-neighbor estimate) and
  `smart_perfect` (exact NN-perfect oracle: each target's
  geographically closest measuring VP once, provably optimal and
  monotone under NN scoring) are always included.

## 1. Base RTT physics (per arm)

Injected `RttModel` supplies `base_ms(vp, x)` — the modeled minimum RTT:

- **FiberFloorRtt** (the fiber arms): 1.3 × the fiber-atlas policy
  floor (internet_gmaps graph, TransitPolicy v3.8-geopolitical:
  terrestrial-only rules, island/ocean/corridor constraints, cable
  factors).  Per-VP node fields are disk-cached keyed by
  (policy, VP, graph, class).
- **GeodesicRtt(1.3)** (the honest twin): 1.3 × great-circle / 100
  km/ms.  Identical everything else; isolates the value of the atlas.

## 2. Additive EM learning (the model)

`rtt ≈ base_ms(vp, x_t) + X_src + X_dst`, with per-node offsets
X ~ (μ, σ²) held in one shared `AdditiveLatencyModel` across all
targets.

- **Online loop**: after every real ping the sample is recorded; every
  `model_refit_every=25` pings the model refits ALL (μ_s, σ_s², μ_t,
  σ_t²) closed-form from residuals against current estimates, shrunk to
  priors (default prior μ=5 ms — the ×1.3 floor is a bound, not a mean;
  prior strength S≈2; knobs GEOLOC_PRIOR_MU_MS / GEOLOC_PRIOR_STRENGTH /
  GEOLOC_MU_FLOOR_MS).  Offsets are clamped ≥0.
- **Params-first ordering** (load-bearing): the pinged region's location
  update is DEFERRED until after the refit — updating location first
  lets it absorb the pair's offset into distance and collapses μ̂_t
  (the wrong-fixed-point pitfall, twice re-discovered).
- **Checkpoint batch polish**: at every budget checkpoint a fresh
  params-first batch fit over everything measured
  (`additive_batch_em`), NN-anchored location inits; `polish_mode=
  'incremental'` re-optimizes only dirty/moved targets.  The final
  estimates handed to scoring come from this polish.
- **Known failure mode of the gaussian loss (measured)**: symmetric
  residuals + noise-proportional weights let detoured far readings
  outvote clean near ones — on the diverse small mesh the gaussian
  model's estimates at full budget were about twice as bad as plain NN
  on the SAME pings (the plateau report's decomposition regenerates
  this).  The one-sided loss (§5) is the fix; the legacy hard caps
  recover most of it too.

## 3. Location estimation (MAP) and fiber snapping

`additive_map_location(rows, starts, rtt_model, hard_cap_slope,
noise_model, wall_sigma_ms)`:

- Nelder-Mead from multi-starts: previous estimate + NN anchor (lowest
  RTT VP) [+ live estimates during polish under
  GEOLOC_POLISH_LIVE_STARTS=1, off by default].
- **Fiber snapping (graph-node search, DEFAULT for fiber arms;
  GEOLOC_NODE_SEARCH=0 disables)**: the objective is evaluated at EVERY
  atlas graph node in one vectorized pass (per-VP open-floor rows); the
  best node seeds an extra NM start; top-K nodes compete rescored under
  the full policy base; an off-infrastructure winner (the geodesic-
  fallback zone where mid-ocean estimates used to live) is REJECTED in
  favor of the best on-infrastructure candidate.
- Estimates are wrapped to canonical lat/lon.  Single-VP constraint
  sets anchor at the VP itself (a one-ping "ring" must not park on an
  arbitrary ring point and launder the offset).

## 4. Selection (which ping next)

One shared auction; per-target best-candidate bids cached in
`best_vp_cache`.

1. **Seeding**: unpinged targets bid 1e6 → every target gets one ping
   early.
2. **Exploit — risk-adjusted partition benefit** (`selection='phased'`
   bids via `risk_adjusted_utility_evaluator`): each target keeps a
   hypothesis SUPPORT SET (MAP + NN anchor + rings around the best VP,
   scored by profiled NLL with misfit-scaled tolerance, ≤8 points).  A
   candidate VP's benefit under hypothesis h = the support spread its
   predicted reading would eliminate (predictions within ~2σ survive);
   the bid is the 25th percentile of per-hypothesis benefits × the
   target's `gain_reliability` track record.  NOTE: under 'phased' the
   reliability EWMA is intentionally NOT updated (frozen 1.0) — the
   risk_gain mode that updates it was tried and rejected historically.
3. **Phase switch**: when the board's top bid < 50 km, the ping is
   diverted to EXPLORATION of unpinged pairs.  Non-sticky — a surprise
   can revive real bids.
4. **Physics-volume-weighted exploration (OPT-IN,
   `phys_uncertainty='explore'` / --phys-uncertainty explore)**: each
   target carries a model-free feasibility mask over graph nodes (node
   alive iff sloped floor ≤ measured rtt, for every measurement; can
   only shrink; violations that would empty it are skipped loudly).
   Explore draws are ∝ feasible-node count instead of uniform — a
   one-far-ping target (both ring lobes alive) is maximally uncertain;
   a one-5ms-ping target is done.  Draw telemetry verifies the
   weighting is live (chosen-draw weight percentile ≫ uniform; see the
   plateau report).
5. **Exact bid refresh (OPT-IN, GEOLOC_BID_REFRESH=exact)**: cached
   bids are recomputed for EVERY live target after each refit and each
   polish (plus focus-group rebuild).  Off = the historical stale
   cache, which left wrongly-zeroed targets unpinged for thousands of
   pings on large runs.  Integer K = partial-sweep middle ground.

## 5. One-sided residual loss (the current methodology; OPT-IN arm,
   noise_model='asymmetric' / --noise-model asymmetric)

RTT physics is one-sided: rtt = floor + nonnegative delay.  Detours are
near-certain; beating the floor is impossible.  The symmetric gaussian
prices both sides identically, which is the root of the measured
inversion class: many detoured far readings, each with a ring-shaped
gaussian pull, outvote one clean nearby reading, and the estimate lands
somewhere physically impossible (the Kazakhstan case: a 16.8 ms reading
from 472 km outvoted into an 8,000+ km error).

`ASYMMETRIC_NOISE` in the additive path is a PRODUCT of two factors
per measurement:

- **(a) ranking vs the MODEL MEAN** (base + learned offsets): detours
  (r ≥ 0) cost LINEAR Laplace `r/σ_fit` — bounded influence; a 200 ms
  detoured reading gently prefers "about 200 ms of fiber away" but can
  never outvote a clean reading.  Faster-than-mean costs a GENTLE
  gaussian at the fitted scale (a lucky path is mildly surprising,
  never a physics verdict).
- **(b) a near-uniform disk anchored at RAW GEODESIC physics** (slope
  1.0, NO fiber model, NO learned offsets): zero inside
  `d ≤ rtt×100 km`, quadratic wall of width `ADDITIVE_WALL_SIGMA_MS =
  2 ms` outside — "the target is DEFINITELY within this circle, but
  may be closer".  Steep-but-finite so optimizers can climb back in
  and artifact readings degrade loudly instead of zeroing the map.

Two anchor rules, both measured the hard way (pinned in
tests/test_asymmetric_additive.py; sweep figure
tests/plot_asymmetric_offset_sweep.py):

- The wall width must NOT be the fitted variance (the inversion
  pathology inflates the clean reading's variance, diluting its own
  wall), and 2 ms — not 5 — is needed so ~30 accumulated Laplace pulls
  cannot bend the edge by ~20 ms.
- The wall anchor must NOT be the model mean: the atlas over-predicts
  some floors and learned offsets inflate the reference, so a
  mean-anchored wall fires on honest readings AT THE TRUTH (the
  measured Bekasi/Tokyo failures of run `_asym_small_v1`: truth walled
  944-to-578 against a spot 3,000 km away).  Anchored at raw geodesic,
  the same target's truth wins 6-to-25.

Where it applies (all threaded from one constructor param):

- location estimation: the NM objective, the vectorized node scan, both
  polish paths, and batch-EM basin arbitration;
- utility estimation: the support-set profiled NLL (offset scored at the
  best of zero / clamped weighted mean / clamped weighted median), and
  the hypothesis-benefit elimination window — given a hypothetical
  truth, FARTHER hypotheses die inside a tight ±2·wall physics window
  while NEARER ones survive at the fitted scale.  Low readings
  therefore eliminate far hypotheses aggressively; high readings
  eliminate gently.

**The STRICT variant is the current best known** (built automatically
as the `greedy_phased_fiber_asym_strict` arm): `below_sigma_ms=5` —
a steep FIXED 5 ms width on the faster-than-mean side (strong ring
localization: "readings rarely beat expectation") — composed with a
HARD slope-1.0 geodesic disk, and `prior_strength=25` shrinkage on the
learned offsets/variances ("fiber model with small corrections": the
prior is worth ~25 readings, so a handful of detours can no longer set
a node's weights).  The ring stiffness is only safe in product with
the disk, which bounds the damage when the model mean over-predicts.

Regularization grid (2026-07-20, 23 arms over two adaptive waves,
runs `_priorgrid_w1/_w2`): prior strength has a broad optimum at
S≈20–30 (~150 km mean better than the legacy S=2; S≥100 over-shrinks),
variance CAPS only help when as tight as the prior itself (25 ms²)
and then merely match frozen variances; moderate-S + learned variances
beat both.  Run-to-run jitter on identical configs is ~±100 km mean /
±50 km median (replicates in wave 2) — differences under that are
noise.

Validation (regenerate with --report plateau, don't recite).  Sweep
over emulated offset inflation (tests/plot_asymmetric_offset_sweep.py,
300 real targets): strict dominates the soft product at every level
with zero >5 ms disk violations.  Same-run mesh comparison
(`_asym2_small_v1`, 2026-07-19, 8 arms): strict finishes FIRST of all
honest fiber arms — 1,571/1,085 km at b=8000 vs cap 1,785/1,069,
asym+cap 1,982/1,151, soft asym 2,216/1,286, gaussian fiber
2,523/1,898 — still descending at the last checkpoint, and the
estimator-vs-NN self-gap narrows to 1.29× (1,571 vs 1,217 on its own
pings; gaussian is 2.0×).  Remaining: §8.1 (NN gap not closed),
gate violations ~54 at b=8000 (slope-1.0 disk sits ON the gate line;
the 1.1-slope arms are strictly inside it and hit zero), and the
left-on-the-table channel is now the dominant loss (≈2,000 ignored
golden candidates — a SELECTION problem, not estimation).

**Superseded mechanism — hard geodesic caps** (`hard_cap_slope=1.1`):
the earlier point-fix for the same inversion class, a ~10⁴-weight soft
wall at `d_geodesic ≤ rtt×100/slope` bolted onto the gaussian
objective.  Still available as a constructor param / `--hard-cap-slope`
arm and pinned by tests/test_hard_cap.py, and it composes with the
asymmetric loss — but the one-sided loss is the principled form of the
same idea (the cap is its left tail), so new work should build on
`noise_model`, not the cap.

## 6. Physics validity gate (harness, always on)

At every checkpoint every strategy's estimates are checked against
every held measurement: estimate farther than `rtt×100 + 50 km` from a
measuring VP = physically impossible.  DEFAULT `GEOLOC_VALIDATE=warn`
(2026-07-19 user decision): loud itemized warnings, never kills an arm.
`=error` is the audit tripwire (kills model arms on first violation;
converter baselines always warn — NN can violate structurally).
The exact oracle passes with zero violations by construction.

## 7. Oracle and baselines

- `smart_perfect`: converter-aware.  Under NN scoring (default): exact
  closed-form perfect play — per target its geographically closest
  measuring VP, sorted by floor; only override-proof extras; idles
  leftover budget.  Monotone, floor-exact, ~1 s at 300×2204.  (The old
  50-candidate heuristic rose with budget — every pre-2026-07-15
  oracle curve understates the ceiling.)  Non-NN converters keep the
  legacy diverse ranking.
- `random`: random pair order + NN estimation.  On well-covered diverse
  meshes it is a STRONG high-budget baseline (estimation-free).

## 8. Known open problems (measured, ranked)

1. **Estimator vs NN crossover**: above ~4 pings/target the gaussian
   additive model's estimates lose to plain NN on identical pings.
   The one-sided loss (§5) targets exactly this; whether it closes the
   gap on the mesh is what the `_asym_small_v1` comparison answers —
   regenerate with `--report plateau` rather than trusting any quoted
   number.
2. **Mid-budget oracle gap**: honest arms need several times the
   oracle's budget to approach the mesh floor on the diverse mesh.

## 9. Key commands

The standard comparison run (arms: random floor, smart_perfect ceiling,
gaussian+geodesic twin, gaussian+fiber, asymmetric+fiber):

```bash
GEOLOC_WORLD=cache/world_100src_300dst_div4.pkl \
GEOLOC_BID_REFRESH=exact \
GEOLOC_AUDIT_SNAPSHOTS=cache/audit_<uid>.pkl \
python assess_geolocators.py \
    --noise-model asymmetric \
    --tag <uid> --budget-spacing log --budget-points 10 \
    --min-budget 100 --max-budget 8000 --workers 6 --no-breakdown
```

(`GEOLOC_AUDIT_SNAPSHOTS` records the auction board per checkpoint —
without it the narrative reporter's LEFT-ON-THE-TABLE section and the
plateau report's audit views are empty.  Run records now also store
believed positions per checkpoint.)

- Arms run in PARALLEL child processes by default (each arm is
  single-core-bound; `--serial` restores one-at-a-time, halving peak
  memory; parallel logs interleave and print `--- Launching <arm>
  (parallel) ---`).
- Always pin `GEOLOC_WORLD` (worlds drift with the campaign DB);
  `--sample-only` builds/inspects a world without running.
- Extra arms via flags: `--hard-cap-slope 1.1` (legacy cap arm),
  `--phys-uncertainty explore` (physics-volume exploration arm);
  `--strategies a,b` filters arms (random + smart_perfect always ride).

Analysis (the ONLY sanctioned paths — no one-off scripts):

```bash
python assess_geolocators.py --report plateau \
    --run all=cache/geolocator_run_<shape>_<uid>.pkl \
    [--audit cache/audit_<uid>.pkl]      # + compare|calibration|
                                         #   dormancy|cases|world
python report_decisions.py --uid <uid>   # narrative waste/left-on-table
```

`report_decisions.py` also renders one world-map PNG per top case
(truth, believed location, every measurement VP colored by how far the
reading overshot the model, the ignored golden ping) into
`logs/<uid>/decisions/` (each run keeps ALL its artifacts under
`logs/<uid>/` — run.log, decision figures); `--no-figures` skips them.

Unit tests for the estimation layer: `pytest tests/test_asymmetric_additive.py
tests/test_hard_cap.py tests/test_probabilistic_helpers.py`; demo
figures: `tests/plot_asymmetric_additive.py` (synthetic miniature),
`tests/plot_asymmetric_real_world.py` (real-measurement world map).

## Code map

| piece | where |
|---|---|
| harness, arms, sampler, validity gate | assess_geolocators.py (`MeshDataLoader`, `build_configured_comparator`, `_validate_estimates`) |
| greedy: auction, phases, phys masks, bid refresh | iterative_greedy_geolocator.py |
| regions, hypothesis supports | feasible_region_maintainer.py |
| additive model, MAP + node search + one-sided loss (+ legacy caps), batch polish | probabilistic_helpers.py |
| oracle | perfect_geolocator.py |
| analysis (ONE path) | geoloc_analysis.py via `--report`; report_decisions.py (narrative shell) |
| fiber atlas | internet_gmaps/ |
