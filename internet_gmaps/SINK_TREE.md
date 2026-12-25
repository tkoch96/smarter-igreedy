# Sink-tree latency model: what is in, what is not

Code: `sink_tree.py` (model), `tests/test_sink_tree.py` (5 synthetic tests),
`traceroutes/eval_sink_tree.py` (held-out evaluation; `--fewshot` for the
few-measurements-per-source curve). The sections below "Current state" are the
2026-11-24 snapshot, kept for the history.

## Current state (2026-12-23)

- **Where to run**: all data (traceroutes, VM runs, caches) lives on erc-cpu in
  `~/tom/smarter-igreedy`, Python `~/tom/venv/bin/python`. The laptop checkout
  is code only. Dashboards: `tools/paths_dash.sh` (build / fresh / rebuild-data /
  serve), served from tmux `paths_dash` on erc-cpu, port 8091
  (`ssh -L 8091:127.0.0.1:8091 erc-cpu`, then `localhost:8091/paths.html`).
- **Data**: fastest of 5 RIPE traceroutes per anchor pair over 24 h
  (`traceroutes/fetch_anchor_mesh.py --samples 5`) plus run7 VM traceroutes as
  training-only paths. Hop AS from `traceroutes/as_map.py` (PeeringDB exchanges,
  CAIDA prefix-to-AS, registries, neighbour rule); hop location from
  `traceroutes/relocate_hops.py` (VM under 2 ms, else exchange metro / IPinfo /
  IPmap that survive every VM ping and anchor RTT). Unknown-AS routers are
  separate nodes per address.
- **Route guess** (default, route='ensemble'): candidates from the walk
  (`walk_loc`) plus routes stitched from the source's own traced paths; the
  lower-median candidate wins. At each hop the walk asks a hierarchy of vote
  questions, most specific first, and widens the area (150 km, 300 km, same
  country) inside each level before dropping to the next: tree pointer ->
  `pnn` (previous hop + AS + city -> destination AS+city) -> `nn` -> `cn` ->
  `nc` -> the city-to-city distance ladder (`LOC_LADDER`, finest first). The
  constants and every variant tried, with held-out numbers, are commented at
  `RULES`, `AREA_LADDER`, `LOC_LADDER`, `STITCH_K`, `DEDUP_ROUTES` in
  `sink_tree.py`.
- **Numbers** (held out, 5 folds, 711,734 anchor pairs): absolute error mean
  11.1 / median 5.6 / p75 12.2 / p95 40.5 ms; 69% within 10 ms; 1,330 pairs
  over by 100+ ms, 3,927 under by 100+. History and the tail analysis:
  `traceroutes/TAIL_FINDINGS.md`.
- **Open problems and next steps**: end of `traceroutes/TAIL_FINDINGS.md`.

## Idea

A node is a (network = AS, place) pair and nothing else; sources and
destinations are hosts sitting at a node. Routing is destination based, so the
routes toward one destination node form a tree rooted at it. Every belief
starts at the fiber model and is moved by data.

An RTT is split into four parts:

| Part | What it is | Learned from | How fast |
|---|---|---|---|
| fiber | 1.3 x floor between the endpoints | nothing (the prior) | - |
| path | 1.3 x (floor along the route - direct) | traceroutes only: a next-hop pointer per (node, destination node) | locks on one observation |
| nodal | fixed delay per node touched + per end host | RTTs only | average over many paths |
| edge | what is left on one specific edge (a hidden detour) | RTTs only | a few observations |

Nodal and edge are told apart by where the excess shows up (all of a node's
edges vs one edge) and are fitted jointly, the edge terms held tighter.

## Done

| Feature | How it is done now |
|---|---|
| Nodes | (AS, place) per located, RTT-consistent hop; hosts are not nodes |
| Fiber prior | cost 1.3 x round-trip floor (open floors, no transit policy); route "straight to the destination" |
| Path part | next-hop pointer per (node, destination node), most frequently seen, set by one observation |
| Nodal part | one delay per node, one per source host, one per destination host |
| Edge part | edge; edge x destination network; edge x destination node |
| Other | per-network stretch, global stretch, one constant per path |
| Fitting | one sparse ridge solve (MAP of the Gaussian model) on end-to-end RTTs only, ~12 s for 590k paths |
| Route for an untraced pair | (1) tree pointer; (2) the node's own pointer toward the destination's network, then country; (3) cheapest known neighbour that is in the tree; (4) what other networks in the same place do; (5) fiber prior |
| Output | every prediction comes with its four parts |
| Evaluation | random pairs held out; source hosts held out and given k measurements |

## Results (anchor mesh, 737k paths, 6,745 nodes, 1,027 source hosts, 728 destination hosts)

Share of held-out pairs predicted within 10 ms.

| Setting | Fiber model | Node offsets | Route known | Route guessed |
|---|---|---|---|---|
| Random pairs held out | 33% | 48% | 68% | 59% |
| ... inefficient paths only | 0% | 33% | 53% | 43% |
| New source host, 0 measurements | 31% | 34% | 54% | 47% |
| New source host, 3 measurements | 31% | 39% | 53% | 49% |
| New source host, 10 measurements | 31% | 43% | 57% | 51% |
| New source host, 100 measurements | 31% | 49% | 65% | 57% |

Mean ms per held-out pair on inefficient paths: measured 190 = fiber 124 +
path 26 + nodal 14 + edge 0 + other 20 (+ 6 unexplained).

Things learned along the way:
- Making a source a host at a shared (AS, place) node, not a private node, is
  what made zero-measurement sources work (route known 38% -> 54%).
- "Cheapest known neighbour" is an optimistic pick at busy nodes; the node's
  own behaviour toward similar destinations has to come first (48% -> 59%).
- A (node, destination) pointer agrees with its most common next hop 81% of the
  time, not 100%; most of the gap is probably unlocated hops being skipped.

## To do

Model
- [ ] The constant per path is +29 ms with a global stretch of -0.06: the fit prefers "1.24 x floor + 29 ms" to "1.3 x floor". Work out what that constant is (end hosts? every path's first and last node?) before trusting the nodal numbers in absolute terms; node delays are currently relative to it.
- [ ] Edge part averages ~0 on inefficient paths while nodal carries 14 ms: check the split on real cases (the hidden-leg examples) and whether the edge terms are shrunk too hard.
- [x] (done 2026-12-05, as per-address nodes) Keep unlocated hops (about 30%) as AS-only nodes, so pointers are deterministic and hidden legs keep an identity.
- [ ] Pointers are "most frequent"; make them a belief with the fiber path as prior mass, pooled across levels, overturned when later traces contradict.
- [ ] Destination sharing for a destination node never traced.
- [ ] Reverse paths (parked by decision). Transit-policy floors as the prior.

Fitting
- [ ] Prior widths, noise level and count thresholds are hand-set.
- [ ] Online updating and a per-prediction uncertainty, both needed inside the geolocator.

Data
- [ ] RTTs are the traceroute's own (matched same-hour pings to 0.3 ms on 40 pairs). Use mesh ping minimums throughout.
- [ ] Hop-location errors; only anchors so far, ordinary probes untested.

Evaluation and integration
- [ ] Hold out destinations, not only sources.
- [ ] Use as the geolocator's `RttModel`.
- [ ] Move the evaluation under `assess_geolocators.py --report` (repo rule).
