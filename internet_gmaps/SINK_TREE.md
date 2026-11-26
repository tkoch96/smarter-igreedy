# Sink-tree latency model: what is in, what is not

Code: `sink_tree.py` (model), `tests/test_sink_tree.py` (5 synthetic tests),
`traceroutes/eval_sink_tree.py` (held-out evaluation; `--fewshot` for the
few-measurements-per-source curve). Status as of 2026-11-24. Nothing committed.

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
- [ ] Keep unlocated hops (about 30%) as AS-only nodes, so pointers are deterministic and hidden legs keep an identity.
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
