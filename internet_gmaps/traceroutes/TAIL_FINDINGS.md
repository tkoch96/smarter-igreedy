# Latency model: where the big under-predictions come from (2026-12-05)

`python tail_report.py data` at commit 9278226 (route='ensemble'). Held out, 5 folds, 727,319 anchor pairs.

| | median error | within 10 ms | 99th pct | over by 100+ ms | under by 100+ ms |
|---|---|---|---|---|---|
| route guessed (the model) | 6.2 ms | 66% | 104 ms | 2,143 | 5,957 |
| route known (pair's own traced cities, delays from other pairs) | 5.1 ms | 72% | 78 ms | 557 | 3,272 |

The guessed-route row was rebuilt from scratch on 2026-12-05 and matches the 2026-11-30 numbers exactly.

Guessed vs real route (30,000 sampled pairs, cities = places within 50 km): same city sequence 41%; the guess
visits 87% of the real path's cities on average; 15% of guessed cities are not on the real path. Median error
4.6 ms when the sequence matches, 7.6 ms when it does not. (The 22% quoted on 11-30 compared exact node
sequences, network included.)

## The 5,957 pairs predicted 100+ ms too low

Their measured RTT is high: median 331 ms against 130 ms for all pairs.

1. **Would the real route fix it?** Fixed 2,619 (44%), partly 888 (15%), still 100+ ms low 2,450 (41%).
2. **Fixed group = long detours the guess missed.** The real route carries a median 174 ms more fibre delay than
   the direct path; the guessed route 6 ms. For 47% of these some candidate route the model built was within
   50 ms of the truth and lost the middle-of-candidates vote; for 53% no candidate was close.
3. **Not fixed even with the real route (2,450)**, first matching reason:

| pairs | share | reason |
|---|---|---|
| 808 | 33% | the other direction of the same pair measured 100+ ms faster: a one-way or momentary delay |
| 331 | 14% | 100+ ms jump into the destination host itself |
| 244 | 10% | 100+ ms jump between two hops placed in the same city |
| 706 | 29% | 100+ ms more than fibre allows between two hops placed in different cities |
| 361 | 15% | no single jump, delay spread along the path |

A third of this group measured above 450 ms.

## What the jumps look like

Most common steps carrying 100+ ms the located cities do not explain: Singapore to Singapore (170 pairs),
London to London (83), Frankfurt to Frankfurt (80), Quito to Miami (62; 460-550 ms for a 35 ms fibre hop),
Singapore to Miami (57), Los Angeles to Los Angeles (56). They sit mostly inside one carrier (NTT, Sparkle,
Arelion, Hurricane Electric, Cogent, Tata, PCCW, Telstra) or on Telxius out of Quito. A 150 ms jump between
two routers "in Singapore" means the second router is on another continent and the location database has it
at the near end of the link, or the carrier's tunnel hides the hops in between.

Hosts: 10 source and 10 destination hosts are on 28% of tail pairs, 50 + 50 on 65% (Quito 220 of its 724
pairs, Kabul 111, Phoenix 106, Montevideo 97; destinations Cyberjaya, Reston, Colombo, Perth).

## Reading

- About 59% of the tail is route prediction (fixed or partly fixed by the real route): long detours. Half the
  time a good candidate existed and the vote dropped it, so candidate choice (not only generation) matters.
- About 14% (808 pairs) is not a model error at all: the reverse direction says the pair is 100+ ms faster.
  Scoring against the lower of the two directions, or several samples, would remove them from the tail.
- The remaining ~27% is hop location or hidden path: the traced cities cannot produce the measured delay.
  This is the piece only better hop locations (run5 VM pings already place 66% of hops within 10 ms of a VM)
  or tunnel detection can fix.

## Update, later on 2026-12-05: five traceroutes per pair, new ladder order, run6 pings

Three changes, in order: (1) the location ladder asks the finest question first and keeps its two radii within
10x (sink_tree.LOC_LADDER); (2) the data is now the fastest of 5 traceroutes per pair spread over 24 h
(`fetch_anchor_mesh.py --samples 5`, `map_hops.py`; the single-sample files are in `data/single_sample/`);
(3) the 5,905 router addresses new to those traceroutes were pinged from 63 AWS locations (vm_campaign run6,
7 minutes, 5,188 answered).

| held out | pairs scored | median | within 10 ms | 99th pct | over by 100+ | under by 100+ |
|---|---|---|---|---|---|---|
| one sample, old ladder (above) | 727,319 | 6.2 ms | 66% | 104 ms | 2,143 | 5,957 |
| one sample, new ladder | 727,319 | 6.1 ms | 66% | 104 ms | 1,943 | 6,006 |
| fastest of 5, new ladder | 712,462 | 5.5 ms | 69% | 92 ms | 1,508 | 4,009 |
| + run6 pings | 712,333 | 5.5 ms | 69% | 91 ms | 1,488 | 3,986 |
| same data, route known | 712,333 | 4.5 ms | 75% | 68 ms | 267 | 1,781 |

Why one sample was not a measurement: a traceroute's three packets leave within a second or two. Anchor 7136
(Grenoble) had a two-minute event at 00:18-00:19 UTC on 2026-11-24 (an upstream router answering after 13-15 s,
everything behind it +500 ms) that put 400-900 ms on a quarter of its pairs; the same pairs measure 20-30 ms
all day. Ten such bursts covered 7% of the old tail; "the other direction is 100+ ms faster" fell from 808 pairs
to 18 with five samples.

Fewer pairs are scored because lower RTTs make more traced city sequences physically impossible (a wrong hop
location), and those pairs are excluded.

The tail of 3,986: with the real route known 58% fixed, 16% partly, 27% not. In the fixed group a good candidate
existed for 45%. Not fixed (1,073): jump between hops in different cities 37%, spread out 28%, same city 17%,
into the destination 16%, other direction faster 2%.

## Update, 2026-12-05 (night): better AS and location data for hops

`as_map.py` (AS per hop: PeeringDB exchange member interfaces and LANs, CAIDA prefix-to-AS, registry delegations,
then a neighbour rule on the path) and `relocate_hops.py` (candidates per address: exchange metro, IPinfo, RIPE IPmap,
each checked against every VM ping and anchor RTT; a VM labels a hop only under 2 ms, was 5 ms). Routers whose AS
is still unknown are separate nodes per address. bdrmapIT was considered and deferred.

- Hops with no AS: 13.1% -> 4.0% (200,000-traceroute sample); 3.7% of hops are a named member's interface at a
  named exchange. Router addresses located: 87% -> 97%; hops located 89% -> 99%.
- IPinfo vs IPmap on router addresses within 2 ms of one of our VMs: within 40 km 97% vs 92%; coverage of public
  addresses 100% vs 84%; physically impossible given a VM ping 2.4% vs 5.0%.
- The graph is finer: nodes 7,263 -> 15,808 (3,836 of unknown AS), places 1,674 -> 2,830.

Held out, same 708,082 pairs before / after (model unchanged: the vote hierarchy):

| | median | mean | within 10 ms | over by 100+ | under by 100+ |
|---|---|---|---|---|---|
| before | 5.42 ms | 10.9 ms | 69.8% | 1,334 | 3,993 |
| after | 5.59 ms | 11.0 ms | 69.2% | 1,314 | 3,851 |

Route known (all scored pairs): 4.5 ms / 75% / 252 over / 1,808 under  ->  4.6 ms / 75% / 227 / 1,545.
Same city sequence 42% -> 39%: with more hops located a path has more cities to get right. So the data is more
complete and more correct, the tails improve a little, and the typical guessed-route error is slightly worse.

## Where this stands and what to do next (2026-12-23)

Current numbers (erc-cpu rebuild 2026-12-12, matches the laptop): 711,734 held-out pairs; absolute error mean 11.1,
p25 2.3, median 5.6, p75 12.2, p95 40.5 ms; signed median -0.3 ms, p5 -29.1, p95 +22.1 ms; 69% within 10 ms;
1,330 over by 100+, 3,927 under by 100+.

Stories of misses that are not multi-route (a single source reaching one destination by two paths), each a rule gap:

1. **Makkah -> Rotterdam**: the destination network's global backbone decides where traffic leaves; no level asks
   "this AS -> destination AS, any city". Candidate rule: a `n->A` level keyed on destination AS only.
2. **Colombo -> Taipei**: one (AS, city) node covers two sites with different upstreams, and the source's own traced
   path was outvoted. Candidate: trust the source's own path (stitched) ahead of the vote when it reaches the
   destination region.
3. **Seoul -> Guam**: the `cn` vote routed NTT through a small edge network, and the prediction came out below the
   fiber floor. Candidates: an AS-relationship constraint (a tier-1 does not transit a stub) and clamp every
   prediction at the fiber floor.

Data bugs seen, not fixed: private (RFC 1918) hop addresses inherit locations from other anchors; database default
locations (e.g. Solna for some IPinfo/IPmap entries) pass the light-speed checks.

Decisions still open with Tom: keep the new AS/location data as the baseline (slightly worse median, better tails)
or revert; data bugs first or rule fixes first; whether to try the previous-hop rule before the exact tree pointer.
Not doing for now: bdrmapIT (deferred by Tom in favour of better data sets).

How to test a change: on erc-cpu, edit `sink_tree.py`, run `tools/paths_dash.sh fresh` (about 25 min; clears every
cached prediction), compare the header numbers on `latency.html` / `paths.html` with the line above, and record the
result next to the constant you changed and here.
