# Cloud-VM measurement pilot (2026-11-25/26)

Goal: seed geolocation with pings and traceroutes from cloud VMs to one address
per routed /24. This pilot ran 3 AWS VMs (Virginia, Frankfurt, Tokyo; t4g.small)
for about 75 minutes. All VMs are terminated. Cost about $0.15.

Scripts: `launch.sh`, `pv.sh` (ssh/scp by region), `setup_vm.sh`, `run_ping.sh`,
`run_zmap4.sh`, `run_trace.sh`, `run_scamper100k.sh`, `conntrack_by_size.sh`,
`teardown.sh`, `analyse_ping.py`, `analyse_trace.py`. Data in `data/`, raw output
in `results/<region>/`. The security group and key pair `geoloc-vm-pilot` are left
in the three regions (free).

## Targets

- 12,244,675 routed /24s (RIPE RIS dump, prefixes seen by >= 10 peers).
- Sample: 10,000 random routed /24s, every address pinged once from Virginia.
  3,941 blocks (39%) had at least one responder; the median responsive block had
  23 responders. `.1` answered in only 1,024 blocks (10%), so a fixed-octet target
  list is not good enough: a hitlist (ISI, or our own sweep) is required.
- Pilot target list: fastest responder of each of the 3,941 blocks + 912 RIPE
  anchors with known location = 4,853 targets.

## Ping tools

| Tool | RTT error vs scamper | Speed | Verdict |
|---|---|---|---|
| scamper ping | reference | capped at 10k packets/s | accurate, slow ceiling |
| fping | within 1 ms | slower | accurate, not for scale |
| zmap 2.1.1 (Ubuntu package) | +40 to +550 ms | fast | RTTs unusable; also hangs on AWS unless the gateway MAC is passed with `-G` |
| zmap 4 (built from source), default batching | +2 to +31 ms at 2k packets/s | fast | error = send batch of 64 packets |
| zmap 4, `--batch=1` | median +0.07 ms | sent 191k packets/s on a t4g.small | use this |

## AWS limit that sets the rate

AWS always connection-tracks ICMP, and the tracking table is 153,909 entries on
t4g.nano, t4g.small and c7g.large alike (615,653 on c7g.2xlarge). Replies from
the same 2.56M-address sweep:

| Rate (packets/s) | Replies | Dropped by AWS tracking |
|---|---|---|
| 10,000 | 166,978 | 0 |
| 20,000 | 91,964 | 1.8M |
| 30,000 | 56,226 | 2.1M |
| 50,000 | 37,484 | most |
| 100,000 | 18,906 | most |

So an AWS VM of any small size is good for about 10k ICMP packets/s. Scale by
running more of the smallest VMs per region, not bigger or faster ones.

## Ping results

- Echo replies (of 4,853): Virginia 4,772, Frankfurt 4,759, Tokyo 4,373.
- The 394 targets that answer Virginia and Frankfurt but not Tokyo are all in
  mainland Chinese networks (AS4837, AS4134, Alibaba, China Mobile, Tencent).
  Not retested with a second Tokyo address.
- 843 anchors answered all three VMs: the lowest-RTT VM was the geographically
  nearest VM for 98.6%; no RTT beat the speed of light in fibre; RTT was a median
  1.89x the straight-line fibre floor (10th-90th percentile 1.41-2.86).

## Traceroute tools (same 4,853 targets, per VM)

| Tool / mode | Probes per target | Reached destination | Hops per trace | Router addresses |
|---|---|---|---|---|
| scamper ICMP-paris | 11 | 79-89% | 8.4-8.8 | 11.3-13.2k |
| scamper UDP-paris | 12.5 | 36-40% | 8.0-8.5 | 11.3-13.6k |
| yarrp ICMP | 32 | (does not log echo replies) | 7.3-8.0 | 11.6-13.3k |
| yarrp UDP | 32 | 19-22% | 11.1-11.4 | 10.7-12.4k |
| yarrp TCP ACK | 32 | 5% | 6.9-7.4 | 10.4-11.9k |

- scamper ICMP-paris gives the most complete paths for a third of the probes.
- yarrp was CPU-bound at about 4.6k packets/s on this instance whatever rate was
  requested, so it is no faster than scamper here.
- flashroute.rs builds but writes a topology graph, not per-hop RTTs; the original
  FlashRoute needs Bazel and was not built.
- Scale test: scamper, 100,000 random routed /24s (random host), 10k packets/s:
  132 s, 12 probes per target, 6.9 hops per trace, 11% reached the (mostly
  unresponsive) destination, zero tracking drops. That is 756 targets/s per VM.
  Output 2.4 KB per trace as JSON (30 MB gzipped per 100k).

## Validation of the raw output (`validate.py`, output in `results/validate.txt`)

Run after the fact on 2026-11-26. Two errors found in the first analysis, both fixed above:
- 25 "host unreachable" messages from routers were counted as ping replies
  (about 11 targets per VM). Echo replies only are counted now.
- Hop and router-address counts in the traceroute table include AWS-internal
  hops (240.0.0.0/4 and private space, 27-38% of responding hops, almost all in
  the first 4 TTLs). Public hops per trace are 5.4-5.7, public router addresses
  10.3-11.9k per VM.

What held:
- Ping: exactly one record per target, no reply from an address other than the
  one probed, no zero or negative RTTs, 2-3 duplicate replies per VM, 5 targets
  over 1 s. Spread between the 3 probes: median 0.3 ms, 90th percentile 3.8 ms,
  99th 80 ms, so one probe per target is not enough.
- Cross-VM physics on all 4,360 targets answering three VMs: 11 (0.3%) have RTTs
  that no single location can produce (9 are under 20 ms from all three
  continents): anycast. Listed in `results/anycast_suspects.json`; a full pass
  must drop these. No anchor is among them.
- Anchor RTT / straight-line floor: 12 of 2,408 pairs outside 1-6x, none below
  1; the high ones are Russia/Central Asia seen from Tokyo via Europe (real
  detours).
- Traceroute: one trace per target, no echo reply from a wrong address, loops in
  0-0.1% (0.4% on the 100k random set). The traceroute's destination RTT matches
  the separate ping minimum to a median 0.1-0.25 ms; 4-6% differ by more than
  10 ms (one probe against the best of three). 1.3-2.4% of intermediate hops
  are over 20 ms slower than the destination (slow ICMP generation), so hop RTTs
  need a minimum over repeats or a filter before use.
- yarrp against scamper at the same (target, TTL): same router address 86-87%
  (the rest is load balancing between runs), RTT difference median 0.02 ms.
- zmap 4 `--batch=1` was compared with scamper in Virginia only, one probe:
  median +0.07 ms, 7% of targets off by more than 5 ms (single-probe jitter).
  The three-VM zmap 4 files (`z4_*.csv`) used default batching and are off by a
  median 16 ms; do not use them.

Not checked: whether hop addresses geolocate plausibly, reverse-path effects,
and the 2.56M-address sweep beyond its reply counts.

## Updated estimates for a full pass (about 100 VMs)

| Stage | Volume | Wall time | Cost |
|---|---|---|---|
| Hitlist by own sweep (once) | 3.13B probes, ~200 GB | ~50 min on 100 VMs | $9-18 egress |
| Ping, 3 probes to ~4.8M responsive /24s from every VM | 14.4M per VM, ~92 GB total | 24 min | within free egress if unused, else ~$8 |
| Traceroute from the 5 lowest-RTT VMs | 24M traces, ~290M probes, ~18 GB | 5 min if evenly spread; busiest region needs ~8 VMs to stay near 10 min | ~$2 |
| VMs: 100-130 t4g.nano for ~1 h, incl. public address | | | ~$1-1.50 |
| **Total per pass** | | **about 1 hour including boot and upload** | **~$3-12** |

Open points: only 17 AWS regions are enabled on the account (the rest need an
opt-in in the console); other providers need accounts; the IAM user cannot read
SSM parameters (AMI found via describe-images instead).

## First pass limited to the corpus /24s (scoped 2026-11-26, not run)

Tom's call: before sweeping all 12.2M routed /24s, cover only /24s holding an
address already seen in the geolocation corpus. Lists: `data/corpus24.npy`
(69,707 blocks, /24 as uint32 >> 8) and `data/corpus24_nopilot.npy` (45,996,
without hops first seen in this pilot's own traceroutes).

| Source | /24s | New on top of the rows above |
|---|---|---|
| Campaign destinations + surrogates (workstation state.sqlite) | 4,045 | 4,045 |
| RIPE probe inventory (campaign sources) | 13,221 | 10,352 |
| RIPE probe dump Feb 2026 (all probes, many never used) | 31,135 | 23,676 |
| Anchor list | 1,675 | 43 |
| Legacy ping mesh | 909 | 0 |
| Anchor-mesh traceroute hops | 9,117 | 7,880 |
| VM pilot traceroute hops | 28,893 | 23,711 |

Sweep of all 256 addresses: 17.8M probes, 30 min on one VM, about 1 GB out.
Whole pass (sweep + ping from every region + traceroutes from the 5 lowest-RTT
VMs) on one VM per enabled region: under 1 hour, under $1.

## Run 1: corpus /24 pass, 17 AWS regions (2026-11-26, done)

One t4g.small per enabled region, up about 35 minutes, all 17 terminated and
verified. Cost about $0.30-0.50. Everything is in `run1/` (334 MB); checks in
`validate_run1.py`, output `run1/validate.txt`.

Scripts: `build_corpus.py` -> `fleet_setup.sh` -> `fleet_sweep.sh` (zmap, sharded
over the VMs) -> `pick_targets.py` -> `fleet_ping.sh` -> `assign_traces.py` ->
`fleet_trace.sh`; `all.sh`/`pv.sh` to reach VMs, `teardown.sh` to end.

| Stage | Result |
|---|---|
| Corpus | 187,179 addresses in 69,707 /24s |
| Sweep (17.8M addresses, split over 17 VMs, 4.5 min) | 4.42M responders (24.8%); 122,415 of the corpus addresses answer |
| Targets | 58,658 blocks with a responder (84%): 40,773 a corpus address, 17,885 fastest sweep responder; 11,049 blocks silent |
| Ping (3 probes, every VM, 62 s) | 58,494 answered at least one VM; 52,353 answered all 17 |
| Anycast | 21 targets physically impossible for one place (`run1/anycast.json`) |
| Traceroute (5 lowest-RTT VMs, 2 min) | 291,411 traces, 2.45M probes, 93.5% reached the destination |
| Router addresses | 101,877 public, 58,936 not in the corpus before, in 8,597 new /24s |

Lowest RTT from any VM (58,473 unicast targets): median 16.9 ms; within 5 ms
(500 km at most) 16.7%, 10 ms 32.7%, 20 ms 55.8%, 50 ms 84.2%.

Checks: one record per target per VM, no echo reply from a wrong address, no
RTT <= 0, loops 0.06%, traceroute destination RTT within a median 0.07 ms of the
ping minimum (2.4% differ by >10 ms). 735 anchors with known location: lowest-RTT
VM is the nearest VM for 78%, one of the 3 nearest for 96% (Europe has five VMs
close together). Two anchors have a wrong location in RIPE's list: 62.144.62.254
("Frankfurt") is 0.6 ms from Mumbai, 163.227.185.15 ("Coffs Harbour") is 0.7 ms
from Sydney.

Lessons for the full pass:
- AWS dropped 41% of sweep probes at 9k packets/s on this responsive space (zero
  drops at 4k). The 10k figure above held only for mostly silent space. Use 4k
  per VM on responsive targets: the full ping pass is then about 60 min on 100
  VMs, or 24 min on 250.
- 41.6% of hops are AWS-internal; the median trace has 3 public hops, because
  targets near a VM are few hops away.
- Sweep responder RTTs came from different VMs (sharded), so "fastest sweep
  responder" is only roughly the fastest.

## Runs 2 + 3: every AWS location reached, 61 in all (2026-11-26, done)

Same 58,658 targets as run 1. Run 2: 17 default regions + 31 Local Zone metros
(48 VMs). Run 3: 13 of the 17 opt-in regions (Tom enabled them in the console;
UAE refused RunInstances, Tel Aviv/Calgary/Bahrain were still enabling). All 61
VMs terminated and verified. Cost about $2-3. Data in `run2/` and `run3/`
(`run3/ping_min_all.json` = min RTT per VM per target for all 61), checks in
`validate_run.py` -> `run3/validate_all.txt`.

| Locations | Median lowest RTT | within 5 ms | within 10 ms | within 20 ms |
|---|---|---|---|---|
| 17 default regions | 16.9 ms | 16.7% | 32.6% | 55.8% |
| 30 regions | 14.3 ms | 21.2% | 37.9% | 61.2% |
| 61 (regions + Local Zones) | 9.5 ms | 32.4% | 51.7% | 74.0% |

355,739 traceroutes (5-10 per target, since run 3 added traces on top), 93.3%
reached, 106,588 public router addresses (63,232 new to the corpus). 53.8% of
hops are AWS-internal. Checks clean (one record per target per VM, no wrong-source
replies, 21 anycast targets, 19 of 44,734 anchor pairs faster than light, all
from the mislocated anchors or city-centre coordinates used for VM sites).

Local Zone notes: opt-in works with the ray-cluster user (region opt-in does
not); they need a subnet in the default VPC (created, tagged geoloc-vm-pilot,
172.31.200+.0/24), gp2 root volumes, and x86 or c6gn types (`launch_lz.sh`).
Their connection-tracking allowance is smaller (t3.medium 51k, c6gn.medium 77k),
so the fleet scripts set the rate to allowance/40 (1,282-3,847 packets/s).

`remeasure.py --targets FILE --out DIR [--pings 3] [--trace-vms 5]
[--locations all|regions|zones] [--dry-run]` does the whole thing in one
command (parallel per VM, single join before traceroutes, terminate in finally).
Written 2026-11-26, dry-run only; NOT yet run live.

## VM prior in the geolocation harness (2026-11-26, preliminary)

`assess_geolocators.py --data merged --vm-prior internet_gmaps/vm_campaign/run3/ping_min_all.json
--vm-prior-exclude internet_gmaps/vm_campaign/run3/anycast_all.json` restricts
the world to targets the VMs measured, drops faster-than-light sources, attaches
the 3 lowest-RTT VMs per target as `target_data['prior_meas']` (free; budgets
count RIPE pings only, 0 is valid) and adds `*_prior` arms next to their
no-prior twins. Code: `vm_prior.py`, `landmark_walk_geolocator.py`, `use_prior=`
on Random/Perfect/Iterative_Greedy, `tests/test_vm_prior.py` (9 tests).
Logs: `logs/vmprior/{small,big}.log`; worlds `cache/world_*_vmprior_{s,b}.pkl`.

Big world, 946 targets x 3,000 probes (mean / median km):

| RIPE pings per target | random | random + prior | landmark walk + prior | oracle | oracle + prior |
|---|---|---|---|---|---|
| 0 | 10000 / 10000 | 813 / 346 | 813 / 346 | 10000 / 10000 | 813 / 346 |
| ~0.5 | 8574 / 10000 | 809 / 342 | 806 / 346 | 4716 / 8 | 235 / 13 |
| ~1 | 7685 / 10000 | 806 / 339 | 806 / 350 | 222 / 8 | 234 / 10 |
| ~4 | 5110 / 4136 | 783 / 332 | 794 / 327 | 222 / 8 | 234 / 10 |
| ~17 | 3480 / 1492 | 726 / 298 | 741 / 281 | 222 / 8 | 234 / 10 |

Findings so far:
- The prior is worth far more than 17 random pings per target.
- The landmark walk barely improves on the prior. Cloud VMs have very low RTTs,
  so under "lowest RTT wins" a probe that is geographically closer often loses
  to the VM: the nearest probe has a higher RTT than the best VM for 51% of
  targets. The same effect makes the oracle slightly worse with the prior.
- Small world (200 x 300): `greedy_phased_geo_prior` starts at 922 / 280 km and
  gets WORSE with pings (1421 / 697 at 16 per target), with up to 100 physics
  violations. Not yet diagnosed. Fiber / heteroscedastic arms not yet run.

### Greedy + prior: diagnosis (2026-11-26)

- The arm that degraded (`greedy_phased_geo_prior`) is the plain gaussian
  additive greedy: no hard distance cap, symmetric loss. With the prior it holds
  sub-millisecond VM readings and still moves targets thousands of km away
  (one target with a 0.4 ms VM reading ended 4,214 km off with a fitted target
  offset of 98 ms), and it spent up to 185 pings on such a target.
- The strict / heteroscedastic settings (asymmetric noise, below_sigma 5,
  hard_cap_slope 1.0, prior_strength 25, rel_sigma 0.15, trust 40 ms), run on
  the same world with a geodesic base, do not degrade: 944/327 -> 697/303 km at
  4 pings per target, zero cap violations. That is about the landmark walk
  (766/302) and well short of the oracle (557/188).
- Where its pings go (small world, 800 pings): none to the 120 targets whose
  best VM RTT is under 15 ms, 66% to the 25 targets above 40 ms; pinged probes
  are a median 4,000 km from the target and only 3% return an RTT below the
  best VM's.
- Tried and removed: capping the model's offsets at each pair's lowest RTT. No
  measurable change (690/291 vs 697/303).
- The small world has little headroom (300 probes; oracle 188 km median). The
  big world (3,000 probes; oracle 10 km) is the real test; our arm had not
  finished its first checkpoint there after 7 minutes.

Correction (same day): the gaussian arm's solver is not at fault. Its objective
has no disc term and a fitted per-target sigma; for a target holding a 0.4 ms VM
reading the sigma grew to 54 ms, so placing it 2,462 km away cost that reading
only 1.4. Re-solving the same measurements with the product likelihood + hard
cap gives 67 km. The prior twin was built on the wrong (gaussian) arm; the
default prior lineup now uses `greedy_strict_geo[_prior]` (product likelihood,
geodesic base).

Mid world, 300 targets x 1,000 probes, harness run `_vmprior_m` (mean / median km):

| RIPE pings per target | random | random + prior | landmark walk + prior | strict greedy | strict greedy + prior | oracle | oracle + prior |
|---|---|---|---|---|---|---|---|
| 0 | 10000 / 10000 | 825 / 300 | 825 / 300 | 10000 / 10000 | 1098 / 300 | 10000 / 10000 | 825 / 300 |
| 1 | 7729 / 10000 | 820 / 296 | 810 / 306 | 6535 / 5864 | 934 / 296 | 422 / 36 | 388 / 28 |
| 2 | 6475 / 7644 | 815 / 290 | 808 / 304 | 5298 / 4429 | 801 / 293 | 422 / 36 | 388 / 28 |
| 4 | 5352 / 4417 | 815 / 289 | 806 / 302 | 4105 / 2835 | 667 / 273 | 422 / 36 | 388 / 28 |
| 8 | 4240 / 2236 | 811 / 286 | 761 / 275 | 2805 / 1359 | 654 / 273 | 422 / 36 | 388 / 28 |

Strict greedy + prior: best honest arm on the mean from 2 pings per target
(654 vs 761 for the walk at 8), level on the median, far from the oracle
(388 / 28 with half a ping per target). At 0 pings its mean (1098) is worse than
taking the lowest-RTT VM's location (825). The big world (946 x 3,000) was
abandoned: no first checkpoint after an hour (the greedy bids over ~2,000
candidate probes per target).

**Correction, 2026-11-27.** Every table above this line was produced with
`--no-fiber`: the "greedy" columns are `greedy_strict_geo` / `greedy_strict_sink`,
stand-ins on straight-line or traceroute distance with no fiber model and no
fiber snapping. They are not the project's method. Those arms have been removed;
their replacements are `hetero_trust_geo` / `hetero_trust_sink` (exact copies of
`hetero_trust` with the base latency model swapped) and must be run next to the
reference arms (`--strategies reference`, fiber on, `--noise-model asymmetric`).

## run4, 2026-11-27: every endpoint address, and stand-ins for the silent ones

`remeasure.py --targets run4/targets.txt --out run4` (first live use of the one-command driver; 43 min wall,
62 of 65 locations: UAE refuses launches, Honolulu Local Zone had no capacity, Bahrain's API endpoint timed out;
Tel Aviv and Calgary are new). Targets: 90,546 = the 58,658 one-per-/24 targets + every anchor / probe /
campaign-target address itself (44,019; 27,679 never pinged directly before) + one address per corpus /24 that
never answered the sweep (11,049). Zero conntrack drops in every ping and traceroute stage.

- 60,271 answered some VM (median lowest RTT 9.5 ms, 52% under 10 ms).
- 30,275 answered no VM. Each was tracerouted from ALL VMs (`--trace-silent`, default on) and the last public
  router that answered is recorded in `lasthop.json`: every one of them has such a router from some VM.
- `build_prior.py run4`: a silent target gets stand-in readings only if its most common last-hop /24 is the
  last hop from >= 5 VMs and >= 50% of the VMs that traced it: 20,217 accepted (67%). `ping_min_all.json`
  then holds answered pings plus stand-ins; `standins.json` says which; `anycast_all.json` flags 1,907
  targets no single location explains (1,883 of them stand-ins whose last-hop /24 is used in many places).
- Check against 937 stand-ins with a known location: 6.6% have a reading faster than light allows to the
  registered location, against 1.3% for addresses that answered themselves. So roughly one stand-in in
  twenty is short of its destination: treat stand-in readings as approximate, not as hard limits.
- In the under-20 ms world, probes with a VM prior go from 617 to 949 of 1,000 (273 by stand-in).

## run5, 2026-11-27: every remaining corpus address (the router hops)

One-per-/24 target selection had left 114,518 corpus addresses (traceroute hops) unpinged from the fleet; a
carrier's /24 holds routers on several continents, so a neighbour says nothing (184.104.193.0/24: Osaka, Paris,
Frankfurt, Virginia, California). run5 pinged all of them from 63 locations, pings only: 84,461 answered.
With run4 every corpus address is now pinged individually from every VM. `locate_routers.py run4 run5` places
each by its lowest-RTT VM (-> run5/vm_locations.json): of 143,160 hop addresses 108,912 answer; 36% are within
2 ms of a VM, 50% within 5 ms, 66% within 10 ms. Against the hop-location database: of 36,556 addresses within
2 ms of a VM that the database also locates, it is physically wrong for 1,988 (5%).

Timing of run5 (30 min wall, ~8 min useful): boot + tool install ~2.5 min; ping 72-273 s on the VM (rate =
conntrack allowance / 40); all results down by 467 s; then ~20 min idle on Bahrain's unreachable API endpoint
(launch retries, then the terminate sweep). remeasure.py now skips unreachable regions up front, bounds every
AWS call, and terminates all regions in parallel.

## run6, 2026-12-05: router addresses new to the five-sample traceroutes

`remeasure.py --targets run6/targets.txt --out run6 --trace-vms 0 --no-trace-silent`: 5,905 hop addresses that
appeared when the anchor-mesh traceroutes were refetched (5 per pair) and had never been targeted. 63 of 65
locations, 7 minutes wall, 5,188 answered, zero conntrack drops, all VMs terminated. `locate_routers.py run4 run5
run6` -> run6/vm_locations.json; `traceroutes/relocate_hops.py --vm-pings` now takes run4, run5 and run6: hops
placed in a VM city 37% -> 43% of addresses.

## run7, 2026-12-05: traceroutes from every VM to every RIPE anchor

Tom: the anchors are too small a set of sources for network-specific routing rules; trace from every VM to every
destination of the anchor measurements. `remeasure.py --targets run7/targets.txt --out run7 --pings 5 --trace-vms 99
--no-trace-silent` (targets = the 1,113 active anchors with an IPv4 address): 63 locations, 8.5 minutes, 1,036 anchors
answered some VM, 65,050 traceroutes, 61,274 reached, zero conntrack drops, all VMs terminated.

Into the latency model: `traceroutes/map_hops.py DATA --vm-traces ../vm_campaign/run7` appends them to paths.jsonl.gz
with each VM as a source host of negative id (DATA/vm_sources.json); `eval_sink_tree.setup()` trains on them and never
scores them (`SINK_NO_VM=1` leaves them out). 75,568 hop addresses in total now; 3,078 public ones from run7 have never
been pinged from the fleet (run8/targets.txt is ready, NOT run).

Amazon carries traffic a long way before handing it off: the first non-Amazon hop is at a median 39 ms from the VM
(within 5 ms for 22% of paths), and more than half the end-to-end RTT is inside Amazon for 49% of paths. AWS has no
routing-preference switch like Google's Standard Tier / Azure's Internet routing that we know of.

Effect on held-out anchor-pair prediction with the model unchanged (712,324 pairs): without the VM paths median
5.47 ms, 69.5% within 10 ms, over / under by 100+ ms 1,495 / 4,003; with them 5.52 ms, 69.3%, 1,487 / 4,083. No gain
yet: the route rules do not use them beyond the existing ladder. The network-specific rule
((network, city) -> (network, city) votes, falling back to (city, city)) is the next step.

## run8, 2026-12-05: the router addresses run7 revealed

Pings only, 3,078 addresses, 63 locations, about 7 minutes, 1,809 answered, all VMs terminated.
`locate_routers.py run4 run5 run6 run8` -> run8/vm_locations.json; `relocate_hops.py --vm-pings` takes run4-run8:
29,955 of 75,568 hop addresses (40%) are placed in a VM city. Held out with the model unchanged: without the VM
paths 5.47 ms / 69.5% / 1,495 over / 4,003 under (identical: none of these addresses is on an anchor path); with them
5.50 ms / 69.4% / 1,485 / 4,106.
