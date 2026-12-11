# hop_audit — which traceroute hop labels to trust, and where the others are

`hop_audit.py` takes traceroutes whose hops carry a geolocation label (IPinfo by
default, RIPE IPmap as fallback) and, for every public hop, says whether the
label is physically possible given the RTTs, flags labels that contradict
where the hop's network is present, and suggests a location for hops that are
unlabelled or rejected. Its purpose is to keep wrong hop locations out of the
latency model: a São Paulo→Frankfurt path whose hops are labelled São Paulo,
Frankfurt, LA, London poisons any rule mined from it.

```bash
# needs DATA_DIR/paths.jsonl.gz + anchors.json [+ vm_sources.json] from map_hops.py
python hop_audit.py DATA_DIR [--every 58] [--show BR DE CL SA]
# -> DATA_DIR/paths_audited.jsonl.gz + label-quality stats for IPinfo and IPmap
```

Library use: `audit_path(src_latlon, hops, HopLocator(), dst_latlon, rtt)` with
`hops = [{'ip', 'rtt', 'as'} | None]`; every returned hop carries `label`, `ixp`,
`status` (`kept` / `rtt_violation` / `unlabelled` / `private`), `off_footprint`
and `hint`.

Inputs on `erc-cpu`: IPinfo `~/data/ipinfo/standard_location.mmdb` (snapshot
2026-11-27), PeeringDB dumps `~/data/peeringdb/` (2026-12-11), RIPE Atlas
anchor-mesh traceroutes + IPmap + RIS whois `~/data/anchor_mesh/` (2026-12-11,
fetched with `fetch_anchor_mesh.py`, mapped with `map_hops.py`).

## Method

### 1. RTT consistency without assuming symmetric routing

The bound follows the RevTr geolocation note. For hop *k*, with `F_k` the
great-circle length of the forward path `src → … → hop_k` through the hops
already accepted:

```
rtt_k  >=  (F_k + gc(hop_k, src)) / 200 km/ms  -  2 ms slack
```

The return path is unknown, so it is modelled as the direct great circle back
to the source. That is its only defensible lower bound: forward and reverse
AS paths are identical for only 13 % of 4-AS-hop paths and under 4 % of longer
ones (RevTr measurements). This differs from `map_hops.consistent_chain`, which
measures between consecutive hops and so assumes the reply retraces the
forward path (see the comparison with Tom's pipeline below).

A violation does not say *which* label is wrong: an earlier bad label inflates
`F_k` for every hop after it. So rather than walk the path and reject at the
first violation, the audit keeps the **largest set of labelled hops that are
mutually consistent** (longest path in a DAG; ties go to the shorter forward
length). One impossible label then costs only itself, and later hops are not
collateral damage.

### 2. PeeringDB as location facts

- **IXP peering-LAN addresses** (`netixlan`, `ixpfx`) are tied to their
  exchange, placed at its medoid facility (`ixfac`). Exchanges whose
  facilities span more than 150 km are not pinned.
- **Facility footprint** (`netfac`): a label more than 150 km from every
  facility listed for the hop's AS is flagged `off_footprint`, only when the AS
  lists ≥ 3 facilities. It is a flag, not a rejection: the hop AS is the origin
  of the hop's prefix, interconnect interfaces are often numbered from the
  neighbour's space, and backbone routers sit in cities with no listed
  facility (see the Cogent example below).

### 3. Hints, strongest first

For every hop that is unlabelled, rejected, or off-footprint:

| how | rule | typical radius |
|---|---|---|
| `ixp` | the hop's address is on an IXP LAN → the exchange | ≤ 150 km |
| `near_rtt` | the adjacent kept hop is within 1 ms of RTT → its location | 50–100 km |
| `slash24` | a kept hop in the same /24 → its label | 150 km |
| `facility` | the AS's facility metros that pass the RTT bound between the kept hops around it; a point when they form one cluster, else a list of candidates | 150 km |

`slash24` and `facility` hints must pass the same RTT bound as a label, so
they never repeat the impossibility they replace. `near_rtt` is itself an RTT
statement. `ixp` hints are always given (the address is on the exchange's LAN)
with a `feasible` flag saying whether the exchange passes the bound.

## How this fits with `relocate_hops.py` and `as_map.py` (Tom, through 2026-12-05)

Tom's pipeline already places hops, and does it with stronger evidence than this
module has. The two answer different questions:

| | `relocate_hops.py` | `hop_audit.py` |
|---|---|---|
| unit | one **address**, across every path it appears on | one **path** |
| candidates | exchange metro → IPinfo → IPmap, first survivor wins | IPinfo, else IPmap (plus IXP/facility hints) |
| evidence | direct VM pings (a VM under 2 ms places the hop outright); every anchor that saw the address bounds it to `rtt × 100 km` — valid without any symmetry assumption | the path's own hop RTTs, forward length through the accepted hops + great-circle return |
| within-path check | `map_hops.consistent_chain`: consecutive-hop differences, `gc(i, j) / 100 ≤ rtt_j − rtt_i` — **assumes the reply retraces the forward path**; VM-pinned hops bypass it (label-switched tunnels report far-end delay) | the asymmetry-safe bound, largest mutually consistent subset |
| unlocated hops | anchor within 2 ms, else none | hints: `ixp`, `near_rtt`, `slash24`, `facility` |
| AS per hop | `as_map.py`: PeeringDB members/LANs → CAIDA prefix2as → RIR → path neighbours | whatever `map_hops.py` wrote (now `as_map.py`'s) |

So `hop_audit` is not a replacement for `relocate_hops`. What it adds:

1. **An asymmetry-safe within-path check**, a candidate replacement for
   `consistent_chain`. Consecutive-hop differences can reject correct labels
   when the replies of the two hops return by different routes, and accept
   wrong ones when they happen to fit.
2. **Location hints for the hops `relocate_hops` leaves unplaced** (~3% of
   addresses after `64fecce`), and for those it rejects.
3. **The PeeringDB facility-footprint flag**, which neither `as_map` nor
   `relocate_hops` uses yet. It is the starting point for the network-specific
   routing rules (AS6939 between Minsk and Kyiv).

Tunnels: inside a label-switched carrier every hop reports the far end's delay.
That only makes hop RTTs larger, so it never makes `hop_audit` reject a correct
label. It does hide labels placed at the near end of a long link (the
"Singapore → Singapore, 150 ms" jumps in `TAIL_FINDINGS.md`): those are
"too close" errors, which no lower bound can catch.

Not yet wired together. The natural next step is to run `hop_audit` on
`relocate_hops` output, auditing the locations it chose instead of re-labelling
from IPinfo/IPmap, and to compare its within-path verdicts with
`consistent_chain`'s on the held-out latency pairs.

The results and examples below were produced on 2026-12-11 with the
`map_hops.py` from before the merge (hop AS = RIS origin, single traceroute per
pair), on IPinfo/IPmap labels, not on `relocate_hops` output.

## Results — RIPE Atlas anchor mesh, 2026-12-11

Sample: every 58th traceroute of the full mesh (18,263 paths across all 1,117
anchor destinations, 169,915 public hops). Both label sources are audited
with the same PeeringDB facts.

| label source | public hops labelled | labels violating the RTT bound | paths with ≥ 1 violation | off-footprint |
|---|---|---|---|---|
| IPinfo (2026-11-27) | 100.0 % | 3.3 % | 20.7 % | 5.5 % |
| RIPE IPmap (2026-12-11) | 87.6 % | 3.2 % | 19.2 % | 7.9 % |

The two sources are about equally often *impossibly* wrong; IPinfo's
advantage is coverage. Roughly **one path in five carries at least one
physically impossible hop label** whichever source is used, so the audit
should run before any traceroute feeds rule mining or the latency model.
These numbers count only labels that are too far from the truth to fit the
RTT; labels that are wrong but closer than the truth pass (see Limitations).

(The first 20k paths of the file alone gave 3.8 % vs 2.4 %. That sample covers
only a handful of destinations; use the strided one.)

## Examples

Every table below is a real anchor-mesh path from the audited sample; the hop
in bold is the one the example is about.

### An intercontinental mislabel, caught and relocated

The Sydney label sits between London hops at 95.5 ms — Sydney is ~17,000 km
away. Hop 3 is a second catch: Johannesburg at 0.8 ms from Accra.

**Accra, GH → Haarlem, NL** (RIPE Atlas probes 6380 → 7456, end-to-end 104.7 ms)

| # | hop | AS | RTT ms | IPinfo label | verdict | hint |
|---|---|---|---|---|---|---|
| 1 | 196.49.14.1 | 30997 | 0.3 | Accra, GH | kept |  |
| 2 | 197.221.70.89 |  | 0.8 | Accra, GH | kept |  |
| 3 | 196.14.240.4 | 3741 | 0.8 | Johannesburg, ZA | rtt_violation | Accra, GH (near_rtt) |
| 4 | 168.209.252.113 | 3741 | 95.7 | London, GB | kept |  |
| 5 | 168.209.252.112 | 3741 | 95.8 | London, GB | kept |  |
| 6 | 149.6.148.57 | 174 | 96.1 | London, GB | kept |  |
| 7 | 154.54.74.141 | 174 | 96.6 | London, GB | kept |  |
| 8 | 154.54.60.242 | 174 | 95.8 | London, GB | kept |  |
| 9 | **206.148.27.234** | 7578 | 95.5 | Sydney, AU | rtt_violation | London, GB (near_rtt) |
| 10 | 206.148.26.169 | 7578 | 104.6 | Marseille, FR | kept |  |
| 11 | 206.148.26.27 | 7578 | 101.4 | Marseille, FR | kept |  |
| 12 | 206.148.26.138 | 7578 | 104.5 | Marseille, FR | kept |  |
| 13 | 103.137.13.163 | 7578 | 104.5 | Amsterdam, NL | kept |  |

### A mislabel next to the source

A Level3 interface labelled Miami, 1.5 ms from Singapore.

**Singapore, SG → Paris, FR** (RIPE Atlas probes 7705 → 6830, end-to-end 334.4 ms)

| # | hop | AS | RTT ms | IPinfo label | verdict | hint |
|---|---|---|---|---|---|---|
| 1 | 202.6.102.33 | 45494 | 0.3 | Singapore, SG | kept |  |
| 2 | 116.51.18.113 | 2914 | 0.7 | Singapore, SG | kept |  |
| 3 | * | | | | | |
| 4 | 129.250.6.65 | 2914 | 0.5 | Singapore, SG | kept |  |
| 5 | **4.68.62.129** | 3356 | 1.5 | Miami, US | rtt_violation | Singapore, SG (near_rtt) |
| 6 | * | | | | | |
| 7 | 212.73.205.230 | 3356 | 331.3 | Paris, FR | kept |  |

### Hurricane Electric (AS6939) labelled at its headquarters

HE addresses are frequently labelled Fremont, CA wherever the router is (the
same failure as the AS6939 hops in Tom's Santiago→Riyadh trace). Caveat: the
`slash24` hint borrows hop 3's label, which only passes the lower bound — a
20 ms jump from Phnom Penh suggests both ends of this link are elsewhere
(Singapore or Hong Kong). The hint is "not Fremont, and consistent with this",
not a location.

**Phnom Penh, Cambodia, KH → Cyberjaya, MY** (RIPE Atlas probes 7791 → 7576, end-to-end 57.5 ms)

| # | hop | AS | RTT ms | IPinfo label | verdict | hint |
|---|---|---|---|---|---|---|
| 1 | 203.217.168.33 | 131207 | 0.5 | Phnom Penh, KH | kept |  |
| 2 | 96.9.71.88 | 131207 | 0.8 | Phnom Penh, KH | kept |  |
| 3 | 184.104.198.117 | 6939 | 20.3 | Phnom Penh, KH | kept |  |
| 4 | **184.104.198.116** | 6939 | 24.7 | Fremont, US | rtt_violation | Phnom Penh, KH (slash24) |
| 5 | * | | | | | |
| 6 | 184.104.197.102 | 6939 | 28.6 | Kuala Lumpur, MY | kept |  |
| 7 | 184.104.216.134 | 6939 | 24.7 | Kuala Lumpur, MY | kept |  |
| 8 | * | | | | | |

### A wrong city in the right country, fixed from PeeringDB

Cecina is ~250 km from Milan, too far for 0.3 ms. AS51333's PeeringDB
facilities that satisfy the bound all sit in Milan.

**Milano, IT → Paris, FR** (RIPE Atlas probes 7593 → 6333, end-to-end 18.8 ms)

| # | hop | AS | RTT ms | IPinfo label | verdict | hint |
|---|---|---|---|---|---|---|
| 1 | **194.36.75.1** | 51333 | 0.3 | Cecina, IT | rtt_violation | Milan, IT (facility) |
| 2 | 172.31.0.5 |  | 0.8 | — | private |  |
| 3 | 193.239.117.27 |  | 18.4 | Paris, FR | kept |  |
| 4 | 80.67.168.5 | 20766 | 18.6 | Paris, FR | kept |  |

### An IXP address pins the hop

206.71.13.13 is on the Ninja-IX Sacramento LAN; the Phoenix label is
impossible at 1.3 ms.

**Sacramento, US → Capelle aan den IJssel, NL** (RIPE Atlas probes 7157 → 6374, end-to-end 148.4 ms)

| # | hop | AS | RTT ms | IPinfo label | verdict | hint |
|---|---|---|---|---|---|---|
| 1 | 23.174.128.17 | 53698 | 0.4 | Sacramento, US | kept |  |
| 2 | **206.71.13.13** |  | 1.3 | Phoenix, US | rtt_violation (IXP: Ninja-IX Sacramento) | Sacramento, US (ixp) |
| 3 | * | | | | | |
| 4 | * | | | | | |
| 5 | 213.19.223.186 | 3356 | 144.4 | Clerkenwell, GB | kept |  |

### Limitation: remote peering — the IXP is not where the router is

195.66.225.198 is on LINX LON1's LAN, but the router answers at 14.1 ms from
London, beside Frankfurt hops: a Frankfurt network peering remotely at LINX.
The IPinfo label (Frankfurt) is right and the IXP pin would be wrong. This is
why a kept label is never overridden by its IXP: the pin is only used as a
hint for hops that are already rejected or unlabelled.

**London, GB → Frankfurt, DE** (RIPE Atlas probes 7081 → 6601, end-to-end 14.1 ms)

| # | hop | AS | RTT ms | IPinfo label | verdict | hint |
|---|---|---|---|---|---|---|
| 1 | 195.66.241.219 | 5459 | 0.5 | London, GB | kept |  |
| 2 | 195.66.243.23 | 5459 | 1.2 | London, GB | kept |  |
| 3 | **195.66.225.198** |  | 14.1 | Frankfurt am Main, DE | kept (IXP: LINX LON1) |  |
| 4 | 31.47.232.3 | 34549 | 14.0 | Frankfurt am Main, DE | kept |  |

### Limitation: footprint flags on transit backbones

Cogent (AS174) lists no PeeringDB facility in Reno, so the Reno label is
flagged — but backbone and access routers live in many cities with no
interconnection facility. Here the 27 ms first hop is ambiguous (Reno with a
slow access link, or already San Jose); the flag is a prompt to look, not a
verdict. 261 such flags on AS174 alone in the sample.

**Reno, US → Berlin, DE** (RIPE Atlas probes 7363 → 6331, end-to-end 180.7 ms)

| # | hop | AS | RTT ms | IPinfo label | verdict | hint |
|---|---|---|---|---|---|---|
| 1 | **38.142.247.153** | 174 | 27.2 | Reno, US | kept + off_footprint | San Jose, US (near_rtt) |
| 2 | 154.54.7.21 | 174 | 26.8 | San Jose, US | kept |  |
| 3 | 4.68.110.125 | 3356 | 31.5 | San Jose, US | kept |  |
| 4 | 171.75.8.27 | 3356 | 177.2 | Berlin, DE | kept |  |
| 5 | 212.162.9.98 | 3356 | 176.0 | Berlin, DE | kept |  |
| 6 | 212.227.117.204 | 8560 | 180.6 | Berlin, DE | kept |  |
| 7 | 212.227.158.251 | 8560 | 175.9 | Berlin, DE | kept |  |

## Limitations

- **Only "too far" is detectable.** Speed-of-light bounds catch labels that
  are farther than the RTT allows. A label that is wrong but *closer* than
  the truth passes.
- **Slack.** 2 ms absorbs ICMP generation and queueing; very short-haul
  mislabels (< ~200 km) are below the resolution.
- **Remote peering** breaks the IXP pin (above), and makes `off_footprint`
  fire on routers that are where their label says.
- **`facility` hints need facility data.** Many access and regional ASes list
  none; those hops get no facility hint.
- **Speed.** Pure Python, ~26 ms per path auditing both label sources (20k
  paths in 8.6 min): the full 1.16 M-path mesh is ~8 h on one core
  (trivially parallel by input chunk if needed).

## Next steps (not done)

- **Routing rules from PeeringDB.** The footprint check is the foundation for
  rules like "AS6939 entering at Minsk reaches Kyiv over the only fiber it
  has", which belong in the fiber model (`internet_gmaps/`) rather than here.
- **M-Lab public traceroutes for rule discovery.** M-Lab's traceroutes from
  NDT tests are already mapped hop by hop by HERMES (AS, IXP, location); mining detour rules such as "São Paulo →
  Europe goes via Miami" from them is a much larger corpus than the anchor
  mesh. BigQuery cost to estimate first.
- **Reverse traceroute.** M-Lab's RevTr measures the actual return path, which
  tightens `gc(hop_k, src)` into a measured return length (Step 2 of the RevTr
  note). Open question whether it is worth the effort.
- **Wire into the run inspector / latency model** — audit the VM-campaign
  traces before they are used.
