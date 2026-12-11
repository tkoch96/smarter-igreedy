# Routing rules mined from M-Lab traceroutes (HERMES), 2026-12-09

`mine_rules.py`, unchanged, run on one day of M-Lab traceroutes as mapped by
HERMES instead of the RIPE anchor mesh. Pipeline: `hermes_export/` (BigQuery
export, run on hermes-ec2) → `hermes_paths.py` (path format, `keep` from
`hop_audit`) → `mine_rules.py`. Full output: `results/hermes_2026-12-09_mine_rules.log`,
rules table `results/hermes_2026-12-09_rules_country_pairs.csv`.

## The corpus

| | |
|---|---|
| source | `mlab-collaboration.hermes_union.events_with_as_and_geoloc`, partition 2026-12-09, IPv4 forward paths (M-Lab server → client) |
| selection | fastest traceroute per (M-Lab site, client metro, client AS) |
| traceroutes | 113,818 from 216 M-Lab sites to 48,206 client groups; 93,666 usable by `mine_rules` |
| hop locations | 78.5% of hops located by HERMES; every located hop already passes HERMES's `distance_rtt_check`; `hop_audit` rejects a further 0.2% |
| cost | 29.6 GiB scanned, ≈ $0.18 on-demand list, billed to `mlab-collaboration` |
| runtime | export 2.5 min; conversion 5 min; `mine_rules` 54 min (one core, almost all of it the 35,760-place fiber-floor matrix, cached on erc-cpu at `~/data/hermes_mlab/paths_2026-12-09/floor_35760.npy`, 5.1 GB) |

## What it finds

7% of usable traces detour (farthest-out-of-the-way city adds > 20 ms and > 30%
of the direct fiber floor), and those traces hold **55% of all model shortfall
above 30 ms**: the same picture as `TAIL_FINDINGS.md` on the anchor mesh.

**Country pairs where ≥ 60% of traces detour through the same third country** (16 of 365 pairs with ≥ 6 traces from ≥ 2 M-Lab sites):

| from (M-Lab site) | to (clients) | traces | sites | via | share | hub cities | median RTT ms | model ms |
|---|---|---|---|---|---|---|---|---|
| PK | IN | 346 | 3 | SG | 84% | Singapore | 160 | 4 |
| HK | TH | 259 | 2 | SG | 82% | Singapore | 59 | 22 |
| CO | VE | 160 | 2 | US | 86% | Miami / Jacksonville | 81 | 18 |
| IN | PK | 112 | 6 | SG | 75% | Singapore | 172 | 4 |
| CO | CR | 50 | 2 | US | 100% | Miami / Jacksonville | 97 | 23 |
| MX | GT | 35 | 2 | US | 100% | Jackson MS / Miami | 73 | 14 |
| JP | GB | 24 | 2 | US | 71% | New York / San Jose | 227 | 139 |
| HK | MM | 20 | 2 | SG | 90% | Singapore | 68 | 26 |
| JP | MN | 17 | 2 | HK | 82% | Hong Kong | 102 | 52 |
| CO | PA | 15 | 2 | US | 73% | Miami / Jacksonville | 85 | 15 |
| PK | KG | 12 | 2 | RU | 75% | Moscow | 225 | 25 |
| JP | NL | 9 | 2 | US | 67% | San Jose / Seattle | 233 | 134 |
| CO | NI | 9 | 2 | US | 100% | Miami | 85 | 27 |
| AU | NL | 9 | 2 | US | 78% | New York | 265 | 250 |
| HK | TW | 8 | 2 | US | 75% | Los Angeles | 271 | 11 |
| BR | TT | 6 | 2 | US | 100% | Miami / Newark | 159 | 16 |

**Domestic traffic that leaves the country** (≥ 5 traces): Portugal 53% via
Spain, Colombia 52% via the US, Belgium 48% via the Netherlands, Canada 37% via
the US, Mexico 34% via the US, Peru 24% via Argentina.

**Region pairs:** the Middle East is the outlier: 47% of Middle East → Middle
East traces detour, 43% through Europe (Marseille, Milan, Istanbul, Sofia).
Latin America → Latin America 11% (6% through North America, Miami first);
Africa → Africa 13% (Johannesburg, then London/Paris).

**What predicts the detour hub:** the client's *network* plus the server's
country (79% correct, 72% coverage) beats the country pair (60%, 98% coverage):
the detour is largely a property of the destination network's upstreams,
consistent with the network-specific vote rules added to the sink tree in
`211b1c1`.

## Read with care

- **"Sites", not networks.** `mine_rules` requires ≥ 2 source networks; here
  a source is an M-Lab site (`as_v4` = site name), so "2" means two M-Lab
  sites, which may share an upstream.
- **Thin rules.** Pairs with < 20 traces (JP→NL, CO→NI, AU→NL, HK→TW, BR→TT)
  are leads, not rules. HK→TW via Los Angeles at 271 ms in particular needs a
  look before it is trusted.
- **Clients are metro-level** (IPinfo); rules are per country pair for that
  reason. Hop locations are HERMES's (IPinfo, IPmap, rDNS, site metadata),
  not `relocate_hops`'s.
- **One day.** No check yet that the rules are stable across days.
- **Not yet compared with the anchor-mesh rules**, so it is open which of
  these the anchors already show and which only M-Lab's client-facing paths
  reveal. That comparison is the obvious next step; adding days is ≈ $0.18
  each.

## Per destination network (`as_rules.py`)

`python as_rules.py DATA_DIR [--pairs PK:IN ...]` splits every country pair by
the client's AS, with the same detour definition and the cached floor matrix
(seconds, after `mine_rules.py`). Output: `results/hermes_2026-12-09_rules_as.csv`
(3,309 (country pair, destination AS) groups with ≥ 5 traces).

Of 164 country pairs with ≥ 2 such networks, the networks **disagree on
whether the route detours** in 35, and detouring networks use **different hub
cities** in 19. Example, PK → IN (95% detour at country level):

| destination AS | traces | detour | via | AS at the hub | RTT ms | model ms |
|---|---|---|---|---|---|---|
| AS55836 | 56 | 86% | Singapore | AS64049 | 124 | 5 |
| AS24560 | 47 | 100% | Singapore | AS9498 | 159 | 5 |
| AS45609 | 36 | 97% | Singapore | AS4637 | 158 | 5 |
| AS45271 | 13 | 100% | **Marseille** | AS3257 | **214** | 3 |

Caveats specific to this split:
- **The hub AS is often the M-Lab site's own upstream.** Each country pair is
  seen from 1–3 M-Lab sites (every HK → TH trace crosses AS174), so part of a
  per-network rule describes the source site. Separating source-side from
  destination-side needs (source network, destination network) keys and more
  source diversity (more sites, or the anchor mesh).
- **Short hairpins fall under the 20 ms detour threshold.** PT → PT via Madrid
  (AS3243: 22 ms measured vs 3 ms model) is not flagged; domestic rules need a
  relative threshold.
