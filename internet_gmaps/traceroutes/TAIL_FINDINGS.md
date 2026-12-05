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
