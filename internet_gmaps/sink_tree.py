"""Destination-rooted latency model ("sink trees") learned from traceroutes.

A NODE is a (network, place) pair -- network = AS -- and nothing else. Sources
and destinations are hosts that sit AT a node; they are not nodes themselves.
Routing is destination based, so the routes observed toward one destination
node form a tree rooted at it; one traceroute reveals the route of every node
on it.

An RTT is split into four parts, each a different kind of quantity:

  fiber   SLACK x floor between the endpoints           the prior, no learning
  path    SLACK x (floor along the route - direct)      geometry of the route.
          Learned object: a next-hop pointer per (node, destination node).
          Needs traceroutes only, and LOCKS on sight (the most frequently
          seen next hop; one observation is enough to set it).
  nodal   a fixed delay per node the route touches, the same for every
          destination and next hop, plus a delay per end host.
          Needs RTTs only; an average over many paths.
  edge    what is left on one specific edge (a detour hidden between two
          visible hops), optionally by destination network / destination.
          Needs RTTs only.

Nodal and edge terms are told apart by where the excess shows up: a node's
delay is on every edge in and out of it, an edge's excess on that edge alone.
They are fitted jointly (MAP of a Gaussian linear model, every term shrunk to
zero) with the edge terms held tighter than the node terms, so whatever a
node's edges have in common lands on the node. Only END-TO-END RTTs are fitted;
hop RTTs are router replies and are not used. With no data every term is zero
and every route is "straight to the destination": the fiber model.

Route for a pair that was not traced: see LOC_LADDER and STITCH_K below (location-first walk, plus routes
stitched from the source's own traced paths; the middle prediction wins).  The older rule, route='legacy':
  1. the node is in the destination's tree: follow its pointer;
  2. else its own pointer toward the destination's network, then country;
  3. else the neighbour it has been seen handing traffic to (for any
     destination) that is in the tree and has the cheapest learned remaining cost;
  4. else what other networks in the same place do (destination, network, country);
  5. else the fiber prior: straight to the destination node.

Forward paths only: an RTT is modelled as a round trip along the forward route.
"""
import gzip
import json
import os
import pickle

import numpy as np
from scipy.sparse import csr_matrix
from scipy.sparse.csgraph import connected_components
from scipy.sparse.linalg import lsqr

SLACK = 1.3
# prior sd per term (ms, or ms per ms of floor for the stretches)
SIGMA = dict(node=10.0, src_host=10.0, dst_host=10.0, edge=6.0, edge_as=4.0, edge_dst=4.0,
             net_stretch=0.3, stretch=0.2, base=30.0)
NOISE_MS = 5.0
MIN_COUNT = dict(node=2, src_host=1, dst_host=1, edge=1, edge_as=2, edge_dst=2, net_stretch=50)
NODAL = ('node', 'src_host', 'dst_host')
EDGE = ('edge', 'edge_as', 'edge_dst')
OTHER = ('net_stretch', 'stretch', 'base')
KEYED = NODAL + EDGE + ('net_stretch',)
LEVELS = NODAL + EDGE + OTHER
# pointer back-off after the tree itself: (identity of the node, destination context).
# The node's own behaviour toward similar destinations comes before the
# cheapest-neighbour rule (a busy node has many neighbours and the cheapest of
# many is an optimistic pick: 48% vs 58% within 10 ms, 2026-11-24); what other
# networks in the same place do comes after it.
NH_NODE = (('n', 'as'), ('n', 'cc'))
NH_PLACE = (('p', 'dst'), ('p', 'as'), ('p', 'cc'))

# LOCATION-FIRST back-off (Tom, 2026-11-27; the default route guesser).  Routing is mostly about regions, so
# after the one network-specific fact we trust (this node's observed next hop toward this destination node) every
# question is asked about PLACES: "how does traffic leaving here get to there?", widening the destination first
# (the city, then ~500 km, ~1,500 km, ~3,000 km around it) and only then the source (places within ~500 km, then
# ~1,500 km), finest first; the same questions are asked again at every hop.  Each rung is (source radius km,
# destination radius km); a step's tag is 'loc:<source radius>:<destination radius>'.
# This replaced rules keyed on the destination's NETWORK and COUNTRY: a network with sites on several continents
# (anchor hosts, clouds) sent Sydney -> Hong Kong via Johannesburg, 904 ms predicted for a 126 ms pair.
# The network-specific question ("what does THIS network do here?") is only asked about the destination's own city:
# widened to a region it over-fits one carrier's habits (measured 2026-11-27: p99 error 167 ms vs 128 ms without it).
# The node tier also asks about the destination's CITY and its surroundings (50 and 150 km): one city has several
# 'places', so the exact-place question missed this network's own routes to the host next door (2026-11-30; a tier
# widened to a whole region was the version that over-fitted).
NET_RADII = (0, 50, 150)
# One city has several 'places' (the location database's centre, an anchor's own coordinates, a VM site): within
# this distance of the destination the route has arrived.  Without it, a route that reached Almaty went on to ask
# how Almaty reaches Almaty and toured Frankfurt and Singapore (1,079 ms predicted for a 29 ms pair).
ARRIVE_KM = 50.0
# A GUESSED step (not one observed for this network and destination) may not end much farther from the destination,
# in fibre delay, than where it started (at most 1.5x + 10 ms; tried 2026-11-27: a strict no-retreat rule traded
# over-predictions for under-predictions, this setting had the fewest 100 ms errors of either sign): a chain of individually plausible regional habits otherwise wanders off
# (Singapore -> Kuala Lumpur via Jakarta, Bali and London, 500 ms for a 7 ms pair).  Observed detours are kept.
PROGRESS_SLACK_MS = 10.0
PROGRESS_REL = 0.5
# Order (2026-12-05): finest question first, by the LARGER of the two radii; at equal size the destination is widened
# before the source.  Until then the destination was widened all the way to 3,000 km before the source was widened
# at all, and one city is several places: at an Arelion location 10 km outside Frankfurt, 241 traceroutes leaving the
# city for Ulaanbaatar itself were never asked about, because 21 leaving that exact spot for somewhere within 3,000 km
# of it had already answered "Singapore" (555 ms predicted for a 108 ms pair).
# Rule of thumb (Tom, same day): the two radii never differ by more than an order of magnitude (an exact place counts
# as its city, ARRIVE_KM), so "this exact spot -> anywhere within 3,000 km" is not a question at all.
LOC_RATIO = 10.0
LOC_LADDER = tuple(sorted(((rs, rd) for rs in (0, 50, 150, 500, 1500) for rd in (0, 50, 150, 500, 1500, 3000)
                           if max(rs, rd, ARRIVE_KM) <= LOC_RATIO * max(min(rs, rd), ARRIVE_KM)),
                          key=lambda r: (max(r), r[0])))
# SEVERAL PLAUSIBLE ROUTES, MIDDLE PREDICTION (2026-11-30; route='ensemble', the default).  A guessed route matches
# the real one's cities for about a fifth of pairs, and the learned delays belong to specific nodes, so one wrong
# guess moves the prediction by tens of ms.  Besides the location walk, up to STITCH_K routes are built by path
# stitching: take this SOURCE HOST's own traced paths to the destinations nearest the target (within STITCH_KM),
# follow each until it first touches a node of the target's tree, and continue from there by the walk.  The
# prediction is the middle one (lower median) of the candidates, and its route is the one reported.
# Held-out sample of 30,000 pairs: median error 7.8 -> 6.2 ms, within 10 ms 58% -> 65%, over by 100+ ms 194 -> 75,
# under by 100+ ms 309 -> 256.  Tried and rejected the same day: capping a guessed route's length relative to the
# direct fibre path (every cap made more 100 ms under-predictions than it removed over-predictions: long routes
# are real about as often as not), and taking the cheapest stitched route (optimistic).
STITCH_K = 5
# A HIERARCHY OF QUESTIONS, MOST SPECIFIC FIRST (Tom, 2026-12-05).  Location rules say where traffic leaving a city
# usually goes; which way it actually goes depends on whose network (AS) it is in and whose it is going to (one Paris
# host reaches three Dubai hosts over three routes, 102 / 189 / 236 ms, by the destination's carrier).  At every hop,
# after the one exact fact ('tree': this (AS, place) seen on a traceroute to this destination), ask the traceroutes
# (anchor mesh + cloud-VM ones) until a level answers; each level is a vote over every matching step:
#   'pnn'  arriving from this previous hop, this AS in this city -> the destination's AS in the destination's city
#   'nn'   this AS in this city                                  -> the destination's AS in the destination's city
#   'cn'   any AS in this city                                   -> the destination's AS in the destination's city
#   'nc'   this AS in this city                                  -> any AS in the destination's city
#   ('net' the older form of 'nc': one exact place, only its commonest next hop; kept for comparison)
# then the (city, city) ladder.  A city is a set of places within ARRIVE_KM of each other.  Every next hop seen is
# kept with its count (not only the commonest), so a level still answers when the commonest is already visited or
# leads away.  For the levels that know the current AS a step is any change of (AS, city): the hand-over to another
# carrier inside the city is the decision.  How often the commonest next city of the OTHER traceroutes with the same
# key is right, per step (2026-12-05): pnn 93%, nn 88%, nc 82%, cn 69%, (city, city) 64%.
# Within each of those levels the AREA is widened a little before the level is given up (Tom, 2026-12-05): the city,
# then cities within 150 and 300 km, never across a border, on the destination side first -- a carrier's habit in
# Dusseldorf says more about Cologne than another carrier's habit in Cologne does.  0 = the city itself.
# SINK_AREA=0 switches the widening off.  A widened step is tagged '<rule>:<source km>:<destination km>'.
AREA_LADDER = ((0, 0), (0, 150), (150, 0), (150, 150), (0, 300), (150, 300), (300, 0), (300, 150), (300, 300)) \
    if os.environ.get('SINK_AREA', '1') != '0' else ((0, 0),)
RULES = tuple(x for x in os.environ.get('SINK_RULES', 'pnn,nn,cn,nc').split(',') if x)
# At the source's own node (the first step) its own AS's habit ('nc') is asked before other ASes' ('cn'): a host
# leaves through its own provider.  SINK_RULES_FIRST overrides; setting SINK_RULES alone applies it to every step.
RULES_FIRST = tuple(x for x in os.environ['SINK_RULES_FIRST'].split(',') if x) if 'SINK_RULES_FIRST' in os.environ else (
    None if 'SINK_RULES' in os.environ else ('pnn', 'nn', 'nc', 'cn'))
# Measured 2026-12-05, held out, 712,324 anchor pairs, VM paths in training (median / within 10 ms / over, under by 100+ ms):
#                                      several candidates (the method)      the walk alone (route='location')
#   'net' only (before today)          5.50 / 69.4% / 1,485 / 4,106         7.07 / 61.6% / 3,220 / 5,580
#   pnn,nn,nc,cn  (by step accuracy)   5.47 / 69.6% / 1,507 / 4,044         6.97 / 62.3% / 3,002 / 5,069   (7.05 without the area widening)
#   pnn,nn,cn,nc                       5.39 / 70.0% / 1,248 / 4,027         7.55 / 59.7% / 2,472 / 6,295
#   the default (pnn,nn,cn,nc; first step pnn,nn,nc,cn)   5.42 / 69.9% / 1,352 / 4,018
# The order that is best for one guessed route is not the best among several candidates: the stitched candidates
# already carry this AS's habit, so a walk led by the destination's AS adds what they lack.  'pnn' rarely gets to
# answer: 'tree' is asked first.  Gains are small either way; route prediction is still right for ~41% of pairs.
# One vote per distinct route: TRIED AND REJECTED 2026-12-05 (switch kept, off).  Stitched candidates are often the
# same route several times over: Paris -> Dubai had the right route twice (104 and 112 ms, measured 102) and four
# copies of one wrong route via Singapore (524 ms), built from the source's paths to four other Dubai hosts behind a
# different carrier; the copies won the vote.  Counting each route once fixes that pair but is worse overall, held out
# on 712,333 pairs: median 5.5 -> 5.7 ms, within 10 ms 69.5 -> 68.6%, over by 100+ ms 1,488 -> 1,268, under by 100+ ms
# 3,986 -> 4,686.  Repetition is evidence: a route the source uses toward several nearby hosts is usually the right one.
DEDUP_ROUTES = False
STITCH_KM = 1500.0


class Paths:
    """Traced (source host, destination host) pairs as flat arrays.

    Per path i: src[i], dst[i] (host indices), rtt[i], and its node sequence
    nodes[off[i]:off[i+1]] -- from the source's node to the destination's node,
    both included, consecutive repeats collapsed.
    Per node: node_place (index into F), node_as (network index, 0 = unknown).
    Per host: src_node, dst_node, dst_cc.  F: round-trip floors [ms].
    """

    def __init__(self, src, dst, rtt, nodes, off, node_place, node_as, src_node, dst_node, dst_cc, F, meta=None):
        self.src = np.asarray(src, dtype=np.int64); self.dst = np.asarray(dst, dtype=np.int64)
        self.rtt = np.asarray(rtt, dtype=float)
        self.nodes = np.asarray(nodes, dtype=np.int64); self.off = np.asarray(off, dtype=np.int64)
        self.node_place = np.asarray(node_place, dtype=np.int64); self.node_as = np.asarray(node_as, dtype=np.int64)
        self.src_node = np.asarray(src_node, dtype=np.int64); self.dst_node = np.asarray(dst_node, dtype=np.int64)
        self.dst_cc = np.asarray(dst_cc, dtype=np.int64)
        self.F = F
        self.meta = meta or {}

    def __len__(self):
        return len(self.rtt)

    def path_nodes(self, i):
        return self.nodes[self.off[i]:self.off[i + 1]]

    def take(self, idx):
        """(flat nodes, offsets) of the paths idx."""
        idx = np.asarray(idx)
        lens = self.off[idx + 1] - self.off[idx]
        off = np.zeros(len(idx) + 1, dtype=np.int64); np.cumsum(lens, out=off[1:])
        pos = np.repeat(self.off[idx] - off[:-1], lens) + np.arange(off[-1])
        return self.nodes[pos], off


def edges_of(nodes, off):
    """(path, u, v) for every consecutive node pair of a batch of paths."""
    n = len(off) - 1
    path = np.repeat(np.arange(n), np.diff(off))
    last = np.zeros(len(nodes), dtype=bool); last[off[1:] - 1] = True
    inner = np.flatnonzero(~last)
    return path[inner], nodes[inner], nodes[inner + 1]


class SinkTreeModel:
    def __init__(self, sigma=None, noise_ms=NOISE_MS, min_count=None, slack=SLACK, route='ensemble'):
        self.route = route                          # 'ensemble' (location walk + stitched routes), 'location' (the walk alone), 'legacy'
        self.sigma = dict(SIGMA, **(sigma or {}))
        self.noise = float(noise_ms)
        self.min_count = dict(MIN_COUNT, **(min_count or {}))
        self.slack = slack

    # ---------------------------------------------------------------- design
    def _edge_keys(self, u, v, dn):
        nn = self.n_nodes; uv = u * nn + v
        return dict(edge=uv, edge_as=uv * self.n_as + self.P.node_as[dn], edge_dst=uv * nn + dn,
                    net_stretch=self.P.node_as[v])

    def _design(self, nodes, off, src, dst, fit):
        P = self.P; n = len(off) - 1
        path, u, v = edges_of(nodes, off)
        floor = P.F[P.node_place[u], P.node_place[v]].astype(float)
        keys = self._edge_keys(u, v, P.dst_node[dst][path])
        node_path = np.repeat(np.arange(n), np.diff(off))
        ent = dict(node=(node_path, nodes, None), src_host=(np.arange(n), src, None), dst_host=(np.arange(n), dst, None),
                   edge=(path, keys['edge'], None), edge_as=(path, keys['edge_as'], None),
                   edge_dst=(path, keys['edge_dst'], None), net_stretch=(path, keys['net_stretch'], floor))
        rows, cols, vals = [], [], []
        if fit:
            self.cols = {}; self.col0 = {}; k0 = 0
        for lv in KEYED:
            r, k, val = ent[lv]
            if fit:
                uniq, cnt = np.unique(k, return_counts=True)
                self.cols[lv] = uniq[cnt >= self.min_count[lv]]
                self.col0[lv] = k0; k0 += len(self.cols[lv])
            tab = self.cols[lv]
            if len(tab) == 0 or len(k) == 0:
                continue
            pos = np.searchsorted(tab, k); pos[pos >= len(tab)] = 0
            hit = tab[pos] == k
            rows.append(r[hit]); cols.append(self.col0[lv] + pos[hit])
            vals.append(np.ones(int(hit.sum())) if val is None else val[hit])
        if fit:
            for lv in ('stretch', 'base'):
                self.col0[lv] = k0; k0 += 1
            self.n_cols = k0
        via = np.bincount(path, weights=floor, minlength=n)
        rows += [np.arange(n), np.arange(n)]
        cols += [np.full(n, self.col0['stretch']), np.full(n, self.col0['base'])]
        vals += [via, np.ones(n)]
        X = csr_matrix((np.concatenate(vals), (np.concatenate(rows), np.concatenate(cols))), shape=(n, self.n_cols))
        first = nodes[off[:-1]]; lastn = nodes[off[1:] - 1]
        direct = P.F[P.node_place[first], P.node_place[lastn]].astype(float)
        return X, via, direct

    def _span(self, lv):
        a = self.col0[lv]
        return a, a + (1 if lv in ('stretch', 'base') else len(self.cols[lv]))

    # ------------------------------------------------------------------- fit
    def fit(self, P, idx=None, clip=(-40.0, 250.0), iter_lim=300, route_idx=None):
        """idx: training paths. route_idx: extra paths that inform only where traffic goes (pointers, trees,
        vote tables, stitching), never the delay fit -- for corpora whose RTTs mean something else."""
        idx = np.arange(len(P)) if idx is None else np.asarray(idx)
        self.P = P
        self.n_nodes = len(P.node_place); self.n_as = int(P.node_as.max()) + 1; self.n_cc = int(P.dst_cc.max()) + 1
        nodes, off = P.take(idx)
        X, via, _ = self._design(nodes, off, P.src[idx], P.dst[idx], fit=True)
        y = np.clip(P.rtt[idx] - self.slack * via, *clip)
        scale = np.empty(self.n_cols)
        for lv in LEVELS:
            a, b = self._span(lv)
            scale[a:b] = self.sigma[lv] / self.noise
        n = self.n_cols
        D = csr_matrix((scale, (np.arange(n), np.arange(n))), shape=(n, n))
        self.w = lsqr(X @ D, y / self.noise, damp=1.0, iter_lim=iter_lim)[0] * scale * self.noise
        a, b = self._span('node')
        self.node_delay = np.zeros(self.n_nodes); self.node_delay[self.cols['node']] = self.w[a:b]
        if route_idx is not None and len(route_idx):    # from here on only routes are learned
            idx = np.concatenate([idx, np.asarray(route_idx, dtype=np.int64)])
            nodes, off = P.take(idx)
        path, u, v = edges_of(nodes, off)
        self._pointers(u, v, P.dst[idx][path])
        self._trees(u, v)
        self._epath = path
        self._loc_tables(u, v, P.dst[idx][path])
        del self._epath
        order = np.argsort(P.src[idx], kind='stable')          # training paths by source host, for stitching
        self.host_paths = idx[order]
        self.host_off = np.searchsorted(P.src[idx][order], np.arange(len(P.src_node) + 1))
        return self

    # ------------------------------------------------- location-first routing
    def _loc_tables(self, u, v, dh):
        """For every (place left, destination place): the node most often entered next, and how often.
        Only steps that change place count: what matters is where traffic goes when it leaves a city."""
        P = self.P; nn = self.n_nodes
        n_pl = int(np.asarray(P.F).shape[0])
        if getattr(P, '_pdist', None) is None:
            if P.meta and 'places' in P.meta:
                pts = np.radians(np.asarray(P.meta['places'], dtype=float))
                xyz = np.stack([np.cos(pts[:, 0]) * np.cos(pts[:, 1]), np.cos(pts[:, 0]) * np.sin(pts[:, 1]), np.sin(pts[:, 0])], axis=-1)
                P._pdist = (6371.0 * np.arccos(np.clip(xyz @ xyz.T, -1.0, 1.0))).astype(np.float32)
            else:                                   # no coordinates (synthetic paths): fibre delay as distance, 100 km per ms
                P._pdist = (np.where(np.isfinite(P.F), P.F, 1e6) * 100.0).astype(np.float32)
        self.pdist = P._pdist
        pu = P.node_place[u]; pv = P.node_place[v]; pd = P.node_place[P.dst_node[dh]]
        m = pu != pv
        key = (pu[m].astype(np.int64) * n_pl + pd[m]) * nn + v[m]
        uniq, cnt = np.unique(key, return_counts=True)
        k = uniq // nn; nxt = uniq % nn
        order = np.lexsort((-cnt, k)); k, nxt, cnt = k[order], nxt[order], cnt[order]
        first = np.ones(len(k), dtype=bool); first[1:] = k[1:] != k[:-1]
        self.N1 = np.full((n_pl, n_pl), -1, dtype=np.int32); self.C1 = np.zeros((n_pl, n_pl), dtype=np.int32)
        self.N1.reshape(-1)[k[first]] = nxt[first]; self.C1.reshape(-1)[k[first]] = cnt[first]
        # the same question for THIS network at this place (node = network x place): sparse, keyed (node, destination place)
        key = (u[m].astype(np.int64) * n_pl + pd[m]) * nn + v[m]
        uniq, cnt = np.unique(key, return_counts=True)
        k = uniq // nn; nxt = uniq % nn
        order = np.lexsort((-cnt, k)); k, nxt, cnt = k[order], nxt[order], cnt[order]
        first = np.ones(len(k), dtype=bool); first[1:] = k[1:] != k[:-1]
        self.nk, self.nn1, self.nc1 = k[first], nxt[first].astype(np.int32), cnt[first].astype(np.int32)
        self._near = {}; self._loc_memo = {}; self._node_memo = {}
        # network-specific vote tables (see RULES): every city-changing step, keyed by the destination's (network, city)
        if getattr(P, '_city', None) is None:
            P._n_city, P._city = connected_components(csr_matrix(self.pdist <= ARRIVE_KM), directed=False)
        self.city = P._city; nC = self.n_city = int(P._n_city)
        cu = self.city[pu]; cv = self.city[pv]; dn = P.dst_node[dh]
        mc = cu != cv
        self._ND = ND = int(self.n_as) * nC
        dkey = P.node_as[dn].astype(np.int64) * nC + self.city[pd]
        au = P.node_as[u].astype(np.int64)
        nA = int(self.n_as) * nC                         # number of (AS, city) codes
        if getattr(P, '_crep', None) is None:             # one place per city, its country, city-to-city distances
            P._crep = np.unique(self.city, return_index=True)[1]
            cc = np.zeros(len(P._crep), dtype=np.int64)
            if P.meta and 'places' in P.meta:
                try:
                    import reverse_geocoder as rg
                    names = [r['cc'] for r in rg.search([tuple(P.meta['places'][i]) for i in P._crep], mode=1)]
                    cc = np.unique(names, return_inverse=True)[1]
                except Exception:
                    pass
            P._ccc = cc; P._cdist = self.pdist[np.ix_(P._crep, P._crep)]
        self._area_memo = {}
        assert (nn + 1) * nA * ND < 9e18
        first = np.ones(len(u), dtype=bool)               # previous node on the same path (-1: u is the path's source)
        if len(u) > 1:
            first[1:] = self._epath[1:] != self._epath[:-1]
        prev = np.where(first, -1, np.r_[0, u[:-1]]).astype(np.int64)
        ukey = au * nC + cu
        self.T = {}
        # For the levels that know the current AS a step is any change of (AS, city): handing over to another carrier
        # inside the city IS the routing decision (leaving those steps out made the walk jump from a host's own AS
        # straight to another city and lose the carrier: median error 7.1 -> 7.7 ms, measured 2026-12-05).
        # 'cn' does not know the AS, so only steps that leave the city mean anything to it.
        vkey = P.node_as[v].astype(np.int64) * nC + cv
        ms = (au > 0) & (ukey != vkey)
        for name, key, mask in (('pnn', ((prev + 1) * nA + ukey) * ND + dkey, ms),
                                ('nn', ukey * ND + dkey, ms),
                                ('nc', ukey * nC + self.city[pd], ms),
                                ('cn', cu.astype(np.int64) * ND + dkey, mc)):
            keys, inv = np.unique(key[mask], return_inverse=True)
            uniq, cnt = np.unique(inv.astype(np.int64) * nn + v[mask], return_counts=True)
            self.T[name] = (keys, np.searchsorted(uniq // nn, np.arange(len(keys) + 1)), (uniq % nn).astype(np.int32), cnt.astype(np.int32))

    def _within(self, p, r):
        if r == 0:
            return np.array([p])
        key = (p, r); a = self._near.get(key)
        if a is None:
            a = self._near[key] = np.flatnonzero(self.pdist[p] <= r)
        return a

    def _loc_next(self, pu, pd, seen_places=()):
        """Next node for traffic leaving place pu toward place pd, by the location ladder -> (node, tag) or (None, None)."""
        memo = not seen_places
        if memo and (pu, pd) in self._loc_memo:
            return self._loc_memo[(pu, pd)]
        out = (None, None); place = self.P.node_place
        for rs, rd in LOC_LADDER:
            S = self._within(pu, rs); Dd = self._within(pd, rd)
            C = self.C1[np.ix_(S, Dd)]; ok = C > 0
            if not ok.any():
                continue
            nx = self.N1[np.ix_(S, Dd)][ok]; w = C[ok]; pl = place[nx]
            keep = (pl != pu) & (self.P.F[pl, pd] <= self.P.F[pu, pd] * (1.0 + PROGRESS_REL) + PROGRESS_SLACK_MS)
            if seen_places:
                keep &= ~np.isin(pl, list(seen_places))
            if not keep.any():
                continue
            nx, w, pl = nx[keep], w[keep], pl[keep]
            votes = np.bincount(pl, weights=w); best = int(np.argmax(votes))
            cand = nx[pl == best]; cw = w[pl == best]
            out = (int(cand[np.argmax(cw)]), 'loc:%d:%d' % (rs, rd)); break
        if memo:
            self._loc_memo[(pu, pd)] = out
        return out

    def _area(self, c, r):
        """Cities within r km of city c in the same country (r = 0: c alone)."""
        if r == 0:
            return np.array([c], dtype=np.int64)
        a = self._area_memo.get((c, r))
        if a is None:
            P = self.P
            a = self._area_memo[(c, r)] = np.flatnonzero((P._cdist[c] <= r) & (P._ccc == P._ccc[c])).astype(np.int64)
        return a

    def _vote_next(self, name, u, dn, seen_places, prev=-1, seen_nodes=()):
        """Next node by the vote table `name` for traffic at node u (reached from node prev; -1 = u is the source)
        toward destination node dn -> (node, tag) or (None, None).  The area is widened by AREA_LADDER."""
        P = self.P; place = P.node_place; nC = self.n_city; pu = int(place[u]); pd = int(place[dn])
        if name != 'cn' and P.node_as[u] == 0:
            return None, None
        cu = int(self.city[pu]); cd = int(self.city[pd]); au = int(P.node_as[u]) * nC; ad = int(P.node_as[dn]) * nC
        keys, off, nxt, cnt = self.T[name]
        seen_c = self.city[list(seen_places)]
        sn = np.fromiter(seen_nodes, dtype=np.int64) if seen_nodes else np.array([u], dtype=np.int64)
        seen_code = P.node_as[sn].astype(np.int64) * nC + self.city[place[sn]]
        for rs, rd in AREA_LADDER:
            Cs = self._area(cu, rs); Cd = self._area(cd, rd)
            if (rs and len(Cs) == 1) or (rd and len(Cd) == 1):
                continue                                    # nothing wider than what was already asked
            if name == 'pnn':
                K = ((int(prev) + 1) * (int(self.n_as) * nC) + au + Cs[:, None]) * self._ND + (ad + Cd[None, :])
            elif name == 'nn':
                K = (au + Cs[:, None]) * self._ND + (ad + Cd[None, :])
            elif name == 'nc':
                K = (au + Cs[:, None]) * nC + Cd[None, :]
            else:
                K = Cs[:, None] * self._ND + (ad + Cd[None, :])
            K = K.ravel(); j = np.searchsorted(keys, K); j[j >= len(keys)] = 0
            j = j[keys[j] == K]
            if not len(j):
                continue
            sl = np.concatenate([np.arange(off[x], off[x + 1]) for x in j])
            nx = nxt[sl]; w = cnt[sl]; pl = place[nx]; cy = self.city[pl]
            keep = self.P.F[pl, pd] <= self.P.F[pu, pd] * (1.0 + PROGRESS_REL) + PROGRESS_SLACK_MS
            code = P.node_as[nx].astype(np.int64) * nC + cy            # the vote is over the next (AS, city)
            stay = cy == cu                                            # a hand-over inside this city: to an (AS, city) not yet visited
            keep &= np.where(stay, ~np.isin(code, seen_code), ~np.isin(cy, seen_c))
            if not keep.any():
                continue
            nx, w, code = nx[keep], w[keep], code[keep]
            uc, inv = np.unique(code, return_inverse=True)
            best = int(np.argmax(np.bincount(inv, weights=w)))
            cand = nx[inv == best]; cw = w[inv == best]
            top = np.bincount(np.unique(cand, return_inverse=True)[1], weights=cw)
            return int(np.unique(cand)[np.argmax(top)]), (name if not (rs or rd) else '%s:%d:%d' % (name, rs, rd))
        return None, None

    def _node_next(self, u, pd, seen_places=()):
        """What THIS network at this place does with traffic for places near pd -> (node, 'net:<destination radius>')."""
        memo = not seen_places
        if memo and (u, pd) in self._node_memo:
            return self._node_memo[(u, pd)]
        out = (None, None); place = self.P.node_place; n_pl = self.N1.shape[0]; pu = place[u]
        for rd in NET_RADII:
            Dd = self._within(pd, rd)
            q = u * n_pl + Dd.astype(np.int64); j = np.searchsorted(self.nk, q); j[j >= len(self.nk)] = 0
            ok = self.nk[j] == q
            if not ok.any():
                continue
            nx = self.nn1[j[ok]]; w = self.nc1[j[ok]]; pl = place[nx]
            keep = (pl != pu) & (self.P.F[pl, pd] <= self.P.F[pu, pd] * (1.0 + PROGRESS_REL) + PROGRESS_SLACK_MS)
            if seen_places:
                keep &= ~np.isin(pl, list(seen_places))
            if not keep.any():
                continue
            nx, w, pl = nx[keep], w[keep], pl[keep]
            votes = np.bincount(pl, weights=w); best = int(np.argmax(votes))
            cand = nx[pl == best]; cw = w[pl == best]
            out = (int(cand[np.argmax(cw)]), 'net:%d' % rd); break
        if memo:
            self._node_memo[(u, pd)] = out
        return out

    def walk_loc(self, start, dh, max_steps=40, prev=-1):
        """Node sequence by the location-first back-off (see LOC_LADDER).  Returns (sequence, tags)."""
        P = self.P; nn = self.n_nodes; place = P.node_place
        dn = int(P.dst_node[dh]); pd = int(place[dn])
        seq = [int(start)]; seen = {int(start)}; seen_pl = {int(place[start])}; how = []
        while seq[-1] != dn:
            u = seq[-1]; pu = int(place[u]); nxt = None; tag = None
            if len(seq) < max_steps:
                nxt = self._lookup((self.tree_key, self.tree_next, nn), u * nn + dn); tag = 'tree'
                if nxt is not None and (nxt in seen or (int(place[nxt]) != pu and int(place[nxt]) in seen_pl)):
                    nxt = None
                near = pu == pd or self.pdist[pu, pd] <= ARRIVE_KM
                if nxt is not None and near and nxt != dn and self.pdist[int(place[nxt]), pd] > ARRIVE_KM:
                    nxt = None                         # already in the destination's city: do not follow a pointer out of it
                if nxt is None and near:
                    nxt, tag = dn, 'arrive'            # in the destination's city: hand over to its network
                elif nxt is None:
                    for rule in (RULES_FIRST if (RULES_FIRST is not None and len(seq) == 1) else RULES):
                        if nxt is not None:
                            break
                        if rule == 'net':
                            nxt, tag = self._node_next(u, pd)       # this network, here, toward places like that
                            if nxt is not None and int(place[nxt]) in seen_pl:
                                nxt, tag = self._node_next(u, pd, frozenset(seen_pl))
                        else:
                            nxt, tag = self._vote_next(rule, u, dn, seen_pl, seq[-2] if len(seq) > 1 else prev, seen)
                            if nxt is not None and nxt in seen:
                                nxt = None
                    if nxt is None:
                        nxt, tag = self._loc_next(pu, pd)       # any network, here (then nearby), toward places like that
                        if nxt is not None and int(place[nxt]) in seen_pl:
                            nxt, tag = self._loc_next(pu, pd, frozenset(seen_pl))
            if nxt is None:
                nxt = dn; tag = 'prior'                # no belief at any scope: straight to the destination
            seq.append(nxt); seen.add(nxt); seen_pl.add(int(place[nxt])); how.append(tag)
        return seq, how

    def stitched(self, s, dh, k=None, radius_km=None):
        """Routes for source host s -> destination host dh built from s's own traced paths to nearby destinations
        -> list of (node sequence, tags).  A prefix step is tagged 'own:<path index>'."""
        P = self.P; nn = self.n_nodes; place = P.node_place
        k = STITCH_K if k is None else k; radius_km = STITCH_KM if radius_km is None else radius_km
        cand = self.host_paths[self.host_off[s]:self.host_off[s + 1]]
        if not len(cand) or k <= 0:
            return []
        dn = int(P.dst_node[dh]); pd = int(place[dn])
        dd = self.pdist[place[P.dst_node[P.dst[cand]]], pd]
        order = np.argsort(dd, kind='stable')[:8 * k]; order = order[dd[order] <= radius_km]
        out = []
        for q in order:
            i = int(cand[q]); seq = P.nodes[P.off[i]:P.off[i + 1]]
            key = seq * nn + dn; j = np.searchsorted(self.tree_key, key); j[j >= len(self.tree_key)] = 0
            hit = np.flatnonzero(((self.tree_key[j] == key) & np.isfinite(self.tree_cost[j])) | (seq == dn))
            if not len(hit):
                continue
            h = int(hit[0])
            tail, how = self.walk_loc(int(seq[h]), dh, prev=(int(seq[h - 1]) if h > 0 else -1))
            nodes = [int(x) for x in seq[:h]] + tail; tags = ['own:%d' % i] * h + how
            keep = []; pos = {}                             # cut loops: back to the first visit of a repeated node
            for n_i, x in enumerate(nodes):
                if x in pos:
                    keep = keep[:pos[x] + 1]; pos = {nodes[y]: z for z, y in enumerate(keep)}
                else:
                    pos[x] = len(keep); keep.append(n_i)
            out.append(([nodes[y] for y in keep], [tags[y - 1] for y in keep[1:]]))
            if len(out) >= k:
                break
        return out

    def _pointers(self, u, v, dh):
        """Most frequently seen next hop per (node identity, destination context)."""
        P = self.P; nn = self.n_nodes
        dn = P.dst_node[dh]
        ctx = dict(dst=(dn, nn), cc=(P.dst_cc[dh], self.n_cc)); ctx['as'] = (P.node_as[dn], self.n_as)
        self.nh = {}
        for iname, uu in (('n', u), ('p', P.node_place[u])):
            for cname, (c, n_ctx) in ctx.items():
                uniq, cnt = np.unique((uu * n_ctx + c) * nn + v, return_counts=True)
                k = uniq // nn; nxt = uniq % nn
                order = np.lexsort((-cnt, k)); k, nxt = k[order], nxt[order]
                first = np.ones(len(k), dtype=bool); first[1:] = k[1:] != k[:-1]
                self.nh[(iname, cname)] = (k[first], nxt[first], n_ctx)

    def edge_cost(self, u, v, dn):
        """Learned cost [ms] of single edges u->v toward destination node dn,
        including v's nodal delay (not u's, not host or per-path terms)."""
        P = self.P
        u = np.asarray(u, dtype=np.int64); v = np.asarray(v, dtype=np.int64); dn = np.asarray(dn, dtype=np.int64)
        floor = P.F[P.node_place[u], P.node_place[v]].astype(float)
        c = (self.slack + self.w[self.col0['stretch']]) * floor + self.node_delay[v]
        keys = self._edge_keys(u, v, dn)
        for lv in EDGE + ('net_stretch',):
            tab = self.cols[lv]
            if len(tab) == 0:
                continue
            k = keys[lv]
            pos = np.searchsorted(tab, k); pos[pos >= len(tab)] = 0
            c = c + np.where(tab[pos] == k, self.w[self.col0[lv] + pos] * (floor if lv == 'net_stretch' else 1.0), 0.0)
        return c

    def _trees(self, u, v):
        """Learned remaining cost of every (node, destination node) in a tree,
        and each node's neighbour set."""
        nn = self.n_nodes
        keys, nxt, _ = self.nh[('n', 'dst')]
        tu = keys // nn; td = keys % nn
        c = self.edge_cost(tu, nxt, td)
        nk = nxt * nn + td
        j = np.searchsorted(keys, nk); j[j >= len(keys)] = 0
        done = nxt == td
        ptr = np.where(~done & (keys[j] == nk), j, -1)
        dead = ~done & (ptr < 0)                      # pointer leaves the tree
        total = c.copy(); cur = ptr.copy()
        for _ in range(60):
            live = cur >= 0
            if not live.any():
                break
            total[live] += c[cur[live]]
            dead[live] |= dead[cur[live]]
            cur[live] = ptr[cur[live]]
        dead |= cur >= 0                              # a loop
        self.tree_key = keys; self.tree_next = nxt; self.tree_cost = np.where(dead, np.inf, total)
        pair = np.unique(u * nn + v)
        self.nbr = (np.searchsorted(pair // nn, np.arange(nn + 1)), pair % nn)

    # ----------------------------------------------------------------- route
    def _lookup(self, table, k):
        keys, vals, _ = table
        j = np.searchsorted(keys, k)
        return int(vals[j]) if j < len(keys) and keys[j] == k else None

    def _via_neighbour(self, u, dn, seen):
        start, b = self.nbr
        cand = b[start[u]:start[u + 1]]
        cand = cand[cand != u]
        if not len(cand):
            return None
        k = cand * self.n_nodes + dn
        j = np.searchsorted(self.tree_key, k); j[j >= len(self.tree_key)] = 0
        rest = np.where(self.tree_key[j] == k, self.tree_cost[j], np.inf)
        rest[cand == dn] = 0.0
        ok = np.isfinite(rest)
        if not ok.any():
            return None
        cand = cand[ok]
        tot = self.edge_cost(np.full(len(cand), u), cand, np.full(len(cand), dn)) + rest[ok]
        for i in np.argsort(tot):
            if int(cand[i]) not in seen:
                return int(cand[i])
        return None

    def walk(self, start, dh, max_steps=40):
        """Node sequence from node `start` to the node of destination host dh.
        Returns (sequence, how each step was chosen)."""
        P = self.P; nn = self.n_nodes
        dn = int(P.dst_node[dh])
        ctx = dict(dst=dn, cc=int(P.dst_cc[dh])); ctx['as'] = int(P.node_as[dn])
        seq = [int(start)]; seen = {int(start)}; how = []
        while seq[-1] != dn:
            u = seq[-1]; nxt = None; tag = None
            if len(seq) < max_steps:
                nxt = self._lookup((self.tree_key, self.tree_next, nn), u * nn + dn); tag = 'tree'
                if nxt is not None and nxt in seen:
                    nxt = None
                ident = dict(n=u, p=int(P.node_place[u]))
                for stage in ('own', 'neighbour', 'place'):
                    if nxt is not None:
                        break
                    if stage == 'neighbour':
                        nxt = self._via_neighbour(u, dn, seen); tag = 'neighbour'
                        continue
                    for iname, cname in (NH_NODE if stage == 'own' else NH_PLACE):
                        tab = self.nh[(iname, cname)]
                        c = self._lookup(tab, ident[iname] * tab[2] + ctx[cname])
                        if c is not None and c not in seen:
                            nxt = c; tag = stage; break
            if nxt is None:
                nxt = dn; tag = 'prior'                # no belief: straight to the destination
            seq.append(nxt); seen.add(nxt); how.append(tag)
        return seq, how

    # --------------------------------------------------------------- predict
    def predict_paths(self, nodes, off, src, dst):
        """RTT of paths with given node sequences. Returns (rtt, parts) where
        parts = dict(fiber, path, nodal, edge, other), summing to rtt."""
        nodes = np.asarray(nodes, dtype=np.int64); off = np.asarray(off, dtype=np.int64)
        X, via, direct = self._design(nodes, off, np.asarray(src, dtype=np.int64), np.asarray(dst, dtype=np.int64), fit=False)
        parts = dict(fiber=self.slack * direct, path=self.slack * (via - direct))
        for name, group in (('nodal', NODAL), ('edge', EDGE), ('other', OTHER)):
            tot = np.zeros(len(off) - 1)
            for lv in group:
                a, b = self._span(lv)
                if b > a:
                    tot += X[:, a:b] @ self.w[a:b]
            parts[name] = tot
        return sum(parts.values()), parts

    def predict_pairs(self, src, dst):
        """RTT for (source host, destination host) pairs with routes read from
        the trees. Returns (rtt, parts, (nodes, off), how) -- how[i] is the list
        of step tags of pair i."""
        P = self.P
        src = np.asarray(src, dtype=np.int64); dst = np.asarray(dst, dtype=np.int64)
        nodes, off, hows, owner = [], [0], [], []
        for t, (s, d) in enumerate(zip(src, dst)):
            seq, how = (self.walk if self.route == 'legacy' else self.walk_loc)(int(P.src_node[s]), int(d))
            cands = [(seq, how)] + (self.stitched(int(s), int(d)) if self.route == 'ensemble' else [])
            if DEDUP_ROUTES:                        # one vote per distinct route (see DEDUP_ROUTES)
                uniq, got = [], set()
                for seq, how in cands:
                    key = tuple(seq)
                    if key not in got:
                        got.add(key); uniq.append((seq, how))
                cands = uniq
            for seq, how in cands:
                nodes.extend(seq); off.append(len(nodes)); hows.append(how); owner.append(t)
        owner = np.asarray(owner, dtype=np.int64); off = np.asarray(off, dtype=np.int64); nodes = np.asarray(nodes, dtype=np.int64)
        rtt, parts = self.predict_paths(nodes, off, src[owner], dst[owner])
        n = len(src)
        self.last_n_routes = np.bincount(owner, minlength=n)
        if len(owner) == n:
            return rtt, parts, (nodes, off), hows
        # the middle candidate of each pair (lower median); candidates of a pair are contiguous
        order = np.lexsort((np.where(np.isfinite(rtt), rtt, np.inf), owner))
        start = np.searchsorted(owner, np.arange(n))
        pick = order[start + (self.last_n_routes - 1) // 2]
        self.last_range = (np.minimum.reduceat(rtt, start), np.maximum.reduceat(rtt, start))
        lens = off[pick + 1] - off[pick]
        o2 = np.zeros(n + 1, dtype=np.int64); np.cumsum(lens, out=o2[1:])
        pos = np.repeat(off[pick] - o2[:-1], lens) + np.arange(o2[-1])
        return rtt[pick], {k: v[pick] for k, v in parts.items()}, (nodes[pos], o2), [hows[i] for i in pick]


# ------------------------------------------------------------------ loading
def load_anchor_mesh(data_dir, cache=True):
    """Paths from the mapped anchor-mesh traceroutes (traceroutes/map_hops.py +
    relocate_hops.py output). A node is (place, AS); hops without a location or
    off the RTT-consistent chain are skipped. Floors come from the cache
    written by traceroutes/explain_paths.py."""
    cpath = os.path.join(data_dir, 'sink_paths_v4.pkl')
    if cache and os.path.exists(cpath):
        return pickle.load(open(cpath, 'rb'))
    alist = json.load(open(os.path.join(data_dir, 'anchors.json')))
    vfn = os.path.join(data_dir, 'vm_sources.json')            # cloud VMs as extra traceroute sources (negative probe ids)
    if os.path.exists(vfn):
        alist = alist + json.load(open(vfn))
    anchors = {x['probe']: x for x in alist if x.get('geometry')}
    pts, pid = [], {}

    def place(lat, lon):
        k = (round(lat, 3), round(lon, 3))
        if k not in pid:
            pid[k] = len(pts); pts.append(k)
        return pid[k]
    as_id = {None: 0}; cc_id = {}; node_id = {}; node_place, node_as = [], []

    def node(pl, asn):
        key = (pl, asn)
        if key not in node_id:
            node_id[key] = len(node_place); node_place.append(pl)
            node_as.append(0 if str(asn).startswith('ip:') else as_id.setdefault(asn, len(as_id)))      # 0 = AS unknown
        return node_id[key]
    s_id, d_id = {}, {}
    src_probe, dst_probe, src_node, dst_node, dst_cc = [], [], [], [], []
    src, dst, rtt, nodes, off, n_hops, n_loc = [], [], [], [], [0], [], []
    for line in gzip.open(os.path.join(data_dir, 'paths.jsonl.gz'), 'rt'):
        r = json.loads(line)
        s, d = anchors[r['src']], anchors[r['dst']]
        sp = place(s['geometry']['coordinates'][1], s['geometry']['coordinates'][0])
        hops = []
        nh = nl = 0
        for h in r['hops']:
            if h is None:
                continue
            nh += 1
            if h['lat'] is None or not h.get('keep'):
                continue
            nl += 1
            # a router whose AS is unknown is its own node (keyed by address): one shared 'unknown' node per city let
            # routes hop between unrelated carriers (Hong Kong -> Ulaanbaatar, 48 ms predicted for 378 ms; 2026-12-05)
            hops.append((place(h['lat'], h['lon']), h['as'] if h['as'] is not None else 'ip:' + h['ip']))
        dp = place(d['geometry']['coordinates'][1], d['geometry']['coordinates'][0])
        seq = [node(sp, str(s['as_v4']))]
        for pl, asn in hops + [(dp, str(d['as_v4']))]:
            k = node(pl, asn)
            if k != seq[-1]:
                seq.append(k)
        if r['src'] not in s_id:
            s_id[r['src']] = len(src_probe); src_probe.append(r['src']); src_node.append(seq[0])
        if r['dst'] not in d_id:
            d_id[r['dst']] = len(dst_probe); dst_probe.append(r['dst']); dst_node.append(seq[-1])
            dst_cc.append(cc_id.setdefault(d['country'], len(cc_id)))
        src.append(s_id[r['src']]); dst.append(d_id[r['dst']]); rtt.append(r['rtt'])
        nodes.extend(seq); off.append(len(nodes)); n_hops.append(nh); n_loc.append(nl)
    F = np.load(os.path.join(data_dir, 'floor_%d.npy' % len(pts)))
    side = os.path.join(data_dir, 'floor_%d.places.npy' % len(pts))
    if os.path.exists(side) and not np.array_equal(np.load(side), np.array(pts, dtype=np.float64)):
        raise RuntimeError('floor cache %s was built for a different place list: rerun traceroutes/explain_paths.py' % side)
    F = np.minimum(F, F.T)
    names = {x['probe']: (x['city'], x['country'], x['as_v4']) for x in anchors.values()}
    P = Paths(src, dst, rtt, nodes, off, node_place, node_as, src_node, dst_node, dst_cc, F,
              meta=dict(src_probe=src_probe, dst_probe=dst_probe, n_hops=np.asarray(n_hops), n_loc=np.asarray(n_loc),
                        as_names={v: k for k, v in as_id.items()}, anchors=names, places=pts))
    if cache:
        pickle.dump(P, open(cpath, 'wb'), protocol=4)
    return P
