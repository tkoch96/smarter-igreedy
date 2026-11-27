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

Route for a pair that was not traced, from the source's node:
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
    def __init__(self, sigma=None, noise_ms=NOISE_MS, min_count=None, slack=SLACK):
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
    def fit(self, P, idx=None, clip=(-40.0, 250.0), iter_lim=300):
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
        path, u, v = edges_of(nodes, off)
        self._pointers(u, v, P.dst[idx][path])
        self._trees(u, v)
        return self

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
        nodes, off, hows = [], [0], []
        for s, d in zip(src, dst):
            seq, how = self.walk(int(P.src_node[s]), int(d))
            nodes.extend(seq); off.append(len(nodes)); hows.append(how)
        rtt, parts = self.predict_paths(nodes, off, src, dst)
        return rtt, parts, (np.asarray(nodes), np.asarray(off)), hows


# ------------------------------------------------------------------ loading
def load_anchor_mesh(data_dir, cache=True):
    """Paths from the mapped anchor-mesh traceroutes (traceroutes/map_hops.py +
    relocate_hops.py output). A node is (place, AS); hops without a location or
    off the RTT-consistent chain are skipped. Floors come from the cache
    written by traceroutes/explain_paths.py."""
    cpath = os.path.join(data_dir, 'sink_paths_v3.pkl')
    if cache and os.path.exists(cpath):
        return pickle.load(open(cpath, 'rb'))
    anchors = {x['probe']: x for x in json.load(open(os.path.join(data_dir, 'anchors.json'))) if x.get('geometry')}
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
            node_id[key] = len(node_place); node_place.append(pl); node_as.append(as_id.setdefault(asn, len(as_id)))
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
            hops.append((place(h['lat'], h['lon']), h['as']))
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
