"""Exact minimum-fiber-RTT queries against a FiberGraph.

Two-stage design for the asymmetric workload (few stable VPs, very many
targets):

1. Per-VP distance fields, precomputed once per graph version. Each field
   is exact: a virtual source node is connected to every graph node
   within lastmile_km_max at last-mile cost (geodesic at fiber speed),
   then one Dijkstra gives
   field_vp[j] = min over entry nodes i of (lastmile(vp, i) + dist(i, j)).

2. Arbitrary target lat/lon answered by KD-tree candidate expansion with
   an admissible stopping rule: candidates arrive in increasing last-mile
   order, and once lastmile alone exceeds the best total found (or the
   last-mile cap), no farther node can win (field values are
   nonnegative). Exact, and component-aware for free — island nodes carry
   inf fields and never terminate the expansion.

floor(vp, t) = min( direct geodesic RTT if geodesic(vp,t) <= direct_km_max,
                    min_j field_vp[j] + lastmile(t, j) )
with last-mile legs only allowed up to lastmile_km_max.

The two knobs model "dense unmapped local fiber exists within X km":

- direct_km_max: below this separation the endpoints may connect without
  touching the mapped graph at all. Without it, a target one street from
  a VP would be charged a round trip through the nearest backbone node.
- lastmile_km_max: an endpoint farther than this from all mapped
  infrastructure gets an inf floor (the model refuses to invent a route;
  the caller chooses a fallback). This cap is load-bearing: with
  unlimited last mile, any pair could meet at a single bend node near
  their great circle at pure fiber speed, collapsing the floor back to
  the geodesic model the atlas exists to replace. Pairs within
  ~2*lastmile_km_max of a common node can still effectively beeline —
  keep both knobs stated in figures.
"""

import hashlib
import os
from pathlib import Path

import weakref

import numpy as np
from scipy.sparse import csr_matrix
from scipy.sparse.csgraph import dijkstra

import geo

DEFAULT_DIRECT_KM_MAX = 300.0
DEFAULT_LASTMILE_KM_MAX = 300.0


_KD_MEMO_MAX = 400_000
_KD_MEMOS = weakref.WeakKeyDictionary()   # graph -> {(lat, lon, k_prev, k, lastmile): stage}


def _kd_stage(graph, lat, lon, k_prev, k, lastmile_km_max):
    """One expansion stage of the KD-tree lookup for a query point: the
    candidate nodes ranked k_prev..k that lie within last-mile reach, their
    last-mile RTTs, and the distance of the k-th node.  Depends only on the
    point, so scalar queries are memoized on the graph (exact keys): the
    geolocation hot path asks about the same hypothesis point once per
    candidate VP, and the tree query was a fifth of a fiber arm's time
    (profiled 2026-11-27).  Values are identical with or without the memo."""
    scalar = isinstance(lat, (float, int)) and isinstance(lon, (float, int))   # np.float64 is a float
    if scalar:
        memo = _KD_MEMOS.get(graph)
        if memo is None:
            memo = _KD_MEMOS[graph] = {}
        key = (float(lat), float(lon), k_prev, k, lastmile_km_max)
        hit = memo.get(key)
        if hit is not None:
            return hit
    chord, idx = graph.kdtree.query(geo.unit_xyz(lat, lon), k=k)
    chord, idx = np.atleast_1d(chord), np.atleast_1d(idx)
    km = geo.chord_to_km(chord[k_prev:])
    within = km <= lastmile_km_max
    out = (idx[k_prev:][within], geo.rtt_ms(km[within]), float(km[-1]))
    if scalar:
        if len(memo) >= _KD_MEMO_MAX:
            memo.clear()
        memo[key] = out
    return out


def _expand_floor(graph, vp_lat, vp_lon, fields, lat, lon,
                  direct_km_max, lastmile_km_max):
    """Stage-2 lookup shared by FloorEstimator and PolicyFloorEstimator:
    KD-tree candidate expansion with the admissible stopping rule, over
    precomputed per-VP distance fields — a (n_vps, n_nodes) array, or a
    sequence of n_vps (n_nodes,) arrays (then only the candidate nodes are
    gathered; stacking whole fields per query was another fifth of a fiber
    arm's time)."""
    d_direct = geo.haversine_km(vp_lat, vp_lon, lat, lon)
    best = np.where(d_direct <= direct_km_max, geo.rtt_ms(d_direct), np.inf)

    n = graph.n_nodes
    if n == 0:
        return best
    stacked = isinstance(fields, np.ndarray)
    k_prev, k = 0, min(16, n)
    while True:
        ix, lastmile, km_last = _kd_stage(graph, lat, lon, k_prev, k, lastmile_km_max)
        if len(ix):
            if stacked:
                at = fields[:, ix]
            elif len(fields) == 1:           # the hot path asks one VP at a time
                at = fields[0][ix][None, :]
            else:
                at = np.stack([f[ix] for f in fields])
            cand = at + lastmile[None, :]
            best = np.minimum(best, cand.min(axis=1))
        if k >= n or km_last > lastmile_km_max or geo.rtt_ms(km_last) >= best.max():
            return best
        k_prev, k = k, min(2 * k, n)


class FloorEstimator:
    def __init__(
        self,
        graph,
        vp_lat,
        vp_lon,
        direct_km_max=DEFAULT_DIRECT_KM_MAX,
        lastmile_km_max=DEFAULT_LASTMILE_KM_MAX,
    ):
        self.graph = graph
        self.vp_lat = np.atleast_1d(np.asarray(vp_lat, dtype=float))
        self.vp_lon = np.atleast_1d(np.asarray(vp_lon, dtype=float))
        self.direct_km_max = float(direct_km_max)
        self.lastmile_km_max = float(lastmile_km_max)
        self._fields = self._compute_fields()  # (n_vps, n_nodes)

    @property
    def n_vps(self):
        return len(self.vp_lat)

    def _compute_fields(self):
        n = self.graph.n_nodes
        base = self.graph.csr.tocoo()
        fields = np.empty((self.n_vps, n))
        for v in range(self.n_vps):
            km = geo.haversine_km(
                self.vp_lat[v], self.vp_lon[v], self.graph.node_lat, self.graph.node_lon
            )
            entry = np.flatnonzero(km <= self.lastmile_km_max)
            # Augmented graph: virtual source (index n) -> entry nodes at last-mile cost
            rows = np.concatenate([base.row, np.full(len(entry), n)])
            cols = np.concatenate([base.col, entry])
            data = np.concatenate([base.data, geo.rtt_ms(km[entry])])
            aug = csr_matrix((data, (rows, cols)), shape=(n + 1, n + 1))
            fields[v] = dijkstra(aug, directed=True, indices=n)[:n]
        return fields

    def floor_ms(self, lat, lon):
        """Fiber-floor RTT from every VP to (lat, lon); returns shape (n_vps,).
        inf where neither the graph (within lastmile_km_max) nor the direct
        option (within direct_km_max) provides a route."""
        return _expand_floor(self.graph, self.vp_lat, self.vp_lon, self._fields,
                             lat, lon, self.direct_km_max, self.lastmile_km_max)

    def floor_many_ms(self, lats, lons):
        """Floors for many targets; returns shape (n_targets, n_vps)."""
        return np.vstack([self.floor_ms(lat, lon) for lat, lon in zip(lats, lons)])


class NoRouteError(KeyError):
    """The transit policy leaves no allowed route from some VP to the
    queried point even though the OPEN graph has one. An unroutable pair
    is a policy bug, not a queryable state — every probe must be routable
    — so floor_ms raises this (KeyError subclass) instead of silently
    substituting a value. Construct the estimator with no_route="open"
    for the legacy OPEN-floor fallback."""


class PolicyFloorEstimator:
    """Policy-aware floors for arbitrary query points — the geolocation
    counterpart of transit_policy.policy_floor_matrix (which only handles
    fixed location sets).

    Same two-stage design as FloorEstimator, but the per-VP field depends
    on the query point's country through the policy's class signature
    (~35 classes): fields[(v, sig)] is one Dijkstra on the node-masked,
    distrust-scaled graph. Fields are computed lazily per (VP, class) —
    a process pays only for the classes it actually queries — and can be
    disk-cached (`cache_dir=`) keyed by (policy name, vp, graph, class);
    bump the policy name on any rule change or you'll read stale physics.

    inf semantics: a policy floor of inf means "no allowed route", which
    is a policy bug — every probe must be routable. floor_ms() raises
    NoRouteError (a KeyError) for exactly those (vp, point) entries by
    default; no_route="open" restores the legacy OPEN-floor fallback
    (never bare geodesic, which would reintroduce the geodesic ridge
    precisely where the policy is most opinionated). Points that are inf
    even on the OPEN graph (beyond lastmile_km_max of all mapped
    infrastructure) stay inf under both modes — that is a graph-coverage
    statement, not a policy one, and the caller picks the last-resort
    bound. policy_floor_ms() exposes the raw (inf-preserving) floors for
    validation. Both include the policy-free direct option within
    direct_km_max, matching policy_floor_matrix. The OPEN floors are
    themselves lazy per-VP fields (banned set = ∅, unscaled edges) —
    nothing is precomputed for VPs that are never queried.

    Scale: `vp_indices=` restricts any query to a subset of VPs — a
    geolocation region only ever asks about its own handful of VPs, so
    with hundreds of VPs never stack fields for all of them.
    `max_cached_fields` LRU-bounds the in-memory fields (each is
    n_nodes floats); with a cache_dir, evicted fields reload from disk.

    Country attribution: `node_cc`/`vp_cc` may be given directly (tests
    inject synthetic codes); `point_cc_fn(lats, lons) -> [cc]` resolves
    query points, defaulting to offline reverse_geocoder. Lookups are
    memoized per rounded coordinate.
    """

    _OPEN_SIG = "__open__"

    def __init__(
        self,
        graph,
        vp_lat,
        vp_lon,
        node_cc=None,
        vp_cc=None,
        policy=None,
        point_cc_fn=None,
        direct_km_max=DEFAULT_DIRECT_KM_MAX,
        lastmile_km_max=DEFAULT_LASTMILE_KM_MAX,
        cache_dir=None,
        max_cached_fields=None,
        no_route="raise",
        field_dtype=np.float64,
    ):
        # deferred import: transit_policy imports this module for the knobs
        from transit_policy import DEFAULT_POLICY, itu_entry_mask, scaled_base_data

        if no_route not in ("raise", "open"):
            raise ValueError(f"no_route must be 'raise' or 'open', got {no_route!r}")
        self.no_route = no_route
        # float32 halves field RAM/disk (~250 KB -> 125 KB per field; the
        # LRU and the disk cache both double their reach) at ~0.5 µs RTT
        # precision — plenty for geolocation, but NOT for the bit-exactness
        # the validation suites pin, so float64 stays the default.  The
        # disk-cache key includes the dtype, so compact and exact caches
        # never serve each other.
        self.field_dtype = np.dtype(field_dtype)

        self.graph = graph
        self.vp_lat = np.atleast_1d(np.asarray(vp_lat, dtype=float))
        self.vp_lon = np.atleast_1d(np.asarray(vp_lon, dtype=float))
        self.policy = DEFAULT_POLICY if policy is None else policy
        self.direct_km_max = float(direct_km_max)
        self.lastmile_km_max = float(lastmile_km_max)
        self.cache_dir = Path(cache_dir) if cache_dir is not None else None
        self.max_cached_fields = max_cached_fields
        self._point_cc_fn = point_cc_fn or _reverse_geocode_ccs
        self._cc_memo = {}

        self.node_cc = (
            np.asarray(node_cc)
            if node_cc is not None
            else np.asarray(self._point_cc_fn(graph.node_lat, graph.node_lon))
        )
        # geographic pseudo-countries (e.g. "XI" open Indian Ocean) apply
        # before any rule or cache digest sees the attribution
        self.node_cc = self.policy.remap_node_cc(
            self.node_cc, graph.node_lat, graph.node_lon
        )
        self.vp_cc = (
            np.asarray(vp_cc)
            if vp_cc is not None
            else np.asarray(self._point_cc_fn(self.vp_lat, self.vp_lon))
        )
        self._uniq_node_ccs = np.unique(self.node_cc)
        self._node_cc_digest = hashlib.md5(
            "".join(self.node_cc.tolist()).encode()
        ).hexdigest()[:8]

        base = graph.csr.tocoo()
        self._base_row, self._base_col = base.row, base.col
        self._open_data = base.data
        self._base_data = scaled_base_data(self.policy, graph, base, self.node_cc)
        self._entry_itu = itu_entry_mask(graph, base.row, base.col)
        self._cc_row = self.node_cc[self._base_row]
        self._cc_col = self.node_cc[self._base_col]
        from collections import OrderedDict

        self._fields = OrderedDict()   # (v, sig) -> (n_nodes,) field, LRU

    @property
    def n_vps(self):
        return len(self.vp_lat)

    # -- country / class resolution -------------------------------------

    def point_cc(self, lat, lon):
        key = (round(float(lat), 4), round(float(lon), 4))
        cc = self._cc_memo.get(key)
        if cc is None:
            cc = self._point_cc_fn([lat], [lon])[0]
            self._cc_memo[key] = cc
        return cc

    # -- per-(VP, class) fields ------------------------------------------

    def _cache_path(self, v, sig):
        if self.cache_dir is None:
            return None
        name = "open" if sig == self._OPEN_SIG else self.policy.name
        parts = [
            name,
            f"{self.vp_lat[v]:.6f},{self.vp_lon[v]:.6f}",
            str(self.vp_cc[v]),
            repr(sig),
            f"{self.graph.n_nodes}n{self.graph.n_edges}e",
            f"lm{self.lastmile_km_max}",
            self._node_cc_digest,
        ]
        if self.field_dtype != np.float64:
            # historical float64 cache filenames stay valid unchanged
            parts.append(self.field_dtype.name)
        key = "|".join(parts)
        h = hashlib.md5(key.encode()).hexdigest()[:16]
        return self.cache_dir / f"pfield_{h}.npy"

    def _compute_field(self, v, cc):
        """One Dijkstra: virtual VP source on the graph masked for a pair
        with endpoint countries {vp_cc[v], cc} (mirrors the worker in
        transit_policy.policy_floor_matrix_parallel).  cc=None computes
        the OPEN field: no bans, unscaled edge weights — identical to
        FloorEstimator's per-VP field."""
        n = self.graph.n_nodes
        if cc is None:
            ok = np.ones(n, dtype=bool)
            banned_t = frozenset()
            data = self._open_data
        else:
            banned_n, banned_t = self.policy.banned_split(
                self._uniq_node_ccs, {self.vp_cc[v], cc}
            )
            ok = ~np.isin(
                self.node_cc, np.array(sorted(banned_n), dtype=self.node_cc.dtype)
            )
            data = self._base_data
        emask = ok[self._base_row] & ok[self._base_col]
        if banned_t:
            banned_t = sorted(banned_t)
            emask &= ~(
                self._entry_itu
                & (np.isin(self._cc_row, banned_t) | np.isin(self._cc_col, banned_t))
            )
        km = geo.haversine_km(
            self.vp_lat[v], self.vp_lon[v], self.graph.node_lat, self.graph.node_lon
        )
        entry_rtt = np.where(km <= self.lastmile_km_max, geo.rtt_ms(km), np.inf)
        entry = np.flatnonzero(ok & np.isfinite(entry_rtt))
        aug = csr_matrix(
            (
                np.concatenate([data[emask], entry_rtt[entry]]),
                (
                    np.concatenate([self._base_row[emask], np.full(len(entry), n)]),
                    np.concatenate([self._base_col[emask], entry]),
                ),
            ),
            shape=(n + 1, n + 1),
        )
        return dijkstra(aug, directed=True, indices=n)[:n]

    def _field(self, v, sig, cc):
        f = self._fields.get((v, sig))
        if f is not None:
            self._fields.move_to_end((v, sig))
            return f
        path = self._cache_path(v, sig)
        if path is not None and path.exists():
            f = self._load_field(path)
        else:
            f = self._compute_field(v, cc).astype(self.field_dtype, copy=False)
            if path is not None:
                path.parent.mkdir(parents=True, exist_ok=True)
                tmp = path.parent / f"{path.stem}.{os.getpid()}.tmp.npy"
                with open(tmp, "wb") as fh:
                    np.save(fh, f)
                os.replace(tmp, path)
        self._fields[(v, sig)] = f
        if (self.max_cached_fields is not None
                and len(self._fields) > self.max_cached_fields):
            self._fields.popitem(last=False)
        return f

    def _load_field(self, path):
        """np.load for a cached field without re-parsing the .npy header on
        every LRU miss (its ast-based parse was most of a load): every field
        of an estimator has the same dtype and length, so the header layout
        learned from the first file is reused whenever the file size matches;
        anything else goes through np.load.  Same bytes, same floors.
        (Not memory-mapped: Python's mmap keeps one file descriptor per
        mapping, and thousands of cached fields exhaust the limit.)"""
        lay = getattr(self, "_npy_layout", None)
        with open(path, "rb") as fh:
            if lay is not None and os.fstat(fh.fileno()).st_size == lay[0]:
                fh.seek(lay[1])
                return np.fromfile(fh, dtype=lay[2], count=lay[3])
            major, _ = np.lib.format.read_magic(fh)
            read = (np.lib.format.read_array_header_1_0 if major == 1
                    else np.lib.format.read_array_header_2_0)
            shape, fortran, dtype = read(fh)
            off = fh.tell()
            if len(shape) == 1 and not dtype.hasobject:
                size = os.fstat(fh.fileno()).st_size
                if size == off + shape[0] * dtype.itemsize:
                    self._npy_layout = (size, off, dtype, shape[0])
                    return np.fromfile(fh, dtype=dtype, count=shape[0])
        return np.load(path)

    def _stack(self, sig, cc, vp_indices):
        # a list, not a vstack: _expand_floor gathers only the candidate nodes
        return [self._field(v, sig, cc) for v in vp_indices]

    # -- queries -----------------------------------------------------------

    def _resolve_vps(self, vp_indices):
        if vp_indices is None:
            return np.arange(self.n_vps)
        return np.atleast_1d(np.asarray(vp_indices, dtype=int))

    def policy_floor_ms(self, lat, lon, cc=None, vp_indices=None):
        """Raw policy floors to (lat, lon) from every VP (or the given VP
        subset); shape (len(vp_indices),).  inf where the policy leaves no
        allowed route (and the direct option is out of range) — use
        floor_ms for a likelihood-safe value."""
        cc = cc or self.point_cc(lat, lon)
        sig = self.policy.class_signature(cc)
        vps = self._resolve_vps(vp_indices)
        fields = self._stack(sig, cc, vps)
        return _expand_floor(self.graph, self.vp_lat[vps], self.vp_lon[vps],
                             fields, lat, lon,
                             self.direct_km_max, self.lastmile_km_max)

    def open_floor_ms(self, lat, lon, vp_indices=None):
        """Unrestricted floors (FloorEstimator semantics), lazy per VP."""
        vps = self._resolve_vps(vp_indices)
        fields = self._stack(self._OPEN_SIG, None, vps)
        return _expand_floor(self.graph, self.vp_lat[vps], self.vp_lon[vps],
                             fields, lat, lon,
                             self.direct_km_max, self.lastmile_km_max)

    def floor_ms(self, lat, lon, cc=None, vp_indices=None):
        """Policy floors. Where the policy leaves no allowed route the
        behavior follows the constructor's `no_route`: "raise" (default)
        raises NoRouteError — an unroutable pair is a policy bug, never a
        silent number — while "open" substitutes the OPEN floor for
        exactly those (vp, point) entries. Entries that are inf even on
        the open graph (endpoint beyond lastmile_km_max of everything)
        stay inf under both modes."""
        vps = self._resolve_vps(vp_indices)
        pf = self.policy_floor_ms(lat, lon, cc, vps)
        blocked = ~np.isfinite(pf)
        if not np.any(blocked):
            return pf
        of = self.open_floor_ms(lat, lon, vps[blocked])
        if self.no_route == "raise":
            strangled = np.isfinite(of)
            if np.any(strangled):
                raise NoRouteError(
                    f"policy '{self.policy.name}' allows no route to "
                    f"({float(lat):.3f}, {float(lon):.3f}) "
                    f"[cc={cc or self.point_cc(lat, lon)}] from VP rows "
                    f"{vps[blocked][strangled].tolist()} while the OPEN "
                    f"graph routes them — the policy stranded this pair"
                )
        out = pf.copy()
        out[blocked] = of  # under "raise" only open-inf entries remain
        return out

    def floor_ms_subset(self, lat, lon, vp_indices, cc=None):
        """floor_ms restricted to a VP subset (the geolocation hot path:
        a region only queries its own constraints' VPs)."""
        return self.floor_ms(lat, lon, cc, vp_indices)

    def floor_many_ms(self, lats, lons):
        """Floors (with fallback) for many targets; shape (n_targets, n_vps)."""
        lats = np.atleast_1d(np.asarray(lats, dtype=float))
        lons = np.atleast_1d(np.asarray(lons, dtype=float))
        ccs = self._point_cc_fn(lats, lons)
        return np.vstack(
            [self.floor_ms(lat, lon, cc) for lat, lon, cc in zip(lats, lons, ccs)]
        )


def _reverse_geocode_ccs(lats, lons):
    """Default country attribution: offline nearest-city reverse geocoding
    (same source as the transit analysis / policy validation)."""
    import reverse_geocoder as rg

    res = rg.search(
        list(zip(map(float, lats), map(float, lons))), mode=1, verbose=False
    )
    return [r["cc"] for r in res]


def floor_path_ms(
    graph,
    src_latlon,
    dst_latlon,
    direct_km_max=DEFAULT_DIRECT_KM_MAX,
    lastmile_km_max=DEFAULT_LASTMILE_KM_MAX,
):
    """Exact floor and the path achieving it, for a single pair (the
    handoff's `floor(src, dst) -> (rtt_ms, path)` API). Same semantics as
    FloorEstimator; use that for bulk queries, this for inspection.

    Returns (rtt_ms, [(lat, lon), ...]) with both endpoints included.
    A two-point path means the direct option won; (inf, []) means no route.
    """
    n = graph.n_nodes
    src_id, dst_id = n, n + 1
    base = graph.csr.tocoo()
    rows, cols, data = [base.row], [base.col], [base.data]

    km_src = geo.haversine_km(src_latlon[0], src_latlon[1], graph.node_lat, graph.node_lon)
    entry = np.flatnonzero(km_src <= lastmile_km_max)
    rows.append(np.full(len(entry), src_id))
    cols.append(entry)
    data.append(geo.rtt_ms(km_src[entry]))

    km_dst = geo.haversine_km(dst_latlon[0], dst_latlon[1], graph.node_lat, graph.node_lon)
    exit_ = np.flatnonzero(km_dst <= lastmile_km_max)
    rows.append(exit_)
    cols.append(np.full(len(exit_), dst_id))
    data.append(geo.rtt_ms(km_dst[exit_]))

    d_direct = float(geo.haversine_km(*src_latlon, *dst_latlon))
    if d_direct <= direct_km_max:
        rows.append([src_id])
        cols.append([dst_id])
        data.append([geo.rtt_ms(d_direct)])

    aug = csr_matrix(
        (np.concatenate(data), (np.concatenate(rows), np.concatenate(cols))),
        shape=(n + 2, n + 2),
    )
    dist, pred = dijkstra(aug, directed=True, indices=src_id, return_predecessors=True)
    if np.isinf(dist[dst_id]):
        return np.inf, []

    path, node = [], dst_id
    while node != src_id:
        path.append(node)
        node = pred[node]
    path.append(src_id)
    coords = []
    for node in reversed(path):
        if node == src_id:
            coords.append(tuple(src_latlon))
        elif node == dst_id:
            coords.append(tuple(dst_latlon))
        else:
            coords.append((float(graph.node_lat[node]), float(graph.node_lon[node])))
    return float(dist[dst_id]), coords
