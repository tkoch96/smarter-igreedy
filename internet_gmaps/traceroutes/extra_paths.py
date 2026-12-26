"""M-Lab traceroutes (hermes_paths.py output) appended to the sink-tree model's anchor-mesh Paths, as route-only
training evidence (SinkTreeModel.fit(route_idx=...)), with shuffled placebo copies.

usage: python extra_paths.py BASE.pkl MLAB_DIR ANCHORS_JSON      prints what was kept and dropped, writes nothing

BASE.pkl is a sink_paths_*.pkl written by load_anchor_mesh. It is only read: load_anchor_mesh itself is never called,
because on a cache miss it writes into the data directory, which may be somebody else's.

M-Lab locations are snapped to the nearest place the base already has (within `km`), so its floor matrix is reused.
A path whose site or client is farther is dropped; a farther hop is treated as unlocated.
HERMES stores AS numbers as integers, the anchor mesh as strings: they are cast, or no M-Lab hop would ever meet an
anchor-mesh node.
"""
import collections
import gzip
import json
import os
import pickle
import sys
import zlib

import numpy as np
from scipy.spatial import cKDTree

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sink_tree import Paths, edges_of   # noqa: E402

EARTH_KM = 6371.0
PLACEBOS = ('placebo_all', 'placebo_fold')


def load_base(pkl):
    with open(pkl, 'rb') as f:
        P = pickle.load(f)
    P._data_dir = os.path.dirname(os.path.abspath(pkl))     # where the model looks for its upstream tables (asdata/)
    return P


def usable(P):
    """(direct floor per path, physically possible per path) -- the same test as eval_sink_tree.setup."""
    direct = P.F[P.node_place[P.src_node[P.src]], P.node_place[P.dst_node[P.dst]]].astype(float)
    path, u, v = edges_of(P.nodes, P.off)
    floor = P.F[P.node_place[u], P.node_place[v]].astype(float)
    via = np.bincount(path, weights=np.where(np.isfinite(floor), floor, 1e9), minlength=len(P))
    return direct, np.isfinite(direct) & (direct > 0) & (via < 1e8) & (via <= P.rtt + 2)


def anchor_ips(anchors_json):
    with open(anchors_json) as f:
        return {x['ip_v4'] for x in json.load(f) if x.get('ip_v4')}


def as_fold(asn, k=5):
    return zlib.crc32(asn.encode()) % k


def _xyz(latlon):
    r = np.radians(np.asarray(latlon, dtype=float).reshape(-1, 2))
    return np.stack([np.cos(r[:, 0]) * np.cos(r[:, 1]), np.cos(r[:, 0]) * np.sin(r[:, 1]), np.sin(r[:, 0])], axis=-1)


def _latlon(rec):
    lon, lat = rec['geometry']['coordinates']
    return lat, lon


def _shuffled(clients, group, rng):
    """client probe -> network label, permuted among the clients of each group."""
    members = collections.defaultdict(list)
    for p in sorted(clients):
        members[group(clients[p])].append(p)
    out = {}
    for g in sorted(members):
        ps = members[g]
        for p, q in zip(ps, rng.permutation(len(ps))):
            out[p] = str(clients[ps[q]]['as_v4'])
    return out


def extend(P, mlab_dir, km=25.0, drop_ips=frozenset(), seed=0):
    """P plus the M-Lab paths of mlab_dir and their placebo copies -> (Paths, info).

    info: per-path masks mlab / placebo_all / placebo_fold, client_as (the client's TRUE network, also for placebo
    copies; '' for base paths), stats. In a placebo copy only the client's node changes: its network is swapped with
    another client's in the same country (placebo_all), or same country and as_fold (placebo_fold)."""
    recs = {x['probe']: x for x in json.load(open(os.path.join(mlab_dir, 'anchors.json')))}
    with gzip.open(os.path.join(mlab_dir, 'paths.jsonl.gz'), 'rt') as f:
        raw = [json.loads(line) for line in f]

    pts = {_latlon(x) for x in recs.values()} | {(h['lat'], h['lon']) for r in raw for h in r['hops']
                                                 if h and h.get('keep') and h['lat'] is not None}
    pts = sorted(pts)
    chord, near = cKDTree(_xyz(P.meta['places'])).query(_xyz(pts))
    dist = 2 * EARTH_KM * np.arcsin(np.minimum(chord / 2, 1.0))
    snap = {p: (int(n) if d <= km else None) for p, n, d in zip(pts, near, dist)}

    drop = collections.Counter(); kept = []; near_both = 0
    for r in raw:
        s, d = recs[r['src']], recs[r['dst']]
        sp, dp = snap[_latlon(s)], snap[_latlon(d)]
        near_both += sp is not None and dp is not None
        why = ('far_site' if sp is None else 'far_client' if dp is None else 'same_place' if sp == dp else
               'no_client_as' if d['as_v4'] is None else
               'anchor_ip' if any(h and h['ip'] in drop_ips for h in r['hops']) else None)
        if why:
            drop[why] += 1
        else:
            kept.append((r, sp, dp))

    names = dict(P.meta['as_names']); as_id = {v: k for k, v in names.items()}
    node_place, node_as = list(P.node_place), list(P.node_as)
    node_id = {(int(p), int(a)): i for i, (p, a) in enumerate(zip(P.node_place, P.node_as)) if a > 0}

    def node(pl, asn, ip=None):
        if asn is None:
            key = (pl, 'ip:' + ip); a = 0           # unknown network: a node per address, as in load_anchor_mesh
        else:
            a = as_id.setdefault(asn, len(as_id)); names[a] = asn; key = (pl, a)
        if key not in node_id:
            node_id[key] = len(node_place); node_place.append(pl); node_as.append(a)
        return node_id[key]

    cc_id = {}
    for p, c in zip(P.meta['dst_probe'], P.dst_cc):
        cc_id.setdefault(P.meta['anchors'][p][1], int(c))
    next_cc = int(max(P.dst_cc)) + 1 if len(P.dst_cc) else 0

    clients = {r['dst']: recs[r['dst']] for r, _, _ in kept}
    rng = np.random.RandomState(seed)
    label = dict(mlab={p: str(c['as_v4']) for p, c in clients.items()},
                 placebo_all=_shuffled(clients, lambda c: str(c['country']), rng),
                 placebo_fold=_shuffled(clients, lambda c: (str(c['country']), as_fold(str(c['as_v4']))), rng))

    anchors = dict(P.meta['anchors'])
    src_probe, dst_probe = list(P.meta['src_probe']), list(P.meta['dst_probe'])
    src_node, dst_node, dst_cc = list(P.src_node), list(P.dst_node), list(P.dst_cc)
    src, dst, rtt, nodes, lens, n_hops, n_loc = [], [], [], [], [], [], []
    s_id, d_id = {}, {}
    masks = {}; client_as = []; seen = snapped = 0
    n0 = len(P); m = len(kept)
    for copy, (name, shift) in enumerate((('mlab', 0), ('placebo_all', 1_000_000), ('placebo_fold', 2_000_000))):
        masks[name] = np.zeros(n0 + 3 * m, dtype=bool); masks[name][n0 + copy * m:n0 + (copy + 1) * m] = True
        for r, sp, dp in kept:
            s, d = recs[r['src']], recs[r['dst']]
            seq = [node(sp, str(s['as_v4']))]; located = 0
            for h in r['hops']:
                if h is None or not h.get('keep') or h['lat'] is None:
                    continue
                pl = snap[(h['lat'], h['lon'])]
                if copy == 0:
                    seen += 1; snapped += pl is not None
                if pl is None:
                    continue
                located += 1
                k = node(pl, None if h['as'] is None else str(h['as']), h['ip'])
                if k != seq[-1]:
                    seq.append(k)
            asn = label[name][r['dst']]
            k = node(dp, asn)
            if k != seq[-1]:
                seq.append(k)
            if r['src'] not in s_id:
                s_id[r['src']] = len(src_probe); src_probe.append(-r['src']); src_node.append(seq[0])
                anchors[-r['src']] = (s['city'], s['country'], s['as_v4'])
            hid = -(r['dst'] + shift)
            if hid not in d_id:
                d_id[hid] = len(dst_probe); dst_probe.append(hid); dst_node.append(seq[-1])
                if d['country'] not in cc_id:
                    cc_id[d['country']] = next_cc; next_cc += 1
                dst_cc.append(cc_id[d['country']]); anchors[hid] = (d['city'], d['country'], asn)
            src.append(s_id[r['src']]); dst.append(d_id[hid]); rtt.append(r['rtt'])
            nodes.extend(seq); lens.append(len(seq))
            n_hops.append(sum(h is not None for h in r['hops'])); n_loc.append(located)
            client_as.append(label['mlab'][r['dst']])

    off = np.r_[P.off, P.off[-1] + np.cumsum(np.asarray(lens, dtype=np.int64))]
    Q = Paths(np.r_[P.src, np.asarray(src, dtype=np.int64)], np.r_[P.dst, np.asarray(dst, dtype=np.int64)], np.r_[P.rtt, rtt],
              np.r_[P.nodes, np.asarray(nodes, dtype=np.int64)], off, node_place, node_as, src_node, dst_node, dst_cc, P.F,
              meta=dict(P.meta, src_probe=src_probe, dst_probe=dst_probe, n_hops=np.r_[P.meta['n_hops'], n_hops],
                        n_loc=np.r_[P.meta['n_loc'], n_loc], as_names=names, anchors=anchors))
    Q._data_dir = getattr(P, '_data_dir', None)
    stats = dict(read=len(raw), near_both=near_both, kept=m, dropped=dict(drop), hops_snapped=snapped / max(seen, 1),
                 client_networks=len(set(label['mlab'].values())), nodes=(len(P.node_place), len(node_place)))
    for name in PLACEBOS:
        stats[name + '_changed'] = float(np.mean([label[name][r['dst']] != label['mlab'][r['dst']] for r, _, _ in kept])) if kept else 0.0
    return Q, dict(masks, client_as=np.array([''] * n0 + client_as, dtype=object), stats=stats)


def main():
    P = load_base(sys.argv[1])
    Q, info = extend(P, sys.argv[2], drop_ips=anchor_ips(sys.argv[3]))
    _, phys = usable(Q)
    for k, v in info['stats'].items():
        print('%-22s %s' % (k, v))
    print('%-22s %d of %d' % ('physically possible', (phys & info['mlab']).sum(), info['mlab'].sum()))


if __name__ == '__main__':
    main()
