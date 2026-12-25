"""sink_tree.SinkTreeModel on a synthetic world. Places on a line, floors 10 ms
per step; a node is (place, network).

  24 sources at place 0 / 1 (one network each), 6 behind each of 4 hubs (place 2)
     -> hub -> gateway G_k (place 3 or 4), one per destination
     -> destination node D_k (place 5), 5 destinations

Two kinds of inefficiency are planted, and must come out as different parts:
  nodal   hub H1 adds NODE_MS to every path through it, whatever the destination
  edge    the edge H2 -> G_0 alone adds EDGE_MS (H2's other four edges are clean)
"""
import os
import sys

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from sink_tree import Paths, SinkTreeModel, SLACK   # noqa: E402

N_SRC, N_HUB, N_DST = 24, 4, 5
NODE_MS = 12.0
EDGE_MS = 30.0
H1, H2, H3, H4 = range(N_SRC, N_SRC + N_HUB)
GW = [N_SRC + N_HUB + k for k in range(N_DST)]
DN = [N_SRC + N_HUB + N_DST + k for k in range(N_DST)]
G, G2, D0, D1 = GW[0], GW[1], DN[0], DN[1]
QUIET = dict(net_stretch=10 ** 9)


def hub_of(s):
    return N_SRC + s * N_HUB // N_SRC


def world(seed=0, noise=0.5, skip=()):
    rng = np.random.RandomState(seed)
    F = np.abs(np.subtract.outer(np.arange(6), np.arange(6))) * 10.0
    node_place = [i % 2 for i in range(N_SRC)] + [2] * N_HUB + [4 - k % 2 for k in range(N_DST)] + [5] * N_DST
    node_as = list(range(1, len(node_place) + 1))
    src, dst, rtt, nodes, off = [], [], [], [], [0]
    for s in range(N_SRC):
        hub = hub_of(s)
        for d in range(N_DST):
            if (s, d) in skip:
                continue
            seq = [s, hub, GW[d], DN[d]]
            floor = sum(F[node_place[seq[i]], node_place[seq[i + 1]]] for i in range(3))
            extra = (NODE_MS if hub == H1 else 0.0) + (EDGE_MS if (hub, d) == (H2, 0) else 0.0)
            src.append(s); dst.append(d); nodes.extend(seq); off.append(len(nodes))
            rtt.append(SLACK * floor + extra + noise * rng.randn())
    return Paths(src, dst, rtt, nodes, off, node_place, node_as, src_node=list(range(N_SRC)),
                 dst_node=DN, dst_cc=list(range(N_DST)), F=F)


def _predict(m, P, idx):
    nodes, off = P.take(idx)
    return m.predict_paths(nodes, off, P.src[idx], P.dst[idx])


def test_parts_sum_and_no_data_is_the_fiber_model():
    P = world()
    m = SinkTreeModel(min_count=QUIET).fit(P, np.flatnonzero(P.dst == 1))
    rtt, parts = _predict(m, P, np.arange(len(P)))
    assert np.allclose(rtt, sum(parts.values()))
    assert np.allclose(parts['fiber'], SLACK * P.F[P.node_place[P.src_node[P.src]], 5])
    # a route over nodes never seen: straight from a new source node to D0
    m0 = SinkTreeModel(min_count=QUIET).fit(P, np.flatnonzero((P.dst == 1) & (P.src >= 12)))
    rtt, parts = m0.predict_paths([0, D0], [0, 2], [0], [0])
    assert abs(parts['path'][0]) < 1e-9 and abs(parts['edge'][0]) < 1e-9
    assert abs(parts['nodal'][0]) < 1e-9


def test_nodal_and_edge_inefficiency_are_separated():
    P = world()
    m = SinkTreeModel(min_count=QUIET).fit(P)
    rtt, parts = _predict(m, P, np.arange(len(P)))
    assert np.abs(rtt - P.rtt).max() < 5.0
    hub = np.array([hub_of(s) for s in P.src])
    slow_edge = (hub == H2) & (P.dst == 0)
    h2_other = (hub == H2) & (P.dst != 0)
    # the hub's delay is the same toward every destination: it sits on the node
    assert m.node_delay[H1] - m.node_delay[H3] > 0.6 * NODE_MS
    assert np.abs(parts['edge'][hub == H1] - parts['edge'][hub == H3].mean()).max() < 4.0
    # the slow edge is an edge effect: mostly not on the node, not on H2's other edges
    assert m.node_delay[H2] - m.node_delay[H3] < 0.3 * EDGE_MS
    assert parts['edge'][slow_edge].min() - parts['edge'][h2_other].max() > 0.5 * EDGE_MS


def test_held_out_pair_inherits_the_shared_edge():
    P = world(skip=((7, 0),))                      # source 7 (behind H2) -> destination 0 never measured
    m = SinkTreeModel(min_count=QUIET).fit(P)
    rtt, parts, (nodes, off), how = m.predict_pairs([7], [0])
    assert list(nodes) == [7, H2, G, D0]           # joined the tree through its known neighbour H2
    # same route under every guesser.  The location walk tags the first step 'this network, toward this destination
    # city'; the default (several candidate routes, middle prediction; 2026-11-30) may report the same route as
    # stitched from source 7's own traced path to another destination ('own:<path index>').
    assert (how[0][0] in ('net:0', 'nc') or how[0][0].startswith('own:')) and how[0][1:] == ['tree', 'tree']
    assert m.last_n_routes[0] > 1                  # the walk plus at least one stitched route
    m1 = SinkTreeModel(min_count=QUIET, route='location').fit(P)
    rtt1, _, (nodes1, _), how1 = m1.predict_pairs([7], [0])
    assert list(nodes1) == [7, H2, G, D0] and how1[0][0] in ('net:0', 'nc') and how1[0][1:] == ['tree', 'tree'] and abs(rtt1[0] - rtt[0]) < 1e-6
    floor = P.F[1, 2] + P.F[2, 4] + P.F[4, 5]
    assert hub_of(7) == H2
    assert abs(rtt[0] - (SLACK * floor + EDGE_MS)) < 8.0


def test_pointer_locks_on_one_observation():
    """One traceroute through a node is enough to fix its route to that destination."""
    P = world()
    one = np.flatnonzero((P.src == 0) & (P.dst == 0))
    m = SinkTreeModel(min_count=QUIET).fit(P, one)
    seq, how = m.walk(H1, 0)
    assert seq == [H1, G, D0] and how == ['tree', 'tree']
    # toward a destination it has never been seen routing to: fiber prior
    seq, how = m.walk(H1, 1)
    assert seq == [H1, D1] and how == ['prior']


def test_new_source_at_a_known_place_uses_place_pointers():
    """A source node with no measurements of its own, in a place other sources
    share, takes the route they take."""
    P = world()
    m = SinkTreeModel(min_count=QUIET).fit(P, np.flatnonzero(P.src != 2))
    seq, how = m.walk(2, 0)
    assert seq[0] == 2 and seq[-1] == D0 and seq[1] in (H1, H2, H3, H4) and how[0] == 'place'


def test_route_only_paths_set_routes_but_not_delays():
    P = world()
    idx = np.flatnonzero(P.dst != 0)
    extra = np.flatnonzero(P.dst == 0)
    base = SinkTreeModel(min_count=QUIET).fit(P, idx)
    m = SinkTreeModel(min_count=QUIET).fit(P, idx, route_idx=extra)
    assert np.array_equal(m.w, base.w)
    assert np.array_equal(m.node_delay, base.node_delay)
    assert base.walk(H1, 0)[0] != [H1, G, D0]
    assert m.walk(H1, 0) == ([H1, G, D0], ['tree', 'tree'])


def test_no_route_only_paths_changes_nothing():
    P = world()
    idx = np.flatnonzero(P.src != 7)
    a = SinkTreeModel(min_count=QUIET).fit(P, idx)
    for empty in (None, np.array([], dtype=np.int64)):
        b = SinkTreeModel(min_count=QUIET).fit(P, idx, route_idx=empty)
        ra, rb = (m.predict_pairs([7, 7], [0, 1]) for m in (a, b))
        assert np.array_equal(ra[0], rb[0]) and np.array_equal(ra[2][0], rb[2][0])
