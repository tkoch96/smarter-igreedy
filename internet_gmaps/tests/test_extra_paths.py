"""extra_paths: M-Lab paths appended to a tiny anchor mesh. Three places on the 50th parallel, ~715 km apart;
one anchor destination in network '3333' (a string, as Tom's files have it) at the middle place."""
import gzip
import json
import os
import sys

import numpy as np
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'traceroutes'))
from sink_tree import Paths, SinkTreeModel                                 # noqa: E402
from extra_paths import as_fold, anchor_ips, extend, load_base, usable     # noqa: E402

PLACES = [(50.0, 0.0), (50.0, 10.0), (50.0, 20.0)]
KM = 1 / 71.5                              # degrees of longitude per km at 50 N


def base():
    F = np.abs(np.subtract.outer(np.arange(3), np.arange(3))) * 10.0
    return Paths([0], [0], [14.0], [0, 1], [0, 2], node_place=[0, 1], node_as=[1, 2], src_node=[0], dst_node=[1],
                 dst_cc=[0], F=F, meta=dict(src_probe=[7], dst_probe=[8], n_hops=np.array([1]), n_loc=np.array([1]),
                                            as_names={0: None, 1: '1111', 2: '3333'},
                                            anchors={7: ('A', 'FR', 1111), 8: ('B', 'DE', 3333)}, places=list(PLACES)))


def rec(probe, lat, lon, cc, asn, **kw):
    return dict(probe=probe, city='x', country=cc, as_v4=asn, geometry=dict(type='Point', coordinates=[lon, lat]), **kw)


def hop(lat, lon, asn, ip='9.9.9.9', keep=True):
    return dict(ip=ip, rtt=5.0, lat=lat, lon=lon, cc='DE', keep=keep, **{'as': asn})


@pytest.fixture
def tiny(tmp_path):
    P = base()
    A = [rec(1000000, 50.0, 0.0, 'FR', 555, site='s0'), rec(1000001, 10.0, 0.0, 'GH', 556, site='s1')]
    for k in range(20):
        A.append(rec(2000000 + k, 50.0, 10.0, 'DE', 9000 + k))
        A.append(rec(2000100 + k, 50.0, 20.0, 'PL', 9100 + k))
    A += [rec(2000200, 0.0, 0.0, 'GH', 1), rec(2000201, 50.0, 0.0, 'FR', 2), rec(2000202, 50.0, 10.0, 'DE', None)]
    good = [hop(50.0, 10.0, 3333)]
    R = [dict(src=1000000, dst=2000100, rtt=40.0, hops=good),
         dict(src=1000000, dst=2000101, rtt=40.0, hops=[hop(50.0, 10.0 + 26 * KM, 42)]),
         dict(src=1000000, dst=2000102, rtt=40.0, hops=[None, hop(50.0, 10.0 + 24 * KM, 43)]),
         dict(src=1000000, dst=2000103, rtt=40.0, hops=[hop(50.0, 10.0, 44, keep=False), hop(None, None, None, keep=False)])]
    R += [dict(src=1000000, dst=p, rtt=40.0, hops=good) for p in range(2000104, 2000120)]
    R += [dict(src=1000000, dst=p, rtt=40.0, hops=[]) for p in range(2000000, 2000020)]
    R += [dict(src=1000001, dst=2000100, rtt=40.0, hops=good), dict(src=1000000, dst=2000200, rtt=40.0, hops=good),
          dict(src=1000000, dst=2000201, rtt=40.0, hops=good), dict(src=1000000, dst=2000202, rtt=40.0, hops=good),
          dict(src=1000000, dst=2000100, rtt=40.0, hops=[hop(50.0, 10.0, 45, ip='5.5.5.5')])]
    json.dump(A, open(tmp_path / 'anchors.json', 'w'))
    with gzip.open(tmp_path / 'paths.jsonl.gz', 'wt') as f:
        f.writelines(json.dumps(r) + '\n' for r in R)
    Q, info = extend(P, str(tmp_path), drop_ips=frozenset(['5.5.5.5']))
    return P, Q, info


def test_integer_and_string_as_are_one_node(tiny):
    P, Q, info = tiny
    i = np.flatnonzero(info['mlab'])[0]
    assert int(P.dst_node[0]) in Q.path_nodes(i)


def test_base_paths_and_floor_are_untouched(tiny):
    P, Q, info = tiny
    assert np.array_equal(Q.nodes[:len(P.nodes)], P.nodes) and Q.F is P.F
    assert np.array_equal(Q.off[:len(P.off)], P.off) and np.array_equal(Q.rtt[:len(P)], P.rtt)
    assert not (info['mlab'] | info['placebo_all'] | info['placebo_fold'])[:len(P)].any()
    assert P.meta['as_names'] == {0: None, 1: '1111', 2: '3333'} and len(P.meta['src_probe']) == 1


def test_extra_hosts_have_negative_ids_distinct_from_vms(tiny):
    P, Q, info = tiny
    new = Q.meta['src_probe'][len(P.src_node):] + Q.meta['dst_probe'][len(P.dst_node):]
    assert max(new) < -93 and len(set(new)) == len(new)


def test_bad_paths_are_dropped_and_counted(tiny):
    s = tiny[2]['stats']
    assert s['dropped'] == dict(far_site=1, far_client=1, same_place=1, no_client_as=1, anchor_ip=1)
    assert s['read'] == 45 and s['kept'] == 40 and info_counts(tiny) == (40, 40, 40)


def info_counts(t):
    return tuple(int(t[2][k].sum()) for k in ('mlab', 'placebo_all', 'placebo_fold'))


def test_far_hop_is_skipped_but_path_kept(tiny):
    P, Q, info = tiny
    i = np.flatnonzero(info['mlab'])[1]
    assert list(Q.node_place[Q.path_nodes(i)]) == [0, 2]


def test_hop_24_km_away_snaps(tiny):
    P, Q, info = tiny
    i = np.flatnonzero(info['mlab'])[2]
    assert list(Q.node_place[Q.path_nodes(i)]) == [0, 1, 2]
    assert Q.meta['as_names'][int(Q.node_as[Q.path_nodes(i)[1]])] == '43'


def test_unkept_and_unlocated_hops_are_skipped(tiny):
    P, Q, info = tiny
    assert len(Q.path_nodes(np.flatnonzero(info['mlab'])[3])) == 2


def test_placebo_permutes_networks_within_country(tiny):
    P, Q, info = tiny
    name = Q.meta['as_names']

    def lab(mask):
        return sorted((int(Q.dst_cc[d]), name[int(Q.node_as[Q.dst_node[d]])]) for d in Q.dst[mask])
    assert lab(info['placebo_all']) == lab(info['mlab'])
    assert info['stats']['placebo_all_changed'] > 0.5
    # the real network of a placebo path is still recorded, and only the client's node differs
    a, b = (np.flatnonzero(info[k]) for k in ('mlab', 'placebo_all'))
    assert list(info['client_as'][a]) == list(info['client_as'][b])
    for i, j in zip(a, b):
        assert np.array_equal(Q.path_nodes(i)[:-1], Q.path_nodes(j)[:-1]) and Q.src[i] == Q.src[j]


def test_fold_placebo_labels_never_cross_folds(tiny):
    P, Q, info = tiny
    for i in np.flatnonzero(info['placebo_fold']):
        shown = Q.meta['as_names'][int(Q.node_as[Q.dst_node[Q.dst[i]]])]
        assert as_fold(shown) == as_fold(info['client_as'][i])


def test_existing_country_keeps_its_id(tiny):
    P, Q, info = tiny
    de = [int(Q.dst_cc[Q.dst[i]]) for i in np.flatnonzero(info['mlab']) if info['client_as'][i].startswith('90')]
    assert set(de) == {0}


def test_extended_paths_fit_and_are_usable(tiny):
    P, Q, info = tiny
    direct, phys = usable(Q)
    assert phys.all() and (direct > 0).all()
    m = SinkTreeModel(route='location').fit(Q, np.arange(len(P)), route_idx=np.flatnonzero(info['mlab']))
    assert np.isfinite(m.predict_pairs(Q.src[-1:], Q.dst[-1:])[0]).all()


def test_faster_than_fiber_is_not_usable(tiny):
    Q = tiny[1]
    Q.rtt[0] = 5.0                          # the floor is 10 ms
    assert not usable(Q)[1][0]


def test_anchor_ips(tmp_path):
    json.dump([dict(ip_v4='1.2.3.4'), dict(ip_v4=None)], open(tmp_path / 'a.json', 'w'))
    assert anchor_ips(str(tmp_path / 'a.json')) == {'1.2.3.4'}


def test_missing_base_file_raises_and_creates_nothing(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_base(str(tmp_path / 'absent.pkl'))
    assert list(tmp_path.iterdir()) == []


def test_data_directory_is_carried_over(tiny, tmp_path):
    """The model finds its upstream tables through P._data_dir and silently skips a rule without it."""
    import pickle
    pickle.dump(base(), open(tmp_path / 'b.pkl', 'wb'))
    P = load_base(str(tmp_path / 'b.pkl'))
    assert P._data_dir == str(tmp_path)
    assert extend(P, str(tmp_path))[0]._data_dir == str(tmp_path)
