"""eval_extra_paths: folds, leakage, fallback, bootstrap."""
import os
import sys

import numpy as np
import pytest

HERE = os.path.dirname(__file__)
sys.path[:0] = [HERE, os.path.join(HERE, '..'), os.path.join(HERE, '..', 'traceroutes')]
from sink_tree import Paths                                                                  # noqa: E402
from test_sink_tree import world                                                             # noqa: E402
from eval_extra_paths import anchor_fold, anchor_split, cluster_boot, pair_fold, predict, summary   # noqa: E402

ANCHORS = [101, 102, 103, 104, 105, 106, 107, 108, 109, 110]


@pytest.fixture
def small():
    """10 anchors in full mesh, 2 VMs -> every anchor, 5 M-Lab paths."""
    srcs = ANCHORS + [-1, -2, -1000000]; dsts = ANCHORS + [-2000000 - k for k in range(5)]
    pairs = [(s, d) for s in range(12) for d in range(10) if srcs[s] != dsts[d]] + [(12, 10 + k) for k in range(5)]
    src, dst = np.array(pairs).T
    n = len(pairs)
    P = Paths(src, dst, np.full(n, 50.0), np.column_stack([src, 13 + dst]).ravel(), np.arange(n + 1) * 2,
              np.arange(28) % 4, np.arange(28) + 1, np.arange(13), np.arange(13, 28), np.zeros(15), np.ones((4, 4)),
              meta=dict(src_probe=srcs, dst_probe=dsts))
    phys = np.ones(n, dtype=bool); phys[3] = False
    return P, phys, src == 12


def test_folds_are_symmetric_and_cover_all_folds():
    a, b = np.arange(1, 400), np.arange(1001, 1400)
    assert np.array_equal(pair_fold(a, b), pair_fold(b, a))
    assert set(anchor_fold(a)) == set(pair_fold(a, b)) == set(range(5))


def test_held_out_anchor_is_nowhere_in_training(small):
    P, phys, extra = small
    sp, dp = (np.asarray(P.meta[k]) for k in ('src_probe', 'dst_probe'))
    held_any = False
    for f in range(5):
        s = anchor_split(P, phys, extra, f)
        held = {p for p in set(sp) | set(dp) if p > 0 and anchor_fold(p) == f}
        held_any |= bool(held)
        assert not held & (set(sp[P.src[s['train']]]) | set(dp[P.dst[s['train']]]))
        assert not extra[s['train']].any() and phys[s['train']].all()
        for k in ('new_src', 'new_dst', 'both'):
            assert not extra[s[k]].any() and (sp[P.src[s[k]]] > 0).all() and phys[s[k]].all()
        assert {dp[P.dst[i]] for i in s['new_dst']} <= held and not {sp[P.src[i]] for i in s['new_dst']} & held
    assert held_any


def test_vm_paths_to_seen_anchors_stay_in_training(small):
    P, phys, extra = small
    vm = np.flatnonzero((P.src == 10) | (P.src == 11))
    f = 0
    want = [i for i in vm if anchor_fold(ANCHORS[P.dst[i]]) != f]
    assert set(want) == set(anchor_split(P, phys, extra, f)['train']) & set(vm)


def test_each_pair_is_scored_as_new_destination_at_most_once(small):
    P, phys, extra = small
    got = np.concatenate([anchor_split(P, phys, extra, f)['new_dst'] for f in range(5)])
    assert len(got) == len(set(got)) > 0


class Nan:
    def predict_pairs(self, s, d):
        return np.full(len(s), np.nan), {}, (np.repeat(s, 2), np.arange(len(s) + 1) * 2), [[]] * len(s)


@pytest.mark.parametrize('workers', [1, 3])
def test_unpredictable_pair_falls_back_to_fiber(workers):
    P = world()
    rtt, (nodes, off) = predict(Nan(), P, np.full(len(P), 10.0), np.arange(7), workers=workers)
    assert np.allclose(rtt, 13.0)
    assert [nodes[off[i]] for i in range(7)] == list(P.src[:7])         # chunks come back in order


def test_bootstrap_resamples_clusters_not_pairs():
    c = np.repeat(np.arange(20), 500)
    a = np.full(10000, 10.0); b = a + np.repeat(np.random.RandomState(0).randn(20), 500)
    d, lo, hi = cluster_boot(a, b, c)
    assert lo < d < hi and hi - lo > 0.3    # treating 10,000 pairs as independent gives a far tighter interval


def test_bootstrap_uses_absolute_error_and_its_sign_means_better():
    c = np.arange(200); a = np.where(c % 2, 8.0, -8.0)
    assert cluster_boot(a, a / 2, c) == (-4.0, -4.0, -4.0)
    assert np.allclose(cluster_boot(a, a / 2, c, stat='mean'), -4.0)


def test_summary():
    s = summary(np.array([-150.0, -5.0, 5.0, 20.0, 120.0]))
    assert s == dict(n=5, median=20.0, mean=60.0, w10=40.0, over100=1, under100=1)


# ------------------------------------------------------- held-out M-Lab networks
LINE = np.abs(np.subtract.outer([0., 10., 60.], [0., 10., 60.]))    # third place far past the destination


def test_detour_country():
    from eval_extra_paths import detour_country
    cc = ['PK', 'IN', 'SG']
    assert detour_country([0, 2, 1], np.inf, LINE, cc) == 'SG'
    assert detour_country([0, 1], np.inf, LINE, cc) is None


def test_route_scores():
    from eval_extra_paths import route_scores
    s = route_scores(['SG', 'SG', 'US', None, None], ['SG', None, 'SG', None, 'US'])
    assert s == dict(n_detours=3, found=2 / 3, right_country=1 / 3, false_alarm=1 / 2)


@pytest.fixture
def small_mlab(small):
    P, phys, extra = small
    n = len(P); ml = extra.copy(); ml[np.flatnonzero(extra)[3:]] = False
    net = np.array([''] * n, dtype=object); net[extra] = ['10', '11', '12', '10', '11']
    info = dict(mlab=ml, placebo_all=np.zeros(n, dtype=bool), placebo_fold=extra & ~ml, client_as=net)
    return P, phys, info


def test_held_out_network_never_trains(small_mlab):
    from eval_extra_paths import mlab_route_idx
    from extra_paths import as_fold
    P, phys, info = small_mlab
    used = set()
    for f in range(5):
        assert len(mlab_route_idx(P, phys, info, f, 'A')) == 0
        for arm, mask in (('B', 'mlab'), ('C', 'placebo_fold')):
            r = mlab_route_idx(P, phys, info, f, arm)
            assert all(as_fold(info['client_as'][i]) != f for i in r) and info[mask][r].all()
            used |= set(r)
    assert used == set(np.flatnonzero(info['mlab'] | info['placebo_fold']))


def test_place_countries():
    from eval_extra_paths import place_countries
    assert place_countries([(48.85, 2.35), (1.35, 103.8)]) == ['FR', 'SG']


def test_missing_upstream_table_stops_the_run(small, tmp_path):
    import sink_tree
    from eval_extra_paths import prepare_rules
    if not hasattr(sink_tree, '_prep_single_up'):
        pytest.skip('this sink_tree has no single-upstream table')
    P = small[0]; P._data_dir = str(tmp_path)
    P.meta.update(as_names={i: str(i) for i in range(29)}, places=[(0.0, float(i)) for i in range(4)])
    with pytest.raises(SystemExit, match='upstream'):
        prepare_rules(P)


def test_held_out_server_city_never_trains_but_its_client_networks_may(small_mlab):
    from eval_extra_paths import hold_fold, mlab_route_idx
    P, phys, info = small_mlab
    P.node_place = P.node_place.copy(); P.src_node = P.src_node.copy()
    ml = np.flatnonzero(info['mlab'])
    P.src = P.src.copy(); P.src[ml[0]] = 0; P.src[ml[1:]] = 1          # two server places, clients '10' | '11','12'
    info = dict(info, client_as=info['client_as'].copy(), placebo_all=np.roll(info['mlab'], 1)); info['client_as'][ml[1]] = '10'
    fold = hold_fold(P, info, info['mlab'], 'site')
    assert fold[ml[0]] != fold[ml[1]] == fold[ml[2]]
    r = mlab_route_idx(P, phys, info, fold[ml[0]], 'B', by='site')
    assert list(r) == list(ml[1:])                                     # network '10' is still seen, from the other city
