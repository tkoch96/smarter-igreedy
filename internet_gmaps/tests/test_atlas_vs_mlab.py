"""Labels of an M-Lab detour rule checked against the RIPE Atlas anchor paths between the same countries."""
import os
import sys

sys.path[:0] = [os.path.join(os.path.dirname(__file__), '..', 'traceroutes'), os.path.join(os.path.dirname(__file__), '..')]
from atlas_vs_mlab import check, wilson  # noqa: E402


def paths(*hubs):
    """One path per hub country (None = no detour), each from its own source network."""
    return [dict(src='s%d' % k, src_net='n%d' % k, hub_cc=h, carrier='174') for k, h in enumerate(hubs)]


def test_confirmed_needs_mostly_detours_through_the_same_country():
    r = check(paths('SG', 'SG', 'SG', 'DE', None), 'SG')
    assert (r['verdict'], r['paths'], r['detours'], r['via_rule'], r['top_hub']) == ('confirmed', 5, 4, 3, 'SG')
    assert check(paths('DE', 'DE', 'DE', 'SG', None), 'SG')['verdict'] == 'detours elsewhere'


def test_mostly_direct_is_not_country_wide():
    r = check(paths('SG', 'SG', None, None, None), 'SG')
    assert (r['verdict'], r['via_rule']) == ('not country-wide', 2)


def test_a_tie_between_hub_countries_is_not_against_the_rule():
    assert check(paths('DE', 'SG', 'DE', 'SG', None), 'SG')['verdict'] == 'confirmed'


def test_few_paths_or_one_source_network_is_not_covered():
    assert check(paths('SG', 'SG', 'SG', 'SG'), 'SG')['verdict'] == 'not covered'
    assert check([dict(p, src_net='n0') for p in paths(*['SG'] * 9)], 'SG')['verdict'] == 'not covered'
    assert check([], 'SG')['verdict'] == 'not covered'


def test_clear_only_when_the_interval_excludes_half():
    assert check(paths(*['SG'] * 9), 'SG')['clear'] and not check(paths('SG', 'SG', 'SG', None, None), 'SG')['clear']
    lo, hi = wilson(5, 10)
    assert abs(lo - .237) < .002 and abs(hi - .763) < .002
