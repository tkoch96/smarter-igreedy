"""Detour rules named by carrier: counted per traceroute, and kept when only the city changes."""
import os
import sys

sys.path[:0] = [os.path.join(os.path.dirname(__file__), '..', 'traceroutes'), os.path.join(os.path.dirname(__file__), '..')]
from detour_days import by_carrier  # noqa: E402
from rules_vs_model import rules, families  # noqa: E402

DAYS = ['d1', 'd2']


def tr(city, cc, carrier, extra=30.):
    return dict(hub=((0., 0.), 1., carrier, city, cc), extra=extra)


def payload(days, n=5):
    """One client network; days = the detours of each day, out of n traces a day."""
    v = dict(zip(DAYS, days))
    route = dict(server_as=1, src_cc='GR', dst_cc='TR', traces=2 * n, detour_share=.8, med_rtt=50., med_model=10., sites=['s'],
                 per_day={d: [n, len(v[d])] for d in DAYS}, by_carrier=by_carrier(v, DAYS))
    return dict(days=DAYS, min_traces=5, carrier_names={'174': 'Cogent', '1': 'OTE'}, networks=[dict(asn=9, name='client', routes=[route])])


def test_two_carriers_in_one_city_are_counted_apart():
    got = by_carrier(dict(d1=[tr('Budapest', 'HU', 174), tr('Budapest', 'HU', 3356), tr('Vienna', 'AT', 174)], d2=[tr('Budapest', 'HU', 174)]), DAYS)
    assert [(c['carrier'], c['traces'], c['per_day']) for c in got] == [(174, 3, {'d1': 2, 'd2': 1}), (3356, 1, {'d1': 1, 'd2': 0})]
    assert got[0]['cities'] == [['Budapest', 'HU', {'d1': 1, 'd2': 1}], ['Vienna', 'AT', {'d1': 1, 'd2': 0}]]


def test_a_rule_survives_a_change_of_city_and_says_what_held():
    r, = rules(payload([[tr('Vienna', 'AT', 174)] * 4, [tr('Budapest', 'HU', 174)] * 3]))
    assert (r['carrier'], r['carrier_share'], r['cities']) == (174, 1., 'Vienna AT 57%; Budapest HU 43%')
    assert (r['same_city'], r['same_country'], r['same_carrier'], r['holds']) == (False, False, True, 'carrier')


def test_nothing_held_and_unknown_carrier_is_not_a_carrier():
    r, = rules(payload([[tr('Vienna', 'AT', 174)] * 4, [tr('Paris', 'FR', 3356)] * 4]))
    assert r['holds'] == 'nothing'
    r, = rules(payload([[tr('Vienna', 'AT', None)] * 4, [tr('Paris', 'FR', None)] * 4]))
    assert not r['same_carrier'] and r['holds'] == 'nothing' and r['carrier_name'] == 'unknown'


def test_a_day_without_enough_traces_or_detours_is_no_rule():
    assert rules(payload([[tr('Vienna', 'AT', 174)] * 4, [tr('Vienna', 'AT', 174)] * 2])) == []
    assert rules(payload([[tr('Vienna', 'AT', 174)] * 4] * 2, n=4)) == []


def test_families_pool_the_rules_of_one_carrier():
    R = rules(payload([[tr('Vienna', 'AT', 174)] * 4, [tr('Budapest', 'HU', 174)] * 4]))
    f, = families(R + [dict(R[0], client_as=10)])
    assert (f['carrier'], f['rules'], f['clients'], f['traces'], f['cities']) == (174, 2, 2, 20, 'Vienna AT 50%; Budapest HU 50%')


def test_a_carrier_with_a_minority_of_the_detours_does_not_hold():
    day = [tr('Karachi', 'PK', 1), tr('Karachi', 'PK', 1), tr('Karachi', 'PK', 2), tr('Karachi', 'PK', 3), tr('Karachi', 'PK', 4)]
    r, = rules(payload([day, day]))
    assert (r['carrier'], r['carrier_share'], r['same_carrier'], r['holds']) == (1, .4, False, 'city+country')
