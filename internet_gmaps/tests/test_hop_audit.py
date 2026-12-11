"""hop_audit: RTT bound without symmetric routing, collateral hops survive, PeeringDB rules."""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'traceroutes'))
from hop_audit import audit_path, gc, FIBRE_KM_PER_MS

NYC, LON, FRA, SAO, MIA, LIS, MAD = (40.71, -74.0), (51.5, -0.12), (50.11, 8.68), (-23.55, -46.63), \
    (25.76, -80.19), (38.72, -9.14), (40.42, -3.70)
C = lambda p, city, cc='XX': {'lat': p[0], 'lon': p[1], 'city': city, 'cc': cc, 'src': 'stub'}


class Stub:
    def __init__(self, labels, ixps=None, facs=None):
        self.l, self.i, self.f = labels, ixps or {}, facs or {}

    def label(self, ip):
        return self.l.get(ip)

    def ixp(self, ip):
        return self.i.get(ip)

    def facilities(self, asn):
        return self.f.get(asn, [])


def H(ip, rtt, asn=1):
    return {'ip': ip, 'rtt': rtt, 'as': asn}


def test_bad_label_does_not_condemn_the_hops_after_it():
    # NYC source; hop 1 labelled London at 3 ms is impossible; hops 2-3 are fine.
    loc = Stub({'1.0.0.1': C(LON, 'London'), '1.0.0.2': C(NYC, 'New York'), '1.0.0.3': C(LON, 'London')})
    a = audit_path(NYC, [H('1.0.0.1', 3), H('1.0.0.2', 4), H('1.0.0.3', 75)], loc)
    assert [r['status'] for r in a] == ['rtt_violation', 'kept', 'kept']


def test_return_leg_is_great_circle_not_symmetric():
    # SAO -> MIA -> FRA. Forward 6.6k + 7.8k km, direct return 9.8k km:
    # bound = (sum fwd + return) / 200 km/ms ~= 121 ms. 115 ms violates; 125 ms is fine.
    f = gc(SAO, MIA) + gc(MIA, FRA) + gc(FRA, SAO)
    lo, hi = f / FIBRE_KM_PER_MS - 5, f / FIBRE_KM_PER_MS + 3
    loc = Stub({'2.0.0.1': C(MIA, 'Miami'), '2.0.0.2': C(FRA, 'Frankfurt')})
    assert audit_path(SAO, [H('2.0.0.1', 70), H('2.0.0.2', lo)], loc)[1]['status'] == 'rtt_violation'
    assert audit_path(SAO, [H('2.0.0.1', 70), H('2.0.0.2', hi)], loc)[1]['status'] == 'kept'


def test_lisbon_madrid_oscillation_is_caught():
    # shape of the RevTr note's example: Lisbon->Madrid->Lisbon->Madrid needs ~1,500 km
    # of fibre (>= 10 ms of RTT counting the return), so seeing it within ~5 ms is impossible
    loc = Stub({'3.0.0.%d' % i: C(p, n) for i, (p, n) in enumerate([(MAD, 'Madrid'), (LIS, 'Lisbon'),
                                                                     (MAD, 'Madrid'), (LIS, 'Lisbon')], 1)})
    a = audit_path(LIS, [H('3.0.0.%d' % i, r) for i, r in enumerate([4.0, 5.0, 5.2, 5.4], 1)], loc)
    assert sum(r['status'] == 'rtt_violation' for r in a) >= 1


def test_unlabelled_hop_gets_near_rtt_then_slash24_hints():
    loc = Stub({'4.0.0.1': C(MIA, 'Miami')})
    a = audit_path(SAO, [H('4.0.0.1', 70), H('5.0.0.2', 70.4), H('4.0.0.3', 76)], loc)
    assert a[1]['hint']['how'] == 'near_rtt' and a[1]['hint']['city'] == 'Miami'
    assert a[2]['hint']['how'] == 'slash24' and a[2]['hint']['city'] == 'Miami'


def test_ixp_address_is_pinned_to_the_exchange():
    ix = dict(C(FRA, 'Frankfurt', 'DE'), name='DE-CIX Frankfurt', spread_km=10)
    loc = Stub({'6.0.0.1': C(LON, 'London')}, ixps={'6.0.0.1': ix})
    r = audit_path(SAO, [H('6.0.0.1', 200)], loc)[0]
    assert r['ixp']['name'] == 'DE-CIX Frankfurt'
    assert r['hint'] is None or r['hint']['how'] == 'ixp'


def test_off_footprint_label_is_flagged_and_relocated_to_a_feasible_facility():
    # AS 6939-like network with facilities only in Kyiv, Warsaw, Frankfurt; label says Minsk.
    KYIV, WAW, MSQ = (50.45, 30.52), (52.23, 21.01), (53.9, 27.57)
    facs = {6939: [(KYIV[0], KYIV[1], 'Kyiv', 'UA'), (WAW[0], WAW[1], 'Warsaw', 'PL'), (FRA[0], FRA[1], 'Frankfurt', 'DE')]}
    loc = Stub({'7.0.0.1': C(MSQ, 'Minsk', 'BY')}, facs=facs)
    # source Kyiv, hop at 1.5 ms: only Kyiv's facility is reachable
    r = audit_path(KYIV, [H('7.0.0.1', 1.5, 6939)], loc)[0]
    assert r['off_footprint']
    assert r['status'] == 'rtt_violation'
    assert r['hint']['how'] == 'facility' and r['hint']['city'] == 'Kyiv'


def test_ambiguous_facilities_give_a_list_not_a_point():
    facs = {9: [(LON[0], LON[1], 'London', 'GB'), (FRA[0], FRA[1], 'Frankfurt', 'DE'), (MAD[0], MAD[1], 'Madrid', 'ES')]}
    a = audit_path(NYC, [H('8.0.0.1', 120, 9)], Stub({}, facs=facs))
    assert 'candidates' in a[0]['hint'] and a[0]['hint']['n_metros'] == 3


def test_slash24_hint_must_satisfy_the_rtt_bound():
    # Porto Alegre source; hop 2 labelled Rio at 0.6 ms (impossible). Its /24 sibling is a
    # kept Rio hop at 15 ms -- borrowing that label would repeat the same impossibility.
    POA, RIO = (-30.03, -51.23), (-22.91, -43.17)
    loc = Stub({'9.0.0.1': C(POA, 'Porto Alegre'), '9.1.1.2': C(RIO, 'Rio'), '9.1.1.3': C(RIO, 'Rio')})
    a = audit_path(POA, [H('9.0.0.1', 0.4), H('9.1.1.2', 3.0), H('9.1.1.3', 15.0)], loc)
    assert a[1]['status'] == 'rtt_violation'
    assert a[1]['hint'] is None or a[1]['hint']['city'] != 'Rio'
