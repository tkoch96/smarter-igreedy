"""hermes_paths: HERMES rows -> anchor-mesh path format, keep = hop_audit verdict."""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'traceroutes'))
from hermes_paths import GivenLabels, convert, to_hops, SITE_BASE, CLIENT_BASE


def H(ttl, ip, rtt, lat=None, lon=None, place=None, cc=None):
    return {'ttl': ttl, 'addr': ip, 'rtts': rtt, 'associated_asn': 1, 'associated_ixp': None, 'latitude': lat,
            'longitude': lon, 'place': place, 'cc': cc, 'geo_source': 'ipinfo', 'distance_rtt_check': None}


def row(hops, site='gru01', metro='Lisbon-PT', asn=3243, rtt=120.0, rid='a'):
    # M-Lab server in Sao Paulo (dst_*), client in Lisbon (src_*): the forward path is server -> client
    return {'id': rid, 'dst_site': site, 'dst_asn': 27678, 'src_asn_name': 'MEO', 'dst_lat': -23.55, 'dst_lon': -46.63, 'dst_city': 'Sao Paulo', 'dst_country': 'BR',
            'src_metro': metro, 'src_lat': 38.72, 'src_lon': -9.14, 'src_city': 'Lisbon', 'src_country': 'PT',
            'src_asn': asn, 'traceroute_rtt': rtt, 'hops': hops}


def test_ttl_gaps_become_silent_hops_and_unlocated_hops_have_no_coordinates():
    h = to_hops([H(1, '1.1.1.1', 0.5, -23.5, -46.6, 'Sao Paulo', 'BR'), H(3, '2.2.2.2', 60.0)])
    assert h[1] is None and h[2]['lat'] is None and len(h) == 3


def test_server_is_source_client_is_destination():
    anchors, paths, _ = convert([row([H(1, '1.1.1.1', 0.5, -23.5, -46.6, 'Sao Paulo', 'BR')])], GivenLabels(pdb=None))
    a = {x['probe']: x for x in anchors}
    p = paths[0]
    assert p['src'] >= SITE_BASE and p['src'] < CLIENT_BASE and a[p['src']]['country'] == 'BR'
    assert p['dst'] >= CLIENT_BASE and a[p['dst']]['country'] == 'PT' and a[p['dst']]['as_v4'] == 3243
    # HERMES names the client src_* and the server dst_*: the site's network is dst_asn, the client's src_asn
    assert a[p['src']]['as_v4'] == 27678 and a[p['src']]['site'] == 'gru01' and a[p['dst']]['as_name'] == 'MEO'


def test_keep_rejects_an_impossible_hermes_label():
    # hop 2 labelled Tokyo 1 ms from Sao Paulo: impossible; hop 3 (Miami at 70 ms; the floor is ~66 ms) is fine
    hops = [H(1, '1.1.1.1', 0.5, -23.5, -46.6, 'Sao Paulo', 'BR'), H(2, '3.3.3.3', 1.0, 35.68, 139.69, 'Tokyo', 'JP'),
            H(3, '4.4.4.4', 70.0, 25.76, -80.19, 'Miami', 'US')]
    _, paths, st = convert([row(hops)], GivenLabels(pdb=None))
    assert [h['keep'] for h in paths[0]['hops']] == [True, False, True]
    assert st['hops_rejected'] == 1


def test_one_site_and_one_client_group_are_shared_across_rows():
    hop = [H(1, '1.1.1.1', 0.5, -23.5, -46.6, 'Sao Paulo', 'BR')]
    anchors, paths, _ = convert([row(hop, rid='a'), row(hop, rid='b'), row(hop, asn=12345, rid='c')], GivenLabels(pdb=None))
    assert len({p['src'] for p in paths}) == 1 and len({p['dst'] for p in paths}) == 2 and len(anchors) == 3
