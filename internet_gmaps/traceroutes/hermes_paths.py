"""M-Lab traceroutes, as mapped by HERMES, in the anchor-mesh path format -- a much larger corpus for mine_rules.py.

Every NDT speed test on M-Lab triggers a traceroute from the M-Lab server to the client. HERMES
(m-lab/hermes, table mlab-collaboration.hermes_union.events_with_as_and_geoloc) already annotates every
hop with an AS, an IXP, and a location (IPinfo / RIPE IPmap / rDNS hints / M-Lab site metadata; the
hop's `geo_source`). One day holds ~30M forward traceroutes; the export keeps the fastest one per
(M-Lab site, client metro, client AS) -- one traceroute is not a measurement (TAIL_FINDINGS.md).

Export (run on hermes-ec2, bills mlab-collaboration, ~30 GiB per day scanned):
    hermes_export/hermes_paths.sql + run_export.py DAY OUT.jsonl.gz
Convert:
    python hermes_paths.py DATA_DIR EXPORT.jsonl.gz [...]   -> DATA_DIR/anchors.json, paths.jsonl.gz
then  python mine_rules.py DATA_DIR  /  python hop_audit.py DATA_DIR  as for the anchor mesh.

Mapping onto the anchor-mesh format:
  src   an M-Lab site (probe id 1,000,000+), at its site coordinates; `as_v4` is the site's network
        (HERMES dst_asn; the site name when missing), `site` its name
  dst   a (client metro, client AS) group (probe id 2,000,000+), at the client's geolocation;
        `as_v4` = HERMES src_asn, `as_name` = HERMES src_asn_name
        (HERMES names the client src_* and the M-Lab server dst_*; the traceroute runs server -> client)
        (metro-level IPinfo -- coarser than an anchor, which is why rules are mined per country pair)
  hops  ip, rtt, as, city, cc, lat, lon from HERMES; loc_src = geo_source; hermes_check = HERMES's own
        distance_rtt_check. `keep` = hop_audit's verdict on the HERMES label (asymmetry-safe RTT bound)
        rather than map_hops.consistent_chain (which assumes symmetric routing).
"""
import sys, os, json, gzip, collections
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from hop_audit import HopLocator, audit_path, PDB

SITE_BASE, CLIENT_BASE = 1_000_000, 2_000_000


class GivenLabels(HopLocator):
    """HopLocator whose labels are the ones HERMES already attached; PeeringDB facts as usual."""

    def __init__(self, pdb=PDB):
        super().__init__(ipinfo=None, ipmap=None, pdb=pdb)
        self.given = {}

    def label(self, ip):
        return self.given.get(ip)


def to_hops(raw):
    """HERMES hop list (ttl-ordered) -> [hop | None per ttl], hop = map_hops-style dict."""
    by_ttl = {}
    for h in raw:
        if h.get('addr') and h.get('ttl') is not None and h.get('rtts') is not None and h['ttl'] not in by_ttl:
            by_ttl[h['ttl']] = h
    if not by_ttl:
        return []
    out = []
    for t in range(min(by_ttl), max(by_ttl) + 1):
        h = by_ttl.get(t)
        if h is None:
            out.append(None); continue
        has = h.get('latitude') is not None and h.get('longitude') is not None
        out.append({'ip': h['addr'], 'rtt': round(float(h['rtts']), 2), 'as': h.get('associated_asn'),
                    'city': h.get('place') if has else None, 'cc': h.get('cc') if has else None,
                    'lat': h['latitude'] if has else None, 'lon': h['longitude'] if has else None,
                    'loc_src': h.get('geo_source'), 'ixp': h.get('associated_ixp'),
                    'hermes_check': h.get('distance_rtt_check')})
    return out


def convert(rows, loc):
    """rows: export dicts -> (anchor records, path dicts, stats)"""
    sites, clients, paths, st = {}, {}, [], collections.Counter()
    for r in rows:
        st['rows'] += 1
        s = sites.setdefault(r['dst_site'], {'probe': SITE_BASE + len(sites), 'city': r['dst_city'],
                                             'country': r['dst_country'], 'as_v4': r.get('dst_asn') or r['dst_site'],
                                             'site': r['dst_site'],
                                             'geometry': {'type': 'Point', 'coordinates': [r['dst_lon'], r['dst_lat']]}})
        ck = (r['src_metro'], r['src_asn'])
        if ck not in clients:
            clients[ck] = {'probe': CLIENT_BASE + len(clients), 'city': r['src_city'], 'country': r['src_country'],
                           'as_v4': r['src_asn'], 'as_name': r.get('src_asn_name'), 'metro': r['src_metro'],
                           'geometry': {'type': 'Point', 'coordinates': [r['src_lon'], r['src_lat']]}}
        c = clients[ck]
        hops = to_hops(r['hops'])
        if not hops:
            st['no_hops'] += 1; continue
        loc.given = {h['ip']: {'city': h['city'], 'cc': h['cc'], 'lat': h['lat'], 'lon': h['lon'], 'src': h['loc_src']}
                     for h in hops if h and h['lat'] is not None}
        au = audit_path((r['dst_lat'], r['dst_lon']), hops, loc, (r['src_lat'], r['src_lon']), float(r['traceroute_rtt']))
        for h, a in zip(hops, au):
            if h is None:
                continue
            h['keep'] = a['status'] == 'kept'
            st['hops'] += 1; st['hops_located'] += h['lat'] is not None
            st['hops_kept'] += h['keep']; st['hops_rejected'] += a['status'] == 'rtt_violation'
            st['hermes_check_' + str(h['hermes_check'])] += 1
            if a['status'] == 'rtt_violation':
                st['rejected_hermes_check_' + str(h['hermes_check'])] += 1
        paths.append({'src': s['probe'], 'dst': c['probe'], 'rtt': round(float(r['traceroute_rtt']), 2),
                      'hops': hops, 'mlab_id': r['id']})
    return list(sites.values()) + list(clients.values()), paths, st


def main():
    D = sys.argv[1]
    os.makedirs(D, exist_ok=True)
    rows = (json.loads(l) for fn in sys.argv[2:] for l in gzip.open(fn, 'rt'))
    anchors, paths, st = convert(rows, GivenLabels())
    json.dump(anchors, open(D + '/anchors.json', 'w'))
    with gzip.open(D + '/paths.jsonl.gz', 'wt') as f:
        for p in paths:
            f.write(json.dumps(p) + '\n')
    print(dict(st))
    h = max(st['hops'], 1)
    print('M-Lab sites %d, client groups %d, paths %d; hops located by HERMES %.1f%%, kept by hop_audit %.1f%% of located '
          '(rejected %.1f%%)' % (sum(a['probe'] < CLIENT_BASE for a in anchors), sum(a['probe'] >= CLIENT_BASE for a in anchors),
                                 len(paths), 100 * st['hops_located'] / h, 100 * st['hops_kept'] / max(st['hops_located'], 1),
                                 100 * st['hops_rejected'] / max(st['hops_located'], 1)))


if __name__ == '__main__':
    main()
