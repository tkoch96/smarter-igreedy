"""Free hop-location stack: RIPE IPmap, audited and extended with our own RTTs.

Every hop address is seen from many anchors of known location, each at some RTT. An
anchor that sees the hop at r ms bounds it to within r*100 km (light in fibre, round trip).
  - IPmap location kept    if it violates < 5% of those bounds
  - IPmap location dropped otherwise
  - no (surviving) IPmap location and some anchor sees the hop within NEAR_MS:
    the hop is placed at that anchor's city  (source 'rtt')
Hop RTTs are taken at face value (symmetric routing). Rewrites paths.jsonl.gz in place
(original kept as paths_ipmap_only.jsonl.gz) and re-derives the RTT-consistent chain.

usage: python relocate_hops.py DATA_DIR
"""
import sys, os, json, gzip, glob, math, collections
from map_hops import load_ipmap, consistent_chain
NEAR_MS, SLACK_MS, MAX_VIOL = 2.0, 1.0, 0.05


def hav(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2); dl = math.radians(lon2 - lon1)
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371.0 * math.asin(min(1.0, math.sqrt(h)))


def main():
    D = sys.argv[1]
    anchors = {a['probe']: a for a in json.load(open(D + '/anchors.json')) if a.get('geometry')}
    aloc = {p: (a['geometry']['coordinates'][1], a['geometry']['coordinates'][0]) for p, a in anchors.items()}
    ipmap = load_ipmap(sorted(glob.glob(D + '/geolocations_*.csv.bz2'))[-1])
    src_path = D + '/paths_ipmap_only.jsonl.gz'
    if not os.path.exists(src_path):
        os.replace(D + '/paths.jsonl.gz', src_path)
    # pass 1: per address, the tightest bound per anchor
    best = collections.defaultdict(dict)                     # ip -> {anchor: min rtt}
    for line in gzip.open(src_path, 'rt'):
        r = json.loads(line); s = r['src']
        for h in r['hops']:
            if h:
                b = best[h['ip']]
                if h['rtt'] < b.get(s, 1e9):
                    b[s] = h['rtt']
    verdict, st = {}, collections.Counter()
    bad_city = collections.Counter(); tot_city = collections.Counter()
    for ip, obs in best.items():
        st['addresses'] += 1
        loc = ipmap.get(ip); out = None
        if loc is not None:
            st['in_ipmap'] += 1; tot_city[loc[0]] += 1
            v = sum(1 for a, rt in obs.items() if hav(aloc[a][0], aloc[a][1], loc[2], loc[3]) / 100.0 > rt + SLACK_MS)
            if v / len(obs) < MAX_VIOL and not (v and len(obs) < 5):
                out = (loc[0], loc[1], loc[2], loc[3], 'ipmap'); st['ipmap_kept'] += 1
            else:
                st['ipmap_rejected'] += 1; bad_city[loc[0]] += 1
        if out is None:
            a, rt = min(obs.items(), key=lambda kv: kv[1])
            if rt <= NEAR_MS:
                out = (anchors[a]['city'], anchors[a]['country'], aloc[a][0], aloc[a][1], 'rtt')
                st['placed_by_rtt'] += 1
        verdict[ip] = out
    print(dict(st))
    n = st['addresses']
    print('of %d hop addresses: IPmap has %.0f%%; kept %.0f%%, rejected by anchor RTTs %.0f%%; placed by a nearby anchor instead %.0f%%; '
          'located in total %.0f%%' % (n, 100 * st['in_ipmap'] / n, 100 * st['ipmap_kept'] / n, 100 * st['ipmap_rejected'] / n,
                                       100 * st['placed_by_rtt'] / n, 100 * (st['ipmap_kept'] + st['placed_by_rtt']) / n))
    print('IPmap cities with the most rejected addresses (rejected / total):',
          ', '.join('%s %d/%d' % (c, k, tot_city[c]) for c, k in bad_city.most_common(12)))
    # pass 2: rewrite
    st2 = collections.Counter()
    out = gzip.open(D + '/paths.jsonl.gz.tmp', 'wt')
    for line in gzip.open(src_path, 'rt'):
        r = json.loads(line)
        for h in r['hops']:
            if not h:
                continue
            v = verdict[h['ip']]; h.pop('keep', None)
            h['city'], h['cc'], h['lat'], h['lon'], h['loc_src'] = v if v else (None, None, None, None, None)
            st2['hops'] += 1; st2['located'] += v is not None
        s, d = aloc[r['src']], aloc[r['dst']]
        st2['kept'] += consistent_chain(s, d, r['rtt'], r['hops'])
        out.write(json.dumps(r) + '\n')
    out.close(); os.replace(D + '/paths.jsonl.gz.tmp', D + '/paths.jsonl.gz')
    print('hops located %.0f%%; of those, RTT-consistent within their path %.0f%%' % (
        100 * st2['located'] / st2['hops'], 100 * st2['kept'] / max(st2['located'], 1)))


if __name__ == '__main__':
    main()
