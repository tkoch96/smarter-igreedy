"""Turn raw anchor-mesh traceroutes into paths of (network, place) hops.

Each hop IP is mapped to
  - an origin AS, by longest-prefix match in the RIS whois dump, and
  - a city, from the RIPE IPmap daily dump.
A hop's location is dropped if it is physically impossible from the source
(its RTT is lower than light-in-fibre over the great circle allows). Then, per path,
the largest set of located hops that is mutually consistent with the hop RTTs is
marked keep=True: for hops i before j, great-circle(i, j) must be coverable in
rtt_j - rtt_i (+ slack), with the source at 0 and the destination at the end-to-end RTT.
This assumes hop RTTs reflect the forward path (symmetric routing).

--vm-traces RUN_DIR[,RUN_DIR...] (2026-12-05): ALSO turn the cloud-VM traceroutes of those vm_campaign runs
(remeasure.py --trace-vms 99: every VM to every anchor) into paths, appended after the anchor-mesh ones.  A VM is a
source host with a negative id (DATA_DIR/vm_sources.json lists them as anchor-like records: location, AS16509).  They
are TRAINING paths only: eval_sink_tree.setup() never scores them.  The end-to-end RTT is the lowest of the
traceroute's own and that VM's pings to the anchor in the same runs.

usage: python map_hops.py DATA_DIR [--vm-traces RUN_DIR,...]     -> DATA_DIR/paths.jsonl.gz
"""
import sys, os, json, gzip, bz2, glob, ipaddress, collections
import numpy as np

SOL_SLACK_MS = 1.0
CHAIN_SLACK_MS = 4.0


def ip2int(s):
    a, b, c, d = s.split('.')
    return (int(a) << 24) | (int(b) << 16) | (int(c) << 8) | int(d)


def load_ris(path, min_peers=5):
    """prefix length -> {network int: origin AS}"""
    t = collections.defaultdict(dict)
    best = {}
    with gzip.open(path, 'rt') as f:
        for line in f:
            if not line or line[0] in '%\n':
                continue
            p = line.split('\t')
            if len(p) < 3 or '/' not in p[1]:
                continue
            try:
                seen = int(p[2])
            except ValueError:
                continue
            net, ln = p[1].split('/'); ln = int(ln)
            if ln < 8 or seen < min_peers:
                continue
            k = (ln, ip2int(net))
            if seen > best.get(k, 0):
                best[k] = seen
                t[ln][k[1]] = p[0]
    return t


def lookup_as(t, ip, lens=None):
    for ln in sorted(t, reverse=True):
        v = t[ln].get(ip & (0xFFFFFFFF << (32 - ln)) & 0xFFFFFFFF)
        if v is not None:
            return v
    return None


def load_ipmap(path):
    m = {}
    with bz2.open(path, 'rt') as f:
        for line in f:
            p = line.rstrip('\n').split(',')
            if len(p) < 10 or ':' in p[0]:
                continue
            try:
                m[p[0].split('/')[0]] = (p[2], p[5], float(p[7]), float(p[8]))
            except ValueError:
                continue
    return m


def hav(lat1, lon1, lat2, lon2):
    p1, p2 = np.radians(lat1), np.radians(lat2); dl = np.radians(lon2 - lon1)
    h = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
    return float(2 * 6371.0 * np.arcsin(min(1.0, np.sqrt(h))))


def consistent_chain(src, dst, rtt, hops):
    """Mark the longest RTT-consistent chain of located hops (longest path in a DAG)."""
    idx = [i for i, h in enumerate(hops) if h and h['lat'] is not None]
    nodes = [(src[0], src[1], 0.0)] + [(hops[i]['lat'], hops[i]['lon'], hops[i]['rtt']) for i in idx] + [(dst[0], dst[1], rtt)]
    n = len(nodes)
    ok = lambda a, b: hav(nodes[a][0], nodes[a][1], nodes[b][0], nodes[b][1]) / 100.0 <= nodes[b][2] - nodes[a][2] + CHAIN_SLACK_MS
    best = [-10 ** 9] * n; prev = [-1] * n; best[0] = 0
    for j in range(1, n):
        for i in range(j):
            if best[i] >= 0 and best[i] + 1 > best[j] and ok(i, j):
                best[j] = best[i] + 1; prev[j] = i
    keep = set()
    j = n - 1
    if best[j] < 0:
        return 0
    while j > 0:
        j = prev[j]
        if j > 0:
            keep.add(idx[j - 1])
    for i in idx:
        hops[i]['keep'] = i in keep
    return len(keep)


def all_anchors(d):
    """RIPE anchors plus, when present, the cloud VMs used as traceroute sources (vm_sources.json, negative probe ids)."""
    out = json.load(open(d + '/anchors.json'))
    if os.path.exists(d + '/vm_sources.json'):
        out = out + json.load(open(d + '/vm_sources.json'))
    return out


def vm_records(d, runs, anchors):
    """Yield (src id, dst probe, source (lat, lon), [(ip, rtt) or None per ttl], end-to-end rtt) for the VM traceroutes."""
    here = os.path.dirname(os.path.abspath(__file__))
    sys.path.insert(0, os.path.join(here, '..', '..'))
    from vm_prior import vm_location, SITES_JSON
    sites = json.load(open(SITES_JSON))
    names = sorted({os.path.basename(f)[6:-8] for r in runs for f in glob.glob(r + '/trace_*.json.gz')})
    order = sorted(set(sites) | set(names))                  # ids stay the same when a location is added at the end of the alphabet or not
    vid = {n: -(order.index(n) + 1) for n in names}
    recs = []
    for n in names:
        la, lo = vm_location(n, sites)
        recs.append({'probe': vid[n], 'id': vid[n], 'city': 'vm:' + n, 'country': 'VM', 'as_v4': 16509, 'ip_v4': None, 'is_disabled': False,
                     'geometry': {'type': 'Point', 'coordinates': [lo, la]}})
    json.dump(recs, open(d + '/vm_sources.json', 'w'))
    by_ip = {a['ip_v4']: a['probe'] for a in anchors.values() if a.get('ip_v4')}
    for r in runs:
        pm = json.load(open(r + '/ping_min.json')) if os.path.exists(r + '/ping_min.json') else {}
        for n in names:
            fn = '%s/trace_%s.json.gz' % (r, n)
            if not os.path.exists(fn):
                continue
            la, lo = vm_location(n, sites); pings = pm.get(n, {})
            for line in gzip.open(fn, 'rt'):
                if '"type":"trace"' not in line:
                    continue
                j = json.loads(line); dst = by_ip.get(j['dst'])
                if dst is None:
                    continue
                best, end = {}, pings.get(j['dst'])
                for h in j.get('hops', []):
                    if 'rtt' not in h:
                        continue
                    if h['addr'] == j['dst']:
                        end = h['rtt'] if end is None else min(end, h['rtt'])
                    elif h.get('icmp_type') == 11:
                        t = h['probe_ttl']
                        if t not in best or h['rtt'] < best[t][1]:
                            best[t] = (h['addr'], h['rtt'])
                hops = [best.get(t) for t in range(1, max(best) + 1)] if best else []
                yield vid[n], dst, (la, lo), hops, end


def main():
    d = sys.argv[1]
    vm_runs = sys.argv[sys.argv.index('--vm-traces') + 1].split(',') if '--vm-traces' in sys.argv else []
    if not vm_runs and os.path.exists(d + '/vm_sources.json'):
        os.replace(d + '/vm_sources.json', d + '/vm_sources.unused.json')
    anchors = {a['probe']: a for a in json.load(open(d + '/anchors.json')) if a.get('geometry')}
    ris = load_ris(d + '/riswhoisdump.IPv4.gz')
    ipmap = load_ipmap(sorted(glob.glob(d + '/geolocations_*.csv.bz2'))[-1])
    print('RIS prefixes %d, IPmap addresses %d' % (sum(len(v) for v in ris.values()), len(ipmap)), flush=True)
    st = collections.Counter()
    as_cache = {}
    from as_map import AsMapper, fill_path
    mapper = AsMapper(d, ris)                       # AS per address: exchanges, CAIDA prefix-to-AS, registries (as_map.py)
    out = gzip.open(d + '/paths.jsonl.gz.tmp', 'wt')

    def map_hop(ip, hr, slat, slon):
        try:
            priv = not ipaddress.ip_address(ip).is_global or ip.startswith('100.')
        except ValueError:
            priv = True
        asn, as_how, ix = mapper.lookup(ip)
        loc = None if priv else ipmap.get(ip)
        st['hops'] += 1; st['hops_public'] += not priv
        st['hops_as'] += asn is not None; st['hops_ipmap'] += loc is not None
        if loc is not None and hr < hav(slat, slon, loc[2], loc[3]) / 100.0 - SOL_SLACK_MS:
            loc = None; st['hops_loc_impossible'] += 1
        st['hops_loc'] += loc is not None
        return {'ip': ip, 'rtt': round(hr, 2), 'as': asn, 'as_how': as_how, 'ix': ix, 'city': loc and loc[0], 'cc': loc and loc[1],
                'lat': loc and loc[2], 'lon': loc and loc[3]}
    # Several traceroutes per pair (fetch_anchor_mesh.py --samples) when DATA_DIR/samples/ exists: per pair the one
    # with the LOWEST end-to-end RTT is kept, with its own hops (2026-12-05).  Otherwise the single 'latest' one.
    sdirs = sorted(glob.glob(d + '/samples/[0-9]*'))
    names = sorted({os.path.basename(f) for sd in sdirs for f in glob.glob(sd + '/*.json.gz')}) if sdirs else \
        sorted(os.path.basename(f) for f in glob.glob(d + '/latest/*.json.gz'))
    for name in names:
        dst = int(name.split('_')[0])
        recs = []
        for fn in ([os.path.join(sd, name) for sd in sdirs] if sdirs else [d + '/latest/' + name]):
            try:
                recs += json.load(gzip.open(fn))
            except Exception:
                st['bad_file'] += 1
        if not recs or recs[0].get('af') != 4:
            continue
        if sdirs:
            best = {}
            for r in recs:
                last = r['result'][-1].get('result', []) if r.get('result') else []
                e = min([x['rtt'] for x in last if 'rtt' in x and x.get('from') == r.get('dst_addr')], default=None)
                st['samples'] += 1; st['samples_reached'] += e is not None
                b = best.get(r.get('prb_id'))
                if b is None or (e is not None and (b[0] is None or e < b[0])):
                    best[r.get('prb_id')] = (e, r)
            recs = [r for _, r in best.values()]
        st['targets'] += 1
        da = anchors.get(dst)
        for r in recs:
            src = r.get('prb_id'); sa = anchors.get(src)
            if sa is None or da is None or src == dst:
                continue
            slon, slat = sa['geometry']['coordinates']
            hops, rtt = [], None
            for h in r.get('result', []):
                c = collections.defaultdict(list)
                for x in h.get('result', []):
                    if 'from' in x and 'rtt' in x and 'err' not in x:
                        c[x['from']].append(x['rtt'])
                if not c:
                    hops.append(None); continue
                ip = max(c, key=lambda k: len(c[k])); hr = min(c[ip])
                if ip == r.get('dst_addr'):
                    rtt = hr; break
                hops.append(map_hop(ip, hr, slat, slon))
            st['traces'] += 1
            if rtt is None:
                st['traces_no_reply'] += 1; continue
            st['as_filled_by_neighbours'] += fill_path(hops, sa.get('as_v4'))
            dlon_, dlat_ = da['geometry']['coordinates']
            st['hops_loc_kept'] += consistent_chain((slat, slon), (dlat_, dlon_), rtt, hops)
            st['hops_loc_in_replied'] += sum(1 for h in hops if h and h['lat'] is not None)
            out.write(json.dumps({'src': src, 'dst': dst, 'rtt': round(rtt, 2), 'hops': hops}) + '\n')
    for src, dst, (slat, slon), raw, rtt in (vm_records(d, vm_runs, anchors) if vm_runs else ()):
        st['vm_traces'] += 1
        if rtt is None:
            st['vm_traces_no_reply'] += 1; continue
        hops = [None if h is None else map_hop(h[0], h[1], slat, slon) for h in raw]
        st['as_filled_by_neighbours'] += fill_path(hops, 16509)
        dlon_, dlat_ = anchors[dst]['geometry']['coordinates']
        consistent_chain((slat, slon), (dlat_, dlon_), rtt, hops)
        out.write(json.dumps({'src': src, 'dst': dst, 'rtt': round(rtt, 2), 'hops': hops}) + '\n')
    out.close(); os.replace(d + '/paths.jsonl.gz.tmp', d + '/paths.jsonl.gz')
    print(dict(st))
    h = max(st['hops'], 1)
    print('of %d responding hops: public %.0f%%, mapped to an AS %.0f%%, in IPmap %.0f%%, '
          'location kept after speed-of-light check %.0f%%' % (
              h, 100 * st['hops_public'] / h, 100 * st['hops_as'] / h,
              100 * st['hops_ipmap'] / h, 100 * st['hops_loc'] / h))
    print('located hops that are mutually consistent with the hop RTTs: %.0f%%' % (
        100 * st['hops_loc_kept'] / max(st['hops_loc_in_replied'], 1)))


if __name__ == '__main__':
    main()
