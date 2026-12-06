"""Free hop-location stack: RIPE IPmap, audited and extended with our own RTTs.

Every hop address is seen from many anchors of known location, each at some RTT. An
anchor that sees the hop at r ms bounds it to within r*100 km (light in fibre, round trip).
  - IPmap location kept    if it violates < 5% of those bounds
  - IPmap location dropped otherwise
  - no (surviving) IPmap location and some anchor sees the hop within NEAR_MS:
    the hop is placed at that anchor's city  (source 'rtt')
Hop RTTs are taken at face value (symmetric routing). Rewrites paths.jsonl.gz in place
(original kept as paths_ipmap_only.jsonl.gz) and re-derives the RTT-consistent chain.

Cloud-VM pings (2026-11-27, --vm-pings run4/ping_min.json,run5/ping_min.json): every hop address
was pinged directly from ~63 VMs of known location. These are direct measurements, not hop RTTs:
  - a hop some VM reaches in under VM_NEAR_MS is IN THAT VM'S CITY (source 'vm'); this overrides
    IPmap (checked: IPmap is physically wrong for 5% of such hops, e.g. "Tokyo" 1.3 ms from Sao Paulo)
  - any other IPmap location is dropped if a single VM ping makes it physically impossible
  - VM-placed hops are kept on the path regardless of their hop RTT: inside a label-switched carrier
    every hop reports the tunnel's far-end delay (Miami routers at 237 ms from Santiago), so the
    RTT-consistent chain would throw away exactly the hops we now know the location of.

usage: python relocate_hops.py DATA_DIR [--vm-pings a.json,b.json]
"""
import sys, os, json, gzip, glob, math, collections
from map_hops import load_ipmap, consistent_chain, all_anchors
NEAR_MS, SLACK_MS, MAX_VIOL = 2.0, 1.0, 0.05
VM_NEAR_MS = 5.0
# 2026-12-05: database candidates are tried in this order and the first that survives every check wins:
#   'ix'      the exchange's metro (PeeringDB facilities) for an address on an exchange LAN
#   'ipinfo'  IPinfo standard_location (DATA_DIR/ipinfo/*.mmdb), when present
#   'ipmap'   RIPE IPmap
# IPinfo goes before IPmap: on router addresses within 2 ms of one of our VMs it is within 40 km for 97% (IPmap 92%),
# covers 100% of public addresses (IPmap 84%) and is physically impossible for 2.4% (IPmap 5.0%).
# A VM closer than VM_SURE_MS still overrides everything; between VM_SURE_MS and VM_NEAR_MS (up to 500 km of slack)
# a surviving database location is preferred and the VM's city is the fallback (the literature labels at 0.5-2 ms).
VM_SURE_MS = 2.0


def hav(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2); dl = math.radians(lon2 - lon1)
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371.0 * math.asin(min(1.0, math.sqrt(h)))


def main():
    D = sys.argv[1]
    anchors = {a['probe']: a for a in all_anchors(D) if a.get('geometry')}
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
    vm_obs, vloc = collections.defaultdict(dict), {}       # ip -> {vm: min rtt} from direct pings
    if '--vm-pings' in sys.argv:
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..'))
        from vm_prior import vm_location, SITES_JSON
        sites = json.load(open(SITES_JSON))
        for fn in sys.argv[sys.argv.index('--vm-pings') + 1].split(','):
            for vm, d in json.load(open(fn)).items():
                vloc[vm] = vm_location(vm, sites)
                for ip, rt in d.items():
                    if ip in best and rt < vm_obs[ip].get(vm, 1e9):
                        vm_obs[ip][vm] = rt
        print('hop addresses with direct VM pings: %d of %d' % (len(vm_obs), len(best)), flush=True)
    verdict, st = {}, collections.Counter()
    bad_city = collections.Counter(); tot_city = collections.Counter()
    info_db = None
    mm = sorted(glob.glob(D + '/ipinfo/*.mmdb'))
    if mm:
        import maxminddb
        info_db = maxminddb.open_database(mm[-1])
    from as_map import AsMapper
    mapper = AsMapper(D)

    def candidates(ip):
        _, how, ix = mapper.lookup(ip)
        if ix is not None and ix in mapper.ix_loc:
            nm = mapper.ix[ix]; yield (nm[1] or nm[0], nm[2], mapper.ix_loc[ix][0], mapper.ix_loc[ix][1], 'ix')
        if info_db is not None:
            try:
                v = info_db.get(ip)
            except ValueError:
                v = None
            if v and v.get('lat'):
                yield (v.get('city'), v.get('country'), float(v['lat']), float(v['lng']), 'ipinfo')
        loc = ipmap.get(ip)
        if loc is not None:
            yield (loc[0], loc[1], loc[2], loc[3], 'ipmap')

    def survives(c, obs, vo):
        """A candidate location must be reachable in time from every VM that pinged it and from (nearly) every anchor."""
        if vo and any(hav(vloc[vm][0], vloc[vm][1], c[2], c[3]) / 100.0 > rt + SLACK_MS for vm, rt in vo.items()):
            return False
        v = sum(1 for a, rt in obs.items() if hav(aloc[a][0], aloc[a][1], c[2], c[3]) / 100.0 > rt + SLACK_MS)
        return v / len(obs) < MAX_VIOL and not (v and len(obs) < 5)

    for ip, obs in best.items():
        st['addresses'] += 1
        out = None
        vo = vm_obs.get(ip)
        vm_near = None
        if vo:
            vm, rt = min(vo.items(), key=lambda kv: kv[1])
            if rt < VM_NEAR_MS:
                vm_near = ('vm:' + vm, None, vloc[vm][0], vloc[vm][1], 'vm')
                if rt < VM_SURE_MS:
                    out = vm_near; st['placed_by_vm'] += 1
        cands = list(candidates(ip))
        for c in cands:
            st['has_' + c[4]] += 1; tot_city[c[0]] += 1
            ok = survives(c, obs, vo)
            st[c[4] + ('_ok' if ok else '_rejected')] += 1
            if not ok:
                bad_city[c[0]] += 1
            elif out is None:
                out = c; st['placed_by_' + c[4]] += 1
        if out is None and vm_near is not None:
            out = vm_near; st['placed_by_vm'] += 1; st['placed_by_vm_2to5ms'] += 1
        if out is None:
            a, rt = min(obs.items(), key=lambda kv: kv[1])
            if rt <= NEAR_MS:
                out = (anchors[a]['city'], anchors[a]['country'], aloc[a][0], aloc[a][1], 'rtt')
                st['placed_by_rtt'] += 1
        st['located'] += out is not None
        verdict[ip] = out
    print(dict(st))
    n = st['addresses']
    print('of %d hop addresses: located %.0f%% (VM under %g ms %d, exchange %d, IPinfo %d, IPmap %d, VM %g-%g ms %d, nearby anchor %d)' % (
        n, 100 * st['located'] / n, VM_SURE_MS, st['placed_by_vm'] - st['placed_by_vm_2to5ms'], st['placed_by_ix'], st['placed_by_ipinfo'],
        st['placed_by_ipmap'], VM_SURE_MS, VM_NEAR_MS, st['placed_by_vm_2to5ms'], st['placed_by_rtt']))
    print('candidates rejected by the checks: IPinfo %d of %d, IPmap %d of %d, exchange %d of %d' % (
        st['ipinfo_rejected'], st['has_ipinfo'], st['ipmap_rejected'], st['has_ipmap'], st['ix_rejected'], st['has_ix']))
    print('cities with the most rejected candidates (rejected / total):',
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
        pinned = [h for h in r['hops'] if h and h['loc_src'] == 'vm']
        held = [(h, h['lat'], h['lon']) for h in pinned]
        for h in pinned:                                   # keep them out of the hop-RTT chain (see module docstring)
            h['lat'] = h['lon'] = None
        st2['kept'] += consistent_chain(s, d, r['rtt'], r['hops'])
        for h, la, lo in held:
            h['lat'], h['lon'], h['keep'] = la, lo, True
        st2['kept'] += len(held); st2['pinned'] += len(held)
        out.write(json.dumps(r) + '\n')
    out.close(); os.replace(D + '/paths.jsonl.gz.tmp', D + '/paths.jsonl.gz')
    print('hops located %.0f%%; of those, RTT-consistent within their path %.0f%%' % (
        100 * st2['located'] / st2['hops'], 100 * st2['kept'] / max(st2['located'], 1)))


if __name__ == '__main__':
    main()
