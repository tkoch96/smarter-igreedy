"""Audit the geolocation of traceroute hops and suggest where mislabelled ones are.

Three kinds of evidence, all free:
  1. RTT consistency WITHOUT assuming symmetric routing (the RevTr geolocation note):
     hop k is plausible only if
         rtt_k >= (F_k + gc(hop_k, src)) / 200            [ms; light in fibre = 200 km/ms]
     F_k = great-circle length of the forward path src -> ... -> hop_k through the hops
     already accepted; the unseen return path is the direct great circle back to src
     (its only defensible lower bound -- most return paths are asymmetric). The largest
     mutually plausible set of labelled hops is kept (longest path in a DAG, ties broken
     by the shorter forward length), so one bad label does not condemn the hops after it
     -- the "first violator vs. collateral" ambiguity of the note's Step 3.
  2. PeeringDB, as location facts:
       - an IXP peering-LAN address sits at that IXP       (netixlan, ixpfx -> ixfac)
       - a network's routers sit in its listed facilities  (netfac)
     A label more than FAC_KM from every facility of the hop's AS is flagged off_footprint,
     only for ASes with >= MIN_FACS facilities (absence from a short list proves nothing).
     It is a flag, not a rejection: the hop AS comes from the origin of its prefix, and
     interconnect interfaces are often numbered from the neighbour's space.
  3. Hints for hops that are unlabelled, rejected or off-footprint, strongest first:
       ixp        the IXP's location (when its facilities sit within one metro)
       slash24    a kept hop in the same /24
       near_rtt   the adjacent kept hop, when within NEAR_MS of RTT
       facility   the hop AS's facility metros that satisfy the RTT bounds w.r.t. the
                  kept hops around it (a point when they form one cluster, else a list)

Labels come from IPinfo (standard_location mmdb), RIPE IPmap as the fallback.

usage: python hop_audit.py DATA_DIR [--ipinfo MMDB] [--pdb PDB_DIR] [--show CC CC ...]
  reads DATA_DIR/paths.jsonl.gz + anchors.json [+ vm_sources.json] (map_hops.py), writes
  DATA_DIR/paths_audited.jsonl.gz, prints label-quality stats for IPinfo and IPmap;
  --show BR DE CL SA prints the per-hop audit of paths BR->DE and CL->SA.
"""
import sys, os, json, gzip, glob, math, argparse, ipaddress, collections

FIBRE_KM_PER_MS = 200.0   # one-way km per ms; RTT bound = (forward + return km) / 200
SLACK_MS = 2.0            # hop RTTs include queueing and ICMP generation time
NEAR_MS = 1.0
FAC_KM = 150.0
MIN_FACS = 3
IPINFO = os.path.expanduser('~/data/ipinfo/standard_location.mmdb')
PDB = os.path.expanduser('~/data/peeringdb')


def gc(a, b):
    p1, p2 = math.radians(a[0]), math.radians(b[0]); dl = math.radians(b[1] - a[1])
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371.0 * math.asin(min(1.0, math.sqrt(h)))


def s24(ip):
    return ip.rsplit('.', 1)[0]


class HopLocator:
    """IP -> label (IPinfo, else IPmap), IXP pin and AS facility footprint (PeeringDB)."""

    def __init__(self, ipinfo=IPINFO, ipmap=None, pdb=PDB):
        self.mmdb = None
        if ipinfo:
            import maxminddb
            self.mmdb = maxminddb.open_database(ipinfo)
        self.ipmap = ipmap or {}
        self.ix_ip, self.ix_pfx, self.ix_loc, self.fac = {}, {}, {}, collections.defaultdict(list)
        self._lab, self._ix = {}, {}
        if pdb:
            self._load_pdb(pdb)

    def _load_pdb(self, d):
        L = lambda t: json.load(open(os.path.join(d, t + '.json')))['data']
        fac = {f['id']: f for f in L('fac') if f.get('latitude') is not None and f.get('longitude') is not None}
        ixf = collections.defaultdict(list)
        for r in L('ixfac'):
            if r['fac_id'] in fac:
                ixf[r['ix_id']].append((fac[r['fac_id']]['latitude'], fac[r['fac_id']]['longitude']))
        for ix in L('ix'):
            pts = ixf.get(ix['id'])
            if not pts:
                continue
            c = min(pts, key=lambda p: sum(gc(p, q) for q in pts))          # medoid facility
            spread = max(gc(c, q) for q in pts)
            self.ix_loc[ix['id']] = {'name': ix['name'], 'city': ix['city'], 'cc': ix['country'],
                                     'lat': c[0], 'lon': c[1], 'spread_km': round(spread)}
        ixlan_ix = {r['id']: r['ix_id'] for r in L('ixlan')}
        for r in L('netixlan'):
            if r.get('ipaddr4'):
                self.ix_ip[r['ipaddr4']] = (r['ix_id'], r['asn'])
        for r in L('ixpfx'):
            if r['protocol'] == 'IPv4' and r['ixlan_id'] in ixlan_ix:
                n = ipaddress.ip_network(r['prefix'], strict=False)
                for sub in (n.subnets(new_prefix=24) if n.prefixlen < 24 else [n.supernet(new_prefix=24)]):
                    self.ix_pfx.setdefault(s24(str(sub.network_address)), []).append((n, ixlan_ix[r['ixlan_id']]))
        for r in L('netfac'):
            f = fac.get(r['fac_id'])
            if f:
                self.fac[r['local_asn']].append((f['latitude'], f['longitude'], f['city'], f['country']))

    def label(self, ip):
        if ip not in self._lab:
            self._lab[ip] = self._label(ip)
        return self._lab[ip]

    def _label(self, ip):
        if self.mmdb:
            r = self.mmdb.get(ip)
            if r and r.get('lat'):
                return {'city': r.get('city'), 'cc': r.get('country'), 'lat': float(r['lat']),
                        'lon': float(r['lng']), 'src': 'ipinfo'}
        m = self.ipmap.get(ip)
        if m:
            return {'city': m[0], 'cc': m[1], 'lat': m[2], 'lon': m[3], 'src': 'ipmap'}
        return None

    def ixp(self, ip):
        """The IXP an address is on, if its facilities sit within one metro."""
        if ip not in self._ix:
            self._ix[ip] = self._ixp(ip)
        return self._ix[ip]

    def _ixp(self, ip):
        hit = self.ix_ip.get(ip)
        ix = hit[0] if hit else None
        if ix is None and s24(ip) in self.ix_pfx:
            a = ipaddress.ip_address(ip)
            ix = next((i for n, i in self.ix_pfx[s24(ip)] if a in n), None)
        loc = self.ix_loc.get(ix)
        return loc if loc and loc['spread_km'] <= FAC_KM else None

    def facilities(self, asn):
        try:
            return self.fac.get(int(asn), [])
        except (TypeError, ValueError):
            return []


def _chain(src, nodes):
    """nodes: [(lat, lon, rtt)]; longest chain from src with the RTT bound. -> kept indices"""
    n = len(nodes)
    cnt, cum, prev = [0] + [-1] * n, [0.0] + [0.0] * n, [-1] * (n + 1)
    pt = [src] + [(a, b) for a, b, _ in nodes]
    for j in range(1, n + 1):
        back, rtt = gc(pt[j], src), nodes[j - 1][2]
        for i in range(j):
            if cnt[i] < 0:
                continue
            f = cum[i] + gc(pt[i], pt[j])
            if (f + back) / FIBRE_KM_PER_MS > rtt + SLACK_MS:
                continue
            if cnt[i] + 1 > cnt[j] or (cnt[i] + 1 == cnt[j] and f < cum[j]):
                cnt[j], cum[j], prev[j] = cnt[i] + 1, f, i
    j = max(range(n + 1), key=lambda k: (cnt[k], -cum[k]))
    keep = []
    while j > 0:
        keep.append(j - 1); j = prev[j]
    return set(keep), cum


def audit_path(src, hops, loc, dst=None, rtt=None):
    """src (lat, lon); hops [{'ip', 'rtt', 'as'} | None]; dst (lat, lon) and end-to-end rtt optional.
    Returns a list parallel to hops: None for silent hops, else a dict with
      label (from loc), ixp, status ('kept' | 'rtt_violation' | 'unlabelled' | 'private'),
      off_footprint (bool), hint ({lat, lon, city, cc, how, radius_km} | {'how':'facility', 'candidates'} | None)."""
    out, idx, nodes = [], [], []
    for k, h in enumerate(hops):
        if not h:
            out.append(None); continue
        try:
            priv = ipaddress.ip_address(h['ip']).is_private or ipaddress.ip_address(h['ip']) in ipaddress.ip_network('100.64.0.0/10')
        except ValueError:
            priv = True
        r = {'ip': h['ip'], 'rtt': h['rtt'], 'as': h.get('as'), 'label': None, 'ixp': None,
             'status': 'private' if priv else 'unlabelled', 'off_footprint': False, 'hint': None}
        if not priv:
            r['label'], r['ixp'] = loc.label(h['ip']), loc.ixp(h['ip'])
            if r['label']:
                idx.append(k); nodes.append((r['label']['lat'], r['label']['lon'], h['rtt']))
                fs = loc.facilities(h.get('as'))
                if len(fs) >= MIN_FACS:
                    r['off_footprint'] = min(gc((r['label']['lat'], r['label']['lon']), f[:2]) for f in fs) > FAC_KM
        out.append(r)
    if dst is not None and rtt is not None:
        nodes.append((dst[0], dst[1], rtt))
    keep, cum = _chain(src, nodes)
    if dst is not None and rtt is not None and len(nodes) - 1 not in keep:
        keep, cum = _chain(src, nodes[:-1])      # dst label itself inconsistent: audit hops alone
    for n, k in enumerate(idx):
        out[k]['status'] = 'kept' if n in keep else 'rtt_violation'
    kept = [(k, idx.index(k)) for k in idx if idx.index(k) in keep]
    by24 = {s24(out[k]['ip']): out[k]['label'] for k, _ in kept}
    for k, r in enumerate(out):
        if r and r['status'] != 'private' and (r['status'] != 'kept' or r['off_footprint']):
            r['hint'] = _hint(k, r, out, kept, cum, by24, src, loc)
    return out


def _hint(k, r, out, kept, cum, by24, src, loc):
    P = lambda l: {'lat': l['lat'], 'lon': l['lon'], 'city': l.get('city'), 'cc': l.get('cc')}
    before = [(j, n) for j, n in kept if j < k]
    after = [(j, n) for j, n in kept if j > k]
    p = (out[before[-1][0]]['label']['lat'], out[before[-1][0]]['label']['lon']) if before else src
    cp = cum[before[-1][1] + 1] if before else 0.0
    q = after[0] if after else None

    def feasible(c):
        """c fits between the kept hops around it under the RTT bound"""
        fk = cp + gc(p, c)
        if (fk + gc(c, src)) / FIBRE_KM_PER_MS > r['rtt'] + SLACK_MS:
            return False
        if q:
            ql = out[q[0]]['label']; qp = (ql['lat'], ql['lon'])
            return (fk + gc(c, qp) + gc(qp, src)) / FIBRE_KM_PER_MS <= out[q[0]]['rtt'] + SLACK_MS
        return True

    if r['ixp']:
        return dict(P(r['ixp']), how='ixp', radius_km=max(r['ixp']['spread_km'], 25), ix=r['ixp']['name'],
                    feasible=feasible((r['ixp']['lat'], r['ixp']['lon'])))
    for j, _ in before[-1:] + after[:1]:
        d = abs(out[j]['rtt'] - r['rtt'])
        if d <= NEAR_MS:
            return dict(P(out[j]['label']), how='near_rtt', radius_km=round(max(d, 0.5) * FIBRE_KM_PER_MS / 2))
    l24 = by24.get(s24(r['ip']))
    if l24 and l24 is not r['label'] and feasible((l24['lat'], l24['lon'])):
        return dict(P(l24), how='slash24', radius_km=FAC_KM)
    fs = loc.facilities(r['as'])
    ok = [f for f in {(round(a, 2), round(b, 2)): (a, b, c, cc) for a, b, c, cc in fs}.values() if feasible(f[:2])]
    if not ok:
        return None
    c = min(ok, key=lambda f: sum(gc(f[:2], g[:2]) for g in ok))
    if max(gc(c[:2], g[:2]) for g in ok) <= FAC_KM:
        return {'lat': c[0], 'lon': c[1], 'city': c[2], 'cc': c[3], 'how': 'facility', 'radius_km': FAC_KM}
    cities = collections.Counter((g[2], g[3]) for g in ok).most_common(6)
    return {'how': 'facility', 'candidates': ['%s, %s' % c for c, _ in cities], 'n_metros': len({(g[2], g[3]) for g in ok})}


def _fmt_path(p, a, anchors):
    s, d = anchors[p['src']], anchors[p['dst']]
    print('\n%s (%s) -> %s (%s)  %.1f ms' % (s.get('city'), s['country'], d.get('city'), d['country'], p['rtt']))
    for k, r in enumerate(a):
        if r is None:
            print('  %2d  *' % (k + 1)); continue
        l = r['label']
        lab = '%s, %s' % (l['city'], l['cc']) if l else '-'
        h = r['hint']
        hint = ''
        if h:
            hint = '-> %s (%s)' % (', '.join(h['candidates'][:4]) + (' ...' if h['n_metros'] > 4 else ''), h['how']) \
                if 'candidates' in h else '-> %s, %s (%s)' % (h['city'], h['cc'], h['how'])
        flag = r['status'] + (' off_footprint' if r['off_footprint'] else '')
        print('  %2d  %-15s AS%-7s %7.1f  %-26s %-28s %s' % (k + 1, r['ip'], r['as'], r['rtt'], lab[:26], flag, hint))


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('data'); ap.add_argument('--ipinfo', default=IPINFO); ap.add_argument('--pdb', default=PDB)
    ap.add_argument('--show', nargs='*', default=[], help='country pairs: BR DE CL SA ...')
    ap.add_argument('--show-max', type=int, default=3)
    ap.add_argument('--max-paths', type=int, default=0, help='audit only the first N paths (0 = all)')
    ap.add_argument('--every', type=int, default=1, help='audit every Nth path (the file is grouped by destination)')
    a = ap.parse_args()
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from map_hops import load_ipmap, all_anchors
    D = a.data
    anchors = {x['probe']: x for x in all_anchors(D) if x.get('geometry')}   # + cloud VMs (negative ids)
    ipmap = load_ipmap(sorted(glob.glob(D + '/geolocations_*.csv.bz2'))[-1])
    locs = {'ipinfo': HopLocator(a.ipinfo, None, a.pdb), 'ipmap': HopLocator(None, ipmap, None)}
    for k in ('fac', 'ix_ip', 'ix_pfx', 'ix_loc'):    # same PeeringDB facts for both label sources
        setattr(locs['ipmap'], k, getattr(locs['ipinfo'], k))
    pairs = {(a.show[i].upper(), a.show[i + 1].upper()) for i in range(0, len(a.show) - 1, 2)}
    shown = collections.Counter()
    st = {n: collections.Counter() for n in locs}
    out = gzip.open(D + '/paths_audited.jsonl.gz.tmp', 'wt')
    for i, line in enumerate(gzip.open(D + '/paths.jsonl.gz', 'rt')):
        if i % a.every:
            continue
        if a.max_paths and st['ipinfo']['paths'] >= a.max_paths:
            break
        p = json.loads(line)
        s, d = anchors.get(p['src']), anchors.get(p['dst'])
        if not s or not d:
            continue
        sp, dp = s['geometry']['coordinates'][::-1], d['geometry']['coordinates'][::-1]
        hops = [h and {'ip': h['ip'], 'rtt': h['rtt'], 'as': h.get('as')} for h in p['hops']]
        for n, loc in locs.items():
            au = audit_path(sp, hops, loc, dp, p['rtt'])
            c = st[n]; c['paths'] += 1
            for r in au:
                if r is None or r['status'] == 'private':
                    continue
                c['hops'] += 1; c[r['status']] += 1; c['off_footprint'] += r['off_footprint']
                c['ixp'] += r['ixp'] is not None
                if r['hint']:
                    c['hint_' + r['hint']['how'] + ('_list' if 'candidates' in r['hint'] else '')] += 1
            c['paths_with_violation'] += any(r and r['status'] == 'rtt_violation' for r in au)
            if n == 'ipinfo':
                out.write(json.dumps({'src': p['src'], 'dst': p['dst'], 'rtt': p['rtt'], 'hops': au}) + '\n')
                key = (s['country'], d['country'])
                if key in pairs and shown[key] < a.show_max:
                    shown[key] += 1; _fmt_path(p, au, anchors)
    out.close(); os.replace(D + '/paths_audited.jsonl.gz.tmp', D + '/paths_audited.jsonl.gz')
    print()
    for n, c in st.items():
        h = max(c['hops'], 1)
        print('%-6s paths %d, public hops %d: labelled %.1f%%, RTT-consistent %.1f%% of labelled, '
              'violations %.1f%% (in %.1f%% of paths), off-footprint %.1f%%, on an IXP %.1f%%' % (
                  n, c['paths'], c['hops'], 100 * (h - c['unlabelled']) / h,
                  100 * c['kept'] / max(c['kept'] + c['rtt_violation'], 1), 100 * c['rtt_violation'] / h,
                  100 * c['paths_with_violation'] / max(c['paths'], 1), 100 * c['off_footprint'] / h, 100 * c['ixp'] / h))
        print('       hints: ' + ', '.join('%s %d' % (k[5:], v) for k, v in sorted(c.items()) if k.startswith('hint_')))


if __name__ == '__main__':
    main()
