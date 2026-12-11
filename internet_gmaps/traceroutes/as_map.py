"""Which autonomous system (AS) does a traceroute hop belong to?  Better data than one routing-table dump.

Sources, in the order they are trusted for one address (data in DATA_DIR/asdata, all public; see fetch notes below):

  ixp-member  PeeringDB `netixlan`: the address is a member's interface on an Internet exchange LAN -> that member's
              AS, and the exchange (id, name, city).  This is the far-side member's router, so the step into it is
              the peering (previous AS <-> member AS at that exchange).
  ixp-lan     PeeringDB `ixpfx`: inside an exchange's LAN prefix but no member registered for the address -> the
              exchange is known, the AS is not (it is NOT whoever announces the LAN prefix in BGP).
  bgp         longest-prefix match in CAIDA's RouteViews prefix-to-AS file (falls back to the RIPE RIS dump the
              pipeline used before).
  rir         the registry (RIR) that delegated the block lists exactly one AS for the same organisation
              (address space that is allocated but not announced).
  -           private / reserved / carrier-grade NAT space, or nothing matched: unknown on its own.

`fill_path` then uses the path: an unknown hop between two hops of the same AS is that AS; unknown hops before the
first known AS belong to the source's AS; an unregistered exchange-LAN hop takes the AS of the hop after it.  What is
still unknown stays unknown and is kept apart per address downstream (never one shared "unknown" node per city).

bdrmapIT (router-level ownership inference) was considered and left for later (Tom, 2026-12-05: lower-hanging fruit
first).  Known limit of this module: at an AS border the link is numbered from one side's space, so the first
router of the next AS can carry the previous AS's address.

Data (2026-12-05), from https://publicdata.caida.org/datasets/ (CAIDA acceptable-use: cite) and the RIRs:
  routing/routeviews-prefix2as/YYYY/MM/routeviews-rv2-*.pfx2as.gz      peeringdb/YYYY/MM/peeringdb_2_dump_*.json
  delegated-{ripencc,arin,apnic,lacnic,afrinic}-extended-latest
"""
import bisect
import collections
import glob
import gzip
import ipaddress
import json
import os


def ip2int(s):
    a, b, c, d = s.split('.')
    return (int(a) << 24) | (int(b) << 16) | (int(c) << 8) | int(d)


def is_public(ip):
    try:
        return ipaddress.ip_address(ip).is_global and not ip.startswith('100.')
    except ValueError:
        return False


class AsMapper:
    def __init__(self, data_dir, ris=None):
        d = os.path.join(data_dir, 'asdata')
        self.ris = ris                                  # optional fallback table from map_hops.load_ris
        self.pfx = collections.defaultdict(dict)        # prefix length -> {network int: AS}
        for fn in sorted(glob.glob(d + '/routeviews-rv2-*.pfx2as.gz'))[-1:]:
            for line in gzip.open(fn, 'rt'):
                net, ln, asn = line.split()
                self.pfx[int(ln)][ip2int(net)] = asn.split('_')[0].split(',')[0]
        self.lens = sorted(self.pfx, reverse=True)
        # PeeringDB: member interface addresses and exchange LAN prefixes
        self.member, self.lan, self.ix, self.ix_loc = {}, collections.defaultdict(dict), {}, {}
        for fn in sorted(glob.glob(d + '/peeringdb_2_dump_*.json'))[-1:]:
            pdb = json.load(open(fn))
            self.ix = {x['id']: (x['name'], x.get('city') or '', x.get('country') or '') for x in pdb['ix']['data']}
            ixlan = {x['id']: x['ix_id'] for x in pdb['ixlan']['data']}
            fac = {x['id']: (x.get('latitude'), x.get('longitude')) for x in pdb['fac']['data']}
            pts = collections.defaultdict(list)
            for x in pdb['ixfac']['data']:
                la, lo = fac.get(x['fac_id'], (None, None))
                if la is not None and lo is not None:
                    pts[x['ix_id']].append((float(la), float(lo)))
            self.ix_loc = {}                            # exchange -> (lat, lon) when all its facilities are in one metro
            for i, q in pts.items():
                la = sum(a for a, _ in q) / len(q); lo = sum(b for _, b in q) / len(q)
                if all(abs(a - la) < 0.5 and abs(b - lo) < 0.7 for a, b in q):
                    self.ix_loc[i] = (la, lo)
            for x in pdb['netixlan']['data']:
                if x.get('ipaddr4') and x.get('operational', True):
                    self.member[x['ipaddr4']] = (str(x['asn']), x['ix_id'])
            for x in pdb['ixpfx']['data']:
                if x['protocol'] == 'IPv4' and x['ixlan_id'] in ixlan:
                    net = ipaddress.ip_network(x['prefix'], strict=False)
                    self.lan[net.prefixlen][int(net.network_address)] = ixlan[x['ixlan_id']]
        self.lan_lens = sorted(self.lan, reverse=True)
        # registries: blocks whose organisation holds exactly one AS
        starts, ends, asns = [], [], []
        for fn in glob.glob(d + '/delegated-*-extended-latest'):
            org_as, blocks = collections.defaultdict(set), []
            for line in open(fn, errors='ignore'):
                p = line.strip().split('|')
                if len(p) < 8 or p[6] not in ('allocated', 'assigned'):
                    continue
                if p[2] == 'asn':
                    for k in range(int(p[4])):
                        org_as[p[7]].add(str(int(p[3]) + k))
                elif p[2] == 'ipv4':
                    blocks.append((ip2int(p[3]), int(p[4]), p[7]))
            for start, n, org in blocks:
                if len(org_as.get(org, ())) == 1:
                    starts.append(start); ends.append(start + n); asns.append(next(iter(org_as[org])))
        order = sorted(range(len(starts)), key=starts.__getitem__)
        self.r_start = [starts[i] for i in order]; self.r_end = [ends[i] for i in order]; self.r_as = [asns[i] for i in order]
        self.cache = {}

    def lookup(self, ip):
        """-> (AS or None, how, exchange id or None);  how in 'ixp-member', 'ixp-lan', 'bgp', 'rir', 'private', 'none'."""
        v = self.cache.get(ip)
        if v is None:
            v = self.cache[ip] = self._lookup(ip)
        return v

    def _lookup(self, ip):
        if not is_public(ip):
            return None, 'private', None
        m = self.member.get(ip)
        if m:
            return m[0], 'ixp-member', m[1]
        x = ip2int(ip)
        for ln in self.lan_lens:
            ixid = self.lan[ln].get(x & (0xFFFFFFFF << (32 - ln)) & 0xFFFFFFFF)
            if ixid is not None:
                return None, 'ixp-lan', ixid
        for ln in self.lens:
            a = self.pfx[ln].get(x & (0xFFFFFFFF << (32 - ln)) & 0xFFFFFFFF)
            if a is not None:
                return a, 'bgp', None
        if self.ris is not None:
            for ln in sorted(self.ris, reverse=True):
                a = self.ris[ln].get(x & (0xFFFFFFFF << (32 - ln)) & 0xFFFFFFFF)
                if a is not None:
                    return a, 'bgp', None
        j = bisect.bisect_right(self.r_start, x) - 1
        if j >= 0 and x < self.r_end[j]:
            return self.r_as[j], 'rir', None
        return None, 'none', None


def fill_path(hops, src_as=None):
    """Give unknown-AS hops the AS their neighbours on the path imply (in place; sets h['as'], h['as_how'] = 'ctx').
    hops: list of dicts (or None for no reply) with 'as' and 'as_how'.  Returns the number filled.
      - exchange-LAN hop with no registered member: the AS of the next known hop (the receiving member's router);
      - the known hops either side are the same AS: that AS (the path starts in the source's AS);
      - a private-address hop while every known hop so far is the source's AS: the source's AS;
      - otherwise unknown (a border lies somewhere in the gap)."""
    src_as = str(src_as) if src_as else None
    idx = [i for i, h in enumerate(hops) if h is not None]
    known = [(i, hops[i]['as']) for i in idx if hops[i]['as'] is not None]
    filled = 0
    for i in idx:
        h = hops[i]
        if h['as'] is not None:
            continue
        prior = [a for j, a in known if j < i]
        before = prior[-1] if prior else src_as
        after = next((a for j, a in known if j > i), None)
        if h['as_how'] == 'ixp-lan':
            new = after
        elif before is not None and before == after:
            new = before
        elif h['as_how'] == 'private' and src_as and all(a == src_as for a in prior):
            new = src_as
        else:
            new = None
        if new is not None:
            h['as'] = new; h['as_how'] = 'ctx'; filled += 1
    return filled
