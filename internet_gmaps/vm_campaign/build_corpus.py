"""Every public IPv4 address seen in the geolocation corpus -> run1/corpus_addrs.txt and run1/corpus24.cidr.
Needs scratch copies of the workstation's campaign addresses (see PILOT.md); pass their directory as argv[1]."""
import json, gzip, pickle, ipaddress, glob, sys
S = sys.argv[1].rstrip('/') + '/'; R = '/Users/tomkoch/Documents/smarter-igreedy/'
ips = {}
def add(k, ip):
    try:
        a = ipaddress.ip_address(str(ip).split('/')[0])
        if a.version == 4 and a.is_global: ips.setdefault(str(a), k)
    except ValueError: pass
def walk(k, o):
    if isinstance(o, dict):
        for kk, v in o.items():
            if isinstance(v, str) and ('ip' in kk or 'address_v4' in kk): add(k, v)
            else: walk(k, v)
    elif isinstance(o, list):
        for v in o: walk(k, v)
for l in open(S+'ws_ips.txt'): add('campaign_dst', l.strip())
walk('probe', json.load(open(S+'probe_inventory_ws.json')))
walk('probe', json.load(open(R+'internet_gmaps/mesh_campaign/data/probe_inventory.json')))
walk('anchor', json.load(open(R+'internet_gmaps/traceroutes/data/anchors.json')))
walk('probe_old', json.load(open(R+'data/probe_data/parsed_dumps/probes_20260224_parsed.json')))
for l in gzip.open(R+'internet_gmaps/traceroutes/data/paths.jsonl.gz', 'rt'):
    for h in json.loads(l)['hops']:
        if h: add('mesh_hop', h['ip'])
for f in glob.glob(R+'internet_gmaps/traceroutes/data/latest/*.json.gz'):
    try: js = json.load(gzip.open(f, 'rt'))
    except Exception: continue
    for m in js:
        add('mesh_hop', m.get('from', '')); add('mesh_hop', m.get('dst_addr', ''))
        for h in m.get('result', []):
            for r in h.get('result', []):
                if 'from' in r: add('mesh_hop', r['from'])
V = R+'internet_gmaps/vm_campaign/results/'
for f in glob.glob(V+'*/tr_scamper_*.json')+[V+'us-east-1/sc100k.json.gz']:
    for l in (gzip.open if f.endswith('gz') else open)(f, 'rt'):
        j = json.loads(l)
        if j.get('type') == 'trace':
            for h in j.get('hops', []):
                if h['addr'] != j['dst']: add('pilot_hop', h['addr'])
blocks = sorted({a.rsplit('.', 1)[0] for a in ips}, key=lambda b: tuple(map(int, b.split('.'))))
open('run1/corpus_addrs.txt', 'w').write(''.join(f'{a}\t{k}\n' for a, k in ips.items()))
open('run1/corpus24.cidr', 'w').write(''.join(b+'.0/24\n' for b in blocks))
print('addresses', len(ips), 'blocks', len(blocks))
