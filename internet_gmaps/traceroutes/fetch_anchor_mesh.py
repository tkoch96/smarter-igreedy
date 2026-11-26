"""Download the free RIPE Atlas anchor-mesh traceroutes (no credits, no API key).

For every active anchor that is a target in our dense ping matrix, fetch the latest
IPv4 traceroute from every other anchor (one HTTP call per target). Also fetches the
reference tables used to map hops to networks and places:
  - RIPE IPmap daily geolocation dump (hop IP -> city)
  - RIS whois dump (prefix -> origin AS)
Resumable: files already on disk are skipped.

usage: python fetch_anchor_mesh.py OUT_DIR [--mesh MESH_NPZ | --db STATE_SQLITE] [--all-targets]
"""
import sys, os, json, gzip, time, re, argparse
from concurrent.futures import ThreadPoolExecutor
import urllib.request
import numpy as np

API = 'https://atlas.ripe.net/api/v2'
UA = {'User-Agent': 'traceroute-research-client'}


def get(url, tries=5):
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120) as r:
                return r.read()
        except Exception as e:
            if k == tries - 1:
                raise
            time.sleep(3 * (k + 1))


def paged(url):
    out = []
    while url:
        j = json.loads(get(url))
        out += j['results']
        url = j.get('next')
    return out


def cached_json(path, fn):
    if os.path.exists(path):
        return json.load(open(path))
    v = fn()
    json.dump(v, open(path + '.tmp', 'w'))
    os.replace(path + '.tmp', path)
    return v


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('out')
    ap.add_argument('--mesh', default=os.path.expanduser('~/exp_noise/mesh.npz'))
    ap.add_argument('--db', default=os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'mesh_campaign', 'data', 'state.sqlite'))
    ap.add_argument('--all-targets', action='store_true')
    a = ap.parse_args()
    os.makedirs(a.out + '/latest', exist_ok=True)
    anchors = cached_json(a.out + '/anchors.json', lambda: paged(API + '/anchors/?page_size=500'))
    ams = cached_json(a.out + '/anchor_measurements.json',
                      lambda: paged(API + '/anchor-measurements/?page_size=500'))
    by_id = {x['id']: x for x in anchors}
    if os.path.exists(a.mesh):
        D = set(int(x) for x in np.load(a.mesh)['D'])
    else:                       # fall back to the campaign DB: destinations with >= 3000 sources
        import sqlite3
        db = sqlite3.connect('file:%s?mode=ro' % a.db, uri=True)
        D = set(r[0] for r in db.execute(
            "SELECT dst FROM pairs WHERE status='ok' GROUP BY dst HAVING COUNT(*) >= 3000"))
    todo = []
    for m in ams:
        if not (m['type'] == 'traceroute' and m['is_mesh'] and m['is_active']):
            continue
        anc = by_id.get(int(m['target'].rstrip('/').split('/')[-1]))
        if anc is None or anc['is_disabled']:
            continue
        if not a.all_targets and anc['probe'] not in D:
            continue
        todo.append((int(m['measurement'].rstrip('/').split('/')[-1]), anc['probe']))
    print('anchors %d, mesh traceroute measurements to fetch %d' % (len(anchors), len(todo)), flush=True)

    def one(t):
        msm, prb = t
        p = '%s/latest/%d_%d.json.gz' % (a.out, prb, msm)
        if os.path.exists(p):
            return 0
        b = get('%s/measurements/%d/latest/?format=json' % (API, msm))
        with gzip.open(p + '.tmp', 'wb') as f:
            f.write(b)
        os.replace(p + '.tmp', p)
        return len(b)
    t0 = time.time(); n = 0
    with ThreadPoolExecutor(6) as ex:
        for i, nb in enumerate(ex.map(one, todo)):
            n += nb
            if i % 50 == 0:
                print('%d/%d  %.0f MB  %.0fs' % (i, len(todo), n / 1e6, time.time() - t0), flush=True)

    # reference tables
    p = a.out + '/riswhoisdump.IPv4.gz'
    if not os.path.exists(p):
        open(p, 'wb').write(get('https://www.ris.ripe.net/dumps/riswhoisdump.IPv4.gz'))
    if not [f for f in os.listdir(a.out) if f.startswith('geolocations_')]:
        idx = get('https://ftp.ripe.net/ripe/ipmap/').decode()
        name = sorted(re.findall(r'geolocations_\d{4}-\d\d-\d\d\.csv\.bz2', idx))[-1]
        open(a.out + '/' + name, 'wb').write(get('https://ftp.ripe.net/ripe/ipmap/' + name))
    print('done', flush=True)


if __name__ == '__main__':
    main()
