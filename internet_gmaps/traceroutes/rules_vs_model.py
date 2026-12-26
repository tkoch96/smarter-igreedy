"""The M-Lab detour rules by carrier, and which of them the sink-tree model already predicts.

usage: python rules_vs_model.py --detours detours_by_network.json --out DIR [--base BASE.pkl --mlab MLAB_DIR --anchors-json ANCHORS.json --key KEY]
A rule: client network x server network x server country x client country with >= 5 traces and >= 50% detouring on
every day (detour_days.py output). It is named by its carrier, the network of the out-of-the-way router; the cities are
listed with their shares and may change from day to day (one path can cross two of them), 'holds' says what did not.
Part 2, only with --base, uses the cached predictions of `eval_extra_paths.py mlab` (KEY), all on held-out paths, one day: per country
pair, how often the model names the real detour's country. A = model without M-Lab; Bn = with M-Lab, client network held
out; Bs = with M-Lab, server city held out.
"""
import argparse
import collections
import csv
import json
import os

import numpy as np

import eval_extra_paths as E

C = collections.Counter


def _cities(counts):
    n = sum(counts.values())
    return '; '.join('%s %s %.0f%%' % (*k, 100 * c / n) for k, c in counts.most_common())


def rules(J):
    """Every route that mostly detours on every day, named by its commonest carrier (the network of the hub router).
    same_*: the overall commonest city / country / carrier has at least half of the detours and is the commonest on each day. holds: the names of those."""
    out = []; name = lambda x: J['carrier_names'].get(str(x)) or ('AS%s' % x if x else 'unknown')
    for n in J['networks']:
        for r in n['routes']:
            pd = r['per_day']
            if len(pd) < len(J['days']) or not r['by_carrier'] or any(t < J['min_traces'] or d < .5 * t for t, d in pd.values()):
                continue
            use = {'city': C(), 'country': C(), 'carrier': C()}; day = {(k, d): C() for k in use for d in J['days']}; top = r['by_carrier'][0]
            for h in r['by_carrier']:
                for city, cc, per in h['cities']:
                    for d, c in per.items():
                        for k, v in (('city', (city, cc)), ('country', cc), ('carrier', h['carrier'])):
                            use[k][v] += c; day[k, d][v] += c
            same = {k: 2 * u.most_common(1)[0][1] >= sum(u.values()) and all(day[k, d][u.most_common(1)[0][0]] == max(day[k, d].values()) for d in J['days'])
                    for k, u in use.items()}
            same['carrier'] &= top['carrier'] is not None
            det = sum(use['carrier'].values()); mine = C({(c, cc): sum(per.values()) for c, cc, per in top['cities']})
            out.append(dict(client_as=n['asn'], client=n['name'], server_as=r['server_as'], server=name(r['server_as']), src_cc=r['src_cc'], dst_cc=r['dst_cc'],
                            carrier=top['carrier'], carrier_name=name(top['carrier']), carrier_share=round(top['traces'] / det, 3), cities=_cities(mine),
                            other_carriers='; '.join('%s %.0f%%' % (name(h['carrier']), 100 * h['traces'] / det) for h in r['by_carrier'][1:]),
                            holds='+'.join(k for k in same if same[k]) or 'nothing', **{'same_' + k: v for k, v in same.items()},
                            carrier_is_server=top['carrier'] == r['server_as'], carrier_is_client=top['carrier'] == n['asn'], traces=r['traces'], detours=det,
                            sites=len(r['sites']), detour_share=r['detour_share'], med_rtt=r['med_rtt'], fiber_model=r['med_model'], extra_ms=top['extra_ms'],
                            _cities=mine))
    return sorted(out, key=lambda r: -r['traces'])


def families(R):
    """The rules of one carrier between the same two countries, pooled."""
    g = collections.defaultdict(list)
    for r in R:
        g[r['carrier'], r['src_cc'], r['dst_cc']].append(r)
    out = [dict(carrier=k[0], carrier_name=v[0]['carrier_name'], src_cc=k[1], dst_cc=k[2], rules=len(v), clients=len({r['client_as'] for r in v}),
                servers=len({r['server_as'] for r in v}), traces=sum(r['traces'] for r in v), cities=_cities(sum((r['_cities'] for r in v), C())),
                med_rtt=round(float(np.median([r['med_rtt'] for r in v])), 1), extra_ms=round(float(np.median([r['extra_ms'] for r in v])), 1)) for k, v in g.items()]
    return sorted(out, key=lambda f: (-f['rules'], -f['traces']))


def write_csv(fn, rows):
    with open(fn, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=[k for k in rows[0] if k[0] != '_'], extrasaction='ignore'); w.writeheader(); w.writerows(rows)


def main():
    ap = argparse.ArgumentParser()
    for x in ('detours', 'out'):
        ap.add_argument('--' + x, required=True)
    for x in ('base', 'mlab', 'anchors-json', 'key'):
        ap.add_argument('--' + x)
    a = ap.parse_args()
    R = rules(json.load(open(a.detours))); G = families(R); N = len(R)
    write_csv(os.path.join(a.out, 'rules_by_carrier.csv'), R); write_csv(os.path.join(a.out, 'rules_by_carrier_families.csv'), G)
    print('%d rules, %d traces, %d client networks, %d server networks, %d country pairs, %d carriers, %d carrier families' % (
        N, sum(r['traces'] for r in R), len({r['client_as'] for r in R}), len({r['server_as'] for r in R}), len({(r['src_cc'], r['dst_cc']) for r in R}),
        len({r['carrier'] for r in R}), len(G)))
    print('same on every day: city %d, country %d, carrier %d; all of it %s' % (*(sum(r['same_' + k] for r in R) for k in ('city', 'country', 'carrier')), dict(C(r['holds'] for r in R))))
    print('one carrier takes all of the detours in %d, >= 90%% in %d, < 50%% in %d; carrier unknown in %d' % (
        sum(r['carrier_share'] == 1 for r in R), sum(r['carrier_share'] >= .9 for r in R), sum(r['carrier_share'] < .5 for r in R), sum(r['carrier'] is None for r in R)))
    print('from one M-Lab site only: %d; carrier is the server network %d, the client network %d, a third network %d' % (
        sum(r['sites'] == 1 for r in R), sum(r['carrier_is_server'] for r in R), sum(r['carrier_is_client'] and not r['carrier_is_server'] for r in R),
        sum(not r['carrier_is_server'] and not r['carrier_is_client'] for r in R)))
    print('carriers', C('AS%s %s' % (r['carrier'], r['carrier_name']) for r in R).most_common(15))
    print('\ncarrier families: rules, traces, median rtt, cities')
    for f in G:
        print('  %-28s %s>%s %3d rules %5d traces %4.0f ms  %s' % (f['carrier_name'][:28], f['src_cc'], f['dst_cc'], f['rules'], f['traces'], f['med_rtt'], f['cities'][:110]))
    print('\nrules whose city changes from day to day')
    for r in R:
        if not r['same_city']:
            print('  %s>%s AS%s %s: %s %.0f%% (%s)  others: %s  holds: %s' % (r['src_cc'], r['dst_cc'], r['client_as'], r['client'][:24], r['carrier_name'][:24], 100 * r['carrier_share'], r['cities'][:80], r['other_carriers'][:60] or '-', r['holds']))
    if not a.base:
        return

    B = E.load_base(a.base); P, info = E.extend(B, a.mlab, km=E.KM, drop_ips=E.anchor_ips(a.anchors_json)); _, phys = E.usable(P)
    cc = E.place_countries(P.meta['places']); real = np.flatnonzero(info['mlab'] & phys)
    true = {int(i): E.detour_country(P.node_place[P.path_nodes(i)], P.rtt[i], P.F, cc) for i in real}

    def load(parts):
        got = {}
        for p in parts:
            d = np.load(os.path.join(a.out, 'mlab_%s_%s.npz' % (p, a.key))); pl = P.node_place[d['nodes']]; o = d['off']
            got.update((int(i), E.detour_country(pl[o[j]:o[j + 1]], np.inf, P.F, cc)) for j, i in enumerate(d['idx']))
        return got
    M = dict(A=load(['all_A']), Bn=load(['network_%d_B' % f for f in range(5)]), Bs=load(['site_%d_B' % f for f in range(5)]))
    pair = lambda i: (cc[P.node_place[P.src_node[P.src[i]]]], cc[P.node_place[P.dst_node[P.dst[i]]]])
    g = collections.defaultdict(list)
    for i in real:
        g[pair(i)].append(int(i))
    rows = []
    for k, ix in g.items():
        det = [i for i in ix if true[i]]
        if len(det) < 5 or len(det) < .5 * len(ix):
            continue
        hub, nh = C(true[i] for i in det).most_common(1)[0]
        rows.append(dict(src_cc=k[0], dst_cc=k[1], via=hub, paths=len(ix), detours=len(det), via_share=round(nh / len(ix), 2),
                         **{m: round(np.mean([M[m][i] == true[i] for i in det]), 2) for m in M}))
    rows.sort(key=lambda r: -r['detours'])
    with open(os.path.join(a.out, 'country_rules_vs_model.csv'), 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
    nd = sum(r['detours'] for r in rows)
    print('\n%d country pairs that mostly detour (>=5 detours), %d of %d real detours' % (len(rows), nd, sum(t is not None for t in true.values())))
    for m in M:
        print('  %s: right country for %.0f%% of their detours; >=50%% right in %d pairs; never right in %d' % (
            m, 100 * sum(r[m] * r['detours'] for r in rows) / nd, sum(r[m] >= .5 for r in rows), sum(r[m] == 0 for r in rows)))
    for r in rows[:30]:
        print('  %(src_cc)s>%(dst_cc)s via %(via)s  paths %(paths)4d detours %(detours)4d  via share %(via_share).2f | right: A %(A).2f  Bn %(Bn).2f  Bs %(Bs).2f' % r)


if __name__ == '__main__':
    main()
