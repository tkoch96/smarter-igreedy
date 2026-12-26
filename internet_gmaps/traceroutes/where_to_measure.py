"""Where would new anchors teach the sink-tree model most?  One row per country, from results that already exist.

usage: python where_to_measure.py --base BASE.pkl --mlab MLAB_DIR --anchors-json ANCHORS.json --out DIR --key KEY
KEY: finished `eval_extra_paths.py anchors` and `mlab` runs in DIR; only arm A (the model without M-Lab) is read.
  err_new_src / err_new_dst   median |error| in ms when the country's anchor is the held-out source / destination
  rel_err                     the same relative to the measured delay, both sides together (median)
  transfer                    extendability.py: how alike the routes of two sources in the country are
  mlab_networks               client networks there with M-Lab paths: a rough stand-in for how many networks there are to learn
  missed                      M-Lab paths to it that detour and whose detour country the model does not name
"""
import argparse
import collections
import csv
import os

import numpy as np

import eval_extra_paths as E
from rules_vs_model import write_csv

C = collections.Counter


def main():
    ap = argparse.ArgumentParser()
    for x in ('base', 'mlab', 'anchors-json', 'out', 'key'):
        ap.add_argument('--' + x, required=True)
    a = ap.parse_args(); B = E.load_base(a.base); P, info = E.extend(B, a.mlab, km=E.KM, drop_ips=E.anchor_ips(a.anchors_json)); _, phys = E.usable(P)
    cc = np.array(E.place_countries(P.meta['places'])); scc, dcc = cc[P.node_place[P.src_node[P.src]]], cc[P.node_place[P.dst_node[P.dst]]]; sp, dp = E._probes(P); base = np.zeros(len(P), bool); base[:len(B)] = True
    pool = base & phys & (sp > 0); probes, nets = collections.defaultdict(set), collections.defaultdict(set)
    for side, c, node in ((sp, scc, P.src_node[P.src]), (dp, dcc, P.dst_node[P.dst])):
        for i in np.unique(np.stack([side[pool], node[pool]], 1), axis=0, return_index=True)[1]:
            j = np.flatnonzero(pool)[i]; probes[c[j]].add(int(side[j])); nets[c[j]].add(int(P.node_as[node[j]]))
    D = [np.load(os.path.join(a.out, 'anchors_anchor_%d_A_%s.npz' % (f, a.key))) for f in range(5)]; e, r = {}, {}
    for k, c in (('new_src', scc), ('new_dst', dcc)):
        I = np.concatenate([d[k] for d in D]); x = np.abs(np.concatenate([d[k + '_rtt'] for d in D]) - P.rtt[I]); print(k, 'pairs', len(I), 'median error %.2f' % np.median(x))
        e[k] = {q: x[c[I] == q] for q in np.unique(c[I])}; r[k] = {q: (x / P.rtt[I])[c[I] == q] for q in np.unique(c[I])}
    real = np.flatnonzero(info['mlab'] & phys); d = np.load(os.path.join(a.out, 'mlab_all_A_%s.npz' % a.key)); pl, o = P.node_place[d['nodes']], d['off']; got = {int(i): E.detour_country(pl[o[j]:o[j + 1]], np.inf, P.F, cc) for j, i in enumerate(d['idx'])}
    mn, det, miss, tr = collections.defaultdict(set), C(), C(), C()
    for i in real:
        q = dcc[i]; mn[q].add(info['client_as'][i]); tr[q] += 1; t = E.detour_country(P.node_place[P.path_nodes(i)], P.rtt[i], P.F, cc)
        if t:
            det[q] += 1; miss[q] += got[int(i)] != t
    T = {x['cc1']: x for x in csv.DictReader(open(os.path.join(a.out, 'extendability_countries.csv'))) if x['cc1'] == x['cc2']}; med = lambda v: round(float(np.median(v)), 1) if v is not None and len(v) >= 50 else ''
    rows = []
    for q in sorted(set(probes) | set(mn)):
        rel = [x for k in r for x in r[k].get(q, [])]
        rows.append(dict(country=q, anchors=len(probes[q]), anchor_networks=len(nets[q]), err_new_src=med(e['new_src'].get(q)), err_new_dst=med(e['new_dst'].get(q)), rel_err=round(float(np.median(rel)), 3) if len(rel) >= 50 else '',
                         transfer=T[q]['transfer'] if q in T else '', transfer_sources=T[q]['sources'] if q in T else '', mlab_networks=len(mn[q]), mlab_paths=tr[q], detours=det[q], missed=miss[q]))
    assert sum(x['detours'] for x in rows) == sum(det.values()) and sum(x['mlab_paths'] for x in rows) == len(real)
    write_csv(os.path.join(a.out, 'where_to_measure.csv'), rows); print('%d countries, %d without an anchor; detours missed %d of %d' % (len(rows), sum(x['anchors'] == 0 for x in rows), sum(miss.values()), sum(det.values())))
    line = lambda x: print('  %(country)s anchors %(anchors)3d in %(anchor_networks)3d nets | new source %(err_new_src)5s ms, new destination %(err_new_dst)5s ms, relative %(rel_err)5s | transfer %(transfer)5s (%(transfer_sources)s) | M-Lab %(mlab_networks)3d nets %(mlab_paths)4d paths, detours %(detours)3d, missed %(missed)3d' % x)
    from scipy.stats import spearmanr
    z = [x for x in rows if x['rel_err'] != '']
    for k in ('anchor_networks', 'transfer'):
        y = [x for x in z if x[k] != '' and (k != 'transfer' or int(x['transfer_sources']) >= 3)]; print('over %d countries, relative error against %-16s rank correlation %+.2f (p %.3f)' % (len(y), k, *spearmanr([x['rel_err'] for x in y], [float(x[k]) for x in y])))
    y = [x for x in z if x['transfer'] != '' and int(x['transfer_sources']) >= 3]
    for title, X in (('no anchor, by M-Lab client networks', sorted((x for x in rows if not x['anchors']), key=lambda x: -x['mlab_networks'])[:20]),
                     ('1-4 anchor networks, by relative error', sorted((x for x in z if x['anchor_networks'] < 5), key=lambda x: -x['rel_err'])[:25]),
                     ('5+ anchor networks, by relative error', sorted((x for x in z if x['anchor_networks'] >= 5), key=lambda x: -x['rel_err'])[:25]),
                     ('5+ anchor networks, lowest', sorted((x for x in z if x['anchor_networks'] >= 5), key=lambda x: x['rel_err'])[:6]), ('most missed M-Lab detours', sorted(rows, key=lambda x: -x['missed'])[:25])):
        print('\n' + title)
        for x in X:
            line(x)


if __name__ == '__main__':
    main()
