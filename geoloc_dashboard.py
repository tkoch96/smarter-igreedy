"""Run dashboard: one self-contained HTML page for looking at a comparison run
target by target — where each estimate is, which measurements put it there,
which probes each strategy pinged and why, and what it left on the table.

Invoked through the one analysis path:

    GEOLOC_WORLD=cache/world_<shape><tag>.pkl python assess_geolocators.py \\
        --report dashboard --run any=cache/geolocator_run_<shape><tag>.pkl \\
        [--report-dir figures]

Writes <report-dir>/dashboard_<shape><tag>.html (page template:
dashboard_template.html, data injected as one JSON blob).  Needs a run made
after 2026-11-26: arms record `ping_order` (and `ping_log` / `utility_tracking`
where they can say why).
"""
import base64
import json
import os
import pickle

import numpy as np

from utils import get_distance

HERE = os.path.dirname(os.path.abspath(__file__))
TEMPLATE = os.path.join(HERE, 'dashboard_template.html')
MAX_CANDS = 40          # nearest available probes kept per target (by true distance)


def _land_mask_b64(step=0.5):
	"""Land/sea bitmask on a `step`-degree grid, row 0 = north, packed bits."""
	try:
		from global_land_mask import globe
	except ImportError:
		return None
	la = np.arange(90 - step / 2, -90, -step)
	lo = np.arange(-180 + step / 2, 180, step)
	LO, LA = np.meshgrid(lo, la)
	m = globe.is_land(LA, LO)
	return {'w': int(m.shape[1]), 'h': int(m.shape[0]),
	        'bits': base64.b64encode(np.packbits(m.astype(np.uint8))).decode()}


def _country_by_ip():
	fn = os.path.join(HERE, 'internet_gmaps', 'mesh_campaign', 'data', 'probe_inventory.json')
	try:
		return {p['ip']: p.get('cc') or '' for p in json.load(open(fn))['probes']}
	except (OSError, KeyError, ValueError):
		return {}


def _r(x, n=2):
	return None if x is None else round(float(x), n)


def build_payload(run, world):
	td = world['target_data'] if 'target_data' in world else world
	A, M, PM = td['address_to_loc'], td['loc_loc_meas'], td.get('prior_meas', {})
	srcs_of = {}
	for s, dsts in M.items():
		if s in A:
			for t, r in dsts.items():
				if r and t in A:
					srcs_of.setdefault(t, []).append((get_distance(A[s], A[t]), s, min(r)))
	targets = sorted(srcs_of)
	tix = {t: i for i, t in enumerate(targets)}
	cc = _country_by_ip()

	nodes, nix = [], {}

	def node(k):
		if k not in nix:
			nix[k] = len(nodes)
			nodes.append([k, _r(A[k][0], 3), _r(A[k][1], 3), 1 if k.startswith('vm:') else 0])
		return nix[k]

	tgt = []
	for t in targets:
		lst = sorted(srcs_of[t])
		prior = sorted((min(d[t]), vm) for vm, d in PM.items() if t in d and vm in A)
		tgt.append({
			'id': t, 'lat': _r(A[t][0], 3), 'lon': _r(A[t][1], 3), 'cc': cc.get(t, ''),
			'n_avail': len(lst), 'floor': _r(lst[0][0], 1),
			'cands': [[node(s), _r(r), _r(d, 1)] for d, s, r in lst[:MAX_CANDS]],
			'prior': [[node(vm), _r(r)] for r, vm in prior],
		})

	budgets = list(run['budgets'])
	arms = {}
	for name, pd in run['plot_data'].items():
		if 'ping_order' not in pd:
			continue
		bs = pd['budgets']
		err = [[_r(pd['per_target'][b].get(t), 1) for t in targets] for b in bs]
		est = [[([_r(pd['estimates'][b][t][0], 3), _r(pd['estimates'][b][t][1], 3)]
		         if t in pd.get('estimates', {}).get(b, {}) else None) for t in targets] for b in bs]
		ut = pd.get('utility_tracking') or []
		pl = pd.get('ping_log') or []
		pings = []
		for i, (s, t) in enumerate(pd['ping_order']):
			if t not in tix or s not in A or t not in M.get(s, {}):
				continue
			row = [node(s), tix[t], _r(min(M[s][t])), i]
			why = None
			if i < len(ut):
				u = ut[i]
				eb = u.get('est_before')
				why = {'k': 'explore' if u.get('explore') else 'auction',
				       'exp': _r(u.get('expected_util'), 0), 'act': _r(u.get('actual_util'), 0),
				       'pred': _r(u.get('model_pred_rtt', u.get('predicted_rtt')), 1),
				       'eb': [_r(eb[0], 2), _r(eb[1], 2)] if eb else None,
				       'sig': _r(u.get('sigma_dst'), 1)}
			elif i < len(pl):
				u = pl[i]
				why = {'k': 'walk', 'anchor': node(u['anchor']) if u.get('anchor') in A else None,
				       'best': _r(u.get('best_rtt_before')), 'moved': bool(u.get('moved'))}
			row.append(why)
			pings.append(row)
		mp = pd.get('model_params') or {}
		arms[name] = {
			'budgets': list(bs), 'err': err, 'est': est, 'pings': pings,
			'use_prior': bool(pd.get('use_prior')),
			'kind': ('greedy' if ut else 'walk' if pl else
			         'oracle' if name.startswith('smart_perfect') else 'random'),
			'mu_t': ({t: _r(mp['mu_t'][t], 1) for t in targets if t in mp.get('mu_t', {})} if mp else None),
			'sig_t': ({t: _r(float(mp['var_t'][t]) ** 0.5, 1) for t in targets if t in mp.get('var_t', {})} if mp else None),
			'mu_s': ({str(nix[s]): _r(v, 1) for s, v in mp.get('mu_s', {}).items() if s in nix} if mp else None),
		}
	return {'meta': run.get('meta', {}), 'budgets': budgets, 'nodes': nodes, 'targets': tgt,
	        'arms': arms, 'land': _land_mask_b64()}


def write_dashboard(run_fn, world, out_html):
	run = pickle.load(open(run_fn, 'rb'))
	payload = build_payload(run, world)
	if not payload['arms']:
		raise SystemExit(f"{run_fn}: no arm carries ping_order — rerun with the current harness")
	payload['run_file'] = os.path.basename(run_fn)
	html = open(TEMPLATE).read()
	blob = json.dumps(payload, separators=(',', ':')).replace('</', '<\\/')
	html = html.replace('/*__DATA__*/null', blob)
	os.makedirs(os.path.dirname(os.path.abspath(out_html)), exist_ok=True)
	with open(out_html, 'w') as fh:
		fh.write(html)
	print(f"dashboard: {out_html} ({len(html) / 1e6:.2f} MB, {len(payload['targets'])} targets, "
	      f"{len(payload['arms'])} arms: {', '.join(payload['arms'])})", flush=True)
	return out_html
