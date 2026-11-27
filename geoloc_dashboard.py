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
import sys
import pickle

import numpy as np

from utils import get_distance

HERE = os.path.dirname(os.path.abspath(__file__))
TEMPLATE = os.path.join(HERE, 'dashboard_template.html')
MAX_CANDS = 40          # nearest available probes kept per target (by true distance)
MAX_LOW_RTT = 25        # plus this many lowest-RTT probes per target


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
			# nearest probes by true distance, plus the lowest-RTT ones (the tightest discs)
			'cands': [[node(s), _r(r), _r(d, 1)] for d, s, r in
			          sorted(set(lst[:MAX_CANDS]) | set(sorted(lst, key=lambda x: x[2])[:MAX_LOW_RTT]))],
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
			'model': arm_model(name, pd),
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


def write_dashboard(run_fn, world, out_html, run=None):
	"""run_fn: a run record path; or, with `run` given (a live run assembled
	by live_runs), just its display name."""
	if run is None:
		run = pickle.load(open(run_fn, 'rb'))
	payload = build_payload(run, world)
	if not payload['arms']:
		raise SystemExit(f"{run_fn}: no arm carries ping_order — rerun with the current harness")
	payload['run_file'] = os.path.basename(run_fn)
	if not payload['meta'] and isinstance(world, dict):
		payload['meta'] = world.get('meta', {})
	if run.get('live'):
		payload['live'] = run['live']
	html = open(TEMPLATE).read()
	blob = json.dumps(payload, separators=(',', ':')).replace('</', '<\\/')
	html = html.replace('/*__DATA__*/null', blob)
	os.makedirs(os.path.dirname(os.path.abspath(out_html)), exist_ok=True)
	with open(out_html, 'w') as fh:
		fh.write(html)
	print(f"dashboard: {out_html} ({len(html) / 1e6:.2f} MB, {len(payload['targets'])} targets, "
	      f"{len(payload['arms'])} arms: {', '.join(payload['arms'])})", flush=True)
	return out_html


# ---------------------------------------------------------------------------
# All-runs index + publishing (the one page to bookmark)
# ---------------------------------------------------------------------------
RUNS_JSON = os.path.join(HERE, 'dashboard_runs.json')      # optional per-run {"note": ..., "world": ...}
OUT_DIR = os.path.join(HERE, 'figures', 'dashboards')

INDEX_CSS = """<title>Geolocation Runs</title><style>
:root{--bg:#f6f7f9;--panel:#fff;--line:#dfe3ea;--fg:#171c26;--muted:#5d6676;--accent:#2456c9;--good:#2c8a57}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){--bg:#12151b;--panel:#1a1e27;--line:#2c3340;--fg:#e7eaf0;--muted:#a0a9b8;--accent:#7ea2ff;--good:#5fc48a;color-scheme:dark}}
:root[data-theme="dark"]{--bg:#12151b;--panel:#1a1e27;--line:#2c3340;--fg:#e7eaf0;--muted:#a0a9b8;--accent:#7ea2ff;--good:#5fc48a;color-scheme:dark}
body{background:var(--bg);color:var(--fg);font:14px/1.45 Inter,system-ui,sans-serif;padding:16px max(16px,env(safe-area-inset-right,0px)) 40px max(16px,env(safe-area-inset-left,0px))}
h1{font-size:20px;margin:0 0 4px}.sub{color:var(--muted);max-width:80ch;margin:0 0 14px}
.card{background:var(--panel);border:1px solid var(--line);border-radius:8px;overflow-x:auto}
table{border-collapse:collapse;width:100%;font-size:13px}th,td{padding:7px 10px;border-bottom:1px solid var(--line);text-align:left;vertical-align:top}
th{color:var(--muted);font-size:12px;white-space:nowrap;cursor:pointer}td.n,th.n{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}
a{color:var(--accent);font-weight:600;text-decoration:none}a:hover{text-decoration:underline}td.note{min-width:260px;color:var(--muted)}.best{color:var(--good)}
</style>"""


def _stats(pd, b):
	"""(median, mean) km at budget b, or at the arm's last finished budget
	below it (arms of a live run are at different checkpoints)."""
	bs = [x for x in pd['budgets'] if x <= b]
	if not bs:
		return None
	e = list(pd['per_target'][bs[-1]].values())
	return float(np.median(e)), float(np.mean(e))


def live_runs(cache_dir):
	"""Runs that are still going (or were interrupted): assembled from the
	harness's per-arm progress checkpoints, cache/progress/<arm>_<shape><tag>.pkl,
	which are rewritten after every budget.  A run counts as live when it has
	no final run record, or its checkpoints are newer than that record.
	-> {name: run dict shaped like a run record, plus 'live' and 'mtime'}"""
	import glob, re, time
	groups = {}
	for fn in glob.glob(os.path.join(cache_dir, 'progress', '*.pkl')):
		m = re.match(r'(.+?)_(\d+src_\d+dst.*)\.pkl$', os.path.basename(fn))
		if m:
			groups.setdefault(m.group(2), {})[m.group(1)] = fn
	out = {}
	for name, fns in groups.items():
		newest = max(os.path.getmtime(f) for f in fns.values())
		final = os.path.join(cache_dir, f'geolocator_run_{name}.pkl')
		if os.path.exists(final) and os.path.getmtime(final) >= newest:
			continue
		pdall = {}
		for arm, fn in fns.items():
			try:
				pd = pickle.load(open(fn, 'rb'))
			except Exception:
				continue                      # being replaced right now; next pass gets it
			if pd.get('budgets') and 'ping_order' in pd:
				pdall[arm] = pd
		if not pdall:
			continue
		budgets = sorted(set().union(*[set(pd['budgets']) for pd in pdall.values()]))
		out[name] = {
			'plot_data': pdall, 'budgets': budgets, 'meta': {}, 'mtime': newest,
			'live': {'updated': time.strftime('%b %d %H:%M UTC', time.gmtime(newest)),
			         'idle_min': round((time.time() - newest) / 60),
			         'total': len(budgets),
			         'arms': {a: len(pd['budgets']) for a, pd in pdall.items()}}}
	return out


def arm_model(name, pd=None):
	"""Which base latency model a greedy arm estimates with: 'fiber' (the
	reference method: fiber floor + fiber snapping), 'sink' (traceroute
	sink-tree, no snapping), 'geo' (straight-line, no snapping), or None for
	arms that do not model latency.  Read from the run record when the
	harness stored it, else from the arm's name (records before 2026-11-27)."""
	ft = (pd or {}).get('model_features')
	if ft:
		return ('fiber+tr' if ft.get('traceroute') else 'fiber') if ft.get('fiber') else 'geo'
	rec = (pd or {}).get('rtt_model')
	if rec:
		return {'FiberFloorRtt': 'fiber', 'SinkTreeRtt': 'sink', 'GeodesicRtt': 'geo'}.get(rec, rec)
	if not ('greedy' in name or 'hetero' in name or name.startswith('strict')):
		return None
	if 'sink' in name:
		return 'sink'
	if '_geo' in name or name in ('greedy_phased',):
		return 'geo'
	return 'fiber' if ('fiber' in name or 'hetero' in name or name.startswith('strict')) else 'geo'


def run_summary(run_fn):
	"""One index row for a run pickle, or None if it predates ping_order."""
	run = run_fn if isinstance(run_fn, dict) else pickle.load(open(run_fn, 'rb'))
	pdall = {k: v for k, v in run['plot_data'].items() if 'ping_order' in v}
	if not pdall:
		return None
	meta = run.get('meta', {})
	if isinstance(run_fn, dict):
		run_fn = run['name']
	b = max(run['budgets'])
	n_t = meta.get('n_targets') or len(next(iter(pdall.values()))['per_target'][b])
	honest = {k: _stats(v, b) for k, v in pdall.items() if not k.startswith('smart_perfect')}
	honest = {k: v for k, v in honest.items() if v}
	best = min(honest, key=lambda k: honest[k][0])
	ours = {k: s for k, s in honest.items() if 'greedy' in k or 'hetero' in k}
	our_best = min(ours, key=lambda k: ours[k][0]) if ours else None
	oracle = min((x for x in (_stats(v, b) for k, v in pdall.items() if k.startswith('smart_perfect')) if x), default=None)
	prior0 = _stats(pdall['random_prior'], 0) if 'random_prior' in pdall else None
	walk = honest.get('landmark_walk')
	name = os.path.basename(run_fn).replace('geolocator_run_', '').replace('.pkl', '')
	return dict(name=name, mtime=run.get('mtime') or os.path.getmtime(run_fn), live=run.get('live'), targets=n_t, probes=meta.get('n_sources'),
	            prior=(meta.get('vm_prior') or {}).get('n_vms'), rtt_cap=meta.get('max_best_rtt_ms'),
	            ppt=b / max(n_t, 1), prior0=prior0, our=(our_best, ours[our_best]) if our_best else None,
	            walk=walk, oracle=oracle, best=best, n_arms=len(pdall),
	            reference=any(str(arm_model(k, v)).startswith('fiber') for k, v in pdall.items()),
	            our_model=arm_model(our_best, pdall[our_best]) if our_best else None)


def build_site(out_dir=OUT_DIR, cache_dir=None):
	"""Regenerate every run's inspector page that is missing or older than its
	run pickle (or than the template), and the all-runs index. -> out_dir"""
	import glob, html, time
	cache_dir = cache_dir or os.path.join(HERE, 'cache')
	os.makedirs(out_dir, exist_ok=True)
	notes = json.load(open(RUNS_JSON)) if os.path.exists(RUNS_JSON) else {}
	rows = []
	for fn in sorted(glob.glob(os.path.join(cache_dir, 'geolocator_run_*.pkl'))):
		name = os.path.basename(fn).replace('geolocator_run_', '').replace('.pkl', '')
		world_fn = os.path.join(HERE, notes.get(name, {}).get('world', '')) if notes.get(name, {}).get('world') \
			else os.path.join(cache_dir, f'world_{name}.pkl')
		if not os.path.exists(world_fn):
			continue
		row = run_summary(fn)
		if row is None:
			continue
		page = os.path.join(out_dir, f'{name}.html')
		newest_src = max(os.path.getmtime(fn), os.path.getmtime(TEMPLATE), os.path.getmtime(__file__))
		if not os.path.exists(page) or os.path.getmtime(page) < newest_src:
			write_dashboard(fn, pickle.load(open(world_fn, 'rb')), page)
		row['note'] = notes.get(name, {}).get('note', '')
		rows.append(row)
	for name, run in live_runs(cache_dir).items():
		world_fn = os.path.join(HERE, notes.get(name, {}).get('world', '')) if notes.get(name, {}).get('world') \
			else os.path.join(cache_dir, f'world_{name}.pkl')
		if not os.path.exists(world_fn):
			print(f'live run {name}: no world file ({world_fn}); add "world" for it in dashboard_runs.json', flush=True)
			continue
		world = pickle.load(open(world_fn, 'rb'))
		run['name'] = name
		run['meta'] = world.get('meta', {}) if isinstance(world, dict) else {}
		row = run_summary(run)
		if row is None:
			continue
		page = os.path.join(out_dir, f'{name}.html')
		if not os.path.exists(page) or os.path.getmtime(page) < max(run['mtime'], os.path.getmtime(TEMPLATE), os.path.getmtime(__file__)):
			write_dashboard(f'{name} (in progress)', world, page, run=run)
		row['note'] = notes.get(name, {}).get('note', '')
		rows = [r for r in rows if r['name'] != name] + [row]
	rows.sort(key=lambda r: -r['mtime'])
	km = lambda s: '–' if s is None else f'{s[0]:,.0f} / {s[1]:,.0f}'
	lat = ('<p class="sub" style="margin:0 0 10px"><a href="latency.html"><b>Latency model inspector</b></a>: how well the model predicts '
	       'the RTT between two anchors it has no measurement for, with the worst pairs, the route it chose and the related traceroutes.</p>'
	       if os.path.exists(os.path.join(out_dir, 'latency.html')) else '')
	body = [INDEX_CSS, '<h1>Geolocation runs</h1>', lat,
	        '<p class="sub">One row per comparison run, newest first; click a run to open its inspector (targets, estimates, '
	        'pings and why). Errors are median / mean km at the largest budget of the run. '
	        'VM pings are free; budgets count RIPE pings. Click a column header to sort. '
	        '<b>Fiber method in run</b> says whether the run includes the reference method (fiber latency model with fiber '
	        'snapping); where it says no, "our best arm" is a stand-in without it.</p>',
	        '<div class="card"><table id="runs"><thead><tr><th>Run</th><th>When</th><th class="n">Targets</th><th class="n">Probes</th>'
	        '<th>Prior</th><th class="n">Pings / target</th><th class="n">Prior alone</th><th class="n">Landmark walk</th>'
	        '<th class="n">Our best arm</th><th>which</th><th>Fiber method in run</th><th class="n">Oracle</th><th>Notes</th></tr></thead><tbody>']
	for r in rows:
		filt = f' · under {r["rtt_cap"]:g} ms only' if r.get('rtt_cap') else ''
		ours = r['our']
		body.append(
			f'<tr><td><a href="{html.escape(r["name"])}.html">{html.escape(r["name"])}</a></td>'
			f'<td data-v="{r["mtime"]}">{("<b>running</b>, updated " if r.get("live") and r["live"]["idle_min"] < 90 else "<b>stopped early</b>, last update " if r.get("live") else "")}{time.strftime("%b %d %H:%M", time.gmtime(r["mtime"]))} UTC</td>'
			f'<td class="n">{r["targets"]}</td><td class="n">{r["probes"] or "–"}</td>'
			f'<td>{(str(r["prior"]) + " VMs") if r["prior"] else "none"}{filt}</td><td class="n">{r["ppt"]:.1f}</td>'
			f'<td class="n" data-v="{r["prior0"][0] if r["prior0"] else 1e9}">{km(r["prior0"])}</td>'
			f'<td class="n" data-v="{r["walk"][0] if r["walk"] else 1e9}">{km(r["walk"])}</td>'
			f'<td class="n{" best" if ours and r["best"] == ours[0] else ""}" data-v="{ours[1][0] if ours else 1e9}">{km(ours[1]) if ours else "–"}</td>'
			f'<td>{html.escape(ours[0]) if ours else "–"}</td>'
			f'<td>{"yes" if r["reference"] else "<b>no</b>: fiber model off"}</td>'
			f'<td class="n" data-v="{r["oracle"][0] if r["oracle"] else 1e9}">{km(r["oracle"])}</td>'
			f'<td class="note">{html.escape(r["note"])}</td></tr>')
	body.append('</tbody></table></div><script>for(const th of document.querySelectorAll("#runs th"))th.onclick=()=>{'
	            'const i=[...th.parentNode.children].indexOf(th),tb=document.querySelector("#runs tbody"),d=th.dataset.d=th.dataset.d==="1"?"-1":"1";'
	            'const v=td=>td.dataset.v!==undefined?+td.dataset.v:(isNaN(parseFloat(td.textContent))?td.textContent:parseFloat(td.textContent));'
	            '[...tb.rows].sort((a,b)=>{const x=v(a.cells[i]),y=v(b.cells[i]);return (x>y?1:x<y?-1:0)*d}).forEach(r=>tb.append(r))}</script>')
	with open(os.path.join(out_dir, 'index.html'), 'w') as fh:
		fh.write('\n'.join(body))
	print(f'site: {out_dir} ({len(rows)} runs)', flush=True)
	return out_dir


if __name__ == '__main__':
	# python geoloc_dashboard.py [out_dir]   (tools/live_dashboards.sh loops this on the dashboard host)
	build_site(*sys.argv[1:2])
