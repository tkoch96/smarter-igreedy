"""Cloud-VM measurements as a free prior for every strategy.

A world (TargetData) may carry `prior_meas`: {vm_key: {dst: [rtt_ms]}} — pings
from cloud VMs to the targets, taken before the budgeted RIPE pings start.  VM
locations live in `address_to_loc` like any other vantage point; VMs never
appear in `loc_loc_meas`, so no strategy can spend budget on them.  A strategy
opts in with `use_prior=True` (constructor param), so prior and no-prior twins
of the same strategy coexist in one run.
"""
import json
import os
import re

SITES_JSON = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                          'internet_gmaps', 'vm_campaign', 'vm_sites.json')


def vm_location(name, sites):
	"""'eu-west-1' -> its site; 'us-east-1-bos-1a' (Local Zone) -> the metro's."""
	m = re.search(r'-([a-z]{3})-\d[a-z]$', name)
	return tuple(sites[m.group(1) if m else name])


def load_vm_prior(ping_min_json, top_k=3, exclude=(), shared_paths=None):
	"""-> (prior_meas, vm_locs).  Keeps, per target, the `top_k` lowest-RTT VMs
	(top_k=None keeps all).  `exclude`: target ids to skip (anycast).

	`shared_paths`: {target: {"traced": [vm, ...], "groups": [[vm, ...], ...]}}
	from vm_campaign/shared_paths.py (or its json path).  A group is a set of
	VMs whose traceroutes reach the target over the same long link: only its
	lowest-RTT VM is kept.  A VM with no traceroute to the target cannot be
	shown to be a separate path, so it is not added as one.  The top_k are
	chosen among what is left, so the prior holds independent paths instead
	of several views of one.  The lowest-RTT VM of a target is always kept;
	targets with no traceroutes at all keep the plain top_k."""
	P = json.load(open(ping_min_json))
	sites = json.load(open(SITES_JSON))
	if isinstance(shared_paths, str):
		shared_paths = json.load(open(shared_paths))
	exclude = set(exclude)
	by_dst = {}
	for vm, d in P.items():
		for dst, rtt in d.items():
			if dst not in exclude:
				by_dst.setdefault(dst, []).append((float(rtt), vm))
	prior, locs = {}, {}
	for dst, lst in by_dst.items():
		lst.sort()
		sp = shared_paths.get(dst) if shared_paths else None
		if sp and sp['traced']:
			traced = set(sp['traced'])
			group = {vm: i for i, g in enumerate(sp['groups']) for vm in g}
			seen, kept = set(), []
			for rtt, vm in lst:
				if kept and vm not in traced:
					continue
				g = group.get(vm)
				if g is not None:
					if g in seen:
						continue
					seen.add(g)
				elif not kept and vm not in traced:
					pass                      # untraced lowest-RTT VM: kept, forms no group
				kept.append((rtt, vm))
			lst = kept
		for rtt, vm in (lst if top_k is None else lst[:top_k]):
			key = f'vm:{vm}'
			prior.setdefault(key, {})[dst] = [rtt]
			locs[key] = vm_location(vm, sites)
	return prior, locs


def restrict_to_targets(target_data, keep):
	"""Drop every destination not in `keep` (in place on a shallow copy)."""
	keep = set(keep)
	meas = {}
	for s, dsts in target_data['loc_loc_meas'].items():
		row = {t: r for t, r in dsts.items() if t in keep}
		if row:
			meas[s] = row
	out = dict(target_data)
	out['loc_loc_meas'] = meas
	return out


def drop_sol_sources(target_data, min_violations=3, slack=0.95):
	"""Remove sources with >= min_violations faster-than-light pairs against
	the registered locations (a wrong source location poisons every
	lowest-RTT rule).  World-construction hygiene, applied to all arms."""
	from utils import get_distance
	addr = target_data['address_to_loc']
	bad = []
	for s, dsts in target_data['loc_loc_meas'].items():
		if s not in addr:
			continue
		n = 0
		for t, r in dsts.items():
			if t in addr and min(r) < slack * get_distance(addr[s], addr[t]) / 100.0:
				n += 1
				if n >= min_violations:
					bad.append(s)
					break
	out = dict(target_data)
	out['loc_loc_meas'] = {s: d for s, d in target_data['loc_loc_meas'].items()
	                       if s not in set(bad)}
	return out, len(bad)


def attach_prior(target_data, prior, vm_locs):
	"""Attach the prior rows for this world's targets (and the VM locations)."""
	targets = {t for d in target_data['loc_loc_meas'].values() for t in d}
	pm = {}
	for vm, d in prior.items():
		row = {t: list(r) for t, r in d.items() if t in targets}
		if row:
			pm[vm] = row
	target_data['prior_meas'] = pm
	for vm in pm:
		target_data['address_to_loc'][vm] = tuple(map(float, vm_locs[vm]))
	return target_data


def merge_prior(prior, measurements):
	"""prior + budgeted measurements as one MeasData (inputs untouched)."""
	out = {s: dict(d) for s, d in (prior or {}).items()}
	for s, d in measurements.items():
		out.setdefault(s, {}).update(d)
	return out


def prior_best(prior):
	"""{dst: (lowest prior rtt, vm_key)}"""
	best = {}
	for vm, d in (prior or {}).items():
		for dst, rtts in d.items():
			r = min(rtts)
			if dst not in best or r < best[dst][0]:
				best[dst] = (r, vm)
	return best
