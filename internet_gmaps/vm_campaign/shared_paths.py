"""Which VM readings of a target are the SAME path?  -> run3/shared_paths.json

Two VMs' pings to a target are independent evidence about where the target is
only if they got there separately.  When both traceroutes enter the same
router interface M over the hop that carries most of their delay (one long
link, e.g. Europe -> Gulf), the two RTTs differ by where the VMs sit relative
to that link's near end, not by where the target is; feeding both to a
triangulating estimator is false geometry (2026-11-27: 45.94.14.204 in
Riyadh, reached by 12 European VMs over one 60 ms hop, was placed in
Greenland).

Rule, per target, for VMs A and B that both have a completed traceroute:
  M      = the first router interface (exact address) on A's path that is also
           on B's path, the target itself excluded;
  tail_X = rtt_X(target) - rtt_X(last responding hop before M)   (X in A, B)
           -- the delay from just before entering M to the target;
  A and B share a path  iff  tail_A >= FRAC * rtt_A  and  tail_B >= FRAC * rtt_B.
Sharing only the target's own gateway does not count: the hop before the
gateway already carries nearly the whole RTT, so the tail is small.

Output: {target: {"traced": [vm, ...], "groups": [[vm, vm, ...], ...]}} -- the
VMs with a completed traceroute to the target, and the groups (of two or more)
among them that share a path.  vm_prior.load_vm_prior(shared_paths=...) keeps
the lowest-RTT VM of each group, and admits no untraced VM as a separate
reading (its independence cannot be shown).

    python shared_paths.py            # from internet_gmaps/vm_campaign/
"""
import collections
import glob
import gzip
import json
import os
import sys

FRAC = 0.5
HERE = os.path.dirname(os.path.abspath(__file__))


def read_traces(run_dirs):
	"""{target: {vm: [(addr, rtt_ms), ...]}} for COMPLETED traceroutes; hop
	rtts are made non-decreasing from the end (a router's own reply delay can
	exceed the delay of everything behind it)."""
	T = collections.defaultdict(dict)
	for d in run_dirs:
		for fn in sorted(glob.glob(os.path.join(d, 'trace_*.json.gz'))):
			vm = os.path.basename(fn)[len('trace_'):-len('.json.gz')]
			for line in gzip.open(fn, 'rt'):
				if '"type":"trace"' not in line or '"COMPLETED"' not in line:
					continue
				j = json.loads(line)
				dst = j['dst']
				best = {}
				for h in j.get('hops', []):
					if h.get('icmp_type') in (11, 0) and 'rtt' in h:
						t = h['probe_ttl']
						if t not in best or h['rtt'] < best[t][1]:
							best[t] = (h['addr'], float(h['rtt']))
				hops = [best[t] for t in sorted(best)]
				if not hops or hops[-1][0] != dst:
					continue
				m = hops[-1][1]
				out = []
				for a, r in reversed(hops):
					m = min(m, r)
					out.append((a, m))
				T[dst][vm] = out[::-1]
	return T


def share_path(ha, hb, frac=FRAC):
	"""ha, hb: hop lists [(addr, rtt)] ending at the target."""
	ra, rb = ha[-1][1], hb[-1][1]
	ib = {a: i for i, (a, _) in enumerate(hb[:-1])}
	for i, (a, _) in enumerate(ha[:-1]):
		if a in ib:
			j = ib[a]
			pa = ha[i - 1][1] if i else 0.0
			pb = hb[j - 1][1] if j else 0.0
			return (ra - pa) >= frac * ra and (rb - pb) >= frac * rb
	return False


def groups_for(traces):
	"""connected components of the share_path relation among one target's VMs"""
	vms = sorted(traces)
	parent = {v: v for v in vms}

	def find(x):
		while parent[x] != x:
			parent[x] = parent[parent[x]]
			x = parent[x]
		return x
	for i, a in enumerate(vms):
		for b in vms[i + 1:]:
			if find(a) != find(b) and share_path(traces[a], traces[b]):
				parent[find(a)] = find(b)
	comp = collections.defaultdict(list)
	for v in vms:
		comp[find(v)].append(v)
	return [g for g in comp.values() if len(g) > 1]


def main():
	# python shared_paths.py [--runs run4] [target ...]   (default: the first campaign, run1-3 -> run3/)
	args = sys.argv[1:]
	names = ('run1', 'run2', 'run3')
	if args[:1] == ['--runs']:
		names = tuple(args[1].split(',')); args = args[2:]
	sys.argv = sys.argv[:1] + args
	runs = [os.path.join(HERE, r) for r in names]
	T = read_traces(runs)
	out = {}
	sizes = collections.Counter()
	for dst, tr in T.items():
		g = groups_for(tr)
		out[dst] = {'traced': sorted(tr), 'groups': g}
		sizes[max((len(x) for x in g), default=1)] += 1
	fn = os.path.join(HERE, names[-1], 'shared_paths.json')
	json.dump(out, open(fn, 'w'))
	n = len(T)
	print(f'{n} targets with completed traceroutes from {sum(len(v) for v in T.values())} (vm, target) pairs')
	ns = sum(1 for v in out.values() if v['groups'])
	print(f'{ns} targets ({100 * ns / max(n, 1):.0f}%) have VMs sharing a path; largest group size per target: '
	      + ', '.join(f'{k}: {v}' for k, v in sorted(sizes.items())))
	for t in sys.argv[1:]:
		print(t, out.get(t), {vm: [(a, round(r, 1)) for a, r in h[-4:]] for vm, h in T.get(t, {}).items()})
	print('->', fn)


if __name__ == '__main__':
	main()
