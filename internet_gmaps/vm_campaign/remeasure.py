#!/usr/bin/env python3
"""One command: boot a VM in every AWS location, ping the targets from all of them, traceroute each target
from its lowest-RTT VMs, traceroute every target that answered NO VM from ALL VMs (--trace-silent, default on:
access networks filter near the destination, so the last router that answers stands in for the target ->
lasthop.json), download, terminate.

    remeasure.py --targets run1/targets.txt --out run4                 # everything, every location
    remeasure.py --targets new.txt --out runX --pings 3 --trace-vms 5 --locations regions
    remeasure.py --targets new.txt --out runX --dry-run                # list locations and probe counts, launch nothing

Every VM runs its own pipeline (boot -> wait for tools -> ping -> download) in parallel; the only join is
between the ping stage and the traceroute stage, where the lowest-RTT VMs per target are chosen.
VMs are terminated in a finally block and by a tag sweep, whatever happens.
"""
import argparse, collections, concurrent.futures as cf, gzip, json, os, subprocess, sys, time
D = os.path.dirname(os.path.abspath(__file__)); AWS = os.path.expanduser('~/Documents/venv312/bin/aws'); TAG = 'geoloc-vm-pilot'
SSH = ['-o', 'StrictHostKeyChecking=no', '-o', 'UserKnownHostsFile=/dev/null', '-o', 'LogLevel=ERROR', '-o', 'ConnectTimeout=15',
       '-i', os.path.expanduser('~/.ssh/id_ed25519')]
T0 = time.time()
def log(*a): print(f'[{time.time()-T0:6.0f}s]', *a, flush=True)
def sh(cmd, **kw): return subprocess.run(cmd, capture_output=True, text=True, **kw)
def aws(*a): return sh([AWS, *a, '--cli-connect-timeout', '8', '--cli-read-timeout', '30']).stdout.strip()
def reachable(region):                                    # a region whose API endpoint does not answer costs minutes of retries per call
    return sh([AWS, 'ec2', 'describe-availability-zones', '--region', region, '--cli-connect-timeout', '6', '--cli-read-timeout', '10',
               '--query', 'AvailabilityZones[0].ZoneName', '--output', 'text']).returncode == 0

def locations(which):
    out = []
    if which in ('all', 'regions'):
        for l in aws('ec2', 'describe-regions', '--all-regions', '--query', 'Regions[?OptInStatus!=`not-opted-in`].RegionName', '--output', 'text').split():
            out.append(('region', l, l))
    if which in ('all', 'zones'):
        seen = set()
        for i, l in enumerate(open(f'{D}/lz_groups.txt')):
            region, _, zone, _ = l.split(); metro = zone.rsplit('-', 2)[-2]
            if (region, metro) in seen: continue          # one VM per metro
            seen.add((region, metro)); out.append(('zone', zone, region, i))
    return out

class VM:
    def __init__(s, name, iid, ip, region): s.name, s.id, s.ip, s.region = name, iid, ip, region
    def ssh(s, cmd, timeout=3600): return sh(['ssh', *SSH, f'ubuntu@{s.ip}', cmd], timeout=timeout)
    def put(s, local, remote): return sh(['scp', *SSH, local, f'ubuntu@{s.ip}:{remote}']).returncode == 0
    def get(s, remote, local): return sh(['scp', *SSH, f'ubuntu@{s.ip}:{remote}', local]).returncode == 0

def launch(loc):
    if loc[0] == 'region':
        for t in ('t4g.small', 't3.small'):
            r = sh([f'{D}/launch.sh', loc[1], t])
            if r.returncode == 0: break
    else:
        for t in ('', 't3.xlarge', 'r5.xlarge'):
            r = sh([f'{D}/launch_lz.sh', loc[2], loc[1], str(loc[3]), t])
            if r.returncode == 0: break
    if r.returncode != 0: log(f'  launch FAILED {loc[1]}: {r.stderr.strip().splitlines()[-1][:120] if r.stderr.strip() else "?"}'); return None
    f = r.stdout.split(); return VM(f[0], f[1], f[2], loc[2])

def ping_stage(vm, a):
    for _ in range(30):                                   # wait for sshd
        if vm.put(a.targets, 'targets.txt'): break
        time.sleep(6)
    else: return vm, 'no ssh'
    vm.put(f'{D}/fleet_ping.sh', 'fleet_ping.sh'); vm.put(f'{D}/fleet_trace.sh', 'fleet_trace.sh')
    r = vm.ssh(f'for i in $(seq 60); do [ -f ~/READY ] && break; sleep 3; done; PINGS={a.pings} bash fleet_ping.sh')
    ok = vm.get('ping.json.gz', f'{a.out}/ping_{vm.name}.json.gz')
    return vm, (r.stdout.strip().splitlines() or ['?'])[-1] if ok else 'download failed'

def trace_stage(vm, a):
    if os.path.getsize(f'{a.out}/trace_{vm.name}.txt') == 0: return vm, 'no targets'
    vm.put(f'{a.out}/trace_{vm.name}.txt', 'trace.txt'); r = vm.ssh('bash fleet_trace.sh')
    ok = vm.get('trace.json.gz', f'{a.out}/trace_{vm.name}.json.gz')
    return vm, (r.stdout.strip().splitlines() or ['?'])[-1] if ok else 'download failed'

def ping_min(a, vms):
    P = {}
    for vm in vms:
        d = {}; fn = f'{a.out}/ping_{vm.name}.json.gz'
        if not os.path.exists(fn): continue
        for l in gzip.open(fn, 'rt'):
            j = json.loads(l)
            if j.get('type') != 'ping': continue
            v = [x['rtt'] for x in j.get('responses', []) if x.get('icmp_type') == 0 and x['from'] == j['dst']]
            if v: d[j['dst']] = min(v)
        P[vm.name] = d
    json.dump(P, open(f'{a.out}/ping_min.json', 'w')); return P

PRIVATE = ('10.', '100.6', '100.7', '100.8', '100.9', '100.10', '100.11', '100.12', '169.254.', '172.', '192.168.', '240.', '241.', '242.', '243.', '244.', '245.')

def last_hops(a, vms, silent):
    """lasthop.json: {vm: {silent target: [last answering public router, its rtt ms, its ttl]}}"""
    out = {}
    for vm in vms:
        fn = f'{a.out}/trace_{vm.name}.json.gz'; d = {}
        if not os.path.exists(fn): continue
        for l in gzip.open(fn, 'rt'):
            if '"type":"trace"' not in l: continue
            j = json.loads(l)
            if j['dst'] not in silent: continue
            best = {}
            for h in j.get('hops', []):
                if 'rtt' in h and h.get('icmp_type') == 11 and not h['addr'].startswith(PRIVATE):
                    t = h['probe_ttl']
                    if t not in best or h['rtt'] < best[t][1]: best[t] = (h['addr'], h['rtt'])
            if best:
                t = max(best); d[j['dst']] = [best[t][0], round(min(r for k, (_, r) in best.items() if k >= t), 3), t]
        out[vm.name] = d
    json.dump(out, open(f'{a.out}/lasthop.json', 'w'))
    log(f'last-hop stand-ins: {len(set().union(*[set(d) for d in out.values()]) if out else set())} of {len(silent)} silent targets have a public last router from some VM')

def terminate(vms, regions):
    by = collections.defaultdict(list)
    for vm in vms: by[vm.region].append(vm.id)
    flt = ['--filters', f'Name=tag:Name,Values={TAG}', 'Name=instance-state-name,Values=pending,running',
           '--query', 'Reservations[].Instances[].InstanceId', '--output', 'text']
    def kill(r):                                           # tag sweep: catches instances whose launch script died half way
        ids = sorted(set(aws('ec2', 'describe-instances', '--region', r, *flt).split()) | set(by.get(r, [])))
        if ids: aws('ec2', 'terminate-instances', '--region', r, '--instance-ids', *ids)
    def left(r): return len(aws('ec2', 'describe-instances', '--region', r, *flt).split())
    with cf.ThreadPoolExecutor(40) as ex:                  # every region at once: one slow endpoint must not hold the others' VMs up
        list(ex.map(kill, regions)); time.sleep(45); n = sum(ex.map(left, regions))
    log(f'terminated; instances still pending/running: {n}'); return n

def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--targets', required=True, help='file, one IPv4 address per line')
    p.add_argument('--out', required=True, help='output directory')
    p.add_argument('--pings', type=int, default=3, help='probes per target per VM')
    p.add_argument('--trace-vms', type=int, default=5, help='traceroute each target from this many lowest-RTT VMs (0 = no traceroutes)')
    p.add_argument('--locations', default='all', choices=['all', 'regions', 'zones'])
    p.add_argument('--no-trace-silent', dest='trace_silent', action='store_false',
                   help='do not traceroute the targets that answered no VM from every VM')
    p.add_argument('--dry-run', action='store_true')
    a = p.parse_args(); os.makedirs(a.out, exist_ok=True)
    tg = [l.strip() for l in open(a.targets) if l.strip()]; locs = locations(a.locations)
    with cf.ThreadPoolExecutor(40) as ex:                 # drop regions whose endpoint is unreachable from here (2026-11-27: me-south-1
        ok = dict(zip(sorted({l[2] for l in locs}), ex.map(reachable, sorted({l[2] for l in locs}))))   # added ~20 idle minutes per run)
    for r, good in ok.items():
        if not good: log(f'  skipping {r}: its API endpoint does not answer from here')
    locs = [l for l in locs if ok[l[2]]]
    log(f'{len(tg)} targets, {len(locs)} locations ({sum(l[0]=="region" for l in locs)} regions, {sum(l[0]=="zone" for l in locs)} local zones)')
    log(f'plan: {len(tg)*a.pings*len(locs):,} ping probes, about {len(tg)*a.trace_vms:,} traceroutes (~{len(tg)*a.trace_vms*10:,} probes)')
    if a.dry_run: [print('  ', l[0], l[1]) for l in locs]; return
    regions = sorted({l[2] for l in locs}); vms = []
    try:
        with cf.ThreadPoolExecutor(len(locs)) as ex:
            pings = []
            for f in cf.as_completed([ex.submit(launch, l) for l in locs]):         # each VM starts pinging the moment it is up
                vm = f.result()
                if vm: vms.append(vm); pings.append(ex.submit(ping_stage, vm, a))
            log(f'{len(vms)} of {len(locs)} VMs launched')
            for f in cf.as_completed(pings):
                vm, msg = f.result(); log(f'  {vm.name:24s} {msg}')
            P = ping_min(a, vms); log(f'ping stage done: {len(set().union(*[set(d) for d in P.values()]))} of {len(tg)} targets answered some VM')
            if a.trace_vms:
                lists = collections.defaultdict(list)
                for t in tg:
                    for _, n in sorted((P[n][t], n) for n in P if t in P[n])[:a.trace_vms]: lists[n].append(t)
                answered = set().union(*[set(d) for d in P.values()]) if P else set()
                silent = [t for t in tg if t not in answered] if a.trace_silent else []
                open(f'{a.out}/silent.txt', 'w').write(''.join(x+'\n' for x in silent))
                log(f'{len(silent)} targets answered no VM: tracerouting them from every VM')
                for vm in vms: open(f'{a.out}/trace_{vm.name}.txt', 'w').write(''.join(x+'\n' for x in lists[vm.name] + silent))
                for f in cf.as_completed([ex.submit(trace_stage, vm, a) for vm in vms]):
                    vm, msg = f.result(); log(f'  {vm.name:24s} {msg}')
                log('traceroute stage done')
                if silent: last_hops(a, vms, set(silent))
    finally:
        open(f'{a.out}/vms.txt', 'w').write(''.join(f'{v.name} {v.id} {v.ip} {v.region}\n' for v in vms))
        left = terminate(vms, regions)
    log(f'finished; output in {a.out}/'); sys.exit(1 if left else 0)

if __name__ == '__main__': main()
