import json, collections, numpy as np
VMS=['us-east-1','eu-central-1','ap-northeast-1']; tg=[l.strip() for l in open('data/targets.txt')]; T=set(tg)
def scamper(fn):
    tr={}
    for l in open(fn):
        j=json.loads(l)
        if j.get('type')!='trace': continue
        tr[j['dst']]={h['probe_ttl']:(h['addr'],h['rtt']) for h in j.get('hops',[]) if h.get('icmp_type',11) in (11,0,3)}
    return tr
def yarrp(fn):
    tr=collections.defaultdict(dict)
    for l in open(fn):
        if l[0]=='#': continue
        f=l.split()
        tr[f[0]][int(f[5])]=(f[6],int(f[7])/1e3)
    return tr
print(f'{"vm":15s}{"tool":14s}{"reach dst":>10s}{"hops/trace":>11s}{"router IPs":>11s}{"IPs only here":>14s}')
for r in VMS:
    res={'scamper_icmp':scamper(f'results/{r}/tr_scamper_icmp.json'),'scamper_udp':scamper(f'results/{r}/tr_scamper_udp.json')}
    for m in ('icmp','udp','tcp'): res['yarrp_'+m]=yarrp(f'results/{r}/tr_yarrp_{m}.yrp')
    ips={k:set(a for d,t in v.items() for a,_ in t.values() if a!=d) for k,v in res.items()}
    for k,v in res.items():
        reach=sum(any(a==d for a,_ in v.get(d,{}).values()) for d in tg)/len(tg)
        hops=np.mean([len(v.get(d,{})) for d in tg]); others=set().union(*[ips[o] for o in ips if o!=k])
        print(f'{r:15s}{k:14s}{reach:10.1%}{hops:11.1f}{len(ips[k]):11d}{len(ips[k]-others):14d}')
    json.dump({d:{str(t):h for t,h in v.items()} for d,v in res['scamper_icmp'].items()},open(f'results/{r}/tr_best.json','w'))
