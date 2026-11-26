import json, csv, numpy as np, math, re, sys
VM={'us-east-1':(39.04,-77.49),'eu-central-1':(50.11,8.68),'ap-northeast-1':(35.68,139.69)}
def hav(a,b):
    la1,lo1,la2,lo2=map(math.radians,(a[0],a[1],b[0],b[1])); h=math.sin((la2-la1)/2)**2+math.cos(la1)*math.cos(la2)*math.sin((lo2-lo1)/2)**2
    return 12742*math.asin(math.sqrt(h))
tg=[l.strip() for l in open('data/targets.txt')]; anc={l.split('\t')[0]:(float(l.split('\t')[1]),float(l.split('\t')[2])) for l in open('data/anchors.tsv')}
R={}
for r in VM:
    sc={}
    for l in open(f'results/{r}/ping_scamper.json'):
        j=json.loads(l)
        if j.get('type')!='ping': continue
        v=[x['rtt'] for x in j.get('responses',[]) if x.get('icmp_type')==0 and x['from']==j['dst']]  # echo replies only (not unreachables from routers)
        if v: sc[j['dst']]=min(v)
    zm={}
    for k in (1,2,3):
        for x in csv.DictReader(open(f'results/{r}/ping_zmap{k}.csv')):
            t=(int(x['timestamp-ts'])-int(x['sent-timestamp-ts']))*1e3+(int(x['timestamp-us'])-int(x['sent-timestamp-us']))/1e3
            zm[x['saddr']]=min(zm.get(x['saddr'],1e9),t)
    fp={}
    for l in open(f'results/{r}/ping_fping.txt'):
        m=re.match(r'(\S+)\s+: (.*)',l)
        if m:
            v=[float(x) for x in m.group(2).split() if re.fullmatch(r'[0-9.]+',x)]
            if v: fp[m.group(1)]=min(v)
    R[r]=(sc,zm,fp)
    both=[t for t in tg if t in sc and t in zm]; d=np.array([zm[t]-sc[t] for t in both]); bf=[t for t in tg if t in sc and t in fp]; df=np.array([fp[t]-sc[t] for t in bf])
    print(f'{r:15s} responded: scamper {len(sc)} zmap(3 runs) {len(zm)} fping {len(fp)} of {len(tg)} | zmap-scamper ms p10/50/90 {np.percentile(d,[10,50,90]).round(1)} | fping-scamper {np.percentile(df,[10,50,90]).round(2)}')
# anchors: physics and nearest-VM agreement
ok=[a for a in anc if all(a in R[r][0] for r in VM)]
viol=0; agree=0; rows=[]
for a in ok:
    rt={r:R[r][0][a] for r in VM}; ds={r:hav(VM[r],anc[a]) for r in VM}
    viol+=sum(rt[r] < ds[r]/100*0.99 for r in VM)   # round trip at 2/3 c = 1 ms per 100 km
    agree+= min(rt,key=rt.get)==min(ds,key=ds.get)
    rows+=[(ds[r],rt[r]) for r in VM]
rows=np.array(rows); st=rows[:,1]/(rows[:,0]/100)
print(f'anchors answering all 3 VMs: {len(ok)} of {len(anc)}; lowest-RTT VM is the nearest VM for {agree/len(ok):.1%}; faster-than-light pairs {viol}')
print('rtt / fibre-floor ratio p10/50/90', np.percentile(st[rows[:,0]>500],[10,50,90]).round(2))
json.dump({r:R[r][0] for r in VM},open('results/ping_scamper_min.json','w'))
