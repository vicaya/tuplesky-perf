import csv,sys,glob,statistics as st,re,collections
def rows(p):
    try: return [(float(r[0]),float(r[1]),r[3] in("200","201")) for r in csv.reader(open(p)) if len(r)==4 and r[0]!="due"]
    except OSError: return []
def settle(src,k,lim,need=.95):
    "first second after which every 2 s window of renewals due then has 95% answered within lim"
    last=0
    for t in range(0,130):
        w=[r for r in src if k+t<=r[0]<k+t+2]
        if w and sum(r[2] and r[1]-r[0]<=lim for r in w)/len(w)<need: last=t+1
    return last
res=collections.defaultdict(list)
for d in sorted(sum((glob.glob(a) for a in sys.argv[1:]),[])):
    f={s:(rows(f"{d}/beat-{s}.csv"),rows(f"{d}/probe-{s}.csv")) for s in "bc"}
    if not f["b"][0]: continue
    # the loss: where the longest silence of the two regions that stay begins
    def gap(s):
        ok=sorted(r[1] for x in f[s] for r in x if r[2]); ok=[t for t in ok if t>ok[0]+35]
        return max(zip((b-a for a,b in zip(ok,ok[1:])),ok))
    g={s:gap(s) for s in "bc"}; k=min(t for _,t in g.values())
    row=[]
    for s in "bc":
        b,p=f[s]; s1,s2=settle(b,k,1),settle(b,k,2)
        row+= [round(g[s][1]+g[s][0]-k,1),s2,s1]
    res[re.sub(r"-\d+$","",d.split("/")[-1])].append(row)
print("arm | n | store answers again b, c | 95% of renewals within 2 s from: b, c | within 1 s: b, c")
for n,r in res.items():
    c=lambda i:"/".join(str(x[i]) for x in r)
    print(f"{n:15s}| {len(r)} | {c(0)}, {c(3)} | {c(1)}, {c(4)} | {c(2)}, {c(5)}")
