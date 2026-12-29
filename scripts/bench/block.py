"""block.py SECONDS: where each coordd's three threads are: running, or sleeping in which syscall, and the spans longer than 3 ms."""
import os,sys,time,collections
end=time.time()+float(sys.argv[1]); N={0:'read',1:'write',202:'futex',232:'epoll_wait',281:'epoll_pwait',75:'fdatasync',74:'fsync',18:'pwrite',17:'pread',441:'epoll_pwait2',285:'fallocate',77:'ftruncate',277:'sync_file_range'}
T=[]
for p in os.listdir('/proc'):
    if p.isdigit():
        try:
            if open(f'/proc/{p}/comm').read().strip()=='coordd' and open(f'/proc/{p}/stat').read().rsplit(')',1)[1].split()[0]!='Z':
                for t in os.listdir(f'/proc/{p}/task'):
                    c=open(f'/proc/{p}/task/{t}/comm').read().strip()
                    if 'metrics' not in c: T.append((p,t,c,open(f'/proc/{p}/task/{t}/syscall')))
        except OSError: pass
order=sorted({p for p,*_ in T},key=int); cnt=collections.Counter(); cur={}; spans=collections.defaultdict(list); n=0
while time.time()<end:
    now=time.perf_counter(); n+=1
    for p,t,c,f in T:
        try: f.seek(0); s=f.read().split()
        except OSError: continue
        k='run' if not s or s[0]=='running' else N.get(int(s[0]),s[0])
        key=(order.index(p),c); cnt[key+(k,)]+=1
        if cur.get(key,(None,))[0]!=k:
            if key in cur:
                d=now-cur[key][1]
                if d>0.003: spans[key+(cur[key][0],)].append(d*1000)
            cur[key]=(k,now)
print('samples',n)
for k,v in sorted(cnt.items()): 
    if v/n>0.01: sp=spans.get(k,[]); print(f"v{k[0]} {k[1]:13}{k[2]:12}{v/n:5.0%}  >3ms: {len(sp):4} longest {max(sp,default=0):5.1f}")
