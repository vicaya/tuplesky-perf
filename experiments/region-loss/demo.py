#!/usr/bin/env python3
"""A Kubernetes control plane over three emulated regions that loses one.

Each region is a network namespace with its own voter(s), storage edge, k3s server and
simulated nodes (KWOK). Real objects are always replicated over the three regions. What
differs is where leases and events go:

  one     in the same store as everything else
  split   in a second replicated store
  local   in a store of the region whose control plane is active, which nothing replicates.
          One region's controllers run at a time: a replicated site lease says which. The
          API servers of the others wait, already started.
  cold    as local, but the others' API servers start only when their site takes over.

  sudo demo.py --bin DIR --out DIR --mode split [--store tuplesky|etcd] [--nodes 300] [--fault kill|cut|none]"""
import argparse, collections, csv, glob, json, os, re, shutil, signal, subprocess, sys, time

P = argparse.ArgumentParser()
P.add_argument("--bin", required=True)
P.add_argument("--out", required=True)
P.add_argument("--mode", default="split", choices=["one", "split", "local", "cold"])
P.add_argument("--store", default="tuplesky", choices=["tuplesky", "etcd"])
P.add_argument("--rtt", default="70/80/140")
P.add_argument("--tun", action="store_true", help="delay packets in a process of ours, for a kernel without netem")
P.add_argument("--nodes", type=int, default=300, help="simulated nodes in all")
P.add_argument("--pods", type=int, default=150)
P.add_argument("--steady", type=float, default=40, help="seconds measured before the fault")
P.add_argument("--after", type=float, default=150, help="seconds measured after it")
P.add_argument("--fault", default="kill", choices=["kill", "cut", "none"], help="kill region A, or cut it off and leave it running")
P.add_argument("--grace", type=int, default=20, help="node-monitor-grace-period; Kubernetes' default is 50")
P.add_argument("--tolerate", type=int, default=5, help="how long a pod stays on an unreachable node; the default is 300")
P.add_argument("--evict", type=float, default=1000, help="nodes a second a zone may be drained at; the default is 0.1")
P.add_argument("--beat", type=float, default=10, help="how often a node renews its lease; the default is Kubernetes'")
P.add_argument("--elect", default="15/10/2", help="the controllers' lease, renew deadline and retry; Kubernetes' defaults")
P.add_argument("--qps", type=int, default=1000, help="API calls a second that the controllers may make; Kubernetes' default is 20")
P.add_argument("--lead", action="store_true", help="local: a site that takes over asks its voter to lead the store")
P.add_argument("--coordd", default="coordd")
P.add_argument("--loss", default="", help="what netem loses between regions, with commas for blanks: 1%%, or gemodel,0.1%%,5%%")
P.add_argument("--election", default="", help="link timeout/patience of our voters in ms, as [election] in their configuration")
P.add_argument("--timers", default="", help="idle/keep-alive/patience of our voters in ms; needs the experiment's coordd")
P.add_argument("--hold", type=float, default=10, help="local: how long a site may run without renewing the site lease")
A = P.parse_args()
OUT, BIN = os.path.abspath(A.out), os.path.abspath(A.bin)
HERE = os.path.dirname(os.path.abspath(__file__))
IP = ["10.77.0.1", "10.77.0.2", "10.77.0.3"]
SITE = "abc"
AB, AC, BC = map(float, A.rtt.split("/"))
RTT = {(0, 1): AB, (0, 2): AC, (1, 2): BC}
procs, notes = [], {}
router = None

def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)

def sh(cmd, check=True):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if check and r.returncode:
        raise SystemExit(f"{cmd}\n{r.stdout}{r.stderr}")
    return r.stdout + r.stderr

def net_down():
    if router:
        router.kill()
    for i in range(3):
        sh(f"ip netns del wan{i}; ip link del wv{i}", False)
    sh("ip link del wanbr", False)

def net_up():
    global router
    net_down()
    for i in range(3):
        sh(f"ip netns add wan{i} && ip -n wan{i} link set lo up")
    if A.tun:
        router = subprocess.Popen([f"{BIN}/delay", *A.rtt.split("/")], stdout=open(f"{OUT}/delay.log", "wb"), stderr=subprocess.STDOUT)
        time.sleep(0.5)
    else:
        sh("ip link add wanbr type bridge && ip link set wanbr up")
        for i in range(3):
            sh(f"ip link add wv{i} type veth peer name eth0 netns wan{i} && ip link set wv{i} master wanbr up")
    for i in range(3):
        sh(f"ip -n wan{i} addr add {IP[i]}/24 dev eth0 && ip -n wan{i} link set eth0 txqueuelen 20000 up && ip -n wan{i} route add default dev eth0")
    for i in range(3) if not A.tun else ():
        t = f"ip netns exec wan{i} tc"
        sh(f"{t} qdisc add dev eth0 root handle 1: prio bands 4 priomap {'0 ' * 16}")
        for n, j in enumerate(j for j in range(3) if j != i):
            sh(f"{t} qdisc add dev eth0 parent 1:{n + 2} handle {n + 2}0: netem delay {RTT[min(i, j), max(i, j)] / 2}ms {"loss " + A.loss.replace(",", " ") if A.loss else ""} limit 100000")
            sh(f"{t} filter add dev eth0 protocol ip parent 1: prio 1 u32 match ip dst {IP[j]}/32 flowid 1:{n + 2}")
    for i, j in RTT if shutil.which("ping") else ():
        log(f"ping {SITE[i]}-{SITE[j]}:", sh(f"ip netns exec wan{i} ping -c 3 -i 0.2 -q {IP[j]}").strip().splitlines()[-1])

# A leader's identity is its hostname, so every region has its own.
HOST = ["unshare", "--uts", "sh", "-c", 'hostname "$1" && shift && exec "$@"', "sh"]

def spawn(i, args, name, env=None, cwd=None):
    f = open(f"{OUT}/{name}-{SITE[i]}.log", "ab")
    p = subprocess.Popen(["ip", "netns", "exec", f"wan{i}", *HOST, f"site-{SITE[i]}", *map(str, args)], stdout=f, stderr=f, env={**os.environ, **(env or {})}, cwd=cwd, start_new_session=True)
    p.region, p.name = i, name
    procs.append(p)
    return p

def kill_region(i):
    """Everything in the region at once, as a power cut would."""
    for _ in range(50):
        pids = sh(f"ip netns pids wan{i}", False).split()
        if not pids:
            return
        for p in pids:
            try:
                os.kill(int(p), signal.SIGKILL)
            except OSError:
                pass
        time.sleep(0.05)

def until(what, secs, test, every=0.5):
    began = time.time()
    while time.time() - began < secs:
        try:
            if test():
                log(f"{what}: {time.time() - began:.0f} s")
                return
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
        time.sleep(every)
    raise SystemExit(f"{what}: not within {secs} s")

def has(path, text):
    return text in open(path, errors="replace").read()

# ---- stores: each is an etcd endpoint on every region's loopback
class TupleSky:
    """A domain of three voters, and a storage edge beside each."""
    def __init__(s, name, k):
        s.name, s.dir, s.edge, s.api, s.peer, s.sts = name, f"{OUT}/data/{name}", 2379 + 10 * k, 7001 + 10 * k, 7002 + 10 * k, 7443 + k
    def start(s):
        hosts = ",".join(f"n{i + 1}={IP[i]}:{s.api}:{s.peer}" for i in range(3))
        sh(f"{BIN}/coord-harness provision --dir {s.dir} --hosts {hosts} --issuer-listen 127.0.0.1:{s.sts} --edge-host 127.0.0.1 --edge-port {s.edge}")
        for i in range(3) if A.election else ():
            link, patience = A.election.split("/")
            with open(f"{s.dir}/n{i + 1}/coordd.toml", "a") as f:
                f.write(f"\n[election]\nlink_timeout_millis = {link}\npatience_millis = {patience}\n")
        for i in range(3):
            spawn(i, [f"{BIN}/coord-harness", "start", "--dir", s.dir, "--node", i + 1, "--coordd", f"{BIN}/{A.coordd}", "--init"], f"voter-{s.name}",
                  dict(zip(("COORDD_IDLE_MS", "COORDD_KEEP_ALIVE_MS", "COORDD_PATIENCE_MS"), A.timers.split("/") if A.timers else ())))
            spawn(i, [f"{BIN}/coord-harness", "issuer", "--dir", s.dir], f"issuer-{s.name}")
    def ready(s, tls):
        """`tls`: the store whose certificates all edges use, since an API server has one set."""
        for i in range(3):
            until(f"{s.name} voter {SITE[i]}", 90, lambda: has(f"{OUT}/voter-{s.name}-{SITE[i]}.log", "harness node-ready"))
        e = json.load(open(f"{tls.dir}/harness.json"))["edge"]
        for i in range(3):
            dsn = sh(f"{BIN}/coord-harness dsn --dir {s.dir} --voter {i + 1}").strip()
            spawn(i, [f"{BIN}/kine-coord", "-endpoint", dsn, "-ca-file", f"{s.dir}/roots.pem", "-listener", f"tls://127.0.0.1:{s.edge}",
                "-server-cert-file", e["server_certificate"], "-server-key-file", e["server_key"], "-client-ca-file", e["client_ca"], "-allowed-client", e["allowed_client"]], f"edge-{s.name}")
        for i in range(3):
            until(f"{s.name} edge {SITE[i]}", 60, lambda: has(f"{OUT}/edge-{s.name}-{SITE[i]}.log", "kine-coord: serving"))
    def url(s):
        return f"https://127.0.0.1:{s.edge}"
    def tls(s):
        e = json.load(open(f"{s.dir}/harness.json"))["edge"]
        return e["server_ca"], e["client_certificate"], e["client_key"]

class Etcd:
    def __init__(s, name, k, alone=False):
        s.name, s.alone, s.port, s.peer = name, alone, 2379 + 10 * k, 2380 + 10 * k
    def start(s):
        for i in range(3):
            s.one(i)
    def one(s, i):
        names = [i] if s.alone else range(3)
        a = [f"{BIN}/etcd", "--name", f"r{i}", "--data-dir", f"{OUT}/data/{s.name}-{i}", "--initial-cluster", ",".join(f"r{j}=http://{IP[j]}:{s.peer}" for j in names),
             "--listen-peer-urls", f"http://{IP[i]}:{s.peer}", "--initial-advertise-peer-urls", f"http://{IP[i]}:{s.peer}",
             "--listen-client-urls", f"http://127.0.0.1:{s.port}", "--advertise-client-urls", f"http://127.0.0.1:{s.port}"]
        # Alone: what it holds is worth nothing after a crash, so it need not wait for the disk.
        a += ["--unsafe-no-fsync"] if s.alone else ["--heartbeat-interval", "150", "--election-timeout", "1500"]
        spawn(i, a, f"voter-{s.name}")
    def ready(s, tls):
        for i in range(3):
            until(f"{s.name} etcd {SITE[i]}", 60, lambda: "is healthy" in sh(f"ip netns exec wan{i} {BIN}/etcdctl --endpoints http://127.0.0.1:{s.port} endpoint health", False))
        if not s.alone: # the region that will be lost leads, as it does in our stores
            ctl = lambda i, what: sh(f"ip netns exec wan{i} {BIN}/etcdctl --endpoints http://127.0.0.1:{s.port} {what}", False)
            state = lambda: json.loads(re.search(r"^\[.*\]$", ctl(0, "endpoint status -w json"), re.M)[0])[0]["Status"]
            me = state()["header"]["member_id"]
            until(f"{s.name} etcd led by a", 60, lambda: state()["leader"] == me or [ctl(i, f"move-leader {me:x}") for i in range(3)] and False)
    def url(s):
        return f"http://127.0.0.1:{s.port}"
    def tls(s):
        return None

LOCAL = A.mode in ("local", "cold")

QPS = [f"--kube-api-qps={A.qps}", f"--kube-api-burst={round(1.5 * A.qps)}"]

def controllers(i):
    """k3s's own flags for the two, so that they can run apart from its API server."""
    d, lease = f"{OUT}/data/k3s-{i}/server", "--leader-elect=false" # the site lease is what guards them
    kube = lambda who, k: [f"--{k}={d}/cred/{who}.kubeconfig", f"--authentication-kubeconfig={d}/cred/{who}.kubeconfig", f"--authorization-kubeconfig={d}/cred/{who}.kubeconfig", "--bind-address=127.0.0.1", "--profiling=false", lease]
    sign = [f"--cluster-signing-{k}-{f}-file={d}/tls/{ca}-ca.{'nochain.crt' if f == 'cert' else 'key'}" for k, ca in (("kube-apiserver-client", "client"), ("kubelet-client", "client"), ("kubelet-serving", "server"), ("legacy-unknown", "server")) for f in ("cert", "key")]
    manager = [f"{BIN}/kube-controller-manager", *kube("controller", "kubeconfig"), *sign, "--allocate-node-cidrs=false", "--service-cluster-ip-range=10.43.0.0/16",
        f"--root-ca-file={d}/tls/server-ca.crt", f"--service-account-private-key-file={d}/tls/service.current.key", "--use-service-account-credentials=true",
        f"--node-monitor-grace-period={A.grace}s", f"--node-eviction-rate={A.evict}", f"--secondary-node-eviction-rate={A.evict}", "--node-monitor-period=2s", *QPS]
    return ["sh", "-c", " ".join(manager) + " & " + " ".join([f"{BIN}/kube-scheduler", *kube("scheduler", "kubeconfig"), *QPS]) + " & wait"]

def k3s(i, main, soft):
    cm, api = "--kube-controller-manager-arg=", "--kube-apiserver-arg="
    a = [f"{BIN}/k3s", "server", "--disable-agent", "--data-dir", f"{OUT}/data/k3s-{i}", "--token", "region-loss-demo", "--datastore-endpoint", main.url(),
         "--advertise-address", IP[i], "--node-ip", IP[i], "--bind-address", "0.0.0.0", "--tls-san", "127.0.0.1", "--write-kubeconfig", f"{OUT}/kubeconfig-{SITE[i]}",
         "--flannel-backend", "none", "--disable-network-policy", "--disable-kube-proxy", "--disable-cloud-controller", "--disable-helm-controller", "--egress-selector-mode", "disabled",
         "--disable", "traefik,servicelb,metrics-server,local-storage,coredns",
         cm + f"node-monitor-grace-period={A.grace}s", cm + f"node-eviction-rate={A.evict}", cm + f"secondary-node-eviction-rate={A.evict}", cm + "node-monitor-period=2s", cm + "allocate-node-cidrs=false", # KWOK numbers the pods
         *(w + q[2:] for w in (cm, "--kube-scheduler-arg=") for q in QPS),
         api + f"default-unreachable-toleration-seconds={A.tolerate}", api + f"default-not-ready-toleration-seconds={A.tolerate}"]
    if A.mode == "local":
        a += ["--disable-controller-manager", "--disable-scheduler"]
    elif not LOCAL:
        for who in cm, "--kube-scheduler-arg=":
            a += [who + f"leader-elect-{k}={v}s" for k, v in zip(("lease-duration", "renew-deadline", "retry-period"), A.elect.split("/"))]
    if main.tls():
        ca, cert, key = main.tls()
        a += ["--datastore-cafile", ca, "--datastore-certfile", cert, "--datastore-keyfile", key]
    if soft:
        a.append(api + f"etcd-servers-overrides=coordination.k8s.io/leases#{soft.url()},/events#{soft.url()}")
    return a

def lead(i):
    """What makes the region's voter campaign: SIGUSR1 (bins/coordd/src/election.rs)."""
    return ["--first", f"for p in $(ip netns pids wan{i}); do [ \"$(readlink /proc/$p/exe)\" = {BIN}/{A.coordd} ] && kill -USR1 $p; done; true"] if A.lead else []

def start_k3s(objects, soft):
    for some in [0], [1, 2]: # the first writes what the others then find
        for i in some:
            spawn(i, k3s(i, objects, soft), "k3s")
        for i in some:
            until(f"k3s {SITE[i]}", 150, lambda: ready(i))

def kubectl(i, *a):
    return sh(f"ip netns exec wan{i} {BIN}/kubectl --kubeconfig {OUT}/kubeconfig-{SITE[i]} {' '.join(a)}")

def ready(i, port=6443):
    cert = f"{OUT}/kubeconfig-{SITE[i]}"
    return os.path.exists(cert) and sh(f"ip netns exec wan{i} {BIN}/kubectl --kubeconfig {cert} --server https://127.0.0.1:{port} --request-timeout 3s get --raw /readyz", False).strip() == "ok"

# ---- what the run cost
TICK = os.sysconf("SC_CLK_TCK")
def usage():
    """CPU seconds and bytes written to disk by role and region, and bytes each region sent."""
    cpu, disk, net = collections.Counter(), collections.Counter(), {}
    for i in range(3):
        for p in sh(f"ip netns pids wan{i}", False).split():
            try:
                cmd = open(f"/proc/{p}/cmdline").read().split("\0")
                stat = open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split()
                io = dict(l.split(": ") for l in open(f"/proc/{p}/io").read().splitlines())
            except (OSError, ValueError):
                continue
            exe, text = os.path.basename(cmd[0]).replace(A.coordd, "coordd"), " ".join(cmd)
            role = {"coordd": "store", "etcd": "store", "kine-coord": "edge", "k3s": "k3s", "k3s-server": "k3s", "kwok": "kwok", "tool": "tool", "kube-controller-manager": "k3s", "kube-scheduler": "k3s"}.get(exe.split(" ")[0])
            if exe.startswith("k3s"): # it renames itself
                role = "k3s"
            if not role:
                continue
            if role == "store":
                cwd = os.readlink(f"/proc/{p}/cwd")
                role = "store-soft" if "/soft" in cwd + text else "store-main"
            cpu[role] += (int(stat[11]) + int(stat[12])) / TICK
            disk[role] += int(io["write_bytes"])
        net[SITE[i]] = int(sh(f"ip netns exec wan{i} cat /sys/class/net/eth0/statistics/tx_bytes", False) or 0) if os.path.exists(f"/var/run/netns/wan{i}") else 0
    return dict(cpu=cpu, disk=disk, net=net, t=time.time())

def store_ops(regions):
    """Writes that the API servers sent to their stores, by resource."""
    n = collections.Counter()
    for i in regions:
        for l in kubectl(i, "get --raw /metrics").splitlines():
            m = re.match(r'etcd_request_duration_seconds_count\{(.*)\} (\S+)', l)
            if m:
                lab = dict(re.findall(r'(\w+)="([^"]*)"', m[1]))
                if lab["operation"] in ("create", "update", "delete"):
                    n[lab.get("resource") or lab.get("type", "?")] += float(m[2])
    return n

def quant(rows, a, b):
    """Latency of the writes due in [a, b), in ms, from when each was due."""
    v = sorted((float(r["end"]) - float(r["due"])) * 1000 for r in rows if a <= float(r["due"]) < b)
    q = lambda f: round(v[min(len(v) - 1, int(f * len(v)))], 1) if v else None
    return dict(n=len(v), p50=q(.5), p99=q(.99), max=q(1))

def main():
    shutil.rmtree(OUT, ignore_errors=True)
    os.makedirs(f"{OUT}/data")
    net_up()
    kind = TupleSky if A.store == "tuplesky" else Etcd
    objects = kind("main", 0)
    soft = None if A.mode == "one" else kind("soft", 1) if A.mode == "split" else Etcd("soft", 1, alone=True)
    stores = [s for s in (objects, soft) if s]
    for s in stores:
        s.start()
    for s in stores:
        s.ready(objects)
    active = [0] if LOCAL else [0, 1, 2]
    if LOCAL:
        ca = ["--ca", objects.tls()[0], "--cert", objects.tls()[1], "--cert-key", objects.tls()[2]] if objects.tls() else []
        warm = A.mode == "local"
        if warm:
            start_k3s(objects, soft)
        for i in range(3):
            spawn(i, [f"{BIN}/tool", "site", "--etcd", objects.url(), "--id", SITE[i], "--hold", f"{A.hold}s", "--ttl", f"{A.hold + 1}s", "--tell", "0.0.0.0:9444", *lead(i), *ca, "--",
                *(controllers(i) if warm else k3s(i, objects, soft))], "site")
            if i == 0:
                until("site a", 150, lambda: ready(0) and " holds the site lease" in open(f"{OUT}/site-a.log").read())
        for i in range(3): # a region's nodes prefer their own API server
            order = [IP[i], *(ip for ip in IP if ip != IP[i])]
            spawn(i, [f"{BIN}/tool", "proxy", "--listen", "127.0.0.1:8443", "--to", ",".join(order), *(["--check", "http://%s:9444/"] if warm else [])], "proxy")
            open(f"{OUT}/client-{SITE[i]}", "w").write(open(f"{OUT}/kubeconfig-a").read().replace(":6443", ":8443"))
        port, conf = 8443, lambda i: f"{OUT}/client-{SITE[i]}"
    else:
        start_k3s(objects, soft)
        port, conf = 6443, lambda i: f"{OUT}/kubeconfig-{SITE[i]}"
    server = f"https://127.0.0.1:{port}"
    for i in range(3):
        spawn(i, [f"{BIN}/kwok", "--kubeconfig", conf(i), "--manage-all-nodes=false", f"--manage-nodes-with-label-selector=site={SITE[i]}", "--node-lease-duration-seconds=0", "--config", f"{HERE}/stages.yaml",
            "--cidr", f"100.{64 + i}.0.0/16", "--node-ip", IP[i], "--server-address", "127.0.0.1:10247"], "kwok")
    began = time.time()
    many = [subprocess.Popen(["ip", "netns", "exec", f"wan{i}", f"{BIN}/tool", "nodes", "--kubeconfig", conf(i), "--server", server, "--region", SITE[i], "--n", str(A.nodes // 3)]) for i in range(3)]
    if any(p.wait() for p in many):
        raise SystemExit("nodes were not created")
    log(f"{A.nodes} nodes created in {time.time() - began:.0f} s")
    for i in range(3):
        spawn(i, [f"{BIN}/tool", "beat", "--kubeconfig", conf(i), "--server", server, "--region", SITE[i], "--n", A.nodes // 3, "--every", f"{A.beat}s", "--out", f"{OUT}/beat-{SITE[i]}.csv"], "beat")
    spawn(1, [f"{BIN}/tool", "watch", "--kubeconfig", conf(1), "--server", server, "--out", f"{OUT}/watch.csv"], "watch")
    def counts(until_t=1e18):
        c = collections.Counter()
        for r in csv.reader(open(f"{OUT}/watch.csv")):
            if len(r) == 3 and float(r[0]) <= until_t:
                c[r[1]] = int(r[2])
        return c
    until("nodes ready", 180, lambda: sum(v for k, v in counts().items() if k.startswith("nodes")) == A.nodes // 3 * 3)
    until("nodes open to pods", 300, lambda: sum(v for k, v in counts().items() if k.startswith("open")) == A.nodes // 3 * 3)
    json.dump({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "web"}, "spec": {"replicas": A.pods, "selector": {"matchLabels": {"app": "web"}},
        "template": {"metadata": {"labels": {"app": "web"}}, "spec": {"containers": [{"name": "c", "image": "fake"}], "automountServiceAccountToken": False,
            "topologySpreadConstraints": [{"maxSkew": 1, "topologyKey": "topology.kubernetes.io/zone", "whenUnsatisfiable": "ScheduleAnyway", "labelSelector": {"matchLabels": {"app": "web"}}}]}}}}, open(f"{OUT}/web.json", "w"))
    kubectl(0, f"apply -f {OUT}/web.json")
    until("pods running", 180, lambda: sum(v for k, v in counts().items() if k.startswith("pods")) >= A.pods)
    time.sleep(A.beat + 2) # every node has renewed its lease once
    secs = A.steady + (A.after if A.fault != "none" else 0)
    for i in range(3):
        spawn(i, [f"{BIN}/tool", "probe", "--kubeconfig", conf(i), "--server", server, "--id", SITE[i], "--secs", secs, "--out", f"{OUT}/probe-{SITE[i]}.csv"], "probe")
    time.sleep(3)
    t0, u0, o0 = time.time(), usage(), store_ops(active)
    time.sleep(max(0, A.steady - 4))
    u1, o1 = usage(), store_ops(active)
    t1 = u1["t"] - 1 # not the writes that the fault catches
    span = u1["t"] - u0["t"]
    res = dict(mode=A.mode, store=A.store, rtt=A.rtt, nodes=A.nodes, pods=A.pods, fault=A.fault, grace=A.grace, tolerate=A.tolerate, evict=A.evict, beat=A.beat, hold=A.hold, elect=A.elect, timers=A.timers, election=A.election, loss=A.loss, qps=A.qps, lead=A.lead)
    res["writes_per_s"] = {k: round((v - o0[k]) / span, 1) for k, v in o1.most_common() if (v - o0[k]) / span >= 0.05}
    res["cpu_cores"] = {k: round((u1["cpu"][k] - u0["cpu"][k]) / span, 3) for k in u1["cpu"]}
    res["disk_KBps"] = {k: round((u1["disk"][k] - u0["disk"][k]) / span / 1e3, 1) for k in u1["disk"] if u1["disk"][k] - u0["disk"][k] > 1000}
    res["cross_region_KBps"] = round(sum(u1["net"][r] - u0["net"][r] for r in SITE) / span / 1e3, 1)
    log(json.dumps(res))
    hit = None
    if A.fault != "none":
        before = counts()
        hit = time.time()
        if A.fault == "kill":
            kill_region(0)
        else:
            sh("ip -n wan0 link set eth0 down")
        log(f"region a {'killed' if A.fault == 'kill' else 'cut off'}")
        time.sleep(A.after)
    live = [1, 2] if A.fault != "none" else [0, 1, 2]
    for p in procs:
        if p.name == "probe" and p.region in live:
            p.wait(timeout=150)
    res["steady_ms"], res["lease_ms"], res["lost"] = {}, {}, {}
    for i in range(3):
        rows = [r for r in csv.DictReader(open(f"{OUT}/beat-{SITE[i]}.csv")) if r["code"]]
        res["lease_ms"][SITE[i]] = quant(rows, t0, t1)
        if hit and i in live:
            res.setdefault("lease_after_ms", {})[SITE[i]] = quant(rows, hit + 60, 1e18)
    gap = []
    for i in range(3):
        try:
            rows = list(csv.DictReader(open(f"{OUT}/probe-{SITE[i]}.csv")))
        except OSError:
            continue
        rows = [r for r in rows if r["end"]]
        res["steady_ms"][SITE[i]] = quant(rows, t0, t1)
        if hit and i in live:
            good = sorted(float(r["end"]) for r in rows if r["code"] == "200")
            late = [x for x in good if x > hit]
            gap.append(round(max(b - a for a, b in zip([max(x for x in good if x <= hit), *late], late)), 2))
            res.setdefault("after_ms", {})[SITE[i]] = quant(rows, hit + 60, 1e18)
            res.setdefault("failed", {})[SITE[i]] = sum(r["code"] != "200" for r in rows)
        if i in live:
            last = [l for l in open(f"{OUT}/probe-{SITE[i]}.log").read().splitlines() if l.startswith("{") or l.startswith("LOST")]
            res["lost"][SITE[i]] = json.loads(last[-1])["lost"] if last and last[-1].startswith("{") else last
    if hit:
        res["api_write_gap_s"] = dict(zip("bc", gap))
        rows = [(float(r[0]) - hit, r[1], int(r[2])) for r in csv.reader(open(f"{OUT}/watch.csv")) if len(r) == 3]
        first = lambda key, test: next((round(t, 1) for t, k, n in rows if t > 0 and k == key and test(n)), None)
        res["nodes_a_seen_down_s"] = [first("nodes-a", lambda n: n < before["nodes-a"]), first("nodes-a", lambda n: n == 0)]
        now, back = collections.Counter(before), None
        floor = A.pods
        for t, k, n in rows:
            if t <= 0:
                continue
            now[k] = n
            there = now["pods-b"] + now["pods-c"]
            if back is None and there >= A.pods:
                back = round(t, 1)
        res["pods_before"] = {k: v for k, v in before.items() if k.startswith("pods")}
        res["pods_back_s"] = back
        res["pods_bc_at_end"] = now["pods-b"] + now["pods-c"]
        res["nodes_bc_flapped"] = min([n - before[k] for t, k, n in rows if t > 0 and k in ("nodes-b", "nodes-c")], default=0)
        res["sites"] = [l.strip() for i in range(3) for l in (open(f"{OUT}/site-{SITE[i]}.log", errors="replace") if LOCAL else ()) if re.match(r"\d+\.\d+ site", l) and "renewal" not in l and "store" not in l]
        res["sites"] = [f"{float(l.split()[0]) - hit:+.2f} s {l.split(' ', 1)[1]}" for l in sorted(res["sites"])]
    json.dump(res, open(f"{OUT}/result.json", "w"), indent=1)
    log(json.dumps(res, indent=1))

if __name__ == "__main__":
    try:
        main()
    finally:
        for i in range(3):
            kill_region(i)
        net_down()
        for f in glob.glob(f"{OUT}/data/**/coordd.log", recursive=True):
            shutil.copy(f, f"{OUT}/" + "-".join(f[len(OUT) + 6:].split("/")))
        sh(f"rm -rf {OUT}/data/k3s-*/data {OUT}/data/soft {OUT}/data/main", False)
