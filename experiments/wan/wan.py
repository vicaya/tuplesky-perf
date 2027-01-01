#!/usr/bin/env python3
"""Write latency by region: TupleSky's frame ballots, QuePaxa and etcd on the same three
emulated regions. One network namespace a region; every link delayed by `tc netem`, half
the round trip each way. Load runs in the writer's own region, against that region's node.

  sudo wan.py --out DIR --bin DIR [--rtt AB/AC/BC] [--order N] [--systems a,b] [--quick]

`--rtt 0` leaves the delays out, to try the script on a kernel without netem."""
import argparse, csv, json, os, shutil, signal, subprocess, sys, time

P = argparse.ArgumentParser()
P.add_argument("--out", required=True)
P.add_argument("--bin", required=True)
P.add_argument("--rtt", default="100/100/100")
P.add_argument("--order", type=int, default=0)
P.add_argument("--systems", default="quepaxa,quepaxa-placement,etcd,tuplesky-relay,tuplesky-fanout")
P.add_argument("--value-bytes", type=int, default=256)
P.add_argument("--only", default="", help="scenarios to run, by name; all without it")
P.add_argument("--max-callers", type=int, default=96, help="our sessions in a region, each with one request out")
P.add_argument("--tun", action="store_true", help="delay packets in a process of ours, for a kernel without netem")
P.add_argument("--secs", type=int, default=0)
P.add_argument("--quick", action="store_true")
A = P.parse_args()
OUT, BIN = os.path.abspath(A.out), os.path.abspath(A.bin)
IP = ["10.77.0.1", "10.77.0.2", "10.77.0.3"]
R = "ABC"
RTT = {}
if A.rtt != "0":
    ab, ac, bc = map(float, A.rtt.split("/"))
    RTT = {(0, 1): ab, (0, 2): ac, (1, 2): bc}
SECS = A.secs or (2 if A.quick else 25)
procs = []

def sh(cmd, check=True):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if check and r.returncode:
        sys.exit(f"{cmd}\n{r.stdout}{r.stderr}")
    return r.stdout + r.stderr

def log(*a, sep=" "):
    print(time.strftime("%H:%M:%S"), *a, sep=sep, flush=True)

router = None

def net_down():
    if router:
        router.kill()
    for i in range(3):
        sh(f"ip netns del wan{i}; ip link del wv{i}", False)
    sh("ip link del wanbr", False)

def net_up_tun():
    """Without netem: a process that carries the packets between TUN devices (delay.c)."""
    net_down()
    for i in range(3):
        sh(f"ip netns add wan{i} && ip -n wan{i} link set lo up")
    global router
    router = subprocess.Popen([f"{BIN}/delay", *A.rtt.split("/")], stdout=open(f"{OUT}/delay.log", "wb"), stderr=subprocess.STDOUT)
    time.sleep(0.5)
    for i in range(3):
        sh(f"ip -n wan{i} addr add {IP[i]}/24 dev eth0 && ip -n wan{i} link set eth0 txqueuelen 20000 up")
    for i, j in RTT:
        got = sh(f"ip netns exec wan{i} ping -c 4 -i 0.2 -q {IP[j]} || true").strip().splitlines()[-1:]
        log(f"ping {R[i]}-{R[j]}: {got}")

def net_up():
    if A.tun:
        return net_up_tun()
    net_down()
    sh("ip link add wanbr type bridge && ip link set wanbr up")
    for i in range(3):
        sh(f"ip netns add wan{i} && ip link add wv{i} type veth peer name eth0 netns wan{i}")
        sh(f"ip link set wv{i} master wanbr up && ip -n wan{i} link set lo up")
        sh(f"ip -n wan{i} addr add {IP[i]}/24 dev eth0 && ip -n wan{i} link set eth0 up")
    for i in range(3) if RTT else ():
        t = f"ip netns exec wan{i} tc"
        sh(f"{t} qdisc add dev eth0 root handle 1: prio bands 4 priomap {'0 ' * 16}")
        for n, j in enumerate(j for j in range(3) if j != i):
            ms = RTT[min(i, j), max(i, j)] / 2
            sh(f"{t} qdisc add dev eth0 parent 1:{n + 2} handle {n + 2}0: netem delay {ms}ms limit 100000")
            sh(f"{t} filter add dev eth0 protocol ip parent 1: prio 1 u32 match ip dst {IP[j]}/32 flowid 1:{n + 2}")
    for i, j in RTT:
        got = sh(f"ip netns exec wan{i} ping -c 4 -i 0.2 -q {IP[j]}").strip().splitlines()[-1]
        log(f"ping {R[i]}-{R[j]}: {got}")

def spawn(i, args, name, env=None):
    f = open(f"{OUT}/{name}.log", "ab")
    p = subprocess.Popen(["ip", "netns", "exec", f"wan{i}", *args], stdout=f, stderr=f,
                         env={**os.environ, **(env or {})}, start_new_session=True)
    p.region, p.name = i, name
    procs.append(p)
    return p

def stop_all():
    for p in procs:
        if p.poll() is None:
            os.killpg(p.pid, signal.SIGKILL)
        p.wait()
    procs.clear()
    # What they started holds its ports until it is gone too.
    for i in range(3):
        for _ in range(100):
            if not sh(f"ip netns pids wan{i}", False).strip():
                break
            time.sleep(0.1)

class QuePaxa:
    protocol = "etcd"
    extra = []
    settle = 5
    def start(self, d):
        members = ",".join(f"{i}={IP[i]}:7000" for i in range(3))
        self.nodes = [spawn(i, [f"{BIN}/kv-tokio", "--id", str(i), "--members", members, "--client", f"{IP[i]}:7100",
            "--etcd", f"{IP[i]}:2379", "--data", f"{d}/{i}", "--bootstrap", "--leader-order", "0,1,2",
            # The timers QuePaxa's own WAN benchmark uses (bench/etcd/wan.sh).
            "--retransmit-ms", "400", "--hedge-max-ms", "3000", *self.extra], f"{self.name}-{i}") for i in range(3)]
    def kill(self, i):
        os.killpg(self.nodes[i].pid, signal.SIGKILL)
    def leader(self):
        return next(i for i, s in enumerate(self.state()) if "leader_position: 0" in s)
    def state(self):
        out = []
        for i in range(3):
            out.append(sh(f"echo STATS | timeout 2 ip netns exec wan{i} python3 -c \"import socket;s=socket.create_connection(('{IP[i]}',7100),2);s.sendall(b'STATS\\n');print(s.recv(4000).decode())\"", False).strip()[:560])
        return out

class Placement(QuePaxa):
    # Its defaults are 3 min and 10 min: shortened so that a run sees the leader move.
    extra = ["--placement", "on", "--placement-periods", "10000,20000"]
    settle = 45

class Etcd:
    protocol = "etcd"
    settle = 5
    def start(self, d):
        cluster = ",".join(f"r{i}=http://{IP[i]}:2380" for i in range(3))
        self.nodes = [spawn(i, [f"{BIN}/etcd", "--name", f"r{i}", "--data-dir", f"{d}/{i}", "--initial-cluster", cluster,
            "--listen-peer-urls", f"http://{IP[i]}:2380", "--initial-advertise-peer-urls", f"http://{IP[i]}:2380",
            "--listen-client-urls", f"http://{IP[i]}:2379", "--advertise-client-urls", f"http://{IP[i]}:2379",
            # etcd's tuning guide: the largest round trip, and ten of them.
            "--heartbeat-interval", "150", "--election-timeout", "1500"], f"{self.name}-{i}") for i in range(3)]
        eps = ",".join(f"http://{ip}:2379" for ip in IP)
        for _ in range(60):
            time.sleep(1)
            try:
                st = json.loads(sh(f"ip netns exec wan0 {BIN}/etcdctl --endpoints {eps} endpoint status -w json 2>/dev/null", False))
            except ValueError:
                continue
            if len(st) < 3 or not st[0]["Status"].get("leader"):
                continue
            lead, want = st[0]["Status"]["leader"], st[0]["Status"]["header"]["member_id"]
            if lead == want:
                return
            at = next(s["Endpoint"] for s in st if s["Status"]["header"]["member_id"] == lead)
            sh(f"ip netns exec wan0 {BIN}/etcdctl --endpoints {at} move-leader {want:x}", False)
        sys.exit("etcd: no leader in region A")
    kill = QuePaxa.kill
    def state(self):
        eps = ",".join(f"http://{ip}:2379" for ip in IP)
        return sh(f"ip netns exec wan1 {BIN}/etcdctl --endpoints {eps} endpoint status -w table", False).splitlines()[-4:]

class TupleSky:
    protocol = "native"
    env = {}
    coordd = "coordd"
    settle = 5
    def start(self, d):
        self.dir = d
        hosts = ",".join(f"n{i + 1}={IP[i]}:7001:7002" for i in range(3))
        sh(f"{BIN}/coord-harness provision --dir {d} --hosts {hosts}")
        self.nodes = [spawn(i, [f"{BIN}/coord-harness", "start", "--dir", d, "--node", str(i + 1), "--coordd",
            f"{BIN}/{self.coordd}", "--init"], f"{self.name}-{i}", self.env) for i in range(3)]
        began = time.time()
        for _ in range(60):
            time.sleep(1)
            if all("harness node-ready" in open(f"{OUT}/{self.name}-{i}.log").read() for i in range(3)):
                log(f"{self.name} ready in {time.time() - began:.0f} s")
                return
        for i in range(3):
            print(f"-- node {i + 1}\n" + sh(f"tail -n 25 {d}/n{i + 1}/coordd.log | cut -c1-500", False))
        print(sh("df -h . ; cat /proc/pressure/io; grep -E 'Dirty|Writeback:' /proc/meminfo", False))
        sys.exit("tuplesky: not ready")
    def kill(self, i):
        os.killpg(self.nodes[i].pid, signal.SIGKILL)
        sh(f"kill -9 $(cat {self.dir}/n{i + 1}/coordd.pid)", False)
    def state(self):
        for i in range(3):
            shutil.copy(f"{self.dir}/n{i + 1}/coordd.log", f"{OUT}/{self.name}-{i}.coordd.log")
        return [sh(f"grep -o '\"relay\":{{[^}}]*}}' {self.dir}/n{i + 1}/coordd.log | tail -1", False).strip() for i in range(3)]

class FanOut(TupleSky):
    env = {"WAN_EXPERIMENT_FANOUT": "1"}

class Here(TupleSky):
    """Followers count votes and answer the writer beside them."""
    env = {"COORDD_COUNT_HERE": "1"}

class Window(TupleSky):
    """A stream's receive window that holds the largest frame."""
    env = {"WAN_EXPERIMENT_STREAM_WINDOW": str(2 << 20)}

class HereStreams(TupleSky):
    """As tuplesky-here, with more requests of a region on their way to the leader at once."""
    env = {"COORDD_COUNT_HERE": "1", "WAN_EXPERIMENT_UNARY_STREAMS": "1024"}

class HereBoth(TupleSky):
    """As tuplesky-here-streams, with the larger stream window too."""
    env = {**HereStreams.env, **Window.env}

SYSTEMS = {"tuplesky-here-both": HereBoth, "tuplesky-here": Here, "tuplesky-here-streams": HereStreams, "tuplesky-window": Window, "quepaxa": QuePaxa, "quepaxa-placement": Placement, "etcd": Etcd, "tuplesky-relay": TupleSky, "tuplesky-fanout": FanOut}
class Before(TupleSky):
    """The build before the transport's limits were changed."""
    coordd = "coordd-before"

class Drop(TupleSky):
    """The transport's changes alone: a follower drops what came early."""
    env = {"WAN_EXPERIMENT_DROP": "1"}

SYSTEMS |= {"v-before": Before, "v-drop": Drop, "v-main": TupleSky}
instance = [0]

def disks():
    """What all disks have written: bytes, flushes, and the milliseconds that writes took."""
    rows = [l.split() for l in open("/proc/diskstats")]
    rows = [r for r in rows if os.path.exists(f"/sys/block/{r[2]}/device")]
    return [sum(int(r[9]) * 512 for r in rows), sum(int(r[18]) for r in rows if len(r) > 19), sum(int(r[10]) for r in rows), sum(int(r[7]) for r in rows)]

def load(system, regions, rate, secs, tag, gets=0.0, kill_at=None, kill=0):
    """One generator a region, at `rate` each, started together."""
    if A.only and tag not in A.only.split(","):
        return
    callers = min(A.max_callers, max(12, int(rate * 1.5)))
    # Our sessions bind before the start, sixteen at a time, over the emulated links.
    begin = time.time() + (6 + callers / 6 if system.protocol == "native" else 2)
    gens = []
    for r in regions:
        path = f"{OUT}/{system.name}.{tag}.{R[r]}.csv"
        common = ["--rate", str(rate), "--secs", str(secs), "--gets", str(gets[r] if isinstance(gets, list) else gets), "--seed", str(1000 * (r + 1) + len(tag)),
                  "--start-at", str(int(begin * 1000)), "--samples", path]
        if system.protocol == "etcd":
            cmd = [f"{BIN}/kv-bench", "--protocol", "etcd", "--targets", f"{IP[r]}:2379", "--conns", "4", "--size", str(A.value_bytes + 9), *common]
        else:
            cmd = [f"{BIN}/wan-load", "--dir", system.dir, "--voter", str(r), "--instance", str(instance[0]),
                   "--callers", str(callers), "--value-bytes", str(A.value_bytes), *common]
            instance[0] += callers
        gens.append((r, path, spawn(r, cmd, f"{system.name}-load")))
    time.sleep(max(0, begin - time.time()))
    wrote, since = disks(), time.time()
    if kill_at is not None:
        time.sleep(max(0, begin + kill_at - time.time()))
        system.kill(kill)
    for r, path, p in gens:
        try:
            code = p.wait(timeout=secs + 60)
        except subprocess.TimeoutExpired:
            code = "timeout"
        if r == regions[-1]:
            took, now = time.time() - since, disks()
            d = [b - a for a, b in zip(wrote, now)]
            log(f"{system.name} {tag}: {took:.0f} s, disks {d[0] / took / 1e6:.0f} MB/s, {d[1] / took:.0f} flushes/s, {d[3] / took:.0f} writes/s of {d[2] / max(1, d[3]):.1f} ms")
        procs.remove(p) if p.poll() is not None else None
        if code:
            log(f"{system.name} {tag} {R[r]}: load ended with {code}")
            continue
        rows = [(int(a), int(b), c) for a, b, c in list(csv.reader(open(path)))[1:]]
        ok = sorted((b - a) / 1000 for a, b, c in rows if c == "Ok")
        bad = [c for a, b, c in rows if c != "Ok"]
        q = lambda f: round(ok[min(len(ok) - 1, int(f * len(ok)))], 1) if ok else None
        rec = dict(system=system.name, rtt=A.rtt, order=A.order, value=A.value_bytes, max_callers=A.max_callers, scenario=tag, region=R[r], rate=rate, writers=len(regions),
                   n=len(rows), ok=len(ok), errors=len(bad), p10=q(.1), p50=q(.5), p90=q(.9), p99=q(.99))
        if kill_at is not None:
            done = sorted(b / 1e6 for a, b, c in rows if c == "Ok")
            late = [x for x in done if x > kill_at]
            before = max([x for x in done if x <= kill_at], default=0)
            rec["gap_s"] = round(max((b - a for a, b in zip([before, *late], late)), default=-1), 2)
            rec["why"] = sorted(set(bad))[:4]
        with open(f"{OUT}/results.jsonl", "a") as f:
            f.write(json.dumps(rec) + "\n")
        log(json.dumps({k: v for k, v in rec.items() if k not in ("rtt", "order")}))

def run(name):
    system = SYSTEMS[name]()
    system.name = name
    d = f"{os.environ.get('WAN_STORES', OUT)}/data-{name}"
    os.makedirs(d, exist_ok=True)
    system.start(d)
    try:
        time.sleep(system.settle if name != "quepaxa-placement" else 5)
        load(system, [0, 1, 2], 5, SECS if A.quick else 4, "warm")
        for r in range(3):
            if name == "quepaxa-placement" and not A.quick:
                load(system, [r], 10, system.settle, f"move-{R[r]}")
            load(system, [r], 10, SECS, f"one-{R[r]}")
        if name == "quepaxa-placement" and not A.quick:
            load(system, [1], 10, system.settle, "move-B-again") # the leader was left in C
        for rate in (50, 150):
            load(system, [1], rate, SECS, f"one-B-{rate}")
        for rate in (1, 5, 20, 100, 300):
            load(system, [0, 1, 2], rate, SECS if rate > 1 else SECS * 2, f"all-{rate}")
        load(system, [0, 1, 2], 10, SECS, "reads", gets=1.0)
        # Reads in B while A and C write as much as in all-100.
        load(system, [0, 1, 2], 100, SECS, "reads-busy", gets=[0.0, 1.0, 0.0])
        log(name, *system.state(), sep="\n    ")
        lead = system.leader() if isinstance(system, QuePaxa) else 0
        log(name, "leader in region", R[lead])
        load(system, [r for r in range(3) if r != lead], 20, 5 if A.quick else 35, "crash", kill_at=1 if A.quick else 10, kill=lead)
        system.state()
    finally:
        stop_all()
        shutil.rmtree(d, ignore_errors=True)

if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    names = A.systems.split(",")
    k = A.order % len(names)
    net_up()
    try:
        for name in names[k:] + names[:k]:
            log("==", name)
            run(name)
    finally:
        stop_all()
        net_down()
