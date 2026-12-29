"""THROWAWAY: repeat the connect phase and keep the packets of one that hangs."""
import argparse, collections, json, pathlib, struct, subprocess, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import lab

p = argparse.ArgumentParser()
p.add_argument("--bins"), p.add_argument("--rtt-ms", type=float), p.add_argument("--minutes", type=float)
p.add_argument("--workers", default="0"), p.add_argument("--out", type=pathlib.Path)
o = p.parse_args()
o.out.mkdir(parents=True, exist_ok=True)
a = argparse.Namespace(voters=5, profile="replay", workers=0, server_cpus="0-2", client_cpus="3", callers=100, ops=100,
                       warmup=1, mix="put=100", keyspace=1000, hot_keys=3, value_bytes=32, disks=None)
settings = {"runtime.worker_threads": o.workers} if o.workers != "default" else {}
state = pathlib.Path("/dev/shm/diag")
lab.clear(a, state); state.mkdir(parents=True)
side = lab.TupleSky(pathlib.Path(o.bins).resolve(), settings)
side.up(a, state)
link = lab.Link(o.rtt_ms, "")
link.up(side.link_rules, side.server_ports)
S = " or ".join(f"port {x}" for x in side.server_ports)
src = " or ".join(f"src port {x}" for x in side.server_ports); dst = " or ".join(f"dst port {x}" for x in side.server_ports)
flt = f"udp and ({S}) and not (({src}) and ({dst}))"


def flows(path):
    raw = path.read_bytes()
    magic = struct.unpack("<I", raw[:4])[0]
    ns = magic == 0xA1B23C4D
    at, out = 24, collections.defaultdict(list)
    while at + 16 <= len(raw):
        s, f, incl, orig = struct.unpack("<IIII", raw[at:at + 16])
        pkt = raw[at + 16:at + 16 + incl]; at += 16 + incl
        ip = pkt[14:]
        if len(ip) < 28 or ip[0] >> 4 != 4: continue
        ihl = (ip[0] & 15) * 4
        sp, dp, ln, _ = struct.unpack(">HHHH", ip[ihl:ihl + 8])
        q = ip[ihl + 8:]
        t = s + f / (1e9 if ns else 1e6)
        up = dp in side.server_ports
        kind = "short"
        if q and q[0] & 0x80:
            kind = ["initial", "0rtt", "handshake", "retry"][(q[0] >> 4) & 3]
            dl = q[5]; dcid = q[6:6 + dl].hex(); sl = q[6 + dl]; scid = q[7 + dl:7 + dl + sl].hex()
            kind += f" d={dcid} s={scid}"
        elif len(q) > 9:
            kind += f" d={q[1:9].hex()}"
        out[(sp if up else dp, dp if up else sp)].append((t, ">" if up else "<", ln - 8, kind))
    return out


deadline = time.time() + o.minutes * 60
runs = fails = 0
while time.time() < deadline:
    cap = o.out / f"{runs}.pcap"
    dump = subprocess.Popen(["sudo", "tcpdump", "-i", "lo", "-B", "65536", "-s", "128", "-U", "-w", str(cap), flt], stderr=subprocess.PIPE, text=True)
    time.sleep(0.5)
    clients = [(i, subprocess.Popen(lab.pinned(a.client_cpus, side.load(a, state, o.out / f"r{i}.json")), stderr=subprocess.PIPE, stdout=subprocess.DEVNULL, text=True)) for i in range(2)]
    bad = []
    for i, c in clients:
        _, err = c.communicate()
        if c.returncode: bad.append((i, err.strip()[-300:]))
    subprocess.run(["sudo", "pkill", "-INT", "tcpdump"]); _, err = dump.communicate()
    runs += 1
    if bad:
        fails += 1
        print(f"run {runs}: {bad}; tcpdump {err.strip().splitlines()[-3:]}", flush=True)
        for (c, s), rows in flows(cap).items():
            first, last = rows[0][0], rows[-1][0]
            down = sum(n for _, d, n, _ in rows if d == "<")
            if last - first > 3 and sum(1 for r in rows if r[1] == ">") < 40 and len(rows) < 60:
                quiet = max(b[0] - x[0] for x, b in zip(rows, rows[1:])) if len(rows) > 1 else 0
                if quiet > 0.5 and rows[-1][0] - rows[0][0] < 7:
                    plane = "api" if side.server_ports.index(s) % 2 == 0 else "peer"
                    print(f"  flow {c}->{s} ({plane}) {len(rows)} packets, {last - first:.2f} s, {down} bytes down")
                    for t, d, n, k in rows[:45]: print(f"    {t - first:7.4f} {d} {n:5d} {k}")
        if fails > 3: cap.unlink()
    else:
        cap.unlink()
    if runs % 20 == 0: print(f"{runs} runs, {fails} failed", flush=True)
print(f"rtt {o.rtt_ms} workers {o.workers}: {runs} runs of 200 connects, {fails} failed", flush=True)
link.down(); side.down()
