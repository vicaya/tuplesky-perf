"""Repeat short clients against one cluster until a voter stops answering; keep its logs, memory and file sizes."""
import argparse, pathlib, subprocess, sys, time, shutil
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import lab
bins, out, end = pathlib.Path(sys.argv[1]).resolve(), pathlib.Path(sys.argv[2]), time.time() + 60 * float(sys.argv[3])
a = argparse.Namespace(voters=5, profile="replay", workers=0, server_cpus="0-2", client_cpus="3", callers=100, ops=100,
                       warmup=1, mix="put=100", keyspace=1000, hot_keys=3, value_bytes=32, disks=None)
state = pathlib.Path("/dev/shm/wedge"); out.mkdir(parents=True, exist_ok=True)
subprocess.run(["rm", "-rf", str(state)]); state.mkdir(parents=True)
side = lab.TupleSky(bins, {"runtime.worker_threads": "0"}); side.up(a, state)
def shape():
    rows = []
    for i in range(1, 6):
        d = state / f"n{i}"
        pids = subprocess.run(["pgrep", "-f", f"coordd.*{d}/"], capture_output=True, text=True).stdout.split()
        rss = 0; fds = 0
        for p in pids:
            try:
                rss = max(rss, int(next(l for l in open(f"/proc/{p}/status") if l.startswith("VmRSS")).split()[1]) // 1024)
                fds = max(fds, len(list(pathlib.Path(f"/proc/{p}/fd").iterdir())))
            except Exception: pass
        du = subprocess.run(["du", "-sm", str(d)], capture_output=True, text=True).stdout.split()[0]
        rows.append(f"n{i}: {len(pids)}p {rss}M {fds}fd {du}MB")
    return "; ".join(rows)
runs = bad_row = 0
t0 = time.time()
while bad_row < 4 and time.time() < end:
    cl = [subprocess.Popen(lab.pinned(a.client_cpus, side.load(a, state, out / f"r{i}.json")), stderr=subprocess.PIPE, stdout=subprocess.DEVNULL, text=True) for i in range(2)]
    bad = [(i, c.communicate()[1].strip()[-200:]) for i, c in enumerate(cl)]
    bad = [b for b, c in zip(bad, cl) if c.returncode]
    runs += 1
    refused = sum("refused" in m for _, m in bad)
    if len(bad) > refused: print(f"run {runs} {time.time()-t0:.0f}s {bad}", flush=True)
    time.sleep(1.0 if refused else 0.25)
    bad_row = bad_row + 1 if len(bad) == 2 and "Timeout" in str(bad) else 0
    if runs % 100 == 0 or bad_row == 1: print(f"{runs} runs {time.time()-t0:.0f}s {shape()}", flush=True)
print("END", shape())
subprocess.run("df -h /dev/shm; free -m; dmesg | tail -20", shell=True)
for i in range(1, 6):
    pid = subprocess.run(["pgrep", "-f", f"^[^ ]*coordd .*{state}/n{i}/"], capture_output=True, text=True).stdout.split()
    print(f"== n{i} pid {pid}", flush=True)
    subprocess.run(["tail", "-n", "25", str(state / f"n{i}" / "coordd.log")])
    if pid:
        subprocess.run(f"top -b -n1 -H -p {pid[0]} | tail -n +7 | head; sudo gdb -p {pid[0]} -batch -ex 'thread apply all bt 18' 2>/dev/null | grep -E '^(#|Thread)' | cut -c1-200", shell=True)

subprocess.run(["cp", str(state / "harness.log"), str(out)])
for i in range(1, 6): shutil.copy(state / f"n{i}" / "coordd.log", out / f"n{i}.log")
side.down()
