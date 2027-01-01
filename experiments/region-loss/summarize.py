#!/usr/bin/env python3
"""One line for each result.json below a directory: summarize.py DIR"""
import glob, json, os, sys

def pair(d, k=None):
    return "/".join("-" if v is None else str(round(v[k] if k else v)) if not isinstance(v, str) else v for v in (d or {}).values())

print("| run | lease, event, other writes/s | object write p50, p99 ms (a/b/c) | lease p50 ms | store, soft, edge, API cores | disk MB/s | cross-region KB/s | write pause s | node down s | pods back s (at end) | lost | flapped |")
print("|" + "---|" * 12)
for f in sorted(glob.glob(f"{sys.argv[1]}/**/result.json", recursive=True)):
    r = json.load(open(f))
    w, c, d = r["writes_per_s"], r["cpu_cores"], r["disk_KBps"]
    lease, event = w.get("leases", 0), w.get("events", 0)
    gap = r.get("api_write_gap_s", {})
    print("|", " | ".join([os.path.basename(os.path.dirname(f)), f"{lease:.0f}, {event:.0f}, {sum(w.values()) - lease - event:.0f}",
        pair(r["steady_ms"], "p50") + ", " + pair(r["steady_ms"], "p99"), pair(r.get("lease_ms"), "p50"),
        ", ".join(f"{c.get(k, 0):.2f}" for k in ("store-main", "store-soft", "edge", "k3s")),
        f"{sum(v for k, v in d.items() if k.startswith('store')) / 1e3:.1f}", f"{r['cross_region_KBps']:.0f}", "/".join(map(str, gap.values())),
        "-".join(map(str, r.get("nodes_a_seen_down_s", []))), f"{r.get('pods_back_s')} ({r.get('pods_bc_at_end')} of {r['pods']})", str(sum(v if isinstance(v, int) else 999 for v in r["lost"].values())), str(r.get("nodes_bc_flapped"))]), "|")
    for s in r.get("sites", []):
        print("  ", s)
