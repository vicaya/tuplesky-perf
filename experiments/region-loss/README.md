# Losing a region

A Kubernetes control plane over three emulated regions (70/80/140 ms between them) that loses
one. It asks what node heartbeats cost a replicated store, what it buys to keep them apart from
real objects, and how long the cluster is without writes and the lost pods without a home.

Each region has a voter, an etcd-compatible edge, a k3s server and simulated nodes (KWOK, with
`tool beat` renewing their leases as kubelets do). Real objects are always replicated. Leases
and events go:

| mode | where |
|---|---|
| `one` | with the real objects |
| `split` | to a second replicated store |
| `local` | to an unreplicated store beside the active control plane; the other regions' API servers wait, already started |
| `cold` | as `local`, but the others' API servers start only when they take over |

`local` and `cold` run one region's controllers at a time. A **site lease**, a key among the
replicated objects, says which: a guard (`tool site`) stops its control plane when it could not
renew the lease for `--hold`, and another region takes over one second after that at the
earliest. With `--lead` the region that takes over also asks its voter to lead the store. It is a lease, not a fence: a write that the old site had already sent can still
arrive after the new one started. The store's own compare-and-set on each object's version
keeps such a write from overwriting a newer one, which is also what Kubernetes' own leader
election relies on.

    sudo ./demo.py --bin DIR --out DIR --mode local --fault cut --nodes 3000 --pods 600
    ./summarize.py DIR

`--bin` holds coordd, coord-harness, kine-coord, k3s, kwok, kubectl, kube-controller-manager,
kube-scheduler, etcd, etcdctl and `tool` (`.github/workflows/region-loss.yml` gets them).
`coordd.patch` is for the experiment only: it lets `--timers` set how soon a voter notices a
dead leader, and it lets a frame that is refused beyond its client's window still retire what it
acknowledges. Without the second, an edge that took more than 1,088 sequences while the domain
had no leader was refused for good (`lockout.sh` shows it in half a minute).

Simulated: the nodes, the pods and the distance. One machine runs everything, so CPU figures
compare modes with each other and are not a capacity.
