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
The patches are for the experiment only. Each of `coordd-knobs.patch` and `edge-knobs.patch` adds
settings from the environment (`--timers` among them) and lines in the logs, and changes nothing
where they aren't set. `edge-keep.patch` is an edge in which a request without an answer leaves
the connection to the others.

Until run 53110888119 the voters were built with `coordd.patch`, which also let a request that is
refused beyond its client's window still retire what it acknowledges. So those runs (but for the
first, 53099108043) say nothing about the voters as they are. Without that change, an edge that
took more than 1,088 sequences while the domain had no leader was refused for good (`lockout.sh`
shows it in half a minute); tuplesky/tuplesky#540 fixed the edge.

## Where the time goes when the leader's region is lost

`--mode one`, 3,000 nodes renewing every 10 s, 60 object writes a second; the leader is in
region a. Seconds after the loss, one figure for each run (runs 53189233579, 53191709693 and
53193251507; `settle.py`). A region is back once 95% of the renewals due are answered within 1 s.

| | region b back | region c back |
|---|---|---|
| `main` (2ec3a860) | 11, 11, 12, 11 | 21, 20, 21, 21 |
| an abandoned request leaves the connection alone (`edge-keep.patch`) | 11, 11, 11, 10, 12 | 22, 20, 22, 21, 63 |
| 256 requests in flight at the edge, 512 at the voters | 15, 13, 12 | 17, 16, 14 |
| and 128 commands in flight to a voter in a takeover | 11, 10 | 12, 10 |
| `main` with `--timers 1500/300/300` | 8, 7, 9 | 5, 4, 5 |
| all but the first patch, with those timers | 4, 4, 4 | 4, 4, 4 |

What happens, with the default timers and then the short ones:

| | default | short |
|---|---|---|
| the voters notice that the leader is gone (idle timeout), and one campaigns | 6.0 | 1.9 |
| it leads | 6.7 to 7.0 | 2.5 to 2.7 |
| what was in flight has executed | 8.2 to 8.9 | 3.2 to 3.8 |
| region c has worked off its queue | 20 to 21 | 4 to 5 |

- **The queue.** All that an edge can't send waits: 100 renewals a second. From region c a write
  takes about 0.3 s, and an edge sends 64 at a time. It answers about 160 a second there while
  100 more come in.
- **The takeover.** A new leader has 16 re-proposals out to a voter at a time
  (`RESEND_PER_VOTER`), 114 a second over 140 ms. So with more in flight it takes longer: 1.5 to
  1.9 s for about 130 commands, 4.6 s for 520, and 1.9 to 2.4 s for 520 with 128 at a time.
- **The short timers** led to no campaign and no lost link in two runs with more load than the
  setup carries and no fault. Packet loss was not tried.

**The two timers lead to different leaders.** With the default ones region b's voter stood alone
and led in every run that says so, and region c was the far one. With the short ones both voters
stood within 0.15 s, less than a message takes between them and back, and region c's led every
time. So there region b is the far one, and the far region's figures are 20 to 21 against 7 to 9.

### Domains that decide by frame

The same with the voters of tuplesky/tuplesky#541 (6f7ba7cd), all in frame ballots, and the edge
of `main` (run 53195526572):

| | region b back | region c back |
|---|---|---|
| as they are | 10, 9, 10 | 19, 18, 22 |
| 256 requests in flight at the edge, 512 at the voters | 8 | 9 |
| `--timers 1500/300/300` | 5, 5, 6 | 3, 2, 2 |
| both | 2, 2, 3 | 2, 3, 3 |

A frame leader has no limit of 16 re-proposals, so more requests in flight don't hold up the
takeover. With both changes the longest pause between two object writes was 2.7 to 3.3 s. No
acknowledged write was lost in any of the ten runs.

### With packet loss between the regions

`--loss` has netem lose packets, each way, on every link between regions. Default timers unless it
says otherwise. "Started" means that all 3,000 nodes were ready within 180 s.

| voters | no loss | 0.1% | 1% |
|---|---|---|---|
| tuplesky/tuplesky 0883d162, by frame (the default since its #541) | 5 of 5 started | 0 of 2 | 0 of 3 |
| the same, keeping frames that come early (c5572ee6 of its #531) | | 2 of 2, and one of them stood still for minutes after the region was lost | 0 of 2 |
| 3d7d8742, by command (the default before) | | 2 of 2 | 2 of 2 |
| ffdd26bc of `claude/fix-quic-wan-limits`, by frame: a late frame is not a lost one | 2 of 2 | 3 of 3 | 3 of 3 |

Runs 53222040720 and 53223526275. The edge makes no difference: two of the five that did not start had
the one of its #544, and three had `main`'s. In run 53220883831, also by frame, ten more with losses
of 1 to 10% or in bursts did not start either, seven of them with `--election 1500/300`. There a link lost in a burst cost an election with the short timers, and the
campaign hung for 16 s.

The last row is run 53234635555. All eight runs went on without region a, and lost no acknowledged
write. An object write's median before the fault, and the longest pause after it:

| loss | from a / b / c, ms | pause in b, s | pause in c, s |
|---|---|---|---|
| none | 80 to 97 / 152 to 174 / 162 to 183 | 8, 9 | 13, 14 |
| 0.1% | 81 to 89 / 155 to 165 / 164 to 175 | 8, 9, 9 | 13, 13, 14 |
| 1% | 92 to 94 / 167 to 170 / 179 to 181 | 11, 11, 12 | 15, 16, 23 |

Three more were watched for 200 s after the fault, two at 1% and one at 0.1% (run 53235837127). From a
minute after it on, a write took 155 to 180 ms from b and 310 to 423 from c at the median, and 5.3 s
at the longest. No write failed or was lost, and no node of b or c was taken for dead. At the end 431
to 505 of the 600 pods ran, which is no worse than without a loss, or on etcd, at 3,000 nodes.

In the other rows no acknowledged write was lost where that was checked. In one run by command at 1%, the check in
region c gave no result.

Simulated: the nodes, the pods and the distance. One machine runs everything, so CPU figures
compare modes with each other and are not a capacity.
