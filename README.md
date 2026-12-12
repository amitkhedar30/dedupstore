# DedupStore

A deduplicating, replicated backup store in Go, built together with the thing that tests it: a deterministic simulator that runs the real backup, garbage-collection and scrub code (and a hand-written Raft) under injected faults, with planted bugs to show the checks can fail.

It is a learning and portfolio project, not a production backup tool: no encryption, authentication or TLS, a fixed node set, and no snapshots or membership change in the metadata group.

## What it does

- Splits files into content-defined chunks (Gear rolling hash, 2 KiB / 8 KiB / 64 KiB) and names each chunk by its SHA-256, so repeated content is stored once.
- Replicates chunks over 5 gRPC nodes (rendezvous placement, 3 replicas, write quorum 2). Backups survive a lost node; restores survive two.
- Records snapshots in a catalog that is either a directory or a 3-node Raft group (`dedup meta`).
- Scrubs and repairs replicas; collects garbage safely while backups run (pending records, pins, node-enforced leases).
- Restores byte for byte, verifying every chunk hash.

How and why: [docs/design.md](docs/design.md) (sections 1 to 5 are the design; the rest is the experiment log with predictions, results and limits).

## Build and test

```bash
make build                      # writes bin/dedup
go vet ./...
go test -short -race ./...
```

Go 1.27. The first build needs network access for the gRPC modules.

## Use

Local repository (chunks inside the repository directory):

```bash
bin/dedup backup  REPO SRCDIR
bin/dedup list    REPO
bin/dedup restore REPO SNAPSHOT_ID DESTDIR
```

Chunk nodes and a cluster (`scripts/cluster.sh start` runs 5 nodes on ports 7001 and up):

```bash
scripts/cluster.sh start
NODES=$(scripts/cluster.sh spec)
bin/dedup cluster-backup  REPO SRCDIR "$NODES"
bin/dedup cluster-restore REPO SNAPSHOT_ID DESTDIR "$NODES"
bin/dedup cluster-scrub   REPO "$NODES" --repair
bin/dedup delete-snapshot REPO SNAPSHOT_ID
bin/dedup gc REPO "$NODES" --delete
```

Replicas and quorum come from `DEDUP_REPLICAS` (3) and `DEDUP_WRITE_QUORUM` (2). Without `--delete`, `gc` only reports.

Replicated snapshot records: run three metadata nodes, then set `DEDUP_META` and use the same commands. The `REPO` argument is then unused.

```bash
scripts/meta.sh start           # 3 nodes on ports 7101 to 7103
export DEDUP_META=$(scripts/meta.sh addrs)
bin/dedup cluster-backup REPO SRCDIR "$NODES"
```

`scripts/demo-meta.sh` runs a whole scenario: backups while metadata nodes are killed with SIGKILL, a refused backup when no majority is left, restart from the logs, restore, and a GC dry run. It checks its own preconditions and stops with a message if the binary is stale (`make build`). It has been run end to end on the author's machine (see design.md, 3c).

## Simulators

Every run is fixed by its seed. A failing seed prints the command that replays it.

```bash
bin/dedup simulate --config chaos --seeds 1000                 # backup, GC, scrub over chunk nodes
bin/dedup simulate --config meta-chaos --seeds 1000            # the same over a simulated Raft metadata group
bin/dedup simulate-raft --seeds 3000 --nodes 3                 # Raft alone
bin/dedup simulate-raft --catalog --wal --seeds 3000           # replicated catalog, real WAL on a crash-simulating file
bin/dedup simulate-raft --mutant commit-old-term --untuned     # a planted bug: must be caught
bin/dedup simulate --config chaos --seed 427 --trace           # replay one seed
```

## What has been checked

Each line is a result recorded, with its fault model, in [docs/design.md](docs/design.md). "Clean" means no invariant violation in that many seeds under that fault model; it is not a proof.

| Area | Result |
|---|---|
| Backup, GC and scrub over chunk nodes, with process stalls | 20,000 fresh seeds, 0 violations (stage "Closing the Process-Stall Hole"); before the pending/pin/lease protocol the same stalls broke a snapshot in 1,369 of 2,000 seeds. 9 planted bugs, all caught. |
| Raft (3 and 5 nodes) | 6,000 seeds, 0 violations; 8 planted bugs caught, including the Figure 8 commit bug. A bug of my own (`Advance` trusting `StableTo`) was found and fixed. |
| Replicated catalog, linearizability | History of client calls checked per seed (R4); planted stale reads, early replies and non-idempotent puts are caught. |
| Whole system over a simulated metadata group | Fresh seeds 1001 to 2000, 1,000 per configuration, 0 violations in 4 meta configurations; 5 planted bugs in the metadata path caught. |
| Write-ahead log | 20,000 random crash lives, honest log clean; `no-sync` and `no-checksum` caught (property test and inside the Raft simulator). 3,000 seeds with the WAL as each node's log, plain and catalog, 0 violations. |
| Real metadata nodes | Loopback tests on real sockets and files: leader stopped, full restart, torn file tail, backup conformance suite over TCP, and a planted reply-before-commit bug caught. Not replayable (real timers). |

Performance numbers are in the log with their machine (i5-12450H, WSL2) and caveats. One example: backing up a full Linux kernel tree went from 68 min 38 s to 43.3 s after group commit with parallel fsyncs (one run each, cache not controlled).

## Known limits

- The simulator checks the same Raft, WAL, driver and catalog code that `dedup meta` runs, but not the server's request table or the client's retry loop; real-network tests cover those without replay.
- Metadata log has no compaction or snapshots; restart replays the whole log.
- Raft traffic uses TCP with JSON frames, not gRPC. There is no TLS or authentication on any port.
- GC and scrub should not run concurrently; one repository per node set.
- Scrub lists chunk hashes with several catalog reads when the catalog is replicated, so it can skip some runs.

## Layout

```
cmd/dedup/          command line
internal/chunker    content-defined chunking
internal/store      one node's chunk files
internal/cluster    placement, quorum, scrub, GC
internal/backup     backup/restore over a Catalog
internal/catalog    replicated catalog state machine
internal/raft       Raft state machine and driver
internal/wal        write-ahead log
internal/meta       metadata node and client
internal/sim        system simulator
internal/raftsim    Raft simulator
internal/linz       linearizability checker
scripts/            cluster.sh, meta.sh, demo-meta.sh
docs/design.md      design and experiment log
```

## License

Not chosen yet.
