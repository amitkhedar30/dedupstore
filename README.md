<h1 align="center">DedupStore</h1>

<p align="center">
A deduplicating, replicated backup store in Go, built together with the thing that tests it:<br>
a deterministic simulator that runs the real backup, GC and scrub code, and a hand-written Raft, under injected faults.
</p>

<p align="center">
  <a href="https://github.com/amitkhedar30/dedupstore/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/amitkhedar30/dedupstore/actions/workflows/ci.yml/badge.svg"></a>
  <img alt="Go 1.27" src="https://img.shields.io/badge/go-1.27-00ADD8">
</p>

<p align="center">
  <a href="#architecture">Architecture</a> ·
  <a href="#life-of-a-backup">Life of a backup</a> ·
  <a href="#the-metadata-group">Metadata group</a> ·
  <a href="#how-it-is-tested">Testing</a> ·
  <a href="#what-has-been-checked">Evidence</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#known-limits">Limits</a> ·
  <a href="docs/design.md">Design doc</a>
</p>

> A learning and portfolio project, not a production backup tool: no encryption, authentication or TLS, a fixed node set, and no snapshots or membership change in the metadata group.

## Highlights

- **Deduplication that survives edits.** Content-defined chunks (Gear rolling hash, 2 / 8 / 64 KiB), each named by its SHA-256. After a one-byte insert into a 10 MB file, 99.91% of chunks are still shared, against 0% for fixed 4 KiB blocks.
- **Replicated chunks.** 5 gRPC nodes, rendezvous placement, 3 replicas, write quorum 2. Backups survive a lost node and restores survive two; a scrubber finds and repairs missing or corrupt copies.
- **Safe garbage collection.** Pending records, pins and node-enforced leases keep GC from deleting a chunk a backup is about to publish, even when either process is paused for a long time.
- **Replicated metadata.** Snapshot records live in a 3-node Raft group (write-ahead log, TCP) that the backup code reaches through one `Catalog` interface, with a directory implementation next to it.
- **Evidence, not assertions.** Every safety claim has a checker, and every checker has planted bugs it must catch. A failing seed prints the command that replays it.

## Architecture

```mermaid
flowchart TB
  CLI["dedup CLI<br/>backup · restore · scrub · gc · meta"]
  subgraph Proc["backup / restore / GC process"]
    direction LR
    CH["Chunker<br/>Gear CDC, 2 / 8 / 64 KiB<br/>SHA-256 per chunk"] --> CL["Cluster<br/>placement · quorum · repair"]
    BK["Backup and GC logic<br/>pending → pin → promote"]
  end
  CLI --> Proc
  CL -- "chunk bytes<br/>R=3 replicas, W=2<br/>rendezvous hashing, gRPC" --> Chunks
  BK -- "snapshot records<br/>through the Catalog interface" --> Cat
  subgraph Chunks["chunk nodes (5)"]
    direction LR
    N1["node 0"] ~~~ N2["node 1"] ~~~ N3["node 2"] ~~~ N4["node 3"] ~~~ N5["node 4"]
  end
  subgraph Cat["catalog: either"]
    direction LR
    DIR[("DirCatalog<br/>pending/ and snapshots/<br/>in the repository directory")]
    subgraph Raft["or: metadata group, 3 Raft nodes (DEDUP_META)"]
      direction LR
      M0["meta 0"] <--> M1["meta 1"] <--> M2["meta 2"]
      M0 <--> M2
    end
  end
```

Chunk bytes never go through consensus: chunks are immutable and named by their hash, so any copy that hashes correctly is correct. Raft is used only for the small, mutable snapshot records. Details: [design.md, sections 2 to 5](docs/design.md).

## Life of a backup

The order of these steps is the safety argument. A backup makes its chunks durable, then announces them (pending), then confirms them (pin), and only then publishes.

```mermaid
sequenceDiagram
  autonumber
  participant B as Backup
  participant N as Chunk nodes
  participant C as Catalog
  participant G as GC
  B->>N: write new chunks (durable on W=2 of R=3)
  B->>C: PutPending(manifest)
  Note over C: GC treats pending chunks as live
  B->>N: Pin: confirm ≥ W good copies, refresh them
  B->>C: Promote (fails if GC expired the record)
  C-->>B: published
  Note over B,C: no answer = unknown outcome,<br/>resolved by listing, never assumed
  G->>N: take lease on every node (token, node's own clock)
  G->>C: expire old pending, read pending + published
  G->>N: DeleteOld(token): node checks lease and chunk age itself
```

When the catalog does not answer, a backup has three outcomes, not two. "Unknown" is a real state: the request may have been applied, and a retry may apply it again, so every command is idempotent and an unknown backup is resolved by listing.

```mermaid
stateDiagram-v2
  [*] --> Pending: PutPending answered
  [*] --> Unknown: PutPending got no answer
  Pending --> Published: Promote answered OK
  Pending --> NotPublished: Abort, or expired by GC
  Pending --> Unknown: Promote got no answer
  Unknown --> Published: later found in the list
  Unknown --> NotPublished: never appears
  Published --> [*]
  NotPublished --> [*]
```

## The metadata group

Each metadata node is one event-loop goroutine around the same `raft.Driver`, `raft.Node`, `wal.WAL` and `catalog.Machine` that the simulator runs. Raft itself is a pure state machine with no clock, network or I/O.

```mermaid
flowchart TB
  subgraph Node["meta.Node: one event-loop goroutine owns everything below"]
    LOOP(("event loop<br/>tick · messages ·<br/>requests · fsync done"))
    DRV["raft.Driver<br/>persist → advance → send → apply"]
    CORE["raft.Node<br/>pure state machine<br/>Tick / Step / Propose / Ready"]
    MACH["catalog.Machine<br/>pending · published · finished IDs"]
    LOOP --> DRV --> CORE
    DRV -- "committed entries" --> MACH
  end
  WAL[("wal.WAL on OSFile<br/>CRC32C per record<br/>fsync before ack")]
  TCP["TCP, length-prefixed JSON<br/>peers + clients, one port"]
  DRV -- "HardState, truncate, entries" --> WAL
  TCP <--> LOOP
  CLIENT["meta.Client<br/>follows leader hints<br/>retries · deadline → ErrNoAnswer"] --> TCP
  PEERS["other meta nodes"] <--> TCP
```

## How it is tested

```mermaid
flowchart TB
  SEED["seed"] --> SCHED["scheduler + virtual clock<br/>one actor runs at a time"]
  SCHED --> Real
  subgraph Real["real code under test"]
    direction LR
    BK2["backup · GC · scrub"] ~~~ RF["raft.Node + Driver"] ~~~ WL["wal.WAL"] ~~~ CT["catalog.Machine"]
  end
  subgraph World["simulated world, with injected faults"]
    direction LR
    NET["network: drop · duplicate ·<br/>delay · partition"] ~~~ DSK["disk: torn writes ·<br/>corruption · wipe"] ~~~ PRC["crashes · clock jumps ·<br/>process stalls"]
  end
  Real <--> World
  MUT["planted bugs<br/>(each must be caught)"] -. "break" .-> Real
  Real --> CHK["checkers<br/>S1–S7 · I1 I2 I4 · R1–R5 · L1 · D1 · W1 · C1 · R4 (linearizability)"]
  CHK --> OUT["pass, or a replay command<br/>with the failing seed"]
```

Every run is fixed by its seed. The simulator found the GC race that the protocol above closes (published snapshots lost a chunk in 1,369 of 2,000 stall seeds before the fix), and a bug in the Raft driver's durability bookkeeping. Section 5 of the design doc lists the invariants.

## What has been checked

Each line is a result recorded, with its fault model, in [docs/design.md](docs/design.md). "Clean" means no invariant violation in that many seeds under that fault model; it is not a proof.

| Area | Result |
|---|---|
| Backup, GC and scrub over chunk nodes, with process stalls | 20,000 fresh seeds, 0 violations. Before the pending/pin/lease protocol the same stalls broke a snapshot in 1,369 of 2,000 seeds. 9 planted bugs, all caught. |
| Raft (3 and 5 nodes) | 6,000 seeds, 0 violations; 8 planted bugs caught, including the Figure 8 commit bug. A bug of my own (`Advance` trusting `StableTo`) was found and fixed. |
| Replicated catalog, linearizability | History of client calls checked per seed (R4); planted stale reads, early replies and non-idempotent puts are caught. |
| Whole system over a simulated metadata group | Fresh seeds 1001 to 2000, 1,000 per configuration, 0 violations in 4 meta configurations; 5 planted bugs in the metadata path caught. |
| Write-ahead log | 20,000 random crash lives, honest log clean; `no-sync` and `no-checksum` caught (property test and inside the Raft simulator). 3,000 seeds with the WAL as each node's log, plain and catalog, 0 violations. |
| Real metadata nodes | Loopback tests on real sockets and files: leader stopped, full restart, torn file tail, backup conformance suite over TCP, and a planted reply-before-commit bug caught. Not replayable (real timers). |
| End to end, real processes | `scripts/demo-meta.sh`: backups continue while metadata nodes are killed with SIGKILL, a backup with no majority is refused, restart from the logs, byte-identical restore. One run, on the author's machine. |

Performance numbers are in the log with their machine (i5-12450H, WSL2) and caveats. One example: backing up a full Linux kernel tree went from 68 min 38 s to 43.3 s after group commit with parallel fsyncs (one run each, cache not controlled).

## Quick start

```bash
make build                      # writes bin/dedup; the first build needs network access for the gRPC modules
go vet ./...
go test -short -race ./...
```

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

### Simulators

Every run is fixed by its seed. A failing seed prints the command that replays it.

```bash
bin/dedup simulate --config chaos --seeds 1000                 # backup, GC, scrub over chunk nodes
bin/dedup simulate --config meta-chaos --seeds 1000            # the same over a simulated Raft metadata group
bin/dedup simulate-raft --seeds 3000 --nodes 3                 # Raft alone
bin/dedup simulate-raft --catalog --wal --seeds 3000           # replicated catalog, real WAL on a crash-simulating file
bin/dedup simulate-raft --mutant commit-old-term --untuned     # a planted bug: must be caught
bin/dedup simulate --config chaos --seed 427 --trace           # replay one seed
```

## Known limits

- The simulator checks the same Raft, WAL, driver and catalog code that `dedup meta` runs, but not the server's request table or the client's retry loop; real-network tests cover those without replay.
- The metadata log has no compaction or snapshots; a restart replays the whole log.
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

This project is licensed under the [MIT License](LICENSE).
