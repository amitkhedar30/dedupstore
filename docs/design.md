# DedupStore: design

This document has two parts. Sections 1 to 5 describe the system as it stands. Everything after the heading "Experiment log" is the lab notebook: for each stage, what I predicted, what happened (including wrong predictions), and the limits. Numbers appear in the log, with the machine, the seed count and the fault model, and are not repeated here without them.

## 1. Objective and scope

DedupStore is a backup store: it splits files into chunks, stores each distinct chunk once, replicates it across storage nodes, and records each backup as a snapshot that can be restored byte for byte. Two properties drive the design:

- A snapshot that was reported as published can always be restored, even when processes crash or stall, nodes lose data, and the metadata service is slow or silent.
- Every claim of that kind is backed by a checker that can fail. The system runs inside a deterministic simulator that injects faults, and planted bugs show the checkers fire.

Not goals: a production backup tool. There is no encryption, authentication or TLS; the node set is fixed; metadata (the replicated catalog) has no snapshots or membership change; symlinks, ownership and mtimes are not recorded.

## 2. Architecture

| Piece | Package | Job |
|---|---|---|
| Chunker | `internal/chunker` | content-defined chunking, SHA-256 per chunk |
| Manifest | `internal/manifest` | JSON record of a snapshot: files, sizes, chunk hashes |
| Chunk store | `internal/store` | one node's chunks on disk: one file per chunk, named by its hash; group commit; verify; age-checked delete |
| Cluster | `internal/cluster` | placement, replication, quorum writes, reads with fallback, scrub and repair, garbage collection |
| Chunk nodes | `internal/nodeserver`, `nodeproto` | a store served over gRPC (`dedup node`) |
| Backup | `internal/backup` | the backup, restore, delete and GC-read paths over a `Catalog` interface |
| Catalog | `internal/catalog`, `backup.DirCatalog`, `backup.RaftCatalog` | snapshot records: pending, published, finished IDs |
| Raft | `internal/raft` | consensus as a pure state machine; a shared `Driver` runs it |
| WAL | `internal/wal` | the Raft log and hard state on one file, CRC per record |
| Metadata node | `internal/meta` | a Raft node for real: event loop, WAL on disk, TCP, client |
| Simulators | `internal/sim`, `raftsim`, `linz` | deterministic fault injection and the checkers |

A backup runs in this order, and the order is the safety argument (section 5): read and chunk the files; write every new chunk and make it durable on a write quorum; write a *pending* record to the catalog; *pin* (confirm every chunk still has at least W good copies and refresh them); *promote* the record to published. Restore reads the manifest, then each chunk from any replica that verifies.

## 3. Chunking and deduplication

Boundaries are chosen by a Gear rolling hash over the content (minimum 2 KiB, target 8 KiB, maximum 64 KiB), not by position, so an insertion early in a file moves only the chunks around it: in the experiment below, 99.91% of chunks were still shared after a one-byte insert, against 0% for fixed 4 KiB blocks. Each chunk is named by its SHA-256, so identical content is stored once and a chunk verifies itself. The Gear table comes from a fixed seed and must never change once data has been backed up, because it would change every boundary.

A manifest lists each file's chunk hashes in order. The unit of deduplication is the chunk; there is no cross-chunk compression. Cost: CDC ran at about half the speed of fixed-size chunking in the benchmark (497 against 1,074 MB/s, in-memory input, one machine), which is still far above disk speed.

## 4. Chunk storage and replication

Chunks are immutable and named by their hash, so replicas need no consensus: any copy that hashes correctly is correct. Placement uses rendezvous hashing, R = 3 replicas out of 5 nodes, write quorum W = 2. A write checks each replica with a batched existence call and writes only to the missing ones, so a repeat backup writes nothing and also repairs under-replicated chunks. A chunk that cannot reach W copies is refused rather than stored short.

Durability on one node comes from ordering, not hope: the chunk file is written, synced, renamed and its directory synced before the snapshot that mentions it can be published. Group commit with parallel fsyncs made that fast (log: 68 min 38 s to 43.3 s on a full kernel tree, one run, cache not controlled). Nodes verify hashes on write; clients verify on every read.

Repair is a scrub: each node re-hashes its own chunks (nothing crosses the network to be checked), the scrubber classifies every chunk referenced by a snapshot as healthy, degraded, lost or unverified, and `--repair` rewrites missing or corrupt copies from a copy that verified good. It never repairs from an unverified source.

## 5. Metadata, garbage collection and consistency

**The hazard.** A backup that finds a chunk already stored skips writing it. If garbage collection (GC) deletes that chunk before the snapshot is published, the snapshot points at nothing, and nobody notices until a restore. Either process can be paused for any length of time. The simulator found this: with injected pauses, a published snapshot lost a chunk in 1,369 of 2,000 seeds (log, Phase 3).

**The protocol that closes it.** (1) A backup writes a pending record before it pins, and GC treats pending records as live. (2) Pin confirms at least W good copies of every chunk and refreshes them. (3) Promote turns the pending record into a published snapshot, and fails if GC has expired the pending record. (4) GC first takes a lease on every node (random token, the node's own clock), then expires old pending records, reads pending and published records, and deletes with `DeleteOld`; each node enforces the lease and the age check itself, under the same lock as the refresh. So a paused GC is stopped by the nodes, and a paused backup is protected by its pending record. No time limit on any process is needed for safety; a stalled backup can fail and be retried, which is a liveness cost.

**Where the records live.** Behind `backup.Catalog`: a directory (`DirCatalog`: `pending/` and `snapshots/` with atomic renames), or a replicated state machine (`RaftCatalog`) reached through a `Submitter`. The replicated catalog's commands are idempotent, and a backup has three outcomes, not two: published, not published, or unknown (the metadata group did not answer). A retried request may be applied more than once, so every reply is read as possibly coming from a repeat, and an unknown backup is resolved by listing, never assumed.

**Consensus.** Raft is a pure state machine (`Tick`, `Step`, `Propose`, `Ready`, `Advance`) with no clock, network or I/O. A shared `Driver` persists each `Ready` in a fixed order (hard state, truncation, entries), then tells the node, then sends its messages, then applies committed entries. The same driver, node, WAL and catalog code run in the simulator and in `dedup meta`. Out of scope: snapshots and log compaction, membership change, pre-vote.

**How the claims are checked.** Whole-system runs use a seeded scheduler and virtual clock: crashes (with torn writes), lost and duplicated messages, partitions, disk loss and corruption, clock jumps and skew, and process stalls. Invariants cover chunks (S1 to S7, I1, I2, I4), Raft (R1 to R5, L1), the log (D1 durability, W1 recovery), replica agreement (C1) and linearizability of the clients' history (R4). A failing seed prints a replay command. Each checker has planted bugs it must catch; the log lists them with seeds. A result without its fault model and seed count is not a result.

# Experiment log

## Benchmark setup
- CPU: 12th Gen Intel Core i5-12450H, RAM: 7.6 GiB, WSL2 Ubuntu, Go 1.27.4
- Input is generated in memory, so throughput covers chunking plus SHA-256 and no disk I/O. It is not end-to-end backup speed.

## Fixed-size chunking baseline
- Block size: 4096 bytes
- One-byte insertion at the start of a 10 MB file: 0.00% of chunks shared (0 of 2,560)
- Throughput: 1,074 MB/s (BenchmarkFixed, 64 MB input; an earlier run gave 1,205 MB/s, so expect about 10% run-to-run variation)

## Fixed vs content-defined chunking
| | Fixed (4 KB) | CDC (min 2 KB / avg 8 KB / max 64 KB) |
|---|---|---|
| Chunks shared after a 1-byte insert (10 MB file) | 0.00% (0 of 2,560) | 99.91% (1,119 of 1,120) |
| Average chunk size | 4,096 B | 9,362 B (target 8,192 B) |
| Throughput (same benchmark run) | 1,074 MB/s | 497 MB/s |
| Allocations per 64 MB | 16,386 | 7,194 |

- CDC survives insertions because boundaries depend on the content around them, not on position in the file. The single unshared chunk is the first one, which contains the inserted byte.
- CDC runs at roughly half the speed of fixed-size chunking because it hashes every byte after the minimum size to find boundaries. That is still far above what disks or networks deliver, so it is not the bottleneck for now.
- The average chunk size is about 14% above the 8 KB target, because the minimum size skips the first 2 KB of every chunk before a boundary can be found. Worth tuning later against real datasets.
- The Gear table is generated from a fixed seed and must never change after data is backed up.

## Local backup/restore (phase 1)
- A 1-byte insertion at the start of a 4 MB file in an existing backup writes 1 new chunk (11,656 bytes); all other chunks are reused.
- Two identical 1 MB files store 1 MB.
- Invariant: all chunks are fsync'd before the snapshot file is published, so a crash can leave orphan chunks (reclaimed later by GC) but never a snapshot with missing data.
- Restore verifies every chunk hash, validates the manifest (sizes, safe paths), and never overwrites existing files.
- Known gaps: empty directories, symlinks, ownership and mtimes are not recorded yet.

- On disk (du): v1 1.5G, v2 1.5G, repository 1.7G. Apparent size of the repository is 1.2G, so about 40% of the on-disk figure is filesystem block rounding on ~183k small chunk files.
- Snapshot manifests are 25 MB each (JSON, 64-char hex hashes, ~197k chunk refs and ~81.7k file entries per snapshot).
- The 679:1 ratio counts new chunk bytes only. Including the 25 MB manifest, backup 2 added about 27 MB for 1.3 GiB of source files, roughly 50:1.
- Restore of snapshot 2: every regular file is byte-identical. `diff -rq` shows only entries present in the source and absent from the restore (52 lines): the 63 skipped symlinks, where two directories that contain only symlinks (scripts/dtc/include-prefixes and selftests/powerpc/vphn/asm) are reported as one line each because the tool does not create directories that hold no regular files. No content differences, nothing extra in the restored tree.
- Known gaps: symlinks, directories without regular files, ownership and mtimes are not recorded; no progress output; manifest encoding is verbose.

## Experiment: group commit for chunk writes
- Subset benchmark: 128 MB apparent size, 7,428 files (fs, net, sound, kernel from linux-6.6.10), 18,980 chunks (18,966 new), fresh repository each run, warm file cache.
- Baseline (per chunk: write, fsync, rename, fsync dir): 83.0 s, 80.6 s, 81.8 s, median 81.8 s, about 4.3 ms per new chunk.
- Note: the full kernel run took about 22 ms per new chunk, so per-chunk cost grows with repository size; cause not yet identified.

- Group commit (write temp files, then fsync all, rename all, fsync each directory once): 36.7 s, 36.4 s, 36.5 s, median 36.5 s, about 1.9 ms per new chunk. That is 2.2x faster than the baseline's 81.8 s median.
- - Commit phase: 32.4 s in the visible run, which accounts for nearly all of the 36.4 s total. The rest (read, chunk, hash, write temp files) is at most about 2.9 s, because that is the whole backup time with 64 parallel fsyncs.Everything else (read, chunk, hash, write temp files) is about 4 s.
- Restore of the snapshot is byte-identical to the source (no differences; the subset contains no symlinks).
- Invariant kept: a chunk file with its final name always has durable contents; the snapshot is published only after Commit.
- Why not simply drop the fsyncs: rename-before-fsync can leave a final-named file with partial contents after power loss, which later backups would trust and skip.
- Next experiments: parallel fsyncs in Commit; then packing chunks into container files so there are far fewer files to sync.

## Experiment: parallel fsyncs in Commit
- Same subset (128 MB, 7,428 files, 18,966 new chunks), median of 3, fresh repository, warm cache. All temp files are still synced before any rename, so the invariant is unchanged.

| Fsync workers | Median | Per new chunk | vs baseline |
|---|---|---|---|
| baseline (per-chunk fsync) | 81.8 s | 4.31 ms | 1.0x |
| 1 | 36.4 s | 1.92 ms | 2.2x |
| 4 | 19.5 s | 1.03 ms | 4.2x |
| 16 | 7.7 s | 0.40 ms | 10.7x |
| 64 | 2.9 s | 0.15 ms | 28.2x |

- Scaling is sub-linear and had not flattened at 64 workers (cause not identified).
- Restore after the parallel-fsync run is byte-identical to the source.
- Caveats: one machine (i5-12450H, WSL2 on a virtual disk, one run of 3 per setting). WSL2 cannot demonstrate power-loss durability, so these numbers measure speed under the same ordering guarantees, not crash behavior.

## Experiment: worker sweep and full-tree rerun
- Subset sweep continued (median of 3): 64 workers 2.90 s, 128 workers 2.77 s, 256 workers 2.52 s. Gains past 64 are small and within noise, so the default is 64.
- Full kernel trees, same machine, 64 fsync workers, one run each (cache state not controlled):

| | Before | After | Speedup |
|---|---|---|---|
| Backup 1 (6.6.10, 183,245 new chunks, 1.1 GiB new) | 68 m 38 s | 43.3 s (commit phase 10.4 s) | about 95x |
| Backup 2 (6.6.11, 218 new chunks, 1.9 MiB new) | 30.2 s | 20.5 s (commit phase 47 ms) | 1.5x |

- Per new chunk: about 22 ms before, about 0.24 ms after, compared with 0.15 ms on the subset. Before the change, per-chunk cost differed 5x between the subset and the full tree.
- The commit phase is now about a quarter of backup 1's time. The remaining time (reading, chunking, hashing, temp-file writes) has not been profiled.
- Limitation: Backup keeps all new chunks as temp files until a single Commit at the end (about 183k temp files, 1.1 GiB, on the full tree). Needs bounded batches, with stale *.tmpdedup cleanup in GC.
- Restore of the full snapshot 2: all regular files byte-identical (check: 0 differing lines).


## Phase 2.1: replication over a Node interface
- Chunks are immutable and named by their SHA-256, so replicas are self-verifying and chunk data needs no consensus. Raft is only for mutable metadata (phase 2.4).
- Placement: rendezvous hashing, R=3 replicas out of 5 nodes, write quorum W=2. Tested: deterministic, no duplicates, even spread (within 15% of expected), and removing a node moves only that node's chunks.
- Put checks every replica with Has and writes only to the missing ones, so repeat backups write nothing and also repair under-replicated chunks.
- Tested with failure injection: any 2 of 5 nodes down, reads still succeed; 1 node down, backup still succeeds with 2 copies of some chunks and a later backup restores 3; 2 nodes down, chunks that cannot reach W are rejected, not silently under-stored; corrupt replicas are skipped and a fully corrupt chunk returns ErrCorrupt.
- Batches flush at 64 MiB, so cluster backups buffer bounded memory.
- Known limits: node set is fixed; Has is one call per replica per chunk (needs batching over the network); no repair command yet; a chunk with only W copies survives one node loss, not two.


## Phase 2.2: gRPC chunk nodes
- Each chunk node is a process (`dedup node`) serving a local store over gRPC (Has, PutBatch, Get). The cluster code talks to it through RemoteNode, which implements the same Node interface as the in-process node, so replication logic did not change.
- Safety: nodes verify hashes on write, clients re-verify on every Get, gRPC NotFound/DataLoss map back to store.ErrNotFound/ErrCorrupt so replica fallback works, PutBatch returns only after the node's group commit, and client batches are split at 8 MiB per RPC (16 MiB message cap).
- The proto's Has takes a list of hashes, but the client sends one hash per call for now.
- Subset backup (128 MB, 18,966 new chunks, 5 nodes on localhost, R=3, W=2): 20.5 s in the one run recorded (no three-run baseline), against 2.9 s for the local repository with 64 fsync workers. The nodes hold 383M together on disk, 3x the 127.5 MiB stored, as R=3 implies.
- Restore over the cluster is byte-identical to the source.
- Failure demo with real processes: two nodes killed (kill -9), restore succeeded; backup with two nodes down was refused by the write quorum; with one node down a backup succeeded with some chunks at 2 copies, and re-running it after the node came back rewrote 329 chunks to restore 3 copies (full numbers in "Failure demos with real processes" below).
- Known limits: no TLS or auth (nodes should bind to 127.0.0.1), one Has RPC per chunk per replica, no repair without the source data, fixed node set, one process-level crash tested but not power loss.


## Experiment: batched existence checks (cluster path)
- Subset: 128 MB, 18,966 new chunks, 5 nodes on localhost, R=3, W=2.
- Before (one Has RPC per chunk per replica, about 57,000 calls): 20.5 s (single run; no three-run baseline was recorded).
- Change: queued chunks are resolved in rounds of up to 1,024; each round sends one HasBatch call per node, in parallel. The interface changed from Put (answers immediately) to Add plus Written(), so quorum failures now surface when a round resolves or at Commit.
- After: 5.6 s, 4.4 s, 4.6 s, median 4.6 s (about 4.5x faster; local repository for reference: 2.9 s). Batching and parallel per-node queries were changed together, so their effects are not separated.
- Output unchanged: 18,966 new chunks, 127.5 MiB stored, 383M across the nodes (3x), restore byte-identical.
- Verified by test: 500 chunks cost exactly one HasBatch call per node and no single Has calls.
- Not yet measured: where the remaining 4.6 s goes (read, chunk, hash, gRPC, remote fsync).

## Failure demos with real processes (5 nodes, R=3, W=2, kill -9)
- Nodes 0 and 3 killed: restore of the subset snapshot succeeded, byte-identical.
- Nodes 0 and 3 killed: a backup was refused ("only 1 of 3 replicas reachable ..., need 2"). Known quirk: the error names the file being read when the round resolved, which may not be the file holding the failing chunk.
- Node 2 killed: backup of subset2 (subset plus a 5 MB random file) succeeded with 551 new chunks (4.8 MiB). Chunk files per node afterwards: 11,657 / 11,803 / 11,308 / 11,681 / 11,773.
- Node 2 restarted, same backup re-run: 329 chunks written (2.8 MiB), all to node 2. Counts afterwards: 11,657 / 11,803 / 11,637 / 11,681 / 11,773.
- Cross-checks: node 2 gained exactly 329 files; total copies 58,551 = 3 x 19,517 unique chunks; 329 of 551 new chunks (59.7%) had node 2 as a replica, against 60% expected.
- Limits: repair only happens by re-running a backup with the original data present; the stats cannot tell repair writes from new data (the second run's 47:1 "dedup ratio" is meaningless); only two node pairs were tested directly ((0,3) here, (1,4) in unit tests), the rest rely on the R=3 argument.

## Phase 2.3: scrubber and repair
- New Verify RPC: the node re-reads and re-hashes its own chunks and reports OK, MISSING or CORRUPT, so no chunk data crosses the network just to be checked. With quarantine set, corrupt files are renamed to <chunk>.corrupt (preserved, not deleted, no longer served).
- `dedup cluster-scrub <repo> <nodes> [--repair]` takes the distinct chunk hashes from all snapshots, verifies every replica, and classifies each chunk: healthy, degraded (a good copy exists), lost (no good copy, all nodes reachable), unverified (no good copy found, some node unreachable). Dry run by default; exits non-zero while anything remains wrong. Repair reads from a replica that verified good and writes to every replica that is missing or corrupt.
- Tested: healthy cluster, whole-node disk loss, corrupt copy (quarantined and repaired), all replicas corrupt (reported lost), node down (reported, not repaired), end to end over gRPC.
- Real-process demo, 5 nodes, R=3, 19,517 chunks (58,551 copies): node 1's directory deleted. Dry run: 11,803 copies missing (node 1's file count). With nodes 2 and 4 also killed, restore failed (fs/9p/acl.h: node 1 had no copy, nodes 2 and 4 down). After restarting 2 and 4, repair rewrote 9,835 copies in 8.4 s and refused to repair the other 1,968 (their only other replicas were unverifiable), which is correct. With nodes 2 and 4 killed again, restore was byte-identical.
- Lesson: nodes 0 and 3 were still running the old binary, so Verify returned Unimplemented; the report showed this only as "unreachable" (58,551 = 3 x 19,517 on the first scrub), and a corrupted file on node 0 went undetected. The scrubber now prints the first error per node. Arithmetic cross-checks that exposed it: 46,748 = 58,551 - 11,803 and 23,338 = 11,657 + 11,681 (file counts of nodes 0 and 3).
-- After restarting every node with the new binary (the per-node error line had shown Unimplemented for nodes 0 and 3): the dry run found 1,968 missing and 1 corrupt copy, none unreachable (17,548 chunks healthy, 1,969 degraded). `--repair` rewrote 1,969 copies in 1.8 s; both repair runs went at roughly 1,100 copies/s including verification. A scrub afterwards found all 19,517 chunks healthy with exit status 0. The corrupt copy was preserved as a .corrupt file on node0. With nodes 2 and 4 killed, restore was byte-identical, which had failed before the repair. The 1,968 missing copies equal 11,803 - 9,835, the copies the first repair correctly refused to write. Scrub times (2.4 s, then 0.35 s) probably reflect the page cache and are not disk throughput.
- Limits: only chunks referenced by snapshots are scrubbed (orphans and stray temp files are not examined); the scrub is manual, not periodic; quarantined files are never cleaned up; no rate limit; nodes of different versions are not detected up front (an RPC version check would help).


## Phase 2.4: garbage collection
- Problem: a backup that finds a chunk already stored skips writing it; if GC deletes that chunk afterwards, the published snapshot points at nothing, and nothing notices until restore.
- Mechanisms: (1) backups touch (refresh the modification time of) every chunk they find already stored, via HasBatch; (2) nodes delete a chunk only if its age on the node's own clock is at least the grace period, and do the age check and the delete under the same lock as the touch, so either the touch lands first (the delete sees a fresh chunk) or the delete lands first (the touch reports "missing" and the backup writes the chunk again); (3) a backup refuses to publish a snapshot after running for half the grace period (DEDUP_MAX_BACKUP, default 12h); (4) GC records the time before loading snapshots and stops sweeping once half the grace period has passed (ErrGCTooSlow); `dedup gc` refuses a grace period shorter than twice DEDUP_MAX_BACKUP.
- Invariants: I1 GC never deletes a chunk referenced by a snapshot it loaded. I2 GC never deletes a chunk touched or written within the grace period. I3 a snapshot is published only after all its chunks are durable on a write quorum and only if the backup ran less than half the grace period. I4 if any snapshot fails to load, GC deletes nothing. I5 deletion is idempotent, so a crash leaves garbage at worst, never a lost chunk.
- Argument: a snapshot published after GC began used chunks touched or written less than half a grace period before it was published; GC deletes nothing later than half a grace period after it began; so at deletion time those chunks are younger than the grace period and are kept. Ages are measured by one node's clock, so skew between machines does not matter; only elapsed time does.
- Tests: the node-level touch/delete race (300 trials, forbidden outcome: touch reports present and delete removes); both orderings of the backup/GC race deterministically; GC stopping at its deadline with a fake clock; load failure; empty-live-set refusal; node down; end to end with real backups, snapshot deletion, GC, scrub and byte-identical restore; touch, list and delete over gRPC.
-- Real-process demo, 5 nodes, R=3, grace 60 s, DEDUP_MAX_BACKUP=30s: (A) all 19,517 chunks live, 0 garbage; (B) after deleting the two subset2 snapshots, the dry run found 18,966 live chunks and 1,653 garbage copies (3 x 551) and changed nothing; (C) with every chunk file freshly touched, 0 deleted and 1,653 kept as too young; (D) after backdating the files 2 hours, 1,653 deleted, 14.3 MiB freed; (E) a scrub found all 18,966 chunks healthy, per-node file counts fell by 312 / 314 / 329 / 338 / 360 (= 1,653) to 11,345 / 11,489 / 11,308 / 11,343 / 11,413 (= 56,898 = 3 x 18,966), and a restore with nodes 2 and 4 killed was byte-identical; (F) with DEDUP_MAX_BACKUP=1ms a backup refused to publish and no snapshot was added; (G) gc against an empty repository refused because node0 holds chunks.
- Touch cost: an unchanged backup of the subset (18,980 chunks, all existing, about 57,000 copies touched) took 0.737 s in total (commit phase 5 ms), one run. That bounds the cost of touching at under 0.74 s for this size; a before/after comparison was not measured.
- Touch cost: an unchanged subset backup (all chunks exist, all touched) took [t] s, against 4.6 s for the first backup that wrote everything.
- Limits: one repository per node set (GC treats other repositories' chunks as garbage); GC and scrub are not safe to run concurrently; touches are not fsynced, so a node power loss can revert a touch; stale *.tmpdedup files and *.corrupt files are never cleaned up; local repositories have no GC; DeleteOld accepts any minimum age with no authentication; backups and GC must be given consistent DEDUP_MAX_BACKUP values by the operator; the gap between the duration check and the snapshot rename is assumed to be negligible against half the grace period; delete-snapshot is immediate and irreversible.
; the planned stress test (concurrent backups and GC with random interleavings) and crash-point tests (GC killed mid-sweep, then re-run) are not written yet, so the safety argument rests on the invariants plus deterministic tests of the specific orderings

## Phase 3: deterministic simulator, part 1 (no faults yet)
- `internal/sim` runs the real cluster, backup, GC and scrub code against in-memory SimNodes, a virtual clock and a seeded scheduler. One actor runs at a time, every node call is a yield point, and the order is chosen from the seed. Behavior-neutral production hooks: Cluster.Parallel, GCOptions.Now, Repo.Now / BeforePublish / NewSuffix, backup.ErrRunTooLong. All existing tests still pass.
- Workload: 2 backup clients (edit, back up, restore-check, delete snapshots) and 1 operator (GC, scrub, repair); 5 nodes, R=3, W=2; grace 1.5 s of virtual time with backups limited to half; node clocks skewed by up to +-24 h.
- Invariants: S1 (every chunk of every published snapshot has a good copy on some node) after every step; at the end of each run, after healing and a full collection: S2 byte-identical restores, S3 failed backups publish nothing, S4 no leaked chunks, S5 final scrub healthy and fully replicated, S6 repository and model agree.
- Validating the simulator: conformance (one scripted contract passes on a real store-backed node and on SimNode, with a skewed clock); determinism (12 seeds run twice give identical traces); the S1 checker detects a chunk deleted everywhere.
- Results: 1,000 seeds, 330,912 steps, zero violations (43.6 s without the race detector, about 23 seeds/s; 100 seeds under -race took 23 s). Per 1,000 seeds: 18,141 backups (1 refused as too slow), 5,826 restores checked, 3,846 snapshots deleted, 7,792 GC runs, 4,173 chunk copies deleted by GC, 4,208 scrubs. Seed 427: 376 steps, digest abefd31e...39eeb8c7 (copy the full digest from your own output).
- Coverage caveat: virtual time advances about 10 ms per step against a 1.5 s grace, so most chunks GC sees as unreferenced are young in-flight chunks of running backups; deletion of old garbage ran about 4 times per seed and the refusal and timeout paths almost never. A fault-free pass says little about GC races. Part 2 adds clock jumps, pauses and faults, and plants bugs to show the checks can fail.

## Phase 3: deterministic simulator
- `internal/sim` runs the real cluster, backup, GC and scrub code against in-memory SimNodes, a virtual clock and a seeded scheduler (one actor runs at a time, every node call is a yield point). A run is fully determined by its seed; `dedup simulate --seed N --trace` replays it.
- Fault model: node crashes and restarts (any number), lost requests, lost replies (applied but reported as failed), partial PutBatch and DeleteOld, unreadable snapshot store, clock jumps of up to a few grace periods, per-node clock skew up to +-24 h, scheduling pauses. Disk wipe and corruption only hit chunks that currently have all 3 good copies, so the environment alone can never destroy the last copy of anything.
- Invariants: S1 every chunk of every published snapshot has a good copy somewhere (after every step); I1 GC never deletes a copy of a chunk referenced by a snapshot that existed when that GC began; I2 GC never deletes a copy younger than the grace period; I4 GC deletes nothing if the snapshots cannot be read; at the end of each run, after healing and a full collection: S2 byte-identical restores, S3 a failed backup publishes nothing, S4 no leaked chunks, S5 healthy and fully replicated, S6 repository and model agree.
- Validating the simulator: a conformance test runs one script against a store-backed node and SimNode; every seed runs twice with identical traces; the S1 and deletion checks are unit-tested for both firing and staying quiet; five planted bugs are caught (skip-touch seed 67 by S1, ignore-age seed 1 by I2, non-atomic-delete seed 50 by I2, lying-ack seed 1 by S5, empty-on-load-error seed 2 by I4).
- Results (backup limit = grace/4 in chaos, grace/2 in tight): chaos 5,000 seeds, 1,643,971 steps, 0 violations; tight 5,000 seeds, 1,645,690 steps, 0 violations. Over the 10,000 seeds: 287,983 faulted calls, 64,550 crashes, 31,603 corruptions, 2,062 disk wipes, 28,612 clock jumps, 99,681 copies deleted by GC, 21,084 backups refused as too slow, 5,490 GC runs that stopped at their deadline, 3,861 unreadable-snapshot runs.
- A mistake in my own checks: I1 was first checked per copy against every published snapshot, including ones published after GC began. Seed 416 failed: a backup's HasBatch to one replica was dropped, so that replica's copy was not refreshed; GC (begun before the publish) legitimately collected it, leaving 2 refreshed copies. The design guarantees W (=2) refreshed copies at publish, not R. `TestStaleReplicaCopyMayBeCollected` pins the mechanism, I1 is now relative to the snapshot set at GC's mark, and I2 was added. The 43 `tight` and 1 `chaos` failures were this artifact.
- Process stalls (known hole): `stall-backup` pauses a backup after its duration check and before the snapshot is published, with time passing; `stall-gc` pauses GC after its deadline check, with its own clock view frozen. Result: 1,369 of 2,000 and 1,392 of 2,000 seeds violate S1 (a published snapshot with a chunk that has no good copy), and none violate I1 or I2. The rates reflect the injected stall frequency and length (1-3 grace periods), not real-world probabilities.
- Operating assumption until fixed: no backup or GC process may be paused for more than a fraction of the grace period (grace/4 in these runs) between its last time check and the action that depends on it. All "zero violations" results hold under that assumption.


## Phase 3: Closing the Process-Stall Hole (Pending Records, Pins, and Node-Side Leases)

- **Finding:** When processes were paused beyond the grace period at critical moments, the earlier design could lose data. The `stall-backup` configuration violated S1 in 1,369 of 2,000 seeds, while `stall-gc` violated S1 in 1,392 of 2,000 seeds. These rates reflect the simulator's injected stall frequency, not real-world probabilities.

- **Protocol:** The backup process first commits chunks and writes its manifest into `pending/`, which makes GC treat those chunks as live. It then pins the chunks by confirming that every chunk is held by at least W replicas and refreshing those copies. Finally, it promotes the pending manifest into `snapshots/` using an atomic rename, which fails if GC has already expired the pending record. GC begins by acquiring a node-side lease on every node, using a random token and the node's own clock. A newer GC session replaces an older lease. GC then expires pending records older than the configured TTL, reads pending and published manifests, and sweeps garbage using `DeleteOld`. Deletion requires the current lease token, a live lease, and an age check performed by the node itself.

- **Safety argument:** A pending record written before GC's lease starts is visible when GC reads the metadata. A record written after the lease starts is followed by a pin operation that occurs after the lease start. Therefore, the refreshed copies are younger than the lease, which is shorter than the grace period, and cannot be old enough for GC to delete. A paused GC process is stopped by the nodes' lease enforcement, while a paused backup is protected by its pending record. No process-level time limit is required for safety; a stalled backup may fail and need to be retried, which is a liveness issue rather than data loss.

- **Initial simulator results (commit 5fbe398):** The `chaos`, `tight`, and `stalls` configurations each ran 5,000 seeds with zero violations. The `stall-backup` and `stall-gc` configurations each ran 2,000 seeds with zero violations. Across all 19,000 seeds, the simulator executed 8.42 million steps, 731,075 faulted calls, 45,874 process stalls, and 378,706 GC deletions. It expired 7,100 pending records.

- **Fresh-seed validation:** The `stalls` configuration was run again using seeds 100001–120000. All 20,000 seeds completed with zero violations across 9,283,383 steps in 13m10.046s. The run injected 771,694 faults and 122,484 process stalls, performed 717,545 GC deletions, and expired 17,818 pending records. These results provide additional validation on seeds not used during development.

- **Planted-bug detection:** All nine planted bugs were caught: `skip-touch` (seed 138, S1), `ignore-age` (seed 1, I2), `non-atomic-delete` (seed 141, I2), `lying-ack` (seed 2, S5), `empty-on-load-error` (seed 2, I4), `no-lease` (seed 2, S1), `long-lease` (seed 2, S1), `no-pin` (seed 2, S1), and `pending-ignored` (seed 3, S1). The `long-lease` mutant failed at the same step as `no-lease`, because the injected stalls lasted 1–3 grace periods while the mutant's lease lasted 4 grace periods. This demonstrates the importance of leases but does not establish that the lease-shorter-than-grace bound is tight.

- **Real-process validation:** In a five-node cluster, a snapshot moved into `pending/` protected its 330 chunks. The cluster reported 19,296 live chunks (18,966 existing chunks plus 330 new chunks), zero garbage, and zero deletions. After the pending TTL elapsed, GC expired one record and deleted 990 copies (330 chunks × 3 replicas), freeing 8.6 MiB. The `pending/` directory was empty afterwards.

- **Performance:** An unchanged-data backup of the 128 MB subset took 0.732 seconds, compared with 0.737 seconds before the protocol change. For first backups, five alternating runs of the old and new clients against reset nodes produced medians of 5.148 seconds and 5.026 seconds, respectively. Old-client timings ranged from 4.280 to 7.056 seconds, while new-client timings ranged from 4.373 to 8.253 seconds. The measurements are noisy and do not establish a performance improvement or regression.

- **Limitations:** The simulator's node is a model connected to the real implementation through a conformance test; real filesystem and fsync behavior are not directly simulated. The pending-then-published metadata read order is covered by a unit test rather than a simulator yield point. The `long-lease` mutant needs a more targeted test, such as a lease of approximately 1.3 times the grace period, to test the boundary properly. Pin failures are allowed during chaos testing, although the fault-free configuration asserts zero such failures. A crashed backup's pending record protects its chunks until GC expires the record. The protocol assumes node clocks do not run backwards and that backup and GC clocks agree sufficiently for the pending TTL to have meaningful behavior. The first-backup benchmark has only five runs per version and substantial timing variability, so it cannot establish a small performance difference.



## Phase 4, Stage 1: Raft Core and Its Simulator

### 1. Implementation

- `internal/raft`: Raft implemented as a pure state machine, with no clock, network, goroutines, or direct I/O. It exposes `Tick`, `Step`, `Propose`, and `Ready`.
- The driver is responsible for processing `Ready` in the required order: persist hard state, log truncations and entries; call `Advance`; send messages; then apply committed entries.
- Implemented randomized election timeouts, the up-to-date vote check, a no-op entry on election, and commitment based on replication counts for entries from the leader's own term.
- Implemented conflict-hint-based log replication, truncation only when an actual log conflict is found, and durable self-acknowledgement by the leader.
- Out of scope: snapshots, log compaction, membership changes, and pre-vote.

### 2. Simulator

- `internal/raftsim`: a discrete-event simulator that uses virtual time rather than real-time sleeps.
- Models message delay and jitter, message drops, duplication and reordering, network partitions (isolation, splits and one-way partitions), and healing.
- Models node crashes and restarts. Unsynced writes are discarded on a crash, and in-flight messages can be lost.
- Includes a nemesis that deliberately crashes a leader shortly after it applies an entry from an earlier term.
- Supports different append batch sizes: 1, 2, 4, or unlimited entries per message.
- Checks safety invariants throughout each simulation run.

### 3. Invariants

- **R1 — Election safety:** At most one leader can be elected in a given term.
- **R2 — Log and application safety:** Nodes must not apply divergent or out-of-order log entries.
- **R3 — Leader completeness:** A newly elected leader must contain every entry that was committed in an earlier term.
- **R5 — Acknowledgement durability:** An acknowledged command must survive subsequent failures and leader changes. In this simulator, R5 follows from R2 and R3, so no planted mutant triggered R5 first.
- **L1 — Liveness after healing:** Once the network heals and enough nodes are available, the cluster must elect a leader, commit its existing log, and successfully commit a new command across the cluster.

### 4. Correct-Core Results

The correct implementation was tested with the leader-targeted nemesis enabled.

| Metric | 3 nodes | 5 nodes | Total |
|---|---:|---:|---:|
| Seeds | 3,000 | 3,000 | 6,000 |
| Invariant violations | 0 | 0 | 0 |
| Elections | 20,600 | 18,880 | 39,480 |
| Crashes | 27,114 | 27,436 | 54,550 |
| Partitions | 19,874 | 19,817 | 39,691 |
| Messages delivered | 21.0M | 42.5M | 63.5M |
| Acknowledged commands | 1.17M | 1.27M | 2.44M |
| Leader-targeted crashes | 698 | 588 | 1,286 |

Across both configurations, the simulator also recorded approximately 4.3 million dropped messages and 1.06 million duplicated messages. The highest term reached was 45.

### 5. Planted-Bug Testing

All eight planted bugs were detected.

| Planted bug | First detected seed | Invariant |
|---|---:|---|
| `no-uptodate-check` | 1 | R3 |
| `quorum-off-by-one` | 1 | R3 |
| `truncate-on-stale` | 1 | R2 (apply order) |
| `no-noop` | 5 | L1 |
| `double-vote` | 13 | R1 |
| `ack-before-persist` | 14 | L1 |
| `commit-old-term` (Figure 8) | 519 | R3 |
| `vote-before-persist` | 3,974 of 5,000 seeds | R1 |

The Figure 8 bug was also reproduced using a hand-driven unit test: the correct implementation preserves the entry, whereas the planted `commit-old-term` implementation can incorrectly commit an entry from an earlier term and subsequently lose it.

### 6. Additional Simulator Validation

The `commit-old-term` mutant was tested without its per-mutant tuning using:

`./bin/dedup simulate-raft --mutant commit-old-term --untuned --seeds 10000`

It was caught at seed **458**, with an R3 violation.

- Nodes: 3
- Seeds executed before detection: 458
- Elapsed time: 13.269 seconds
- Elections: 3,147
- Crashes: 4,109
- Partitions: 2,987
- Messages delivered: 3,202,748
- Acknowledged commands: 179,237
- Leader-targeted crashes: 103

This establishes that the default simulation environment can detect the Figure 8 bug; detection does not require the per-mutant tuned configuration.

The `vote-before-persist` mutant remains the least reliably detected bug. It was caught at seed 3,974 of the 5,000-seed test limit. Its detection depends on a specific sequence involving a granted vote, a crash before persistence, a restart, and another vote in the same term.

### 7. Limitations

- (Resolved in stage 2a-1: the driver now lives in `internal/raft/driver.go`.) The simulator's driver loop currently lives in `internal/raftsim/engine.go` and is not yet shared with a real Raft node. Therefore, the simulator validates the Raft state machine and its simulated driver, but does not yet prove that a future production driver will preserve the same persistence and message ordering.
- (Resolved in stage 2a-1: a write in flight at a crash leaves a random prefix of its records.) The crash model discards all unsynced writes. It does not model torn records or partially persisted writes. The real WAL will need checksums per record and recovery logic for incomplete records.
- Total disk loss is not modeled.
- Membership is static; membership changes are not implemented.
- Snapshots and log compaction are not implemented.
- Applying committed entries is currently recorded by the simulator. The catalog state machine will be integrated in the next stage.

### 8. Next Stage

Stage 2a will focus on:

1. Extracting the driver into `internal/raft`, behind `Storage`, `Transport`, and `Applier` interfaces, so the simulator and real node use the same driver implementation.
2. Ensuring persistence, message sending, and state-machine application follow the required ordering in the shared driver.
3. Implementing the catalog state machine with idempotent commands.
4. Adding a client supporting retries, redirects, and indeterminate outcomes.
5. Adding linearizability checking (R4), including a stale-read planted bug.

Stage 2b will introduce the `backup.Catalog` interface, first with a filesystem implementation and then with a Raft-backed implementation. The backup, garbage collection, and scrubbing systems will subsequently run against the simulated metadata group.

### 9. Finding after stage 1: `Advance` trusted `StableTo`

`Node.Advance` raised the durable index to `rd.StableTo` after checking only that it did not exceed the end of the log. If a write is still in flight, a follower can truncate and re-append entries; when the old write then completes, the disk holds the old entries but the node counts the new ones as durable. A node that later became leader would count a copy it does not have toward a commit.

Fix: `Ready` carries `StableTerm`, the term of the entry at `StableTo` when the Ready was cut, and `Advance` raises the durable index only if the log still has that term at that index (the same index and term mean the same entry and the same prefix).

Evidence: `TestAdvanceIgnoresACompletionForOverwrittenEntries` failed before the fix (durable index 2, should be 0) and passes after it. The existing suite still passes, and 1,500 seeds each at 3 and 5 nodes ran with no violations.

Limit: the stage 1 simulator persists instantly, so no seed can reach this path. Only the unit test covers it until the shared driver and asynchronous `Storage` of stage 2a-1 exist.

## Phase 4, Stage 2a-1: shared driver and a real crash model

### Predictions (written before any run of the new code)

Stage 1's simulator persisted instantly inside one event, so no crash could land between "write issued" and "write durable". Stage 2a-1 moves the persist, Advance, send, apply loop into `internal/raft` behind `Storage`, `Transport` and `Applier`, makes writes asynchronous, and lets a crash leave a random prefix of the in-flight write durable (hard state, then truncation, then entries).

1. **A correct core and driver, 3 and 5 nodes, 3,000 seeds each, still show zero violations.** Confidence: about even. The alternative is that the new crash model finds a bug in the core or the driver, which would be a real finding, and I will fix the cause and not the check.
2. **`send-before-persist`** (driver sends when the Ready is cut, not when the write completes) is caught within 100 seeds. Stage 1's `ack-before-persist` was caught at seed 14.
3. **`lying-disk`** (the disk acknowledges at once but the term and vote become durable a few ms later; this replaces `vote-before-persist`) is caught within 1,000 seeds once a vote nemesis crashes a node shortly after it grants a vote. Stage 1 caught `vote-before-persist` at seed 3,974 of 5,000.
4. The other six planted bugs are still caught. Their seed numbers will change, because the new storage model consumes randomness differently, so old and new seed numbers are not comparable.
5. **`stale-advance`** (added after the first results: `Advance` trusts `StableTo` as it did before the fix in section 9) is the bug that only a unit test covers today. To reach it, a follower must have a write in flight, be overwritten, see the old write complete, later become leader, count the entry it does not hold toward a commit, and then lose it. Prediction: **not caught within 5,000 seeds**, with about 55% confidence. If that is right, the simulator has a blind spot on this path and the unit test is the only evidence for the fix.

### Result: `stale-advance` and a new invariant, D1

`stale-advance` was **not caught in 5,000 seeds**, as predicted. The simulator cannot reach the bug through its end-to-end checks (R1 to R5, L1); only the unit test covered the fix.

A check that can fail closer to the cause: **D1**, evaluated after every event on every live node: the node's claim that its log is durable up to index `persisted` must match the disk (the durable log has the same term at that index).

Prediction for D1, written before running it: **`stale-advance` is caught by D1 within 5,000 seeds** (about 70% confidence; if it never is, the overwrite-during-write path is unreachable in the simulator and needs a targeted nemesis), and **D1 stays silent on the correct core for 3,000 seeds at 3 and 5 nodes** (about 85%).

### Results

Environment: the Raft simulator with the shared driver, an asynchronous disk (a write takes 1 to 8 virtual ms), torn writes on crash, the vote nemesis (a node that grants a vote is crashed 1 to 10 ms later with probability 0.15), and invariants R1 to R5, L1 and D1. Seed numbers are not comparable with stage 1, because the storage model consumes randomness differently.

**Correct core and driver.** 3 nodes and 5 nodes, seeds 1 to 3,000 each: **zero violations**. Activity: 3 nodes, 31,181 crashes of which 1,782 found a write in flight, 4,068 vote-nemesis kills and 884 leader-nemesis kills; 5 nodes, 37,437 crashes of which 2,201 found a write in flight, 9,898 vote kills and 655 leader kills. The determinism test passes. Only about 6% of crashes tear a write, so torn-write coverage is real but thin.

**Planted bugs** (default environment, up to 5,000 seeds, all caught):

| Planted bug | First detected seed | Invariant |
|---|---:|---|
| `no-uptodate-check` | 1 | R3 |
| `quorum-off-by-one` | 3 | R3 |
| `truncate-on-stale` | 1 | R2 |
| `no-noop` | 5 | L1 |
| `double-vote` | 1 | R1 |
| `send-before-persist` (driver) | 20 | L1 |
| `commit-old-term` (Figure 8, tuned) | 28 | R3 |
| `lying-disk` | 269 | R1 |
| `stale-advance` | 160 | D1 |

`commit-old-term` without its per-mutant tuning (default environment) is caught at seed 140 of 20,000. `lying-disk` was seed 3,974 as `vote-before-persist` in stage 1.

**Predictions against outcomes.**

1. Zero violations on the correct core at 3 and 5 nodes: **held.** The new crash model did not find a bug in the core or the driver in 6,000 seeds. It did expose an evidence gap, below.
2. `send-before-persist` caught within 100 seeds: **held** (seed 20).
3. `lying-disk` caught within 1,000 seeds: **held** (seed 269; stage 1 needed 3,974).
4. The other planted bugs still caught: **held.**
5. `stale-advance` not caught in 5,000 seeds: **held, so the prediction was right and the simulator had a blind spot.** The end-to-end checks never saw the bug, and only a unit test covered the fix. D1 closes that: caught at seed 160, and silent on the correct core for 3,000 seeds at 3 and 5 nodes (both D1 predictions held).

**Limits.** `send-before-persist` is caught as a liveness failure (L1), not a safety violation, as `ack-before-persist` was in stage 1. `lying-disk` models only the term and vote becoming durable late; a disk that lies about log entries is covered by `send-before-persist` from the node's point of view but is not modeled separately. The disk keeps one write in flight, completes in order and never reorders or corrupts records mid-log, and total disk loss is still not modeled. The driver keeps one write in flight and cuts nothing while it waits, which costs throughput that a real node may want back by pipelining. The mutant test now runs all nine bugs under `-short`, which raised `go test -short -race` for these two packages from about 23 s to about 63 s on the machine used here.

## Phase 4, Stage 2a-2: catalog state machine, client, linearizability

### Design decisions

- **`internal/catalog`** is a deterministic state machine: `pending` and `published` maps, a `finished` set, and an **expiry watermark** (`expiredThrough`, the highest `ExpireAndRead` cutoff applied so far). It never reads a clock; times arrive inside commands.
- **The watermark is a fix to the design in the handoff brief.** With only a finished set, a delayed duplicate of `ExpireAndRead` could expire a record that was created after the first application, and a delayed `PutPending` for a backup that GC has already expired would be accepted, leaving a pending record GC believes it has dealt with. Now a `PutPending` with `Created <= expiredThrough` is refused (`ErrFinished`), every pending record has `Created > expiredThrough`, and a repeated `ExpireAndRead` is a no-op.
- **Commands are idempotent; there is no session table.** A retried command commits more than once. Apart from the response, every repeat changes nothing (this is what `TestRepeatedCommands`, `TestDelayedDuplicateDoesNotResurrectADeletedSnapshot` and the watermark test check).
- **Repeat responses are not trusted.** The response to a repeat can differ from the first (a repeated `DeleteSnapshot` says not-found). `Command.Req` identifies a client request, and Apply ignores it. In the simulator, the ground truth of the log order says which application of a request was the first. A write response from the first application is checked as a determinate response. A write response from a repeat is treated as unknown: the operation took effect, but its result is not checked. A read response is always checked, since any application of a read is a valid linearization point. This is a simulator-side rule; a real client cannot see it, which is the price of having no sessions.
- **The checker (`internal/linz`)** is a depth-first search memoised on (set of operations placed, model state). An unknown write is optional: it may take effect at any time after its call, or never. It is unit-tested on the classic non-linearizable histories first.
- **Clients are outside the Raft group.** A client sends each request as a message over a lossy, delaying, duplicating network, so a delayed request can reach a node long after the client moved on. Clients can reach every up node, partitioned or not, which is what lets a deposed leader serve a client. A client retries on a timeout and gives up at an overall deadline.
- **Reads go through the log.** A leader replies only when the entry it appended is applied at that node in its own term.

### Predictions (written before the simulator code exists)

1. **Correct stack, 3 and 5 nodes, 3,000 seeds each: zero violations** of R1 to R5, L1, D1, the new C1 (replicas agree on state) and R4 (linearizability). Confidence 45%. I expect the first run to fail on a bug in the harness or the model more than in the product (60%); if it fails I will diagnose from the trace before changing anything.
2. **`reply-on-append`** (the leader replies when it appends, before commit) is caught by R4 within 500 seeds (80%).
3. **`stale-read`** (a leader answers a read from local state without going through the log) is caught by R4 within 3,000 seeds (70%). It needs a deposed leader that clients can still reach, plus a write that committed on the other side.
4. **`non-idempotent-put`** is caught within 3,000 seeds (65%). It needs a repeated `PutPending` to commit after a `Promote`.
5. **`no-finished-ids`** is caught within 3,000 seeds (55%): the weakest of the four, because it needs a repeated `PutPending` to commit after the snapshot was deleted.
6. **The checker never gives up** (budget 1,000,000 steps per history) in 3,000 seeds (60%). If it does, I will lower the operation rate before raising the budget, and I will report how many seeds gave up.


### Follow-up experiment: can the simulator catch a delayed duplicate on its own?

First results (details in the Results section below): the four catalog bugs were all caught, earlier than predicted. `no-finished-ids` and `non-idempotent-put` were both caught at seed 1 on the same operation, and it was not a delayed duplicate. It was one of my own **collision puts** (a client putting an ID that another client had already published and deleted), which a correct machine refuses and these two bugs accept. That is a real detection of the bug class, but not the path the finished-ID mechanism was designed for, which is a delayed copy of the owner's own request landing after the snapshot was deleted.

To test the designed path alone, the simulator gets a switch (`CatNoCollisions`, CLI `--no-collisions`) that stops clients from putting each other's IDs. Then the only way to bring back a deleted or published ID is a delayed or duplicated request of its owner.

Predictions, written before running:

6. **`no-finished-ids` without collisions is caught within 3,000 seeds** (70%). Rough estimate: about 0.2% of puts are followed by a copy delayed past the owner's put, promote and delete, so about 120 chances in 3,000 runs, and about a third of them must then be seen by a read.
7. **`non-idempotent-put` without collisions is caught within 3,000 seeds** (85%). It does not need the delete, only a delayed copy landing after the promote.
8. If either is **not** caught, the client network is too gentle to test the designed path, and the gap goes into the limits section instead of being tuned away.

### Results

Environment: the Raft simulator of stage 2a-1 (3 or 5 nodes, crashes with torn writes, partitions, loss, duplication, reordering) with a replicated catalog on top, 3 clients behind a separate client network (5% loss, 10% duplication, 10% of messages delayed by up to 1,500 ms), retry after 300 ms, give up after 1,500 ms, `ExpireAndRead` cutoff 1,500 ms behind the clock. These parameters were fixed before the first run and have not been changed since. Invariants: R1 to R3, R5, L1, D1 as before, plus **C1** (replicas that applied the same index hold the same catalog) and **R4** (the history the clients saw is linearizable against `catalog.Machine`).

**Correct stack, no violations.** Seeds 1 to 3,000 at 3 nodes and 1 to 3,000 at 5 nodes, 0 violations and 0 checker give-ups at the final budget. 3 nodes: 181,933 client operations, 30,514 writes of unknown outcome, 12,373 responses that came from a repeat, 70,553 duplicated client messages, histories up to 106 operations. 5 nodes: 182,458 operations, 29,565 unknown, 12,060 repeat responses. Control for the next table: seeds 1 to 3,000 at 3 nodes with collision puts switched off, also 0 violations.

**Planted catalog bugs** (3 nodes, 3,000 seeds each, `--keep-going`):

| Planted bug | First seed | Seeds failing | Caught by |
|---|---:|---:|---|
| `reply-on-append` | 2 | 2,156 | R4 |
| `non-idempotent-put` | 1 | 2,784 | R4 |
| `no-finished-ids` | 1 | 1,858 | R4 |
| `stale-read` | 11 | 73 | R4 |
| `no-finished-ids`, collisions off | 3 | 532 | R4 |
| `non-idempotent-put`, collisions off | 1 | 1,283 | R4 |

With collisions off, a trace of seed 3 shows the designed path: a client's `PutPending(s8)` gave up, its `Abort(s8)` was confirmed, and a later `List()` showed `s8` pending, because a delayed copy of the original put landed after the abort and a machine without finished IDs accepted it.

**Predictions against outcomes.**

1. Correct stack, zero violations: **held**, after one harness bug. The first run panicked because the final read used a client index that does not exist; the failure was in my harness, not the product, as predicted (60%).
2. `reply-on-append` within 500 seeds: **held** (seed 2).
3. `stale-read` within 3,000 seeds: **held** (seed 11), but it is the weakest detection at 73 of 3,000 seeds (2.4%). It needs a deposed leader that a client can still reach, a committed write on the other side, and a read at the wrong moment.
4. `non-idempotent-put` within 3,000 seeds: **held**, much earlier than predicted.
5. `no-finished-ids` within 3,000 seeds: **held**, but not by the path I predicted. It was caught at seed 1 by my own collision puts (a second client putting an ID that had been published and deleted), not by a delayed duplicate. That is a real detection of the bug class, so I added the no-collisions experiment below.
6. The checker never gives up at a 1,000,000-step budget: **missed.** One 3-node history (seed 1281: 40 operations, 18 of them unknown) used up the budget. With 300,000,000 steps it finished in about 8 seconds and **is linearizable**, so it was a hard history and not a hidden bug. **Deviation from what I wrote:** I said I would lower the operation rate before raising the budget. I raised the budget (to 50,000,000) instead, because lowering the rate changes every history and weakens what is checked, while a larger budget changes nothing about the histories. I also made the search try required operations before unknown ones and cache the state key; together they cut that seed from 7.9 s to 6.4 s, so the budget did most of the work. After the change: 0 give-ups in 6,000 seeds.
7. `no-finished-ids` without collisions caught within 3,000 seeds: **held** (532 seeds, first at seed 3). 8. `non-idempotent-put` without collisions: **held** (1,283 seeds). My rough rate estimate (about 40 failing seeds) was off by more than a factor of 10: delayed duplicates are far more common in this setup than I estimated, so the estimate should not be reused.

### Findings and changes made along the way

- **Design fix (found while writing the simulator):** the finished set alone did not protect against a delayed duplicate `ExpireAndRead` or a delayed `PutPending` for an already-expired backup. The expiry watermark fixes both (see Design decisions). Unit tests cover it; the simulator does not yet have a mutant for it, because a put would have to arrive more than the TTL late, which the current delays rarely produce.
- **`replay:` line bug:** the line printed by `simulate-raft` did not repeat `--mutant`, so replaying a failing mutant seed ran a different configuration. It now repeats `--mutant`, `--untuned`, `--catalog` and `--no-collisions`. This broke rule 4 before today, for every mutant.
- **Checker diagnostics:** a failure now names the operations the search could not place, which is how the collision and duplicate paths above were identified.

### Limits

- **The workload follows the protocol.** A client promotes or aborts an ID only after its put was confirmed, and deletes only after a confirmed promote. A repeat of a command that failed the first time could otherwise succeed later and change state the model does not know about. A client that promotes an ID it never put is not covered.
- **Repeat responses are not checked.** A write response is checked only if it came from the first application of the request (the simulator knows this from the log order; a real client does not). A bug that makes a repeat return the wrong answer would not be caught. This is the price of idempotent commands without sessions.
- **Clients are never partitioned from nodes**, and the client network parameters are deliberately harsh. They are not a measurement of any real network.
- **The leader-targeted Raft nemesis is inactive in catalog mode** (`NemesisKills` is 0). The Raft core is covered by the other mode; this mode tests the catalog layer on top of it.
- **About 16% of operations end with an unknown outcome**, which is what makes the search expensive. Unknown writes are the weakest evidence: they may or may not have happened, so they can only explain a read, never contradict one.
- **Reads go through the log**, so every read costs a commit. ReadIndex is not implemented; `stale-read` is caught only because it skips the log.
- **The finished set, the watermark and `Command.Req` are never trimmed.** The finished set grows forever; `Req` exists only so tests can tell a first application from a repeat and is not part of the protocol.
- **Cost:** `go test -short -race` for the Raft packages grew from about 63 s to about 77 s.
- **Not verified here:** `cmd/dedup` and the packages that need gRPC could not be built in this environment. `simulate-raft` was compiled and run standalone, but the full `go build ./...` is still to be run on your machine.

## Phase 4, Stage 2b: the backup system on top of a catalog interface

### 2b-1: `backup.Catalog` and `DirCatalog`

**What changed.** Snapshot metadata now goes through an interface, `backup.Catalog` (`PutPending`, `Promote`, `Abort`, `Delete`, `Get`, `List`, `PendingIDs`, `ExpireAndRead`). `DirCatalog` is today's behaviour, moved: JSON files in `pending/` and `snapshots/`, one atomic rename to promote, pending read before published. `Repo` is unchanged for callers; `OpenRepoWithCatalog` is the new constructor for another catalog.

**Contract.** Four properties, written at the interface: promote is atomic; an expired record can never be promoted; `ExpireAndRead` shows every snapshot that exists at some instant during the call as pending or as published; a deleted snapshot does not come back. A directory gets the third by reading pending before published; a replicated catalog gets it by answering both in one command. `ExpireAndRead` takes a visitor, so garbage collection still streams manifests one at a time instead of holding them all in memory.

**New error: `ErrOutcomeUnknown`.** A catalog call that may or may not have taken effect. `DirCatalog` never returns it. `publish` leaves the pending record alone in that case (aborting could not make the outcome clearer, and garbage collection expires it later, which is always safe).

**Evidence.**
- The existing tests in `internal/backup`, untouched, pass under `-race`; `internal/sim`, `internal/store` and the non-gRPC tests of `internal/cluster` also pass.
- **Exact behaviour check:** per-seed trace digests of the system simulator for `default`, `chaos`, `stalls` and `tight`, seeds 1 to 150 each (600 runs), were recorded before the change and after it. They are **byte-for-byte identical**. The dump itself was checked for stability first (two baseline runs identical).
- **Conformance suite** (`internal/backup/catalogtest`, 13 cases) that every `Catalog` must pass, run on `DirCatalog`. To check that it can fail, I ran it against three deliberately broken catalogs (visit published before pending; `Abort` also removes published snapshots; `Promote` succeeds for a missing record): **3 of 3 fail**, each in the case written for it. This was done by hand with a temporary test file; the broken catalogs are not kept in the repository.

**Process note.** For this refactor I did not write a prediction into this file before running the checks. It is a binary behaviour-preservation check and the baseline digests were taken before any code changed, but the rule says predictions first, so I am recording that I did not.

**Not verified here.** `cmd/dedup` and the gRPC-dependent tests cannot be built in this environment. The system simulator and `internal/backup` were run in a scratch copy of the repository with the gRPC files removed (`internal/cluster/remote.go`, the remote tests, `nodeproto`, `nodeserver`); nothing in the repository was changed for that. `cmd/dedup` only calls `Repo` methods whose signatures did not change, but the full `go build ./...` has to be run on your machine.

### 2b-2: three results for a backup, and `RaftCatalog`

**Three results.** `Backup` now ends in one of: published (nil error), not published (any other error), or unknown (`errors.Is(err, ErrOutcomeUnknown)`, returned together with the snapshot ID). The CLI, in the unknown case, says that the backup may or may not have been published, names the snapshot, and tells the user to run `dedup list` and to run the backup again if it is not there (stored data is not rewritten). A snapshot that was reported unknown and turns out to be published is complete: its chunks were pinned before the promote was sent. A `PutPending` that gets no answer is reported as "not published", not unknown, because the promote is never sent, so that record can only ever expire.

**`RaftCatalog`** (`internal/backup/raftcatalog.go`) is a `Catalog` over a `Submitter`, an interface with one method that sends a command to the metadata group and returns its answer or `ErrNoAnswer`. A write with no answer becomes `ErrOutcomeUnknown`; a read with no answer is `ErrNoAnswer` and has no effect. Every reply is read so that it is still true if it came from a repeat of the command, because a request can reach the group late and more than once: a promote that finds the ID neither pending nor published is "expired"; a delete that finds nothing is "not found" (after a retry that can mean the first attempt removed it). One accepted imprecision: if someone else deletes a snapshot between its publication and the reply to a retried promote, the backup hears "expired" about a snapshot that existed for a moment.

**Evidence so far.** `RaftCatalog` passes the 13-case conformance suite against a direct state machine (this tests the mapping of replies, not Raft); a second test checks that no-answer is never reported as a definite "not published"; the 600 system simulator digests are still identical to the baseline. `cmd/dedup` was edited but cannot be built here.

## Phase 4, Stage 2b-3: the backup system over a simulated metadata group

### Predictions (written before any run of this experiment)

**What will be built.** The whole backup, GC and scrub system simulator, with `RaftCatalog` as the catalog, talking to a simulated 3-node Raft group that shares the simulator's virtual clock and scheduler. The group is advanced to the virtual time at the start of every scheduler step. A catalog call sends its request over a lossy client network, retries every 300 ms and gives up after 1.5 s (virtual). Faults on the group: crashes with torn writes, partitions, loss, duplication, delay. New configurations: `meta` (no faults at all), `meta-chaos` (the existing chaos faults plus the group's), `meta-stalls` (also the stalls), `meta-outage` (crashes and partitions so frequent that a majority is often missing).

**New checks.** The group's own invariants (R1 to R5, C1, D1) and linearizability (R4) of every call the real backup, GC and scrub made, plus: S3 weakened as in the brief (a backup that reported unknown may turn out published, at any later time, and then the model adopts it and the snapshot must restore byte for byte; a backup that reported "not published" must never turn out published); S7 weakened (pending records may be left only by a backup that had a catalog call with no answer, and the final GC must expire them).

**Predictions.**
1. S1, I1, I2, S2, S4 to S7 and R1 to R5, C1, R4 all hold in all four configurations. My confidence is high for the safety properties and low that my first version of the simulator glue is right: I expect at least one false alarm from my own model code (adoption order, lingering pending records, deleted-but-unknown snapshots) before the first clean sweep. Such a fix must change the model, not weaken a check without a reason I can state.
2. `meta` has no unknown backups and no failed catalog calls, and its counts of published backups are about the same as in the `default` configuration.
3. `meta-chaos`: between 1 % and 10 % of backups end unknown, and of those, between a quarter and three quarters turn out to be published.
4. `meta-outage`: clearly more backups that fail or end unknown than in `meta-chaos` (at least 1.5 times as many), GC runs that stop because the catalog did not answer (they must delete nothing), and still no data loss.
5. Mutants, each over 300 seeds, caught means a violation is reported:
   - `meta-no-answer-is-no` (the submitter reports a promote with no answer as a definite "not published"): caught by S3 in `meta-outage`; **not** caught in `meta` (nothing ever goes unanswered there, so it is a control).
   - `meta-reply-on-append` (the leader answers a write before it commits): caught, by R4 or by S3, in more than 20 % of seeds of `meta-chaos`.
   - `meta-stale-read` (a leader answers a read without the log): caught in fewer than 5 % of seeds; and when it is, R4 is what reports it, not S1 or I1, because turning a stale read into data loss also needs the grace period to pass.
6. A run takes at least twice as long as the same seed in `chaos`, because every catalog call now yields to the scheduler many times.

**Not predicted, to be measured:** how many steps a catalog call takes, and what fraction of the group's history the linearizability checker can finish within its budget.

### 2b-3 results

**How it was run.** The glue was developed and debugged on seeds 1 to 300. The numbers below are from **fresh seeds 1001 to 2000**, 1,000 per configuration, all on one binary built after the last fix. Fault model: the chunk-store faults of the base configuration (node crashes, lost calls, disk loss, corruption, unreadable snapshot store, clock jumps, pauses, stalls) plus, for the metadata group, 3 nodes with crashes that tear the write in flight, partitions, lost, duplicated and delayed messages, crashes right after a vote, and a client network that loses, duplicates and delays requests. A catalog call retries every 300 ms (virtual), follows a leader hint at once, and gives up after 1.5 s; a write that gave up is unknown.

**Clean runs (no planted bug).** 1,000 seeds each, **0 violations in all four** of `meta`, `meta-chaos`, `meta-stalls`, `meta-outage`; `default` and `chaos` (directory catalog) also 0 of 1,000. Every check ran in every one of them: S1, I1, I2, S2 to S7, R1 to R5, C1, D1, and R4 on the whole history of catalog calls. The linearizability checker finished every history (0 give-ups; the longest history had 137 calls).

| | meta | meta-chaos | meta-stalls | meta-outage |
|---|---|---|---|---|
| backups published | 18,028 | 9,003 | 6,940 | 960 |
| backups reported unknown | 0 | 1,372 | 1,695 | 1,037 |
| of those, later found published | 0 | 224 | 186 | 127 |
| catalog calls that got no answer | 0 | 8,021 | 10,225 | 24,475 |
| GC runs that stopped, catalog silent | 0 | 1,387 | 2,027 | 6,147 (of 7,791) |
| pending records left by a silent catalog | 0 | 1,626 | 1,985 | 1,447 |
| group elections / crashes / partitions | 1,000 / 0 / 0 | 30,601 / 50,257 / 32,481 | 67,197 / 111,362 / 72,079 | 12,420 / 64,983 / 40,531 |

For comparison, `default` published 18,030 backups in the same 1,000 seeds, and `chaos` 13,588.

**Planted bugs in the metadata path** (1,000 seeds each; "harness" means the simulator's own assumption broke, and does not count as caught):

| bug | config | seeds that fired | by |
|---|---|---|---|
| `meta-no-answer-is-no` (a promote with no answer is reported "not published") | meta-outage | 117 | S3 117 |
| the same, as a control | meta (nothing goes unanswered) | **0** | |
| `meta-reply-on-append` (leader answers before commit) | meta-chaos | 981 | S3 968, R4 9, S6 4 |
| `meta-stale-read` (leader answers a read without the log) | meta-chaos | 21 | R4 15, S2 6 |
| `meta-no-finished-ids` (state machine forgets finished IDs) | meta-chaos | 59 | R4 50, S3 4, S7 4, S6 1 |
| `meta-non-idempotent-put` (a repeated put is not recognised) | meta-chaos | 224 (and 47 harness) | R4 85, S3 82, S2 40, S7 16, S6 1 |

**Predictions against what happened.**
1. *All invariants hold; expect a false alarm from my own glue first.* Held, and the glue did misfire, several times, before the first clean sweep: (a) the lingering-pending rule matched backups by client name, so an earlier backup's leftover record was blamed on a later one (S3 false alarm; fixed by tracking each record's backup); (b) a catalog call to a follower waited for its 300 ms retry timer instead of following the leader hint, so even the fault-free `meta` configuration had calls that got no answer in 1.5 s (fixed in the simulated client, as a real client library follows hints); (c) the linearizability checker ran out of memory (8 GB) on a few `meta-outage` histories, see below; (d) one real surprise, below.
2. *`meta` has no unknown backups and about the same number of published backups as `default`.* Held: 0 unknown, 18,028 against 18,030.
3. *`meta-chaos`: 1 to 10 % of backups unknown, a quarter to three quarters of those turn out published.* Half right. 1,372 of about 17,990 backups (7.6 %) were unknown. But only **224 of the 1,372 (16 %)** were found published later, below my range. **Wrong.** Most unknown backups never got as far as a committed promote.
4. *`meta-outage` has at least 1.5 times as many failing or unknown backups as `meta-chaos`, GC runs that stop without deleting, no data loss.* Held: 17,055 against 8,989 (1.9 times); 6,147 of 7,791 GC runs stopped, each of which the simulator checks deleted nothing; no S1 or I1 violation.
5. *Planted bugs.* `meta-no-answer-is-no`: held (S3 in 117 of 1,000, 0 in the control). `meta-reply-on-append`: held (981 of 1,000, far above 20 %), though mostly caught by S3 at the system level, and by R4 in only 9. `meta-stale-read`: the rate held (21 of 1,000, below 5 %) but the reason I gave was **wrong**. I predicted that turning a stale read into data loss needs the grace period to pass. In fact GC cannot be hurt by it at all: GC's read, `ExpireAndRead`, is a command that goes through the log, and only `Get` and `List` can be stale. What a stale read does here is make a restore fail ("not found" for a published snapshot), which is how S2 caught 6 of the 21; R4 caught 15. Never S1 or I1, as predicted.
6. *A run takes at least twice as long as the same seed in `chaos`.* **Wrong.** 1,000 seeds took 112 s in `meta-chaos` against 92 s in `chaos`: 1.2 times. The scheduler takes 2.1 times as many steps (895,209 against 428,635), but the cost is dominated by other things.

**A fresh-seed violation that was not a bug in Raft.** Seed 1379 of `meta-chaos` failed R3 (leader completeness): node 0 became leader of term 25, on a vote that arrived late, after node 2 had been elected for term 26 and had committed an entry at index 15; node 0's own term-25 entry at index 15 differed from it. The Raft paper (5.4.3) promises only that a leader holds the entries committed in *lower* terms, and node 0 held every entry up to index 14. The check had been written to cover all committed entries, which is stricter than the design, so I narrowed it to entries committed in terms lower than the leader's (rule 4: only where the check is provably stricter than the design). After the change, the Raft mutants that R3 catches (`no-uptodate-check`, `commit-old-term` and `quorum-off-by-one`, at seeds 1, 28 and 3) are still caught by R3, seed 1379 is a regression test, and the first sweep of this experiment, which had 1 violation in 1,000 `meta-chaos` seeds, was thrown away and redone on one binary rather than reported as a mix.

**Linearizability at the system level, and its limit.** With many calls that got no answer, the free "unknown" treatment of the checker blew up (3 minutes and 4 GB for one seed). I changed two things. (1) The memo is now 128-bit hashes with a hard cap of 6 million entries, so it can give up but cannot exhaust memory; it still reports a give-up as such. (2) For calls made by the backup system (not the pure group workload of 2a-2, which keeps the old treatment), a call whose client has no trustworthy answer is checked as an operation that took effect when the group's log says its first application committed, with the result of that application; one that never committed is left out. That is **weaker as evidence about Raft** (it trusts the log for whether and when a request took effect) and **stronger as a detector**, because an unknown call can no longer be used to explain away an inconsistent read. R4 for the group alone was already established in 2a-2 with the free treatment. The system-level R4 answers a different question: whether the calls the real backup, GC and scrub code made were linearizable.

**Findings.**
- Unknown outcomes are real but mostly resolve to "not published": 16 % of unknown backups turned out published.
- `ChunkHashes` (used by scrub) lists the snapshots and then loads them one at a time, which a replicated catalog does not make atomic: a snapshot deleted in between makes it fail. 10 % of scrubs in the fault-free `meta` configuration (386 of 3,823) found the listing broken this way and were skipped. A single read, as GC does, would fix it. Not done: it would also change the directory catalog's behaviour. Listed for stage 3.
- A delete that gets no answer cannot be undone by the caller: the model accepts either outcome for those snapshots (584 in `meta-outage`).

**Limits.** 3 nodes only. The group's storage is the simulated disk, not a real write-ahead log (stage 3). Time in the group follows the simulator's virtual clock, including its jumps, so a run covers on the order of 100 s of group time, with a crash roughly every 1.3 s; that is harsher than the group's own sweep and not a measure of real availability. The client library (retry, hint following, deadline) is simulated, not the real one. The 600-run baseline of the directory configurations is unchanged (identical digests, re-checked after this stage). `cmd/dedup` and the gRPC packages cannot be built in this environment; `cmd/dedup/simulate.go` was compiled alone with a stub, `main.go` was only edited.

## Phase 4, Stage 3: a real log and a real network

### 3a: the write-ahead log (`internal/wal`)

**What it is.** `wal.WAL` implements `raft.Storage` on one append-only file: an 8-byte magic, then records `length, CRC-32C, type, payload` for three record types (hard state, truncation, entry). A Raft `Ready` is written as its records in the order hard state, truncation, entries, in one append and one fsync; `done` runs when the fsync has finished. Recovery reads records until the first one that is not whole or fails its checksum and cuts the file there. A whole, correctly checksummed record that makes no sense (an entry that does not follow the last one) is an error, not a torn tail. The file is accessed through a small `File` interface with two implementations: `OSFile` (fsync on its own goroutine, the caller's event loop is never blocked) and `MemFile`, which crashes like a disk: unsynced bytes are lost, a crash during a sync leaves a prefix cut at **any byte**, and with probability one half garbage after it.

**Not done, on purpose.** No compaction or snapshots: truncated entries stay in the file as dead bytes and the log only grows. Fine for a metadata catalog of this size; a limit, not a feature.

#### Predictions (written before any test of the WAL ran)
1. A property test that drives the honest WAL on a `MemFile` with random Readys (hard-state changes, truncations, appends) and crashes at random points, 20,000 runs, finds **no** case where the recovered state is not (a) everything acknowledged, plus (b) some prefix of the records of the one write in flight.
2. Two planted bugs are caught by that test: `NoSync` (done before the fsync) within the first 100 runs; `NoChecksum` (trust any record whose length fits) only when a crash leaves garbage, so later, within 2,000 runs.
3. The Raft simulator with the WAL on `MemFile` in place of its abstract disk, 3,000 seeds with the 2a fault set (torn writes now at byte granularity): R1 to R5, D1, C1, R4 all hold, and the catalog sweep is clean as well.
4. No claim about speed on real files until it is measured.

#### 3a results

**Property test, `internal/wal`** (`go test -race`, 20,000 random crash lives, 11 s). The honest log: no violation. Planted bugs: `NoSync` caught at run 1, `NoChecksum` caught at run 2. Both are inside the predicted limits (100 and 2,000), but earlier than guessed for `NoChecksum`; I expected garbage to be needed more often. Prediction 1 held. Prediction 2 held (limits, not the speed of catching).

Other tests: every byte position of a torn tail with garbage lengths 0, 1, 5 and 20 recovers to the last whole record; a whole, valid, nonsensical record gives `ErrCorrupt` rather than a silent cut; `OSFile` round trip on a real file.

**Raft simulator on the WAL** (new invariant W1: after a crash the log recovers to what was durable plus some prefix of the writes in flight; hard state included). `--wal` runs it, `--wal-bug` plants a bug in the log, and the replay line repeats the flag. Fault model: the 2a set (partitions, drops, duplicates, delays, crashes, killed leaders, slow and torn disk writes), with torn writes now cut at any byte and half of them followed by garbage. Seeds 1 to 3,000 each:

| run | seeds | violations | torn writes seen |
|---|---|---|---|
| plain Raft, 3 nodes | 3,000 | 0 | 1,737 |
| catalog (linearizability checked), 3 nodes | 3,000 | 0 | 881 |
| plain Raft, 5 nodes | 1,000 | 0 | 759 |

Prediction 3 held for these seeds and this fault model; it says nothing about other seeds or about real disks. With the WAL off, 3,000 plain and 500 catalog seeds give byte-identical activity totals to commit a5e4ab3, so adding the WAL changed nothing for the abstract disk.

Planted WAL bugs in the simulator: `NoChecksum` caught at seed 9 by W1 (recovered hard state has vote 15 where 1 was durable); `NoSync` caught at seed 1 by D1 (a node believed its entry durable and the disk had nothing).

**Wrong first try, kept here on purpose.** My first integration did not catch `NoSync` in 3,000 seeds. The simulator completed each write on its own schedule and ignored the WAL's `done` callback, so a log that acknowledges early was never believed. Fix: the simulator now hands the driver the WAL's own `done`, and the simulated sync completion is what makes an honest WAL call it. Until that change the test passed for the wrong reason: a check that cannot fail on a bug is not evidence.

**Limits.** No compaction. Only crash and torn-tail faults are modelled: no bit rot inside synced data, no lost directory entry, no reordering of writes across files (there is one file). `OSFile` panics on an fsync error instead of retrying, since a failed fsync can drop dirty pages. Real-disk behaviour of `OSFile` is covered by a round-trip test only; no crash testing on real hardware, and no timing numbers.

### 3b: a real node, a real network (`internal/meta`)

**What it is.** `meta.Node` runs one `raft.Driver` on one event-loop goroutine (ticker, received messages, client requests and fsync completions all arrive as functions on one channel; nothing else touches the driver). Storage is the `wal.WAL` on an `OSFile`. The network is **plain TCP from the standard library** with length-prefixed JSON frames behind the existing `raft.Transport` interface, not gRPC: this build environment cannot fetch the gRPC modules, so I could not compile or test it. A gRPC transport is a small swap of `Transport.Send` and the receive path; nothing above it changes. Each node also serves clients on the same port: a client frame carries one `catalog.Command`; the leader proposes it, and answers with the result of **applying that log entry** once it commits (reads go through the log too, as in the simulator). A follower answers with a redirect and its leader hint. `meta.Client` implements `backup.Submitter`: it follows hints, retries with a pause, and returns `backup.ErrNoAnswer` at its deadline. A replica rebuilds its `catalog.Machine` by replaying the log from index 1 after a restart (no snapshots).

**What it does not claim.** The loopback tests run on real timers and a real filesystem, so they are not replayable: a failure there has no seed. They show the pieces work together; the safety claims still rest on the simulator, which runs the same `raft.Node`, `raft.Driver`, `wal.WAL` and `catalog.Machine`. The server code (request table, reply path, client retry) is new in 3b and is *not* run by the simulator; the tests below are its only evidence.

#### Predictions (written before any 3b test ran)
1. A 3-node loopback cluster (tick 10 ms, election 150 to 300 ms) elects a leader within 2 s of start, in 20 of 20 fresh starts.
2. After the leader is stopped, a client with a 5 s deadline gets an answer again within 2 s, in 20 of 20 trials; no write that was answered OK is missing afterwards, and the three replicas end with identical catalog state.
3. Stopping all three nodes and restarting them from their WAL files loses no acknowledged write.
4. A node whose WAL file is cut at a random byte before restart rejoins and ends with the same catalog state as the others.
5. The backup conformance suite (13 cases) passes unchanged against `RaftCatalog` over `meta.Client`.
6. Planted bug `ReplyOnPropose` (the leader answers when it appends, before commit): caught by a test that isolates the old leader, writes through it, heals, and finds the write gone; the honest server gives "no answer" in the same test.
7. Median commit latency is bounded by one fsync round on the leader and the followers; I expect it under 20 ms on this machine's disk. I will report the measured number with the machine caveat, not the guess.

#### 3b results

Machine: this build container, loopback, `go test -race` for the correctness runs and without `-race` for the latency number. The package passes 5 runs in a row under `-race` (84 s).

1. **Election.** 20 fresh clusters, time to a leader: min 181 ms, median 184 ms, max 187 ms. Held (limit 2 s). *These 20 are not independent trials*: each node's Raft seed is a function of its ID, so every cluster draws the same election timeouts. It shows the cluster starts; it does not show a distribution of election times.
2. **Leader stop.** 20 stops of the current leader, each followed by a write: every write got an answer; first answer after a stop: median 236 ms, max 464 ms (limit 2 s). All 40 acknowledged snapshots were present at the end and the replicas had the same state. Held. 20 trials, one seed pattern: not a proof of anything beyond "it works here".
3. **Full restart** of all three nodes from their files, three rounds, 30 acknowledged snapshots: none lost. Held.
4. **Torn tail.** 8 rounds, one node stopped each time and a partial record or random bytes appended to its file (what an interrupted append leaves), then restarted: the tail was cut, the node converged with the others, 28 of 28 snapshots present. Held. This does not model a node losing a *synced* suffix, which Raft does not tolerate.
5. **Conformance over TCP.** The 13 cases pass against `backup.RaftCatalog` over `meta.Client`, one fresh cluster per case. Held.
6. **Planted bug `ReplyOnPropose`.** Caught, 5 of 5 runs: an isolated old leader answers OK and the write is gone after the heal. The honest server in the same scenario gives no answer and keeps nothing. Held. The check is "an acknowledged write exists afterwards"; it can fail, and here it does.
7. **Commit latency**, 300 sequential `PutPending`, 3 nodes on loopback: p50 0.34 ms, p90 0.72 ms, p99 1.24 ms, max 1.37 ms. The prediction (under 20 ms) held but was far off in the other direction: fsync in this container is nearly free (the data directory is `/tmp`). **Do not quote this as the cost of a durable commit**; on a real disk the fsync dominates and this number says nothing about it. Measure on the target machine before using any figure.

**Wrong first try.** The first version of the mutant test failed in its own setup: with `ReplyOnPropose`, a `Promote` sent right behind a `PutPending` is answered from the *committed* state, which does not yet contain the put, so the setup got `not-pending`. The test now uses plain writes there so it measures the bug under test.

**Limits of 3b.** Not replayable (real timers). No concurrent-client test against the real network, and no linearizability check on it; the simulator checks that for the same Raft, WAL and catalog code but does not run this server's request table or the client's retry loop. A request answered after a leader change is reported as a redirect and the client retries, so a command can be applied more than once: that is the property the catalog's idempotent commands and `ErrOutcomeUnknown` exist for, and it is exercised here only through the conformance suite. No membership change, no snapshots (a restart replays the whole log), no TLS or authentication on the port. gRPC was not used (see above).

### 3c: `dedup meta`, `DEDUP_META` and a demo

**What was added.** `dedup meta <id> <datadir> <addr0,addr1,addr2>` runs one metadata node until SIGINT or SIGTERM. With `DEDUP_META=addr0,addr1,addr2` set, `cluster-backup`, `cluster-restore`, `cluster-scrub`, `gc`, `delete-snapshot` and `list` keep snapshot records in the replicated group (`backup.OpenRepoWithCatalog` over `RaftCatalog` over `meta.Client`) instead of in `<repo>`; the `<repo>` argument is then unused. `DEDUP_META_TIMEOUT` (default 5 s) bounds one request. `scripts/meta.sh` starts, stops, kills and resets the three nodes; `scripts/demo-meta.sh` runs the whole scenario.

**What I ran, and what I did not.** This environment cannot build `cmd/dedup` (it links the gRPC chunk-node code, which cannot be downloaded here). So:
- `cmd/dedup/meta.go` was compiled alone, with a small scratch `main` that calls the real `runMeta` and `openRepoWithChunks` and keeps chunks in a local directory. With that binary, as **separate OS processes**: 3 meta nodes; backup 1; `kill -9` node 0 and backup 2; restart 0, `kill -9` node 1 and backup 3; then `kill -9` node 2 as well. That last backup returned an error saying the catalog did not answer and **nothing was published** (it did not claim success). Then `kill -9` of the remaining node, restart of all three from their files: `list` showed all 3 snapshots and the restore of the newest was byte-identical to its source tree. One run, no prediction written first; it is a smoke test, not a measurement. `scripts/meta.sh` was also exercised with that binary (start, status, kill, reset).
- The edits to `main.go`, `gc.go` and `scrub.go` (a rename of `backup.OpenRepoWithChunks` to a helper with the same signature, the `meta` case, the `list` branch) could not be compiled in this environment, and `scripts/demo-meta.sh` was only syntax-checked here. Both were then run for real; see the next paragraph.

**Run on the real binary (2026-12-11, the author's machine, WSL2).** `go build ./...`, `go vet ./...` and `go test -short -race ./...` pass, and so did CI on the branch after a fix (a first push failed `go vet` on two unused imports in `gc.go` and `scrub.go`, which the scratch compile could not see; fixed). `scripts/demo-meta.sh` then ran to the end: three backups published with one metadata node killed in turn, the fourth backup refused with only one of three nodes up (error: the metadata group did not answer, outcome unknown), `list` after restarting the nodes showing exactly the three published snapshots, the newest restoring identical to the source, and a GC dry run over the replicated catalog counting 120 live chunks. One wrong turn, kept on purpose: the *first* run of the demo used an old `bin/dedup` without the `meta` command, so every `meta` process exited at once and the whole demo silently used the directory catalog and "passed", including the no-majority step. The script now fails if a node exits after start, if there is nothing to kill, if `<repo>` holds any snapshot record (the binary ignored `DEDUP_META`), or if a backup succeeds without a metadata majority. One run of the demo, not a measurement of anything.

**Limits, all of stage 3.**
- The metadata group has no membership change and no snapshots, so its log and its replay time grow with every command. TCP carries no TLS or authentication: anyone who can reach the port can submit catalog commands.
- gRPC was not used for Raft traffic or for clients; a swap would touch `meta/node.go` (peer and accept loops) and `meta/client.go`.
- Scrub still lists chunk hashes with several reads; over a replicated catalog it can see a mix of states (about 10% of scrubs were skipped in the simulated runs, 2b-3). A single-read listing is not done.
- Real-network tests are timing-dependent and not replayable; the correctness evidence is the simulator's (R1 to R5, D1, W1, C1, R4, S1 to S7) and its planted-bug table, none of which covers the server's request table or the client's retry loop.
- No throughput or latency figure is claimed except the one in 3b, which is not a durable-disk figure.
