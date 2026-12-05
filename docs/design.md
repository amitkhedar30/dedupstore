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
- Subset backup (128 MB, 18,966 new chunks, 5 nodes on localhost, R=3, W=2): [time] s, against 2.9 s for the local repository with 64 fsync workers. Nodes hold [size] together on disk, about [x]x the stored bytes.
- Restore over the cluster is byte-identical to the source.
- Failure demo with real processes: two nodes killed (kill -9), restore succeeded; backup with two nodes down was refused by the write quorum; with one node down a backup succeeded with some chunks at 2 copies, and re-running it after the node came back rewrote [n] chunks to restore 3 copies.
- Known limits: no TLS or auth (nodes should bind to 127.0.0.1), one Has RPC per chunk per replica, no repair without the source data, fixed node set, one process-level crash tested but not power loss.


## Experiment: batched existence checks (cluster path)
- Baseline (one Has RPC per chunk per replica, about 57,000 calls): [3 runs] s, median [x] s (one earlier run: 20.5 s). Subset: 128 MB, 18,966 new chunks, 5 nodes on localhost, R=3, W=2.
- Change: queued chunks are resolved in rounds of up to 1,024; each round sends one HasBatch call per node, in parallel. The interface changed from Put (answers immediately) to Add plus Written(), so quorum failures now surface at resolve or Commit instead of at the chunk.
- Result: [3 runs] s, median [y] s ([x/y]x faster). Output unchanged: 18,966 new chunks, [size] across the nodes, restore byte-identical.
- Verified by test: 500 chunks cost exactly one HasBatch call per node and zero single Has calls.
- Failure demos with real processes: two nodes killed (kill -9), restore succeeded; backup with two nodes down was refused ([error text]); with one node down a backup succeeded, and re-running it after the node returned rewrote [n] chunks to restore 3 copies.