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