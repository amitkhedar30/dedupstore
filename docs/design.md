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