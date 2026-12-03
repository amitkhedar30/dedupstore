## Fixed-size chunking baseline
- Setup: <CPU>, <RAM>, <SSD/HDD>, WSL2 Ubuntu, Go <version>
- Block size: 4096 bytes
- One-byte insertion at the start of a 10 MB file: <X>% of chunks shared (<shared>/<total>)
- Throughput: <N> MB/s (BenchmarkFixed, 64 MB input)