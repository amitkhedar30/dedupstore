:::writing{variant="document" id="63182"}
# DedupStore

A distributed, fault-tolerant backup and storage system built in Go.

## Overview

DedupStore aims to provide reliable and storage-efficient backups through content-defined chunking, data deduplication, replication, and consensus-based metadata management.

## Planned Features

- Content-defined chunking using FastCDC.
- SHA-256-based chunk fingerprinting.
- Persistent key-value fingerprint index.
- Incremental backups and snapshot manifests.
- Distributed chunk storage with replication.
- Raft-based metadata replication.
- Failure detection, replica repair, and garbage collection.
- Deterministic fault-injection testing.

## Architecture

The system is being developed incrementally:

1. Single-node deduplication storage.
2. Distributed chunk storage and replication.
3. Raft-based metadata management.
4. Failure detection and replica repair.
5. Safe garbage collection.
6. Fault injection and benchmarking.

## Technology Stack

- Language: Go
- RPC: gRPC and Protocol Buffers
- Storage engine: RocksDB or Pebble (to be evaluated)
- Consensus: Raft
- Testing: Go testing and deterministic fault injection
- Deployment: Docker (planned)

## Project Status

Currently in the initial setup and design phase.

## Running

```bash
go run ./cmd/dedup
```

## License

To be decided.
:::Step 3. Create docs/design.md
Create docs/design.md.

This is your initial architecture document. We'll refine it as implementation decisions become concrete.
:::writing{variant="document" id="63183"}
# DedupStore — Design Document

## 1. Objective

Build a distributed backup system that stores file data efficiently while providing durability, fault tolerance, and reliable recovery.

## 2. Core Requirements

### Functional requirements

- Back up files and directories.
- Divide files into content-defined chunks.
- Identify duplicate chunks using SHA-256 fingerprints.
- Restore files from stored chunks.
- Support incremental snapshots.
- Replicate chunks across storage nodes.
- Recover from node failures.

### Non-functional requirements

- Data durability.
- Fault tolerance.
- Consistent metadata.
- Efficient storage utilization.
- Verifiable backup and restore correctness.

## 3. High-Level Architecture

The system consists of:

1. **Client:** Initiates backup and restore operations.
2. **Chunker:** Splits input files into chunks.
3. **Fingerprint Index:** Maps chunk fingerprints to storage locations.
4. **Chunk Storage:** Stores actual chunk bytes.
5. **Metadata Service:** Maintains manifests and chunk metadata.
6. **Consensus Layer:** Replicates metadata using Raft.
7. **Repair Service:** Detects and repairs missing or corrupted replicas.

## 4. Chunking and Deduplication

Files will be divided using content-defined chunking.

Each chunk receives a SHA-256 fingerprint.

The fingerprint index maps:

`fingerprint -> chunk location metadata`

If a fingerprint already exists, the system reuses the existing chunk instead of storing another copy.

Otherwise, the chunk is persisted and its location is indexed.

## 5. Storage Design

Chunk bytes will be stored in append-oriented container files.

The fingerprint index will use an embedded key-value storage engine.

Chunk metadata may include:

- Fingerprint
- Node ID
- Container ID
- Offset
- Length
- Checksum

The exact storage format will be finalized during implementation.

## 6. Distributed Storage

The distributed version will use:

- Consistent hashing for data placement.
- Replication across independent storage nodes.
- gRPC for node-to-node communication.
- Timeouts, retries, and idempotency for reliable RPC operations.

The initial replication factor is planned to be three.

## 7. Metadata and Consensus

Raft will replicate critical metadata operations.

The metadata state machine will manage:

- Snapshot manifests.
- Chunk placement information.
- Snapshot creation and deletion.
- Chunk reference metadata.
- Cluster membership.

Bulk chunk bytes will remain outside the Raft log.

## 8. Failure Handling

The system will eventually support:

- Node failure detection.
- Replica re-replication.
- Checksum-based corruption detection.
- Recovery after node restarts.
- Safe handling of duplicate requests.

## 9. Garbage Collection

Garbage collection must not delete chunks referenced by active snapshots.

The design will account for concurrent backups, snapshot deletion, and in-flight operations.

## 10. Testing and Evaluation

The system will be evaluated using:

- Deduplication ratio.
- Backup throughput.
- Restore throughput.
- Incremental backup time.
- Metadata failover time.
- Node recovery time.
- Fault-injection scenarios.
- Restore correctness.

Correctness invariants:

1. Every successfully committed snapshot must be restorable.
2. Restored files must match their original contents.
3. No chunk referenced by a live snapshot may be deleted.
4. Replica repair must preserve chunk integrity.

## 11. Development Phases

1. Single-node deduplication.
2. Distributed chunk storage.
3. Raft metadata replication.
4. Failure detection and repair.
5. Garbage collection.
6. Deterministic fault injection and benchmarking.
:::