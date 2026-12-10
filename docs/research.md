# Research & Architecture Notes: Native Distributed SQLite on Cloudflare Workers

This document captures the research lineage, alternative Cloudflare architectures, decision matrix, and simplification audit behind `cf-distributed-sqlite`.

---

## 1. Problem Statement

Cloudflare Workers + SQLite-backed Durable Objects provide a rare execution model: **application code and relational storage co-located in the same single-threaded isolate**, with synchronous `sql.exec` / `transactionSync` and automatic durability via output gates.

Teams still get pushed back toward centralized external Postgres (PlanetScale, Neon, RDS) not because single-shard SQLite is weak, but because shattering a relational schema into millions of isolated SQLite databases exposes four distributed-systems gaps:

1. **Partitioning & shard lifecycle** (keeping cold shards hibernated, avoiding hot-shard ceilings)
2. **Cross-shard ACID transactions** (without blocking a single-threaded isolate on 2PC locks)
3. **Durability without blocking the hot path** (pipelining WAL/log flushes)
4. **Global cross-shard queries & indexing** (without waking thousands of Durable Objects)

---

## 2. Academic & Systems Lineage

### Same-Thread Compute & Storage (Zero-Lock Execution)

- **H-Store: A High-Performance, Distributed Main Memory Transaction Processing System (VLDB 2008)**: Shared-nothing partitions with one thread per partition executing stored procedures synchronously to completion—eliminating locking, latching, and buffer-pool contention on single-partition transactions.
- **SQLite: Past, Present, and Future (PVLDB 2022)**: VDBE, B-tree, WAL, and VFS design; sub-750 KiB footprint built for in-process single-threaded execution rather than TCP connection pools.

### Virtual Actors as Micro-Databases

- **Orleans: Distributed Virtual Actors for Programmability and Scalability (Microsoft Research)**: Virtual actors activate on demand near traffic, run single-threaded turns, and hibernate when idle—the conceptual blueprint for Durable Objects.
- **Reactors: A Case for Predictable, Virtualized Actor Database Systems (Shah & Vaz Salles, SIGMOD 2018)**: Embeds a relational engine inside each virtual actor so developers get indexes, SQL, and ACID instead of opaque KV blobs.
- **Slicer: Auto-Sharding for Datacenter Applications (Adya et al., OSDI 2016)**: Dynamic key-range splitting, migration, and rebalancing when individual tenants or entities become hot shards.

### Cross-Shard Transactions Without Blocking Locks

Traditional Two-Phase Commit (2PC) stalls single-threaded actors by holding locks across network round-trips.

- **Large-scale Incremental Processing Using Distributed Transactions and Notifications — Percolator (Peng & Dabek, OSDI 2010)**: Designates one participating key/shard as the **Primary** whose single local commit atomically decides the transaction; secondaries hold durable locks/reservations pointing back to the primary and self-heal via crash-recovery lookups + tombstones.
- **Calvin: Fast Distributed Transactions for Partitioned Database Systems (Thomson et al., SIGMOD 2012)**: Moves coordination ahead of execution. A sequencing layer persists a deterministic total transaction order (`tx_id`) and read/write sets first; shards then execute deterministically without distributed deadlocks.
- **Snapper** (_Hybrid Deterministic and Nondeterministic Execution of Transactions in Actor Systems_) & **HDCC (PVLDB 2025)**: Apply Calvin-style deterministic scheduling directly to virtual actor systems (Orleans), combining deterministic multi-actor ordering with non-deterministic fallback and batched log persistence.

### Durable Serverless Logs & Edge SQLite

- **Netherite: Efficient Execution of Serverless Workflows (PVLDB / VLDB Journal 2025)**: Pairs single-threaded partitioned serverless actors with local embedded storage backed by batched log-structured cloud storage—closely mirroring Cloudflare's output gates.
- **Boki (SOSP 2021)**, **Beldi (OSDI 2020)**, and **Cloudburst (PVLDB 2020)**: Ephemeral serverless functions achieving fault-tolerant, transactional state via shared append-only logs and co-located state caches.
- **LiteScale (TUM)** and **Adapting SQLite to the Distributed Edge (Aalto University, 2025)**: Decoupling SQLite page cache, VFS, and WAL frames across distributed nodes.

### Multi-Region Synchronous Writes (Relaxing Single-Leader Serializability)

- **Conflict-Free Replicated Data Types (Shapiro et al., 2011)** and **Local-First Software (Kleppmann et al., Onward! 2019)**: When single-leader Durable Objects still incur a cross-region hop for distant writers, per-region SQLite replicas can accept local synchronous writes and converge asynchronously via idempotent row-level changesets (e.g., SQLite Session Extension).

---

## 3. Alternative Cloudflare Architectures Evaluated

Every approach is evaluated against the core constraints: **same-thread synchronous SQLite execution, horizontal scale, low per-shard overhead, and no external Postgres tier**.

### A. Coarse-Grained Aggregate Sharding (No Distributed Tx at All)

A single SQLite-backed Durable Object supports up to **10 GB** of storage and roughly **1,000 requests/sec**, with unlimited objects and total account storage on Workers Paid. Putting an entire tenant, workspace, or regional order book inside one SQLite DO gives native `transactionSync`, relational joins, and FTS5 with zero distributed machinery.

- **Platform note — Durable Object Facets**: Allows a supervisor DO to run isolated child SQLite databases stored alongside the parent object. Facets solve untrusted-code isolation, not cross-DB joins, so coarse-grained single-DB sharding remains the cleanest default whenever an aggregate fits within 10 GB and ~1,000 RPS.
- **Breaks down when**: Hard invariants span independent high-throughput entities (global marketplaces, cross-tenant ledgers) or exceed single-object throughput/storage ceilings.

### B. Percolator-Style Primary-Shard Coordination (Implemented in `src/percolator/`)

Eliminates any separate coordinator DO. One participating shard acts as **Primary** (commit point) and other participating shards act as **Secondaries**:

1. **Reserve Secondaries (1 RTT, parallel)**: Deduct available capacity (`stock - reserved`) inside `transactionSync`, record `primary_id` + `expires_at`, and schedule a recovery alarm.
2. **Commit Point on Primary (1 RTT)**: Validate Primary's guard and atomically mutate state + record `(tx_id, 'COMMITTED' | 'ABORTED')` in one `transactionSync`. That local SQLite commit is the atomic decision for the entire distributed transaction.
3. **Finalize Secondaries (1 RTT, parallel)**: Convert reservations into committed mutations or release them.
4. **Crash Recovery via Tombstones**: If the stateless Worker crashes mid-flight, Secondary's alarm waits past `RESERVATION_TTL_MS` and calls `primary.resolveTx(txId)`. If Primary never saw `txId`, Primary writes an `'ABORTED'` tombstone atomically so a late Phase 2 RPC can never commit after timeout.

- **Wins when**: Disjoint multi-shard swaps/transfers need unlimited horizontal write throughput with minimal code (~125 LoC) and no coordinator bottleneck.
- **Breaks down when**: Workloads require strict global serializability across arbitrary overlapping multi-key read/write sets or consistent point-in-time multi-shard snapshots.

### C. Simplified ParCor / Calvin Sequencer (Implemented in `src/parcor/`)

Cluster-partitioned `ParcorSequencer` orders intents upfront with a monotonic `tx_id` and per-shard causal predecessor pointers stored in synchronous `ctx.storage.kv`, then drives parallel `prepareSwap` and `finalizeSwap` phases.

- **Wins when**: Workloads need strict serializability across overlapping multi-shard writes or deterministic log replay.
- **Loses when**: Most transactions are disjoint two-shard swaps; every write pays a coordinator hop and shares the cluster sequencer's ~1,000 RPS ceiling.

### D. Cloudflare Workflows + Native Saga Rollbacks

Workflows supports declarative saga rollbacks directly on `step.do()`, executing compensating handlers in reverse step-start order on failure, with Workflows V2 scaling to 50,000 concurrent instances.

- **Wins when**: Multi-step business processes span seconds to days or coordinate external APIs (Stripe, shipping, email) alongside DO shards.
- **Loses when**: You need sub-50ms synchronous API responses or strict isolation between steps.

### E. D1 Per-Tenant + Global Read Replication (Sessions API)

D1 supports up to 1,000,000 databases per Paid account (10 GB each) with Global Read Replication and the Sessions API for read-your-own-writes consistency.

- **Why it does not replace DO SQLite on the write path**: D1 runs behind a network boundary; Worker code cannot run synchronous in-thread SQL against D1 or interleave JS logic inside a local `transactionSync`.
- **Where it wins**: Ideal operational read projection for global cross-shard queries (leaderboards, search, directories under 10 GB) fed via Queues with monotonic `WHERE excluded.shard_seq > view.shard_seq` guards.

### F. Analytical Projections & External SQLite Services

- **Cloudflare Pipelines → R2 Data Catalog (Iceberg) → R2 SQL**: Streaming ingestion from Workers into Apache Iceberg tables on R2—replaces D1 projections when global indexes exceed 10 GB or serve analytics.
- **Turso / libSQL Embedded Replicas**: Ephemeral Workers V8 isolates lack a persistent local POSIX filesystem, so Workers query Turso over HTTP rather than in-process—reintroducing the remote-DB network hop. Native SQLite DOs remain the only same-thread SQLite primitive on Workers.

---

## 4. Architecture Decision Matrix

| Approach                        | Same-Thread Sync | Cross-Shard Atomicity          | Extra Coordinator DO | Scales Disjoint Writes | Code Footprint    |
| :------------------------------ | :--------------: | :----------------------------- | :------------------: | :--------------------- | :---------------- |
| **Coarse-Grained 10 GB DO**     |       Yes        | Native ACID (single shard)     |          No          | Per tenant             | Minimal           |
| **Percolator Primary-Shard DO** |       Yes        | Atomic + Reservation Isolation |          No          | Unlimited              | Low (~125 LoC)    |
| **Simplified ParCor (Calvin)**  |       Yes        | Strict Serializability         |    Yes (cluster)     | Per cluster (~1k RPS)  | Medium (~185 LoC) |
| **Workflows + Saga Rollbacks**  |  At shard only   | Eventual (compensating)        |    Managed engine    | High (50k concurrent)  | Low               |
| **D1 Per-Tenant + Sessions**    | No (network hop) | None (manual)                  |      Managed DO      | High (1M DBs)          | Low               |

---

## 5. Simplification & Subtraction Audit

An earlier iteration (`cf-actor-sql`) included a `defineShard()` factory, dynamic stringly-typed role dispatch (`env[binding]`), a custom `SequencerDO` SDK, `trackSql()` JS `Proxy` wrappers, split `_tx_prepared` + `_tx_log` + `_meta` tables, and test-only crash methods baked into production DOs.

Auditing that design for idiomatic Cloudflare Workers code led to eight cuts:

| Earlier Design Element                                             | Why It Was Cut                                                                                                  | Idiomatic Replacement                                                                                                                                  |
| :----------------------------------------------------------------- | :-------------------------------------------------------------------------------------------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------- |
| Mandatory `SequencerDO` for all multi-shard writes                 | Added an extra hop, cluster RPS ceiling, and ~150 LoC of gap machinery for disjoint swaps.                      | Side-by-side **Percolator** (default for disjoint swaps) + **Simplified ParCor** (when strict serializability is required).                            |
| `defineShard()` factory & string `roles` map                       | Broke native Workers RPC typing and required runtime `UNKNOWN_ROLE` checks + dynamic `env[binding]` reflection. | Plain `extends DurableObject` classes with direct typed RPC methods.                                                                                   |
| Manual `src/env.ts` & self-binding boilerplate                     | Duplicated Worker exports and drifted from config.                                                              | Declarative `exports.durableObject({ storage: "sqlite" })` in `cloudflare.config.ts` + automatic typed `import { exports } from "cloudflare:workers"`. |
| `_meta` SQL table for watermarks                                   | Extra DDL and queries for single scalar keys.                                                                   | Native synchronous `ctx.storage.kv` inside the same `transactionSync`.                                                                                 |
| Split `_tx_prepared` + `_tx_log` tables                            | Two tables tracking lifecycle states of the same `tx_id`.                                                       | Single `_tx` lifecycle table per shard.                                                                                                                |
| Overdefensive JS input guards (`amount <= 0`, `!ns`)               | Duplicated guarantees SQLite `CHECK` constraints and TypeScript/config already enforce.                         | SQLite DDL `CHECK (balance >= 0)` / `CHECK (reserved >= 0)` + typed RPC.                                                                               |
| One-off wrappers (`mutateSync`, `trackSql` Proxy, `timing.ts`)     | Indirection wrapping 2–5 lines of native APIs.                                                                  | Inline `ctx.storage.transactionSync` and `hono/timing` `wrapTime`.                                                                                     |
| Production crash-test methods (`submitTransferWithSimulatedCrash`) | Test branching leaking into production state machines.                                                          | Inject partial state directly in Vitest via `runInDurableObject` + `evictDurableObject`.                                                               |

### Billing Note on `_outbox` CDC

SQLite DO storage billing charges for `rowsWritten` (including `DELETE`s). A transactional `_outbox` table (`INSERT` + `DELETE` on alarm drain) triples billable write rows per mutation. Keep `_outbox + alarm()` only when downstream D1/Iceberg projections require zero-drop CDC; for non-critical search/leaderboard views, `ctx.waitUntil(env.CDC_QUEUE.send(...))` avoids both the write amplification and alarm-slot contention.
