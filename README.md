# cf-distributed-sqlite

**Scaling SQLite natively on Cloudflare Workers without falling back to centralized Postgres.**

SQLite-backed Durable Objects already deliver H-Store / Reactors semantics: single-threaded application code co-located with synchronous, zero-lock SQLite storage (up to 10 GB per shard) and automatic durability via output gates. Teams still default back to external Postgres (PlanetScale, Neon, RDS) mainly for **cross-shard atomicity without 2PC locks** and **global cross-shard queries**.

This repository compares two idiomatic, zero-framework-overhead implementations of atomic multi-guard cross-shard transactions on Cloudflare Durable Objects side-by-side—**Percolator** (primary-shard coordination) and **Simplified ParCor / Calvin** (partitioned deterministic coordinator)—targeting the exact same **Cash-for-Inventory swap** workload where both buyer (`Wallet`) and seller (`Inventory`) can independently abort.

---

## Side-by-Side Comparison

| Property                  | Implementation 1: Percolator                              | Implementation 2: Simplified ParCor (Calvin)                  |
| :------------------------ | :-------------------------------------------------------- | :------------------------------------------------------------ |
| **Coordinator DO**        | None (Primary shard is the commit point)                  | Cluster-scoped `ParcorSequencer` DO                           |
| **Commit Path RTT**       | 3 hops (`reserve` → `commit` → `finalize`)                | 3 hops (`submit` → parallel `prepare` → parallel `finalize`)  |
| **Disjoint Write Scale**  | Unlimited (scales per shard pair)                         | ~1,000 swaps/sec per sequencer partition                      |
| **Consistency Guarantee** | Atomic + Read-Committed / Reservation Isolation           | Strict Serializability across cluster                         |
| **Crash Recovery**        | Secondary `alarm()` polls Primary (`resolveTx` tombstone) | Sequencer `alarm()` replays `PENDING` in `ORDER BY tx_id ASC` |
| **Core Files**            | `src/percolator/{wallet,inventory}.ts`                    | `src/parcor/{wallet,inventory,sequencer}.ts`                  |

### Design Restraint

Both implementations intentionally avoid premature SDK layers, stringly-typed dispatchers, and redundant JS guards:

- Plain `extends DurableObject` classes with declarative SQLite storage (`exports.durableObject({ storage: "sqlite" })`) in `cloudflare.config.ts`.
- Typed automatic loopback bindings via `import { exports } from "cloudflare:workers"` and `getByName()`.
- SQLite `CHECK` constraints (`CHECK (balance >= 0)`, `CHECK (reserved >= 0)`) enforce domain invariants at the storage layer.
- Synchronous `ctx.storage.kv` stores scalar watermarks inside the same SQLite transaction as `ctx.storage.sql` (no `_meta` table).
- Single `_tx` lifecycle table per shard.

---

## Architecture

### 1. Percolator (`src/percolator/`)

No coordinator Durable Object. `PercolatorInventory` (Secondary) places a timestamped reservation pointing back to `PercolatorWallet` (Primary). Primary's single local `transactionSync` (`commitSwap`) is the atomic decision point for the swap.

If the stateless Worker dies after `reserve()`, Secondary's `alarm()` waits past `RESERVATION_TTL_MS`, then calls `PercolatorWallet.resolveTx(txId)`. If Primary never saw `txId`, Primary atomically writes an `ABORTED` tombstone—guaranteeing a late or retried `commitSwap` can never commit after timeout.

### 2. Simplified ParCor / Calvin (`src/parcor/`)

A cluster-scoped `ParcorSequencer` assigns a monotonic `tx_id` and records per-shard causal predecessors (`buyer_prev`, `sku_prev`) via synchronous `ctx.storage.kv` inside `transactionSync`. Shards verify `expectedPrev === last_tx` (returning `"GAP"` if behind), reserve capacity in SQLite during parallel Phase 1 (`prepareSwap`), and apply or release in parallel Phase 2 (`finalizeSwap`).

Deadlocks are impossible by construction: every wait edge points strictly from a higher `tx_id` to a lower `tx_id` (a DAG), so the lowest `PENDING` transaction always progresses when `alarm()` replays in ascending `tx_id` order.

---

## Quick Start

Requires [Cloudflare `cf` CLI](https://developers.cloudflare.com/) and [Bun](https://bun.sh/) (or Node 22/24/26).

```bash
bun install
bun run check   # cf workers types + vp check (lint, fmt, typecheck)
bun run test    # runs chaos & invariant tests inside workerd via @cloudflare/vitest-plugin
bun run dev     # starts local cf dev server
```

### Example Requests

```bash
# Seed Percolator shards
curl -X POST http://localhost:8787/percolator/wallets/alice/deposit \
  -H "content-type: application/json" -d '{"amount": 10000}'
curl -X POST http://localhost:8787/percolator/inventory/sku-1/restock \
  -H "content-type: application/json" -d '{"qty": 10}'

# Execute atomic swap (Percolator)
curl -X POST http://localhost:8787/percolator/swaps \
  -H "content-type: application/json" \
  -d '{"buyerId":"alice","skuId":"sku-1","qty":2,"price":2500}'

# Execute atomic swap (Simplified ParCor)
curl -X POST http://localhost:8787/parcor/wallets/bob/deposit \
  -H "content-type: application/json" -d '{"amount": 10000}'
curl -X POST http://localhost:8787/parcor/inventory/sku-2/restock \
  -H "content-type: application/json" -d '{"qty": 10}'
curl -X POST http://localhost:8787/parcor/swaps \
  -H "content-type: application/json" \
  -d '{"cluster":"market:us","buyerId":"bob","skuId":"sku-2","qty":2,"price":2500}'
```

---

## Verified Invariants (`test/swaps.test.ts`)

Tested directly inside `workerd` via `@cloudflare/vitest-plugin`:

- **Percolator tombstone race**: Secondary reserves, Worker crashes before `commitSwap`, both DOs are evicted (`evictDurableObject`), Secondary's alarm tombstones Primary as `ABORTED` and releases stock, and a late `commitSwap` observes `ABORTED` with zero debit.
- **Percolator conservation under contention**: 24 concurrent contested swaps across 3 buyers and 2 SKUs conserve total cash and stock with zero leaked reservations.
- **ParCor mid-flight crash recovery**: After partial Phase 1 prepare and eviction of all three DOs, `ParcorSequencer.alarm()` replays `tx_id = 1` idempotently without double-reserving.
- **ParCor concurrent contention**: 30 overlapping swaps with insufficient-funds and out-of-stock aborts conserve total cash and stock with `reserved === 0` at rest and zero deadlocks.

---

## Edge Benchmark (`bench/run.ts`)

Deploy with `bun run deploy`, then benchmark single-shard reads/writes, Percolator swaps, and ParCor swaps head-to-head (and optionally against a Worker → Hyperdrive/Postgres baseline):

```bash
bun run bench -- \
  --base https://cf-distributed-sqlite.<subdomain>.workers.dev \
  --pg-url https://<your-pg-baseline-worker>.workers.dev/tx
```

### Measurement Note

In production, Cloudflare freezes `performance.now()` and `Date.now()` during CPU-only execution to mitigate Spectre side-channels, advancing clocks only across I/O boundaries. All `Server-Timing` metrics (`do_rpc`, `reserve`, `commit`, `finalize`, `seq_rpc`, `total`) intentionally measure I/O-bounded RPC hops from the entrypoint Worker rather than reporting synthetic `0ms` in-DO SQLite timings.

---

## Platform RFC: 3 `workerd` Primitives That Would Make This Native

Even after stripping every unnecessary userland abstraction down to ~125–185 lines, three platform gaps remain that cannot be simplified away in application code:

| Userland Workaround                                                                              | Measured Overhead / Limitation                                                                                                                                                                                        | Proposed Platform Primitive                                                                                                                                                 |
| :----------------------------------------------------------------------------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Transactional `_outbox` table + `alarm()` drain** (for strict global D1 / Iceberg projections) | Every business write incurs extra `INSERT` + `DELETE` rows in `_outbox` (and `DELETE` counts toward billable `rowsWritten`), causing ~2–3x write amplification unless you fall back to best-effort `ctx.waitUntil()`. | **Native SQLite WAL / Session Changefeed Binding**: Stream committed DO row diffs directly into Queues or Cloudflare Pipelines (R2 Iceberg) without userland outbox tables. |
| **Single alarm slot per Durable Object**                                                         | `PercolatorInventory.alarm()` is already occupied by orphaned-reservation recovery. Adding `_outbox` flushing or TTL cleanup forces userland alarm multiplexing on SQLite.                                            | **Named / Multi-Slot Alarms**: Allow independent alarm keys per DO (e.g., `setAlarm("recovery", ts)`) so storage/replication timers never collide with application timers.  |
| **Cross-region shard & coordinator placement**                                                   | `locationHint` is best-effort on first activation only; if buyer, inventory, and/or sequencer land in different regions, every swap phase pays inter-regional RTT.                                                    | **Placement Affinity Groups**: Let related DOs declare a shared affinity key so the runtime co-locates them in the same PoP/region on activation and migration.             |

---

## Releases

Releases are automated via [`release-please`](.github/workflows/release.yml) using [Conventional Commits](https://www.conventionalcommits.org/):

- Merging `feat:`, `fix:`, `perf:`, or `refactor:` commits into `main` opens/updates a Release PR bumping `package.json` and `CHANGELOG.md`.
- Merging the Release PR creates the `vX.Y.Z` tag and GitHub Release.
- To auto-deploy tagged releases to Cloudflare Workers, set repository variable `CLOUDFLARE_DEPLOY=true` along with secrets `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`.

---

## Further Reading

See [`docs/research.md`](./docs/research.md) for the full academic lineage (_H-Store_, _Reactors_, _Orleans_, _Slicer_, _Calvin_, _Snapper_, _HDCC_, _Percolator_, _Netherite_, _Boki_), alternative Cloudflare storage architectures (Coarse-Grained 10 GB DOs, Facets, Workflows + Saga Rollbacks, D1 Read Replication, Pipelines → R2 Iceberg), and the simplification audit that led to this design.
