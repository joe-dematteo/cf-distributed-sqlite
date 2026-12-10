import { DurableObject, exports } from "cloudflare:workers";
import type { TxStatus } from "./wallet.ts";

const RESERVATION_TTL_MS = 5000;

export class PercolatorInventory extends DurableObject {
	private readonly sql = this.ctx.storage.sql;

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		void ctx.blockConcurrencyWhile(async () => {
			this.sql.exec(`
				CREATE TABLE IF NOT EXISTS inventory (
					id INTEGER PRIMARY KEY CHECK (id = 1),
					stock INTEGER NOT NULL CHECK (stock >= 0),
					reserved INTEGER NOT NULL DEFAULT 0 CHECK (reserved >= 0)
				);
				CREATE TABLE IF NOT EXISTS _tx (
					tx_id TEXT PRIMARY KEY,
					primary_id TEXT NOT NULL,
					qty INTEGER NOT NULL,
					status TEXT NOT NULL,
					expires_at INTEGER NOT NULL
				);
			`);
		});
	}

	restock(qty: number): number {
		return this.ctx.storage.transactionSync(() => {
			return this.sql
				.exec<{ stock: number }>(
					`INSERT INTO inventory (id, stock, reserved) VALUES (1, ?, 0)
					 ON CONFLICT(id) DO UPDATE SET stock = stock + excluded.stock
					 RETURNING stock`,
					qty,
				)
				.one().stock;
		});
	}

	getStock(): { stock: number; available: number } {
		const row = this.sql
			.exec<{ stock: number; reserved: number }>(
				`SELECT stock, reserved FROM inventory WHERE id = 1`,
			)
			.toArray()[0];
		return row
			? { stock: row.stock, available: row.stock - row.reserved }
			: { stock: 0, available: 0 };
	}

	/** Phase 1: Durable reservation pointing back to Primary. */
	async reserve(txId: string, primaryId: string, qty: number): Promise<boolean> {
		const expiresAt = Date.now() + RESERVATION_TTL_MS;
		const reserved = this.ctx.storage.transactionSync(() => {
			const existing = this.sql
				.exec<{ status: string }>(`SELECT status FROM _tx WHERE tx_id = ?`, txId)
				.toArray()[0];
			if (existing) {
				return existing.status !== "ABORTED";
			}

			const res = this.sql.exec(
				`UPDATE inventory SET reserved = reserved + ? WHERE id = 1 AND (stock - reserved) >= ?`,
				qty,
				qty,
			);
			if (res.rowsWritten === 0) {
				return false;
			}

			this.sql.exec(
				`INSERT INTO _tx (tx_id, primary_id, qty, status, expires_at) VALUES (?, ?, ?, 'RESERVED', ?)`,
				txId,
				primaryId,
				qty,
				expiresAt,
			);
			return true;
		});

		if (reserved) {
			const currentAlarm = await this.ctx.storage.getAlarm();
			if (currentAlarm === null || currentAlarm > expiresAt) {
				await this.ctx.storage.setAlarm(expiresAt);
			}
		}
		return reserved;
	}

	/** Phase 3: Idempotently commit or release reservation. */
	finalize(txId: string, outcome: TxStatus): void {
		this.ctx.storage.transactionSync(() => {
			const row = this.sql
				.exec<{ qty: number; status: string }>(`SELECT qty, status FROM _tx WHERE tx_id = ?`, txId)
				.toArray()[0];
			if (!row || row.status !== "RESERVED") {
				return;
			}

			if (outcome === "COMMITTED") {
				this.sql.exec(
					`UPDATE inventory SET stock = stock - ?, reserved = reserved - ? WHERE id = 1`,
					row.qty,
					row.qty,
				);
			} else {
				this.sql.exec(`UPDATE inventory SET reserved = reserved - ? WHERE id = 1`, row.qty);
			}
			this.sql.exec(`UPDATE _tx SET status = ? WHERE tx_id = ?`, outcome, txId);
		});
	}

	/** Resolves expired reservations so healthy in-flight swaps are never prematurely tombstoned. */
	async alarm(): Promise<void> {
		const expired = this.sql
			.exec<{ tx_id: string; primary_id: string }>(
				`SELECT tx_id, primary_id FROM _tx WHERE status = 'RESERVED' AND expires_at <= ? LIMIT 25`,
				Date.now(),
			)
			.toArray();

		for (const { tx_id, primary_id } of expired) {
			const outcome = await exports.PercolatorWallet.getByName(primary_id).resolveTx(tx_id);
			this.finalize(tx_id, outcome);
		}

		const next = this.sql
			.exec<{ next_at: number | null }>(
				`SELECT MIN(expires_at) AS next_at FROM _tx WHERE status = 'RESERVED'`,
			)
			.one().next_at;
		if (next !== null) {
			await this.ctx.storage.setAlarm(Math.max(next, Date.now() + 100));
		}
	}
}
