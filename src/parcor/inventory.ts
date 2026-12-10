import { DurableObject } from "cloudflare:workers";
import type { FinalOutcome, PrepareStatus } from "./wallet.ts";

export class ParcorInventory extends DurableObject {
	private readonly sql = this.ctx.storage.sql;
	private readonly kv = this.ctx.storage.kv;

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
					tx_id INTEGER PRIMARY KEY,
					status TEXT NOT NULL,
					qty INTEGER NOT NULL DEFAULT 0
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

	prepareSwap(txId: number, expectedPrev: number, qty: number): PrepareStatus {
		return this.ctx.storage.transactionSync(() => {
			const existing = this.sql
				.exec<{ status: string }>(`SELECT status FROM _tx WHERE tx_id = ?`, txId)
				.toArray()[0];
			if (existing) {
				return existing.status === "READY" || existing.status === "COMMITTED" ? "READY" : "REJECT";
			}

			if (expectedPrev !== (this.kv.get<number>("last_tx") ?? 0)) {
				return "GAP";
			}

			const res = this.sql.exec(
				`UPDATE inventory SET reserved = reserved + ? WHERE id = 1 AND (stock - reserved) >= ?`,
				qty,
				qty,
			);
			if (res.rowsWritten === 1) {
				this.sql.exec(`INSERT INTO _tx (tx_id, status, qty) VALUES (?, 'READY', ?)`, txId, qty);
				return "READY";
			}

			this.sql.exec(`INSERT INTO _tx (tx_id, status, qty) VALUES (?, 'REJECT', 0)`, txId);
			return "REJECT";
		});
	}

	finalizeSwap(txId: number, expectedPrev: number, outcome: FinalOutcome): "APPLIED" | "GAP" {
		return this.ctx.storage.transactionSync(() => {
			const row = this.sql
				.exec<{ status: string; qty: number }>(`SELECT status, qty FROM _tx WHERE tx_id = ?`, txId)
				.toArray()[0];
			if (row?.status === "COMMITTED" || row?.status === "ABORTED") {
				return "APPLIED";
			}
			if (!row || expectedPrev !== (this.kv.get<number>("last_tx") ?? 0)) {
				return "GAP";
			}

			if (outcome === "COMMITTED") {
				this.sql.exec(
					`UPDATE inventory SET stock = stock - ?, reserved = reserved - ? WHERE id = 1`,
					row.qty,
					row.qty,
				);
			} else if (row.status === "READY") {
				this.sql.exec(`UPDATE inventory SET reserved = reserved - ? WHERE id = 1`, row.qty);
			}

			this.sql.exec(`UPDATE _tx SET status = ? WHERE tx_id = ?`, outcome, txId);
			this.kv.put("last_tx", txId);
			return "APPLIED";
		});
	}
}
