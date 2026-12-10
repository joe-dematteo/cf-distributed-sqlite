import { DurableObject } from "cloudflare:workers";

export type PrepareStatus = "READY" | "REJECT" | "GAP";
export type FinalOutcome = "COMMITTED" | "ABORTED";

export class ParcorWallet extends DurableObject {
	private readonly sql = this.ctx.storage.sql;
	private readonly kv = this.ctx.storage.kv;

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		void ctx.blockConcurrencyWhile(async () => {
			this.sql.exec(`
				CREATE TABLE IF NOT EXISTS wallet (
					id INTEGER PRIMARY KEY CHECK (id = 1),
					balance INTEGER NOT NULL CHECK (balance >= 0),
					reserved INTEGER NOT NULL DEFAULT 0 CHECK (reserved >= 0)
				);
				CREATE TABLE IF NOT EXISTS _tx (
					tx_id INTEGER PRIMARY KEY,
					status TEXT NOT NULL,
					amount INTEGER NOT NULL DEFAULT 0
				);
			`);
		});
	}

	deposit(amount: number): number {
		return this.ctx.storage.transactionSync(() => {
			return this.sql
				.exec<{ balance: number }>(
					`INSERT INTO wallet (id, balance, reserved) VALUES (1, ?, 0)
					 ON CONFLICT(id) DO UPDATE SET balance = balance + excluded.balance
					 RETURNING balance`,
					amount,
				)
				.one().balance;
		});
	}

	getBalance(): { balance: number; available: number } {
		const row = this.sql
			.exec<{ balance: number; reserved: number }>(
				`SELECT balance, reserved FROM wallet WHERE id = 1`,
			)
			.toArray()[0];
		return row
			? { balance: row.balance, available: row.balance - row.reserved }
			: { balance: 0, available: 0 };
	}

	prepareSwap(txId: number, expectedPrev: number, price: number): PrepareStatus {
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
				`UPDATE wallet SET reserved = reserved + ? WHERE id = 1 AND (balance - reserved) >= ?`,
				price,
				price,
			);
			if (res.rowsWritten === 1) {
				this.sql.exec(
					`INSERT INTO _tx (tx_id, status, amount) VALUES (?, 'READY', ?)`,
					txId,
					price,
				);
				return "READY";
			}

			this.sql.exec(`INSERT INTO _tx (tx_id, status, amount) VALUES (?, 'REJECT', 0)`, txId);
			return "REJECT";
		});
	}

	finalizeSwap(txId: number, expectedPrev: number, outcome: FinalOutcome): "APPLIED" | "GAP" {
		return this.ctx.storage.transactionSync(() => {
			const row = this.sql
				.exec<{ status: string; amount: number }>(
					`SELECT status, amount FROM _tx WHERE tx_id = ?`,
					txId,
				)
				.toArray()[0];
			if (row?.status === "COMMITTED" || row?.status === "ABORTED") {
				return "APPLIED";
			}
			if (!row || expectedPrev !== (this.kv.get<number>("last_tx") ?? 0)) {
				return "GAP";
			}

			if (outcome === "COMMITTED") {
				this.sql.exec(
					`UPDATE wallet SET balance = balance - ?, reserved = reserved - ? WHERE id = 1`,
					row.amount,
					row.amount,
				);
			} else if (row.status === "READY") {
				this.sql.exec(`UPDATE wallet SET reserved = reserved - ? WHERE id = 1`, row.amount);
			}

			this.sql.exec(`UPDATE _tx SET status = ? WHERE tx_id = ?`, outcome, txId);
			this.kv.put("last_tx", txId);
			return "APPLIED";
		});
	}
}
