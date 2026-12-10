import { DurableObject } from "cloudflare:workers";

export type TxStatus = "COMMITTED" | "ABORTED";

export class PercolatorWallet extends DurableObject {
	private readonly sql = this.ctx.storage.sql;

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		void ctx.blockConcurrencyWhile(async () => {
			this.sql.exec(`
				CREATE TABLE IF NOT EXISTS wallet (
					id INTEGER PRIMARY KEY CHECK (id = 1),
					balance INTEGER NOT NULL CHECK (balance >= 0)
				);
				CREATE TABLE IF NOT EXISTS _tx (
					tx_id TEXT PRIMARY KEY,
					status TEXT NOT NULL
				);
			`);
		});
	}

	deposit(amount: number): number {
		return this.ctx.storage.transactionSync(() => {
			return this.sql
				.exec<{ balance: number }>(
					`INSERT INTO wallet (id, balance) VALUES (1, ?)
					 ON CONFLICT(id) DO UPDATE SET balance = balance + excluded.balance
					 RETURNING balance`,
					amount,
				)
				.one().balance;
		});
	}

	getBalance(): number {
		return (
			this.sql.exec<{ balance: number }>(`SELECT balance FROM wallet WHERE id = 1`).toArray()[0]
				?.balance ?? 0
		);
	}

	/** Atomic commit point for the distributed swap. */
	commitSwap(txId: string, price: number): TxStatus {
		return this.ctx.storage.transactionSync(() => {
			const existing = this.sql
				.exec<{ status: TxStatus }>(`SELECT status FROM _tx WHERE tx_id = ?`, txId)
				.toArray()[0];
			if (existing) {
				return existing.status;
			}

			const debit = this.sql.exec(
				`UPDATE wallet SET balance = balance - ? WHERE id = 1 AND balance >= ?`,
				price,
				price,
			);
			const status: TxStatus = debit.rowsWritten === 1 ? "COMMITTED" : "ABORTED";
			this.sql.exec(`INSERT INTO _tx (tx_id, status) VALUES (?, ?)`, txId, status);
			return status;
		});
	}

	/** Called by Secondary recovery alarm. Installs an ABORTED tombstone if unseen. */
	resolveTx(txId: string): TxStatus {
		return this.ctx.storage.transactionSync(() => {
			const existing = this.sql
				.exec<{ status: TxStatus }>(`SELECT status FROM _tx WHERE tx_id = ?`, txId)
				.toArray()[0];
			if (existing) {
				return existing.status;
			}

			this.sql.exec(`INSERT INTO _tx (tx_id, status) VALUES (?, 'ABORTED')`, txId);
			return "ABORTED";
		});
	}
}
