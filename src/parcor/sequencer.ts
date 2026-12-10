import { DurableObject, exports } from "cloudflare:workers";
import type { FinalOutcome } from "./wallet.ts";

export interface SwapRequest {
	idempotencyKey: string;
	buyerId: string;
	skuId: string;
	qty: number;
	price: number;
}

type TxRow = {
	tx_id: number;
	buyer_id: string;
	sku_id: string;
	qty: number;
	price: number;
	buyer_prev: number;
	sku_prev: number;
};

export class ParcorSequencer extends DurableObject {
	private readonly sql = this.ctx.storage.sql;
	private readonly kv = this.ctx.storage.kv;

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		void ctx.blockConcurrencyWhile(async () => {
			this.sql.exec(`
				CREATE TABLE IF NOT EXISTS tx_log (
					tx_id INTEGER PRIMARY KEY AUTOINCREMENT,
					idempotency_key TEXT UNIQUE NOT NULL,
					status TEXT NOT NULL,
					buyer_id TEXT NOT NULL,
					sku_id TEXT NOT NULL,
					qty INTEGER NOT NULL,
					price INTEGER NOT NULL,
					buyer_prev INTEGER NOT NULL,
					sku_prev INTEGER NOT NULL
				);
			`);
		});
	}

	async submitSwap(req: SwapRequest): Promise<{ txId: number; status: string }> {
		const existing = this.sql
			.exec<{ tx_id: number; status: string }>(
				`SELECT tx_id, status FROM tx_log WHERE idempotency_key = ?`,
				req.idempotencyKey,
			)
			.toArray()[0];
		if (existing) {
			return { txId: existing.tx_id, status: existing.status };
		}

		const row = this.ctx.storage.transactionSync((): TxRow => {
			const buyerPrev = this.kv.get<number>(`w:${req.buyerId}`) ?? 0;
			const skuPrev = this.kv.get<number>(`i:${req.skuId}`) ?? 0;

			const { tx_id } = this.sql
				.exec<{ tx_id: number }>(
					`INSERT INTO tx_log (idempotency_key, status, buyer_id, sku_id, qty, price, buyer_prev, sku_prev)
					 VALUES (?, 'PENDING', ?, ?, ?, ?, ?, ?) RETURNING tx_id`,
					req.idempotencyKey,
					req.buyerId,
					req.skuId,
					req.qty,
					req.price,
					buyerPrev,
					skuPrev,
				)
				.one();

			this.kv.put(`w:${req.buyerId}`, tx_id);
			this.kv.put(`i:${req.skuId}`, tx_id);

			return {
				tx_id,
				buyer_id: req.buyerId,
				sku_id: req.skuId,
				qty: req.qty,
				price: req.price,
				buyer_prev: buyerPrev,
				sku_prev: skuPrev,
			};
		});

		if ((await this.ctx.storage.getAlarm()) === null) {
			await this.ctx.storage.setAlarm(Date.now() + 250);
		}
		return this.drive(row);
	}

	private async drive(row: TxRow): Promise<{ txId: number; status: string }> {
		// Fresh stubs per attempt per Cap'n Proto E-order error semantics
		const wallet = exports.ParcorWallet.getByName(row.buyer_id);
		const inventory = exports.ParcorInventory.getByName(row.sku_id);

		const [wPrep, iPrep] = await Promise.all([
			wallet.prepareSwap(row.tx_id, row.buyer_prev, row.price),
			inventory.prepareSwap(row.tx_id, row.sku_prev, row.qty),
		]);

		if (wPrep === "GAP" || iPrep === "GAP") {
			if ((await this.ctx.storage.getAlarm()) === null) {
				await this.ctx.storage.setAlarm(Date.now() + 100);
			}
			return { txId: row.tx_id, status: "PENDING" };
		}

		const outcome: FinalOutcome = wPrep === "READY" && iPrep === "READY" ? "COMMITTED" : "ABORTED";

		const [wFin, iFin] = await Promise.all([
			wallet.finalizeSwap(row.tx_id, row.buyer_prev, outcome),
			inventory.finalizeSwap(row.tx_id, row.sku_prev, outcome),
		]);

		if (wFin === "GAP" || iFin === "GAP") {
			if ((await this.ctx.storage.getAlarm()) === null) {
				await this.ctx.storage.setAlarm(Date.now() + 100);
			}
			return { txId: row.tx_id, status: "PENDING" };
		}

		this.sql.exec(`UPDATE tx_log SET status = ? WHERE tx_id = ?`, outcome, row.tx_id);
		return { txId: row.tx_id, status: outcome };
	}

	/** Replay PENDING transactions in strict tx_id order so predecessors clear every GAP. */
	async alarm(): Promise<void> {
		const pending = this.sql
			.exec<TxRow>(
				`SELECT tx_id, buyer_id, sku_id, qty, price, buyer_prev, sku_prev
				 FROM tx_log WHERE status = 'PENDING' ORDER BY tx_id ASC LIMIT 25`,
			)
			.toArray();

		for (const row of pending) {
			await this.drive(row);
		}

		if (
			this.sql.exec(`SELECT 1 FROM tx_log WHERE status = 'PENDING' LIMIT 1`).toArray().length > 0
		) {
			await this.ctx.storage.setAlarm(Date.now() + 100);
		}
	}
}
