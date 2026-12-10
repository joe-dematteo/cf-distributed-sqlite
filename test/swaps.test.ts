import { evictDurableObject, runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { exports } from "cloudflare:workers";
import { describe, expect, it } from "vite-plus/test";

describe("Implementation 1: Percolator (Primary-Shard)", () => {
	it("resolves tombstone race without double-debiting when Worker crashes mid-flight", async () => {
		const buyer = exports.PercolatorWallet.getByName("p-buyer-race");
		const sku = exports.PercolatorInventory.getByName("p-sku-race");

		await buyer.deposit(1_000);
		await sku.restock(5);

		// Phase 1 places a durable reservation pointing back to Primary
		const reserved = await sku.reserve("tx-race-1", "p-buyer-race", 2);
		expect(reserved).toBe(true);
		expect((await sku.getStock()).available).toBe(3);

		// Simulate Worker crash before commitSwap + evict both DOs
		await Promise.all([evictDurableObject(buyer), evictDurableObject(sku)]);

		// Fast-forward reservation expiry, then run Secondary's recovery alarm
		const skuAfterEvict = exports.PercolatorInventory.getByName("p-sku-race");
		await runInDurableObject(skuAfterEvict, (_inst, state) => {
			state.storage.sql.exec(`UPDATE _tx SET expires_at = 0 WHERE tx_id = 'tx-race-1'`);
		});
		const ran = await runDurableObjectAlarm(skuAfterEvict);
		expect(ran).toBe(true);
		expect(await skuAfterEvict.getStock()).toEqual({
			stock: 5,
			available: 5,
		});

		// Late/retried commitSwap arrives after timeout -> MUST see tombstone and refuse to debit
		const lateOutcome = await exports.PercolatorWallet.getByName("p-buyer-race").commitSwap(
			"tx-race-1",
			500,
		);
		expect(lateOutcome).toBe("ABORTED");
		expect(await exports.PercolatorWallet.getByName("p-buyer-race").getBalance()).toBe(1_000);
	});

	it("conserves cash and stock under concurrent contested swaps", async () => {
		const buyers = ["pb1", "pb2", "pb3"];
		const skus = ["ps1", "ps2"];
		const initCash = 1_000;
		const initStock = 10;
		const price = 300;

		await Promise.all([
			...buyers.map((id) => exports.PercolatorWallet.getByName(id).deposit(initCash)),
			...skus.map((id) => exports.PercolatorInventory.getByName(id).restock(initStock)),
		]);

		const results = await Promise.all(
			Array.from({ length: 24 }, (_, i) =>
				exports.default
					.fetch("http://local/percolator/swaps", {
						method: "POST",
						headers: { "content-type": "application/json" },
						body: JSON.stringify({
							txId: `perc-stress-${i}`,
							buyerId: buyers[i % buyers.length],
							skuId: skus[i % skus.length],
							qty: 1,
							price,
						}),
					})
					.then((r) => r.json() as Promise<{ status: string }>),
			),
		);

		const committed = results.filter((r) => r.status === "COMMITTED").length;
		expect(committed).toBeGreaterThan(0);

		const balances = await Promise.all(
			buyers.map((id) => exports.PercolatorWallet.getByName(id).getBalance()),
		);
		const stocks = await Promise.all(
			skus.map((id) => exports.PercolatorInventory.getByName(id).getStock()),
		);

		const totalCashLeft = balances.reduce((a, b) => a + b, 0);
		const totalStockLeft = stocks.reduce((a, s) => a + s.stock, 0);

		expect(totalCashLeft).toBe(buyers.length * initCash - committed * price);
		expect(totalStockLeft).toBe(skus.length * initStock - committed);
		expect(stocks.every((s) => s.available === s.stock)).toBe(true);
	});
});

describe("Implementation 2: Simplified ParCor (Calvin)", () => {
	it("recovers cleanly via sequencer alarm after mid-flight crash between prepare and finalize", async () => {
		const buyerId = "c-buyer-crash";
		const skuId = "c-sku-crash";
		const seq = exports.ParcorSequencer.getByName("cluster:crash");

		await exports.ParcorWallet.getByName(buyerId).deposit(1_000);
		await exports.ParcorInventory.getByName(skuId).restock(5);

		// Inject a PENDING tx directly into SequencerDO + prepare only the wallet shard (simulating crash)
		await runInDurableObject(seq, async (_inst, state) => {
			state.storage.sql.exec(
				`INSERT INTO tx_log (idempotency_key, status, buyer_id, sku_id, qty, price, buyer_prev, sku_prev)
				 VALUES ('crash-1', 'PENDING', ?, ?, 2, 400, 0, 0)`,
				buyerId,
				skuId,
			);
			state.storage.kv.put(`w:${buyerId}`, 1);
			state.storage.kv.put(`i:${skuId}`, 1);
			await state.storage.setAlarm(Date.now() + 10);
		});

		// Wallet prepared, Inventory untouched, then evict everything
		expect(await exports.ParcorWallet.getByName(buyerId).prepareSwap(1, 0, 400)).toBe("READY");
		await Promise.all([
			evictDurableObject(seq),
			evictDurableObject(exports.ParcorWallet.getByName(buyerId)),
			evictDurableObject(exports.ParcorInventory.getByName(skuId)),
		]);

		// Alarm replays tx_id=1 idempotently without double-reserving Wallet
		const ran = await runDurableObjectAlarm(exports.ParcorSequencer.getByName("cluster:crash"));
		expect(ran).toBe(true);

		expect(await exports.ParcorWallet.getByName(buyerId).getBalance()).toEqual({
			balance: 600,
			available: 600,
		});
		expect(await exports.ParcorInventory.getByName(skuId).getStock()).toEqual({
			stock: 3,
			available: 3,
		});
	});

	it("conserves cash and stock across 30 overlapping swaps with zero deadlocks or leaked reservations", async () => {
		const buyers = ["cb1", "cb2", "cb3"];
		const skus = ["cs1", "cs2"];
		const initCash = 1_000;
		const initStock = 10;
		const price = 300;
		const cluster = "cluster:stress";

		await Promise.all([
			...buyers.map((id) => exports.ParcorWallet.getByName(id).deposit(initCash)),
			...skus.map((id) => exports.ParcorInventory.getByName(id).restock(initStock)),
		]);

		await Promise.all(
			Array.from({ length: 30 }, (_, i) =>
				exports.default.fetch("http://local/parcor/swaps", {
					method: "POST",
					headers: { "content-type": "application/json" },
					body: JSON.stringify({
						txId: `parcor-stress-${i}`,
						cluster,
						buyerId: buyers[i % buyers.length],
						skuId: skus[i % skus.length],
						qty: 1,
						price,
					}),
				}),
			),
		);

		// Drain any GAP-deferred transactions deterministically
		const seq = exports.ParcorSequencer.getByName(cluster);
		while (await runDurableObjectAlarm(seq)) {
			// settle all PENDING tx_ids in strict ascending order
		}

		const committed = await runInDurableObject(seq, (_inst, state) => {
			return state.storage.sql
				.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM tx_log WHERE status = 'COMMITTED'`)
				.one().c;
		});
		expect(committed).toBeGreaterThan(0);

		const balances = await Promise.all(
			buyers.map((id) => exports.ParcorWallet.getByName(id).getBalance()),
		);
		const stocks = await Promise.all(
			skus.map((id) => exports.ParcorInventory.getByName(id).getStock()),
		);

		const totalCashLeft = balances.reduce((a, b) => a + b.balance, 0);
		const totalStockLeft = stocks.reduce((a, s) => a + s.stock, 0);

		expect(totalCashLeft).toBe(buyers.length * initCash - committed * price);
		expect(totalStockLeft).toBe(skus.length * initStock - committed);
		expect(balances.every((b) => b.available === b.balance)).toBe(true);
		expect(stocks.every((s) => s.available === s.stock)).toBe(true);
	});
});
