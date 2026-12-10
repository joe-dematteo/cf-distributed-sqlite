import { exports } from "cloudflare:workers";
import { Hono } from "hono";
import { timing, wrapTime } from "hono/timing";

export { PercolatorWallet } from "./percolator/wallet.ts";
export { PercolatorInventory } from "./percolator/inventory.ts";
export { ParcorWallet } from "./parcor/wallet.ts";
export { ParcorInventory } from "./parcor/inventory.ts";
export { ParcorSequencer } from "./parcor/sequencer.ts";

const app = new Hono();
app.use("*", timing({ crossOrigin: true }));

// --- Implementation 1: Percolator (Primary-Shard Coordination) ---

app.get("/percolator/wallets/:id", async (c) => {
	const balance = await wrapTime(
		c,
		"do_rpc",
		exports.PercolatorWallet.getByName(c.req.param("id")).getBalance(),
	);
	return c.json({ balance });
});

app.post("/percolator/wallets/:id/deposit", async (c) => {
	const { amount } = await c.req.json<{ amount: number }>();
	const balance = await wrapTime(
		c,
		"do_rpc",
		exports.PercolatorWallet.getByName(c.req.param("id")).deposit(amount),
	);
	return c.json({ balance }, 201);
});

app.get("/percolator/inventory/:sku", async (c) => {
	const stock = await wrapTime(
		c,
		"do_rpc",
		exports.PercolatorInventory.getByName(c.req.param("sku")).getStock(),
	);
	return c.json(stock);
});

app.post("/percolator/inventory/:sku/restock", async (c) => {
	const { qty } = await c.req.json<{ qty: number }>();
	const stock = await wrapTime(
		c,
		"do_rpc",
		exports.PercolatorInventory.getByName(c.req.param("sku")).restock(qty),
	);
	return c.json({ stock }, 201);
});

app.post("/percolator/swaps", async (c) => {
	const {
		txId = crypto.randomUUID(),
		buyerId,
		skuId,
		qty,
		price,
	} = await c.req.json<{
		txId?: string;
		buyerId: string;
		skuId: string;
		qty: number;
		price: number;
	}>();

	const inventory = exports.PercolatorInventory.getByName(skuId);
	const wallet = exports.PercolatorWallet.getByName(buyerId);

	const reserved = await wrapTime(c, "reserve", inventory.reserve(txId, buyerId, qty));
	if (!reserved) {
		return c.json({ txId, status: "ABORTED", reason: "OUT_OF_STOCK" }, 409);
	}

	const outcome = await wrapTime(c, "commit", wallet.commitSwap(txId, price));
	await wrapTime(c, "finalize", inventory.finalize(txId, outcome));

	return c.json({ txId, status: outcome }, outcome === "COMMITTED" ? 200 : 409);
});

// --- Implementation 2: Simplified ParCor (Partitioned Calvin Coordinator) ---

app.get("/parcor/wallets/:id", async (c) => {
	const state = await wrapTime(
		c,
		"do_rpc",
		exports.ParcorWallet.getByName(c.req.param("id")).getBalance(),
	);
	return c.json(state);
});

app.post("/parcor/wallets/:id/deposit", async (c) => {
	const { amount } = await c.req.json<{ amount: number }>();
	const balance = await wrapTime(
		c,
		"do_rpc",
		exports.ParcorWallet.getByName(c.req.param("id")).deposit(amount),
	);
	return c.json({ balance }, 201);
});

app.get("/parcor/inventory/:sku", async (c) => {
	const stock = await wrapTime(
		c,
		"do_rpc",
		exports.ParcorInventory.getByName(c.req.param("sku")).getStock(),
	);
	return c.json(stock);
});

app.post("/parcor/inventory/:sku/restock", async (c) => {
	const { qty } = await c.req.json<{ qty: number }>();
	const stock = await wrapTime(
		c,
		"do_rpc",
		exports.ParcorInventory.getByName(c.req.param("sku")).restock(qty),
	);
	return c.json({ stock }, 201);
});

app.post("/parcor/swaps", async (c) => {
	const {
		txId = crypto.randomUUID(),
		cluster = "market:default",
		buyerId,
		skuId,
		qty,
		price,
	} = await c.req.json<{
		txId?: string;
		cluster?: string;
		buyerId: string;
		skuId: string;
		qty: number;
		price: number;
	}>();

	const seq = exports.ParcorSequencer.getByName(cluster);
	const res = await wrapTime(
		c,
		"seq_rpc",
		seq.submitSwap({ idempotencyKey: txId, buyerId, skuId, qty, price }),
	);

	return c.json(res, res.status === "COMMITTED" ? 200 : res.status === "PENDING" ? 202 : 409);
});

export default app;
