// Run against local dev or a deployed Worker:
//   bun run bench -- --base https://cf-distributed-sqlite.<subdomain>.workers.dev [--pg-url <url>]

interface BenchResult {
	name: string;
	samples: number;
	clientP50: number;
	clientP95: number;
	serverP50: number;
	serverP95: number;
}

function percentile(sorted: Array<number>, p: number): number {
	const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
	return Number(sorted[idx].toFixed(2));
}

function parseServerTiming(header: string | null): Map<string, number> {
	const out = new Map<string, number>();
	if (!header) {
		return out;
	}
	for (const part of header.split(",")) {
		const tokens = part.trim().split(";");
		const name = tokens[0]?.trim();
		const dur = tokens.find((t) => t.trim().startsWith("dur="));
		if (name && dur) {
			out.set(name, Number(dur.trim().slice(4)));
		}
	}
	return out;
}

async function measure(
	name: string,
	n: number,
	fn: (i: number) => Promise<Response>,
): Promise<BenchResult> {
	for (let i = 0; i < 5; i++) {
		await (await fn(i)).arrayBuffer();
	}

	const clientTimes: Array<number> = [];
	const serverTimes: Array<number> = [];

	for (let i = 0; i < n; i++) {
		const t0 = performance.now();
		const res = await fn(i);
		await res.arrayBuffer();
		clientTimes.push(performance.now() - t0);

		if (!res.ok && res.status !== 202) {
			throw new Error(`${name} failed with ${res.status}`);
		}

		const timing = parseServerTiming(res.headers.get("server-timing"));
		serverTimes.push(timing.get("total") ?? timing.get("do_rpc") ?? timing.get("seq_rpc") ?? 0);
	}

	clientTimes.sort((a, b) => a - b);
	serverTimes.sort((a, b) => a - b);

	return {
		name,
		samples: n,
		clientP50: percentile(clientTimes, 50),
		clientP95: percentile(clientTimes, 95),
		serverP50: percentile(serverTimes, 50),
		serverP95: percentile(serverTimes, 95),
	};
}

const baseIdx = process.argv.indexOf("--base");
const base = baseIdx !== -1 ? process.argv[baseIdx + 1] : "http://localhost:8787";
const pgIdx = process.argv.indexOf("--pg-url");
const pgUrl = pgIdx !== -1 ? process.argv[pgIdx + 1] : null;
const samples = 50;
const runId = Date.now();

// Seed wallets and inventory for both protocols
await Promise.all([
	fetch(`${base}/percolator/wallets/bench-buyer/deposit`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify({ amount: 1_000_000 }),
	}),
	fetch(`${base}/percolator/inventory/bench-sku/restock`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify({ qty: 100_000 }),
	}),
	fetch(`${base}/parcor/wallets/bench-buyer/deposit`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify({ amount: 1_000_000 }),
	}),
	fetch(`${base}/parcor/inventory/bench-sku/restock`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify({ qty: 100_000 }),
	}),
]);

const results: Array<BenchResult> = [
	await measure("1. Single-shard DO write (sync SQLite)", samples, () =>
		fetch(`${base}/percolator/wallets/bench-buyer/deposit`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({ amount: 1 }),
		}),
	),
	await measure("2. Single-shard DO read (linearizable)", samples, () =>
		fetch(`${base}/percolator/wallets/bench-buyer`),
	),
	await measure("3. Cross-shard swap: Percolator (Primary-Shard)", samples, (i) =>
		fetch(`${base}/percolator/swaps`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({
				txId: `perc-${runId}-${i}`,
				buyerId: "bench-buyer",
				skuId: "bench-sku",
				qty: 1,
				price: 1,
			}),
		}),
	),
	await measure("4. Cross-shard swap: Simplified ParCor (Calvin)", samples, (i) =>
		fetch(`${base}/parcor/swaps`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({
				txId: `parcor-${runId}-${i}`,
				cluster: "cluster:bench",
				buyerId: "bench-buyer",
				skuId: "bench-sku",
				qty: 1,
				price: 1,
			}),
		}),
	),
];

if (pgUrl) {
	results.push(
		await measure("5. Baseline: Worker -> Remote Postgres", samples, () =>
			fetch(pgUrl, { method: "POST" }),
		),
	);
}

console.log(
	"| Path | Samples | Client p50 (ms) | Client p95 (ms) | Server p50 (ms) | Server p95 (ms) |",
);
console.log("| :--- | ---: | ---: | ---: | ---: | ---: |");
for (const r of results) {
	console.log(
		`| ${r.name} | ${r.samples} | ${r.clientP50} | ${r.clientP95} | ${r.serverP50} | ${r.serverP95} |`,
	);
}

export {};
