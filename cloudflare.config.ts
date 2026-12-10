import { defineConfig, exports } from "cf/config";
import * as entrypoint from "./src/index.ts" with { type: "cf-worker" };

export default defineConfig({
	worker: {
		name: "cf-distributed-sqlite",
		compatibilityDate: "2026-12-03",
		entrypoint,
		observability: { enabled: true },
		exports: {
			PercolatorWallet: exports.durableObject({ storage: "sqlite" }),
			PercolatorInventory: exports.durableObject({ storage: "sqlite" }),
			ParcorWallet: exports.durableObject({ storage: "sqlite" }),
			ParcorInventory: exports.durableObject({ storage: "sqlite" }),
			ParcorSequencer: exports.durableObject({ storage: "sqlite" }),
		},
	},
});
