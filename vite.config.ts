import cloudflareLint from "@cloudflare/oxlint-config/vite-plus";
import { cloudflare } from "@cloudflare/vite-plugin";
import { defineConfig } from "vite-plus";

export default defineConfig({
	plugins: [cloudflare()],
	fmt: {
		useTabs: true,
		ignorePatterns: ["CHANGELOG.md"],
	},
	lint: {
		extends: [cloudflareLint],
		env: cloudflareLint.env,
		ignorePatterns: [...cloudflareLint.ignorePatterns, ".cloudflare/**", "dist/**"],
		options: { typeAware: true, typeCheck: true },
		overrides: [
			{
				files: ["cloudflare.config.ts"],
				rules: { "import/no-namespace": "off" },
			},
			{
				files: ["bench/**"],
				rules: { "no-console": "off" },
			},
		],
	},
	staged: {
		"*": "vp check --fix",
	},
});
