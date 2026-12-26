// Build rustdoc for gesta's library crates into public/api/ (gitignored), so the site links to
// the API reference it was built with. Every crate builds natively, so one run gives one search index.
// It uses its own target directory, emptied of docs first, so crates documented by other runs (the
// bank, say) never leak into the site's search index.

import { execFileSync } from "node:child_process";
import { cpSync, rmSync } from "node:fs";
import { join } from "node:path";
import { ROOT } from "../plugins/snippets.mjs";

export const CRATES = [
  "gesta-core",
  "gesta-sqlite-migrations",
  "gesta-macros",
  "gesta-host",
  "gesta-sqlite",
  "gesta-memory",
  "gesta-native",
  "gesta-client",
  "gesta-conformance",
  "gesta-cloudflare",
  "gesta-iac", // Include the registry dependency explicitly so /api/gesta_iac/ stays local.
  "gesta-iac-cloudflare",
  "gesta-deploy",
  "gesta-deploy-cloudflare",
  "gesta-deploy-native",
  "gesta-state",
  "gesta-state-client",
  "gesta-state-cloudflare",
];

const target = join(ROOT, "target/site-doc");
rmSync(join(target, "doc"), { recursive: true, force: true });
const args = ["doc", "--locked", "--no-deps", "--target-dir", target, ...CRATES.flatMap((c) => ["-p", c])];
execFileSync("cargo", args, {
  cwd: ROOT,
  stdio: "inherit",
  env: { ...process.env, RUSTDOCFLAGS: "-D warnings" },
});

const api = join(ROOT, "website/public/api");
rmSync(api, { recursive: true, force: true });
cpSync(join(target, "doc"), api, { recursive: true });
console.log(`rustdoc for ${CRATES.length} crates copied to website/public/api/`);
