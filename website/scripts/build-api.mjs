// Build rustdoc for crucible's library crates into public/api/ (gitignored), so the site links to
// the API reference it was built with. Every crate builds natively, so one run gives one search index.
// It uses its own target directory, emptied of docs first, so crates documented by other runs (the
// bank, say) never leak into the site's search index.

import { execFileSync } from "node:child_process";
import { cpSync, rmSync } from "node:fs";
import { join } from "node:path";
import { ROOT } from "../plugins/snippets.mjs";

export const CRATES = [
  "crucible-core",
  "crucible-macros",
  "crucible-host",
  "crucible-memory",
  "crucible-client",
  "crucible-conformance",
  "crucible-cloudflare",
  "crucible-iac",
  "crucible-iac-cloudflare",
  "crucible-infisical",
  "crucible-state",
];

const target = join(ROOT, "target/site-doc");
rmSync(join(target, "doc"), { recursive: true, force: true });
const args = ["doc", "--no-deps", "--target-dir", target, ...CRATES.flatMap((c) => ["-p", c])];
execFileSync("cargo", args, {
  cwd: ROOT,
  stdio: "inherit",
  env: { ...process.env, RUSTDOCFLAGS: "-D warnings" },
});

const api = join(ROOT, "website/public/api");
rmSync(api, { recursive: true, force: true });
cpSync(join(target, "doc"), api, { recursive: true });
console.log(`rustdoc for ${CRATES.length} crates copied to website/public/api/`);
