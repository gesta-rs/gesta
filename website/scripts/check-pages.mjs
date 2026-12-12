// Check every page without building the site, so it is safe to run while other work builds:
//
// - each page compiles as MDX (catches an unescaped `{`, `}` or `<` outside code, which MDX reads
//   as an expression or a tag);
// - each `snippet="…"` block resolves to an anchored region of a file.
//
// Links are checked by the full build (`npm run build`), which knows every page and heading.

import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { compile } from "@mdx-js/mdx";
import remarkGfm from "remark-gfm";
import { remarkRustSnippets } from "../plugins/rust-snippets.mjs";

const docs = fileURLToPath(new URL("../src/content/docs", import.meta.url));

function* pages(dir) {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) yield* pages(path);
    else if (/\.mdx?$/.test(entry.name)) yield path;
  }
}

let checked = 0;
const problems = [];
for (const page of pages(docs)) {
  checked += 1;
  // Blank out the frontmatter (keeping its lines, so reported line numbers match the file).
  const source = readFileSync(page, "utf8").replace(/^---\n[\s\S]*?\n---\n/, (front) =>
    "\n".repeat(front.split("\n").length - 1),
  );
  try {
    await compile(
      { path: page, value: source },
      {
        format: page.endsWith(".mdx") ? "mdx" : "md",
        remarkPlugins: [remarkGfm, remarkRustSnippets],
      },
    );
  } catch (error) {
    const where = error.line ? `:${error.line}` : "";
    const message = error.reason ?? error.message;
    const path = relative(process.cwd(), page);
    // The snippet plugin's errors already name the page.
    problems.push(message.includes(path) ? message : `${path}${where}: ${message}`);
  }
}
for (const problem of problems) console.error(problem);
console.log(`${checked} pages checked, ${problems.length} with problems`);
process.exit(problems.length ? 1 : 0);
