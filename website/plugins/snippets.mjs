// Snippets from compiled code: a fenced block such as
//
//   ```rust snippet="examples/bank/bank-domain/src/lib.rs#withdraw"
//   ```
//
// takes its body from the lines between `// ANCHOR: withdraw` and `// ANCHOR_END: withdraw` in that
// file (a path from the repository root), dedented, with every other anchor line removed. Without
// `#anchor` it takes the whole file. Any comment style works (`//`, `#`, `--`), since only the
// `ANCHOR:` marker is matched. A missing file or anchor is an error, so the build fails rather than
// show a stale or empty snippet.

import { readFileSync } from "node:fs";
import { relative, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";

/** The repository root. */
export const ROOT = fileURLToPath(new URL("../..", import.meta.url));

const MARK = /\b(ANCHOR|ANCHOR_END):\s*([A-Za-z0-9_-]+)/;
const SPEC = /(?:^|\s)snippet="([^"#]+)(?:#([A-Za-z0-9_-]+))?"/;

/** The `snippet="path#anchor"` in a code block's meta string, if any. */
export function parseSpec(meta) {
  const match = SPEC.exec(meta ?? "");
  return match ? { path: match[1], anchor: match[2], raw: match[0] } : undefined;
}

/** The text of a snippet, or a thrown `Error` saying why there is none. */
export function extract(path, anchor) {
  const file = resolve(ROOT, path);
  if (relative(ROOT, file).startsWith("..") || file.split(sep).includes("node_modules")) {
    throw new Error(`snippet ${path}: outside the repository`);
  }
  let text;
  try {
    text = readFileSync(file, "utf8");
  } catch {
    throw new Error(`snippet ${path}: no such file`);
  }
  const lines = text.split("\n");
  let picked = lines;
  if (anchor) {
    const marks = (kind) =>
      lines.flatMap((line, i) => {
        const m = MARK.exec(line);
        return m && m[1] === kind && m[2] === anchor ? [i] : [];
      });
    const [starts, ends] = [marks("ANCHOR"), marks("ANCHOR_END")];
    if (starts.length === 0) throw new Error(`snippet ${path}#${anchor}: no \`ANCHOR: ${anchor}\``);
    if (starts.length > 1) throw new Error(`snippet ${path}#${anchor}: the anchor appears twice`);
    const end = ends.find((i) => i > starts[0]);
    if (end === undefined) throw new Error(`snippet ${path}#${anchor}: no \`ANCHOR_END: ${anchor}\``);
    picked = lines.slice(starts[0] + 1, end);
  }
  picked = picked.filter((line) => !MARK.test(line));
  const indents = picked.filter((line) => line.trim()).map((line) => /^ */.exec(line)[0].length);
  const indent = indents.length ? Math.min(...indents) : 0;
  const body = picked.map((line) => line.slice(indent)).join("\n").replace(/^\n+|\s+$/g, "");
  if (!body) throw new Error(`snippet ${path}${anchor ? `#${anchor}` : ""}: empty`);
  return body;
}
