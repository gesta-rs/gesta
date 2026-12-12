// Remark plugin: fill each `snippet="path#anchor"` code block from compiled code (see snippets.mjs).
// The block in the page must be empty, so a page never carries its own, stale copy. The block gets
// the file's path as its title unless it sets one.

import { relative } from "node:path";
import { ROOT, extract, parseSpec } from "./snippets.mjs";

function visit(node, fn) {
  fn(node);
  for (const child of node.children ?? []) visit(child, fn);
}

export function remarkRustSnippets() {
  return (tree, file) => {
    visit(tree, (node) => {
      if (node.type !== "code") return;
      const spec = parseSpec(node.meta);
      if (!spec) return;
      const where = `${file.path ? relative(ROOT, file.path) : "a page"}: `;
      if (node.value.trim()) {
        throw new Error(`${where}snippet ${spec.path}: the code block must be empty`);
      }
      try {
        node.value = extract(spec.path, spec.anchor);
      } catch (error) {
        throw new Error(where + error.message);
      }
      const rest = node.meta.replace(spec.raw, "").trim();
      node.meta = /\btitle=/.test(rest) ? rest : `${rest} title="${spec.path}"`.trim();
    });
  };
}
