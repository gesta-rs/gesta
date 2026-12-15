// Pages link with absolute paths from the site's root (`/concepts/views/`), and the site may be
// served under a base path (`/gesta/` on GitHub Pages). Each absolute link gets the base in front:
//
// - in Markdown and in a component's `href`, by the remark plugin below, which runs before the link
//   validator, so the validator checks the links as they will be served;
// - in frontmatter (the home page's hero), twice: the plugin rebases the copy the validator reads,
//   and `src/route-data.ts` rebases the copy Starlight renders.

/**
 * `url` with `prefix` (the base without its trailing slash, empty at the root) in front, if it is a
 * path from the root.
 */
export function rebase(url, prefix) {
  return typeof url === "string" && url.startsWith("/") && !url.startsWith("//") ? prefix + url : url;
}

function visit(node, fn) {
  fn(node);
  for (const child of node.children ?? []) visit(child, fn);
}

function rebaseFrontmatter(frontmatter, prefix) {
  for (const action of frontmatter?.hero?.actions ?? []) action.link = rebase(action.link, prefix);
  for (const key of ["prev", "next"]) {
    const link = frontmatter?.[key];
    if (link && typeof link === "object") link.link = rebase(link.link, prefix);
  }
}

/** @param {{ prefix: string }} options */
export function remarkBaseLinks({ prefix }) {
  return (tree, file) => {
    if (!prefix) return;
    rebaseFrontmatter(file.data.astro?.frontmatter, prefix);
    visit(tree, (node) => {
      if (node.type === "link" || node.type === "definition" || node.type === "image") {
        node.url = rebase(node.url, prefix);
      } else if (node.type === "mdxJsxFlowElement" || node.type === "mdxJsxTextElement") {
        for (const attribute of node.attributes ?? []) {
          if (attribute.type === "mdxJsxAttribute" && attribute.name === "href") {
            attribute.value = rebase(attribute.value, prefix);
          }
        }
      }
    });
  };
}
