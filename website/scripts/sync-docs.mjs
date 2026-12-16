// Render documents that live outside the site into it, so the site never holds a copy that drifts:
//
// - docs/PLAN.md      -> project/plan.md     (milestone lines become headings, so they can be linked)
// - docs/PLAN.md      -> project/roadmap.md  (a table of milestones and their status)
// - spikes/FINDINGS.md -> project/findings.md
//
// The outputs are gitignored; `npm run dev` and `npm run build` run this first.

import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import GithubSlugger from "github-slugger";
import { ROOT } from "../plugins/snippets.mjs";

const out = join(ROOT, "website/src/content/docs/project");
mkdirSync(out, { recursive: true });

const MILESTONE = /^\*\*((?:M\d+|Phase \d+)[^*]*)\*\*\s*—\s*(.*)$/;

function frontmatter(fields) {
  const lines = Object.entries(fields).map(([key, value]) => `${key}: ${JSON.stringify(value)}`);
  return `---\n${lines.join("\n")}\n---\n\n`;
}

function body(path) {
  // The page title comes from frontmatter, so drop the document's own `#` heading.
  return readFileSync(join(ROOT, path), "utf8").replace(/^# .*\n+/, "");
}

function generated(path) {
  return `:::note\nRendered from \`${path}\` when the site is built. Edit that file, not this page.\n:::\n\n`;
}

// The plan, with each milestone's bold lead line turned into a heading.
const slugger = new GithubSlugger();
const milestones = [];
const plan = body("docs/PLAN.md")
  .split("\n")
  .map((line) => {
    const match = MILESTONE.exec(line);
    if (!match) return line;
    const [, title, rest] = match;
    const [name, ...words] = title.split(":");
    const status = /^✅ done (\d{4}-\d{2}-\d{2})/.exec(rest);
    milestones.push({
      name,
      title: words.join(":").trim(),
      status: status ? `✅ Done ${status[1]}` : /^planned/.test(rest) ? "Planned" : rest,
      slug: slugger.slug(title.replaceAll("`", "")),
    });
    return `### ${title}\n\n${rest}`;
  })
  .join("\n");

writeFileSync(
  join(out, "plan.md"),
  frontmatter({
    title: "The plan",
    description: "Gesta's design, decisions and milestones, as recorded in docs/PLAN.md.",
    sidebar: { order: 2 },
    tableOfContents: { maxHeadingLevel: 3 },
  }) +
    generated("docs/PLAN.md") +
    plan,
);

const rows = milestones.map(
  (m) => `| [${m.name}](/project/plan/#${m.slug}) | ${m.title.replaceAll("|", "\\|")} | ${m.status} |`,
);
writeFileSync(
  join(out, "roadmap.md"),
  frontmatter({
    title: "Roadmap",
    description: "Gesta's milestones and where each one stands.",
    sidebar: { order: 1 },
  }) +
    generated("docs/PLAN.md") +
    "Gesta is built in milestones. Each ends with offline tests, a run under `wrangler dev` and, where\n" +
    "Cloudflare is involved, a run on a real account; its results and every deviation from the plan are\n" +
    "recorded in [the plan](/project/plan/).\n\n" +
    "| Milestone | Scope | Status |\n|---|---|---|\n" +
    rows.join("\n") +
    "\n",
);

writeFileSync(
  join(out, "findings.md"),
  frontmatter({
    title: "Spike findings",
    description: "What the spikes established about Workers, Durable Objects, hibernatable WebSockets and the upload API.",
    sidebar: { order: 3 },
  }) +
    generated("spikes/FINDINGS.md") +
    body("spikes/FINDINGS.md"),
);

console.log(`synced plan (${milestones.length} milestones), roadmap and findings`);
