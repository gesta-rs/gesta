// Render documents that live outside the site into it, so the site never holds a copy that drifts:
//
// - docs/PLAN.md         -> project/plan.md        (milestone lines become headings, so they can be linked)
// - docs/PLAN.md         -> project/roadmap.md     (a table of milestones, their status and records)
// - docs/milestones/*.md -> project/milestones/*.md (each finished milestone's record)
// - spikes/FINDINGS.md   -> project/findings.md
//
// The outputs are gitignored; `npm run dev` and `npm run build` run this first.

import { mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import GithubSlugger from "github-slugger";
import { ROOT } from "../plugins/snippets.mjs";

const out = join(ROOT, "website/src/content/docs/project");
mkdirSync(out, { recursive: true });

const MILESTONE = /^\*\*((?:M\d+|Phase \d+)[^*]*)\*\*\s*—\s*(.*)$/;
// A milestone's record, linked from PLAN.md as `[Record](milestones/NAME.md)`.
const RECORD = /\]\(milestones\/([a-z0-9-]+)\.md\)/g;
// The same record, linked from another record as `[…](NAME.md)`.
const SIBLING = /\]\(((?:m\d+|phase-\d+)-[a-z0-9-]+)\.md\)/g;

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

// The plan, with each milestone's bold lead line turned into a heading and links to records turned
// into links to their pages.
const slugger = new GithubSlugger();
const milestones = [];
const lines = body("docs/PLAN.md").split("\n");
const plan = lines
  .map((line, i) => {
    const match = MILESTONE.exec(line);
    if (!match) return line;
    const [, title, rest] = match;
    const [name, ...words] = title.split(":");
    const status = /^✅ done (\d{4}-\d{2}-\d{2})/.exec(rest);
    // The record, if the entry (this line and the ones up to a blank line) links one.
    let record;
    for (let j = i; j < lines.length && (j === i || lines[j].trim() !== ""); j++) {
      const found = [...lines[j].matchAll(RECORD)][0];
      if (found) {
        record = found[1];
        break;
      }
    }
    milestones.push({
      name,
      title: words.join(":").trim(),
      status: status ? `✅ Done ${status[1]}` : /^planned/.test(rest) ? "Planned" : rest,
      slug: slugger.slug(title.replaceAll("`", "")),
      record,
    });
    return `### ${title}\n\n${rest}`;
  })
  .join("\n")
  .replace(RECORD, "](/project/milestones/$1/)");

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

const rows = milestones.map((m) => {
  const link = m.record ? `/project/milestones/${m.record}/` : `/project/plan/#${m.slug}`;
  return `| [${m.name}](${link}) | ${m.title.replaceAll("|", "\\|")} | ${m.status} |`;
});
writeFileSync(
  join(out, "roadmap.md"),
  frontmatter({
    title: "Roadmap",
    description: "Gesta's milestones and where each one stands.",
    sidebar: { order: 1 },
  }) +
    generated("docs/PLAN.md") +
    "Gesta is built in milestones. Each ends with offline tests, a run under `wrangler dev` and, where\n" +
    "Cloudflare is involved, a run on a real account. A finished milestone links its record: what it\n" +
    "shipped, its results, its decisions and deviations, and its findings. [The plan](/project/plan/)\n" +
    "holds the decisions that shape gesta and the scope of each milestone to come.\n\n" +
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

// Each finished milestone's record, a page of its own, reached from the roadmap and the plan.
const records = join(out, "milestones");
rmSync(records, { recursive: true, force: true });
mkdirSync(records, { recursive: true });
const files = readdirSync(join(ROOT, "docs/milestones")).filter((file) => file.endsWith(".md"));
for (const file of files) {
  const path = `docs/milestones/${file}`;
  const heading = /^# (.*)$/m.exec(readFileSync(join(ROOT, path), "utf8"));
  const title = (heading ? heading[1] : file).replaceAll("`", "");
  const number = /^M(\d+)/.exec(title);
  writeFileSync(
    join(records, file),
    frontmatter({
      title,
      description: `What ${title.split(":")[0]} shipped, its results, decisions and findings.`,
      sidebar: { order: number ? Number(number[1]) : 0, hidden: true },
    }) +
      generated(path) +
      body(path).replace(SIBLING, "](/project/milestones/$1/)"),
  );
}

console.log(
  `synced plan (${milestones.length} milestones), roadmap, ${files.length} records and findings`,
);
