// @ts-check
import starlight from "@astrojs/starlight";
import { defineConfig } from "astro/config";
import starlightLinksValidator from "starlight-links-validator";
import starlightLlmsTxt from "starlight-llms-txt";
import { remarkBaseLinks } from "./plugins/base-links.mjs";
import { remarkRustSnippets } from "./plugins/rust-snippets.mjs";

const group = (label, directory) => ({ label, items: [{ autogenerate: { directory } }] });

// Where the site is published, path included: CI builds it for https://gesta-rs.github.io/gesta/.
// The path becomes Astro's base. Unset, the site builds for the local preview's root.
const url = new URL(process.env.SITE_URL ?? "http://localhost:4321/");
const base = url.pathname.replace(/\/$/, "") || "/";
const prefix = base === "/" ? "" : base;

export default defineConfig({
  site: url.origin,
  base,
  markdown: { remarkPlugins: [remarkRustSnippets, [remarkBaseLinks, { prefix }]] },
  integrations: [
    starlight({
      title: "Gesta",
      description:
        "A Rust framework for event-sourced backends on Cloudflare: Durable Objects host the domain, and native infrastructure as code deploys it.",
      routeMiddleware: "./src/route-data.ts",
      social: [{ icon: "github", label: "GitHub", href: "https://github.com/gesta-rs/gesta" }],
      sidebar: [
        group("Start here", "start"),
        group("Tutorial: the bank", "tutorial"),
        group("Concepts", "concepts"),
        group("Infrastructure", "infrastructure"),
        group("Guides", "guides"),
        {
          label: "Reference",
          items: [
            "reference/configuration",
            "reference/http-api",
            "reference/cli",
            "reference/status-codes",
            "reference/limits",
            group("Providers", "reference/providers"),
            "reference/api",
          ],
        },
        group("How it works", "how-it-works"),
        group("Project", "project"),
      ],
      plugins: [
        // rustdoc lives under /api/ as static files, outside the content collection.
        starlightLinksValidator({ exclude: [`${prefix}/api/**`] }),
        starlightLlmsTxt(),
      ],
    }),
  ],
});
