// @ts-check
import starlight from "@astrojs/starlight";
import { defineConfig } from "astro/config";
import starlightLinksValidator from "starlight-links-validator";
import starlightLlmsTxt from "starlight-llms-txt";
import { remarkRustSnippets } from "./plugins/rust-snippets.mjs";

const group = (label, directory) => ({ label, items: [{ autogenerate: { directory } }] });

export default defineConfig({
  // No public host yet: links in llms.txt point at the local preview unless SITE_URL says otherwise.
  site: process.env.SITE_URL ?? "http://localhost:4321",
  markdown: { remarkPlugins: [remarkRustSnippets] },
  integrations: [
    starlight({
      title: "Crucible",
      description:
        "A Rust framework for event-sourced backends on Cloudflare: Durable Objects host the domain, and native infrastructure as code deploys it.",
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
        starlightLinksValidator({ exclude: ["/api/**"] }),
        starlightLlmsTxt(),
      ],
    }),
  ],
});
