// Starlight renders the hero's links from the page's frontmatter, which Markdown plugins cannot
// change. Add the site's base to them here (see plugins/base-links.mjs). The entry is shared between
// requests, so the page gets a copy rather than an edited original.

import { defineRouteMiddleware } from "@astrojs/starlight/route-data";
import { rebase } from "../plugins/base-links.mjs";

const prefix = import.meta.env.BASE_URL.replace(/\/$/, "");

export const onRequest = defineRouteMiddleware(({ locals }) => {
  const route = locals.starlightRoute;
  const hero = route.entry.data.hero;
  if (!prefix || !hero?.actions?.length) return;
  const actions = hero.actions.map((action) => ({ ...action, link: rebase(action.link, prefix) }));
  route.entry = { ...route.entry, data: { ...route.entry.data, hero: { ...hero, actions } } };
});
