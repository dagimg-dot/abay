// Points every docs page at its Markdown, for agents that look for a rel="alternate" link.
import { defineRouteMiddleware } from "@astrojs/starlight/route-data";

export const onRequest = defineRouteMiddleware((context) => {
  const { entry, head } = context.locals.starlightRoute;
  if (entry.id === "404") return;
  head.push({
    tag: "link",
    attrs: { rel: "alternate", type: "text/markdown", href: `/${entry.id}.md`, title: "This page as Markdown" },
  });
});
