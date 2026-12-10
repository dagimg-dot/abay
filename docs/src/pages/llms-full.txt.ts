// Every docs page as Markdown in one file, in sidebar order.
import type { APIRoute } from "astro";
import { getCollection } from "astro:content";
import { sections } from "../docs-nav.mjs";
import { pageMarkdown } from "../lib/agent-markdown";

export const prerender = true;

export const GET: APIRoute = async () => {
  const docs = await getCollection("docs");
  const byId = new Map(docs.map((e) => [e.id, e]));
  const ids = new Set(byId.keys());
  const pages = sections.flatMap((s) => s.items).map((id) => {
    const entry = byId.get(id);
    if (!entry) throw new Error(`docs-nav.mjs names ${id}, which is not a docs page`);
    return pageMarkdown(entry, ids);
  });
  return new Response(pages.join("\n---\n\n"), {
    headers: { "Content-Type": "text/plain; charset=utf-8" },
  });
};
