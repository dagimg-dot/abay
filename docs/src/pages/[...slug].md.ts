// Every docs page as Markdown, at its URL with ".md" in place of the trailing slash.
import type { APIRoute, GetStaticPaths } from "astro";
import { getCollection, type CollectionEntry } from "astro:content";
import { pageMarkdown } from "../lib/agent-markdown";

export const prerender = true;

export const getStaticPaths: GetStaticPaths = async () => {
  const docs = (await getCollection("docs")).filter((e) => e.id !== "404");
  const ids = new Set(docs.map((e) => e.id));
  return docs.map((entry) => ({ params: { slug: entry.id }, props: { entry, ids } }));
};

export const GET: APIRoute = ({ props }) => {
  const { entry, ids } = props as { entry: CollectionEntry<"docs">; ids: Set<string> };
  return new Response(pageMarkdown(entry, ids), {
    headers: { "Content-Type": "text/markdown; charset=utf-8" },
  });
};
