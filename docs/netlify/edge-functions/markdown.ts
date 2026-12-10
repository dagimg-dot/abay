// Content negotiation for agents: a docs page requested with "Accept: text/markdown" gets the
// page's Markdown, which the build writes next to it (/guides/workers/ -> /guides/workers.md), and
// the site root gets /llms.txt. Everything else passes through. Every answer varies on Accept, so
// a cache keeps the HTML and the Markdown apart.
import type { Config, Context } from "@netlify/edge-functions";

/** The path of the Markdown for a page path, or undefined when the path is not a page. */
export function markdownPath(path: string): string | undefined {
  if (path === "/") return "/llms.txt";
  if (!path.endsWith("/") || path.startsWith("/_astro/") || path.startsWith("/pagefind/")) return undefined;
  return path.slice(0, -1) + ".md";
}

/** Whether the Accept header asks for Markdown before HTML. */
export function wantsMarkdown(accept: string | null): boolean {
  if (!accept) return false;
  const types = accept.split(",").map((part) => {
    const [type, ...params] = part.trim().toLowerCase().split(";");
    const q = params.map((p) => p.trim()).find((p) => p.startsWith("q="));
    return { type: type.trim(), q: q ? Number(q.slice(2)) : 1 };
  });
  const quality = (t: string) => Math.max(0, ...types.filter((x) => x.type === t).map((x) => x.q));
  const md = quality("text/markdown");
  return md > 0 && md >= quality("text/html");
}

export default async (request: Request, context: Context) => {
  const url = new URL(request.url);
  const md = wantsMarkdown(request.headers.get("accept")) ? markdownPath(url.pathname) : undefined;
  const response = md ? await fetch(new URL(md, url)) : await context.next();
  if (md && !response.ok) {
    const page = await context.next();
    page.headers.append("Vary", "Accept");
    return page;
  }
  const out = new Response(response.body, response);
  out.headers.append("Vary", "Accept");
  if (md) out.headers.set("Content-Type", `${md.endsWith(".md") ? "text/markdown" : "text/plain"}; charset=utf-8`);
  return out;
};

export const config: Config = {
  path: "/*",
  excludedPath: ["/_astro/*", "/pagefind/*", "/*.md", "/*.txt", "/*.svg", "/*.xml", "/*.js", "/*.css"],
};
