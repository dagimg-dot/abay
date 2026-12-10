// Each docs page as Markdown for coding agents: the page source with its title on top, without the
// HTML comments the docs tests use as markers, and with links to other pages made absolute and
// pointed at those pages' Markdown.
import type { CollectionEntry } from "astro:content";

export const site = "https://abay-go.netlify.app";

type Entry = CollectionEntry<"docs">;

/** The URL of a page's Markdown. */
export const markdownURL = (id: string) => `${site}/${id}.md`;

/** An absolute link for href; one to another docs page points at its Markdown. */
function absolute(href: string, ids: Set<string>): string {
  const [path, hash] = href.split("#");
  const id = path.replace(/^\/|\/$/g, "");
  const anchor = hash ? `#${hash}` : "";
  if (ids.has(id)) return markdownURL(id) + anchor;
  return site + path + anchor;
}

/** text with marker comments removed and site links made absolute. */
export function forAgents(text: string, ids: Set<string>): string {
  return text
    .replace(/^<!--[\s\S]*?-->\n/gm, "")
    .replace(/\]\((\/[^)\s]*)\)/g, (_, href: string) => `](${absolute(href, ids)})`)
    .trim();
}

/** The page's Markdown body. */
const body = (entry: Entry, ids: Set<string>) => forAgents(entry.body ?? "", ids);

/** The whole page as Markdown, with its title and description. */
export function pageMarkdown(entry: Entry, ids: Set<string>): string {
  const head = [`# ${entry.data.title}`];
  if (entry.data.description) head.push(`> ${entry.data.description}`);
  return `${head.join("\n\n")}\n\n${body(entry, ids)}\n`;
}

/** A one-line summary of a page: its description, or the first sentence of its first paragraph. */
export function summary(entry: Entry): string {
  if (entry.data.description) return entry.data.description;
  const para = (entry.body ?? "")
    .split(/\n\s*\n/)
    .map((p) => p.trim())
    .find((p) => p && !/^(<!--|```|#|\||-|\d+\.)/.test(p));
  if (!para) return "";
  const text = para
    .replace(/\[([^\]]+)\]\([^)]*\)/g, "$1")
    .replace(/\s+/g, " ");
  const end = text.search(/[.:](\s|$)/);
  return end > 0 ? text.slice(0, end + 1).replace(/:$/, ".") : text;
}

/** The lines of a page's section, from its "## heading" up to the next "## " heading. */
export function section(entry: Entry, heading: string): string {
  const text = entry.body ?? "";
  const start = text.indexOf(`\n## ${heading}\n`);
  if (start < 0) throw new Error(`${entry.id} has no section "${heading}"`);
  const rest = text.slice(start + heading.length + 5);
  const end = rest.search(/\n## /);
  return (end < 0 ? rest : rest.slice(0, end)).trim();
}
