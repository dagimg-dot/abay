// The llms.txt index (https://llmstxt.org): what abay is, the rules for writing code with it, and
// every docs page as a Markdown link, in sidebar order.
import type { APIRoute } from "astro";
import { getCollection } from "astro:content";
import { repo, sections } from "../docs-nav.mjs";
import { forAgents, markdownURL, section, site, summary } from "../lib/agent-markdown";

export const prerender = true;

export const GET: APIRoute = async () => {
  const docs = await getCollection("docs");
  const byId = new Map(docs.map((e) => [e.id, e]));
  const agents = byId.get("start/agents");
  if (!agents) throw new Error("start/agents is missing");

  const out = [
    "# abay",
    "> A job queue for Go that keeps its queues and jobs in PostgreSQL. Module `github.com/dagimg-dot/abay`, built on pgx v5. Requires Go 1.25+ and PostgreSQL 13 to 18. It is pre-1.0: the API and schema may change in a minor release.",
    "Every page below is Markdown. The Go package reference is on pkg.go.dev, and runnable examples are the `example_*_test.go` files in the repository.",
    "## Rules for writing code with abay",
    forAgents(section(agents, "Rules for writing code with abay"), new Set(byId.keys())),
  ];
  for (const s of sections) {
    out.push(`## ${s.label}`);
    out.push(
      s.items
        .map((id) => {
          const entry = byId.get(id);
          if (!entry) throw new Error(`docs-nav.mjs names ${id}, which is not a docs page`);
          const note = summary(entry);
          return `- [${entry.data.title}](${markdownURL(id)})${note ? `: ${note}` : ""}`;
        })
        .join("\n"),
    );
  }
  out.push("## More");
  out.push(
    [
      `- [All pages in one file](${site}/llms-full.txt): every page above, concatenated`,
      "- [Go package reference](https://pkg.go.dev/github.com/dagimg-dot/abay): every type and method, with examples",
      `- [Design notes](${repo}/blob/main/docs/DESIGN.md): why abay works the way it does, and what it changes from pg-boss`,
    ].join("\n"),
  );
  return new Response(out.join("\n\n") + "\n", {
    headers: { "Content-Type": "text/plain; charset=utf-8" },
  });
};
