// @ts-check
import { defineConfig } from "astro/config";
import starlight from "@astrojs/starlight";

const repo = "https://github.com/dagimg-dot/abay";

export default defineConfig({
  site: "https://abay-go.netlify.app",
  integrations: [
    starlight({
      title: "abay",
      description: "A PostgreSQL-backed job queue for Go, ported from pg-boss.",
      social: [{ icon: "github", label: "GitHub", href: repo }],
      customCss: ["./src/styles/tokens.css", "./src/styles/custom.css"],
      favicon: "/favicon.svg",
      components: {
        Header: "./src/components/Header.astro",
        ThemeSelect: "./src/components/ThemeSelect.astro",
        TableOfContents: "./src/components/TableOfContents.astro",
      },
      expressiveCode: {
        themes: ["github-dark-default", "github-light-default"],
        // Long lines wrap instead of running out of the column; the rest of a wrapped line is
        // indented under the start of its own line, two spaces further.
        defaultProps: { wrap: true, preserveIndent: true, hangingIndent: 2 },
        styleOverrides: {
          borderRadius: "10px",
          borderColor: "var(--sl-color-hairline)",
          codeFontSize: "0.8125rem",
          frames: { frameBoxShadowCssValue: "none" },
        },
      },
      lastUpdated: true,
      editLink: { baseUrl: `${repo}/edit/main/docs/` },
      sidebar: [
        {
          label: "Start here",
          items: ["start/introduction", "start/quick-start", "start/how-it-compares", "vs-river", "improvements", "start/status"],
        },
        {
          label: "Guides",
          items: [
            "guides/sending",
            "guides/workers",
            "guides/typed-queues",
            "guides/retries",
            "guides/queues-and-policies",
            "guides/redrive",
            "guides/manual-fetch",
            "guides/group-concurrency",
            "guides/scheduling",
            "guides/pubsub",
            "guides/update-and-upsert",
            "guides/flows",
            "guides/sql",
            "guides/testing",
          ],
        },
        {
          label: "Running in production",
          items: ["run/delivery-guarantees", "run/latency", "run/operations", "run/how-it-works"],
        },
        {
          label: "Reference",
          items: [
            "reference/configuration",
            "reference/errors",
            "reference/benchmark",
            "reference/development",
            "reference/credits",
            { label: "Design notes", link: `${repo}/blob/main/docs/DESIGN.md`, attrs: { target: "_blank" } },
          ],
        },
      ],
    }),
  ],
});
