// @ts-check
import { defineConfig } from "astro/config";
import starlight from "@astrojs/starlight";

import { repo, sections } from "./src/docs-nav.mjs";

export default defineConfig({
  site: "https://abay-go.netlify.app",
  integrations: [
    starlight({
      title: "abay",
      description: "A PostgreSQL-backed job queue for Go, ported from pg-boss.",
      social: [{ icon: "github", label: "GitHub", href: repo }],
      customCss: ["./src/styles/tokens.css", "./src/styles/custom.css", "./src/styles/scrollbars.css"],
      favicon: "/favicon.svg",
      // Link previews for the docs pages: the same card as the landing page (og/card.html).
      head: [
        { tag: "meta", attrs: { property: "og:image", content: "https://abay-go.netlify.app/og.png" } },
        { tag: "meta", attrs: { property: "og:image:width", content: "1200" } },
        { tag: "meta", attrs: { property: "og:image:height", content: "630" } },
        { tag: "meta", attrs: { property: "og:image:alt", content: "abay: Background jobs for Go, in PostgreSQL." } },
      ],
      routeMiddleware: "./src/route-data.ts",
      components: {
        Header: "./src/components/Header.astro",
        ThemeSelect: "./src/components/ThemeSelect.astro",
        PageTitle: "./src/components/PageTitle.astro",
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
        ...sections.slice(0, -1),
        {
          ...sections.at(-1),
          items: [
            ...sections.at(-1).items,
            { label: "Design notes", link: `${repo}/blob/main/docs/DESIGN.md`, attrs: { target: "_blank" } },
          ],
        },
      ],
    }),
  ],
});
